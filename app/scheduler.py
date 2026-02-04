import asyncio
import logging
import time
from datetime import datetime, timezone

from app.db import DB
from app.settings import AppCfg
from app.worker_client import WorkerClient
from app.models import WorkerProcessRequest

logger = logging.getLogger(__name__)


def utcnow():
    return datetime.now(timezone.utc)


class Cooldown:
    def __init__(self):
        self.until: dict[str, float] = {}

    def in_cooldown(self, worker_id: str) -> bool:
        t = self.until.get(worker_id, 0)
        return time.time() < t

    def set(self, worker_id: str, seconds: int):
        self.until[worker_id] = time.time() + seconds


class Scheduler:
    def __init__(self, db: DB, cfg: AppCfg):
        self.db = db
        self.cfg = cfg
        self._stop = asyncio.Event()
        self.cooldown = Cooldown()
        self.clients: dict[str, WorkerClient] = {}
        self._healthcheck_task: asyncio.Task | None = None
        self._dispatch_task: asyncio.Task | None = None
        self._running_jobs: set[asyncio.Task] = set()
        self._max_parallel_dispatch = max(1, len(cfg.workers))
        self._health_state: dict[str, bool] = {}
        self._health_error: dict[str, str | None] = {}
        self._stale_check_interval_sec = min(60, max(5, cfg.dispatcher.poll_interval_ms // 100))
        self._last_stale_check_at = 0.0
        self._no_worker_diag_interval_sec = 5.0
        self._last_no_worker_diag_at = 0.0

    async def start(self):
        # 初始化 http clients
        for w in self.cfg.workers:
            self.clients[w.worker_id] = WorkerClient(w.base_url, self.cfg.dispatcher.http_timeout_sec)
            logger.info("worker client ready: worker_id=%s base_url=%s", w.worker_id, w.base_url)

        # 注册/更新 workers 表
        for w in self.cfg.workers:
            await self.db.execute(
                """
                insert into workers(worker_id, base_url, device, weight, is_healthy, last_heartbeat, inflight)
                values($1,$2,$3,$4,true,now(),0)
                on conflict(worker_id) do update
                  set base_url=excluded.base_url,
                      device=excluded.device,
                      weight=excluded.weight,
                      inflight=0,
                      updated_at=now()
                """,
                w.worker_id, w.base_url, w.device, w.weight
            )

        recovered = await self._recover_stale_running_tasks()
        await self._reconcile_worker_inflight()
        if recovered:
            logger.warning("recovered %s stale running task(s) at startup", recovered)
        self._healthcheck_task = asyncio.create_task(self._healthcheck_loop())
        self._dispatch_task = asyncio.create_task(self._dispatch_loop())
        logger.info("scheduler started with %s workers", len(self.cfg.workers))

    async def stop(self):
        self._stop.set()
        if self._dispatch_task:
            await self._dispatch_task
        if self._running_jobs:
            logger.info("waiting for %s running task(s) to finish", len(self._running_jobs))
            await asyncio.gather(*self._running_jobs, return_exceptions=True)
            self._running_jobs.clear()
        if self._healthcheck_task:
            await self._healthcheck_task
        for c in self.clients.values():
            await c.close()

    async def _healthcheck_loop(self):
        interval = self.cfg.dispatcher.healthcheck_interval_sec
        while not self._stop.is_set():
            for w in self.cfg.workers:
                ok = False
                err = None
                try:
                    ok = await self.clients[w.worker_id].health()
                except Exception as e:
                    ok = False
                    err = str(e)

                if ok:
                    await self.db.execute(
                        """
                        update workers
                           set is_healthy=true,
                               last_heartbeat=now(),
                               last_error=null,
                               updated_at=now()
                         where worker_id=$1
                        """,
                        w.worker_id
                    )
                    if self._health_state.get(w.worker_id) is not True:
                        logger.info("healthcheck recovered: worker_id=%s", w.worker_id)
                    self._health_state[w.worker_id] = True
                    self._health_error[w.worker_id] = None
                else:
                    await self.db.execute(
                        """
                        update workers
                           set is_healthy=false,
                               last_error=$2,
                               updated_at=now()
                         where worker_id=$1
                        """,
                        w.worker_id, err
                    )
                    prev_ok = self._health_state.get(w.worker_id)
                    prev_err = self._health_error.get(w.worker_id)
                    if prev_ok is not False or prev_err != err:
                        logger.warning("healthcheck failed: worker_id=%s err=%s", w.worker_id, err)
                    self._health_state[w.worker_id] = False
                    self._health_error[w.worker_id] = err
            await asyncio.sleep(interval)

    async def _reconcile_worker_inflight(self):
        worker_ids = [w.worker_id for w in self.cfg.workers]
        await self.db.execute(
            """
            with worker_set as (
                select unnest($1::text[]) as worker_id
            ),
            running as (
                select worker_id, count(*)::int as cnt
                  from tasks
                 where status='running'
                   and worker_id = any($1::text[])
                 group by worker_id
            )
            update workers w
               set inflight=coalesce(r.cnt, 0),
                   updated_at=now()
              from worker_set ws
              left join running r on r.worker_id=ws.worker_id
             where w.worker_id=ws.worker_id
            """,
            worker_ids,
        )

    async def _recover_stale_running_tasks(self) -> int:
        timeout_sec = int(self.cfg.dispatcher.task_timeout_sec)
        rows = await self.db.fetch(
            """
            with stale as (
                select task_id, worker_id
                  from tasks
                 where status='running'
                   and started_at is not null
                   and started_at < now() - ($1::int * interval '1 second')
                 for update skip locked
            )
            update tasks t
               set status='pending',
                   worker_id=null,
                   error_message=coalesce(t.error_message, '') || '; stale running reset by scheduler',
                   updated_at=now()
              from stale s
             where t.task_id=s.task_id
            returning t.task_id, s.worker_id
            """,
            timeout_sec,
        )
        if rows:
            worker_ids = sorted({r["worker_id"] for r in rows if r["worker_id"]})
            logger.warning(
                "stale running tasks reset: count=%s worker_ids=%s timeout_sec=%s",
                len(rows),
                worker_ids,
                timeout_sec,
            )
        return len(rows)

    async def _claim_idle_worker(self, conn) -> str | None:
        # 严格限制每个 worker 同时只跑 1 个任务：inflight 必须为 0。
        cooled_workers = [wid for wid in self.cooldown.until if self.cooldown.in_cooldown(wid)]
        row = await conn.fetchrow(
            """
            select worker_id
              from workers
             where is_healthy=true
               and inflight=0
               and (
                   coalesce(cardinality($1::text[]), 0) = 0
                   or worker_id <> all($1::text[])
               )
             order by random()
             for update skip locked
             limit 1
            """,
            cooled_workers,
        )
        if not row:
            return None
        return row["worker_id"]

    async def _log_no_worker_diagnostics(self, conn, task_id: str):
        now = time.monotonic()
        if now - self._last_no_worker_diag_at < self._no_worker_diag_interval_sec:
            return
        self._last_no_worker_diag_at = now

        worker_ids = [w.worker_id for w in self.cfg.workers]
        rows = await conn.fetch(
            """
            select worker_id, is_healthy, inflight, last_error
              from workers
             where worker_id = any($1::text[])
             order by worker_id
            """,
            worker_ids,
        )

        snapshots = []
        for row in rows:
            worker_id = row["worker_id"]
            reasons: list[str] = []
            if not row["is_healthy"]:
                reasons.append("unhealthy")
                if row["last_error"]:
                    reasons.append(f"last_error={str(row['last_error'])[:80]}")
            if int(row["inflight"] or 0) > 0:
                reasons.append(f"inflight={row['inflight']}")
            if self.cooldown.in_cooldown(worker_id):
                remaining = max(1, int(self.cooldown.until[worker_id] - time.time()))
                reasons.append(f"cooldown={remaining}s")
            if not reasons:
                reasons.append("eligible_but_locked")
            snapshots.append(f"{worker_id}[{','.join(reasons)}]")

        logger.warning(
            "pending task waiting for worker: task_id=%s workers=%s",
            task_id,
            "; ".join(snapshots),
        )

    async def _claim_one_task(self):
        # 用 SKIP LOCKED 抢一个 pending 任务
        conn, tx = await self.db.transaction()
        try:
            row = await conn.fetchrow(
                """
                select task_id, file_name, file_path, options, priority, backend, retry_count, user_id
                  from tasks
                 where status='pending'
                 order by priority desc, created_at asc
                 for update skip locked
                 limit 1
                """
            )
            if not row:
                await tx.rollback()
                return None

            worker_id = await self._claim_idle_worker(conn)
            if not worker_id:
                await self._log_no_worker_diagnostics(conn, row["task_id"])
                await tx.rollback()
                return None

            # 标记 running，并绑定 worker
            await conn.execute(
                """
                update tasks
                   set status='running',
                       started_at=now(),
                       worker_id=$2,
                       updated_at=now()
                 where task_id=$1
                """,
                row["task_id"], worker_id
            )

            # inflight +1
            await conn.execute(
                "update workers set inflight=1, updated_at=now() where worker_id=$1",
                worker_id
            )

            await tx.commit()
            logger.info("task claimed: task_id=%s worker_id=%s file=%s", row["task_id"], worker_id, row["file_name"])

            return {
                "task_id": row["task_id"],
                "file_name": row["file_name"],
                "file_path": row["file_path"],
                "options": row["options"],
                "retry_count": row["retry_count"],
                "worker_id": worker_id
            }
        except Exception:
            await tx.rollback()
            raise
        finally:
            await self.db.pool.release(conn)  # type: ignore

    async def _finish_task(self, task_id: str, worker_id: str, ok: bool, result_path: str | None, err: str | None, retry: bool):
        # inflight -1 必须执行
        await self.db.execute(
            "update workers set inflight=greatest(inflight-1,0), updated_at=now() where worker_id=$1",
            worker_id
        )

        if ok:
            await self.db.execute(
                """
                update tasks
                   set status='succeeded',
                       completed_at=now(),
                       result_path=$2,
                       error_message=null,
                       updated_at=now()
                 where task_id=$1
                """,
                task_id, result_path
            )
            logger.info("task succeeded: task_id=%s worker_id=%s result_path=%s", task_id, worker_id, result_path)
        else:
            if retry:
                await self.db.execute(
                    """
                    update tasks
                       set status='pending',
                           retry_count=retry_count+1,
                           error_message=$2,
                           worker_id=null,
                           updated_at=now()
                     where task_id=$1
                    """,
                    task_id, err
                )
                logger.warning("task failed, retry scheduled: task_id=%s worker_id=%s err=%s", task_id, worker_id, err)
            else:
                await self.db.execute(
                    """
                    update tasks
                       set status='failed',
                           completed_at=now(),
                           error_message=$2,
                           updated_at=now()
                     where task_id=$1
                    """,
                    task_id, err
                )
                logger.error("task failed permanently: task_id=%s worker_id=%s err=%s", task_id, worker_id, err)

    async def _dispatch_one(self, job: dict):
        max_retries = self.cfg.dispatcher.max_retries
        task_id = job["task_id"]
        worker_id = job["worker_id"]
        retry_count = int(job["retry_count"] or 0)

        try:
            logger.info("dispatching task: task_id=%s worker_id=%s retry_count=%s", task_id, worker_id, retry_count)
            req = WorkerProcessRequest(
                task_id=task_id,
                file_path=job["file_path"],
                file_name=job["file_name"],
                options=job["options"]
            )
            resp = await asyncio.wait_for(
                self.clients[worker_id].process(req),
                timeout=self.cfg.dispatcher.task_timeout_sec
            )
            await self._finish_task(
                task_id=task_id,
                worker_id=worker_id,
                ok=True,
                result_path=resp.result_path,
                err=None,
                retry=False
            )
        except Exception as e:
            # 失败：worker cooldown，任务重试或失败
            self.cooldown.set(worker_id, self.cfg.dispatcher.cooldown_sec)
            err = f"{type(e).__name__}: {e}"
            can_retry = retry_count < max_retries
            await self._finish_task(
                task_id=task_id,
                worker_id=worker_id,
                ok=False,
                result_path=None,
                err=err,
                retry=can_retry
            )

    async def _dispatch_loop(self):
        poll = self.cfg.dispatcher.poll_interval_ms / 1000.0

        while not self._stop.is_set():
            now = time.monotonic()
            if now - self._last_stale_check_at >= self._stale_check_interval_sec:
                self._last_stale_check_at = now
                recovered = await self._recover_stale_running_tasks()
                if recovered:
                    await self._reconcile_worker_inflight()

            # 补满并发槽位，确保空闲 worker 能尽快拿到任务
            while len(self._running_jobs) < self._max_parallel_dispatch and not self._stop.is_set():
                job = await self._claim_one_task()
                if not job:
                    break
                task = asyncio.create_task(self._dispatch_one(job))
                self._running_jobs.add(task)

            if not self._running_jobs:
                await asyncio.sleep(poll)
                continue

            done, _ = await asyncio.wait(
                self._running_jobs,
                timeout=poll,
                return_when=asyncio.FIRST_COMPLETED
            )
            if not done:
                continue

            self._running_jobs.difference_update(done)
            for task in done:
                # _dispatch_one 里已经兜底，这里只做保险日志
                if task.cancelled():
                    logger.warning("dispatch task cancelled")
                    continue
                exc = task.exception()
                if exc:
                    logger.exception("dispatch worker loop crashed: %s", exc)
