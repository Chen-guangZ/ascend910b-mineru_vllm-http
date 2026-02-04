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
                      updated_at=now()
                """,
                w.worker_id, w.base_url, w.device, w.weight
            )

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

    async def _choose_worker(self) -> str | None:
        # 从 DB 里取健康 worker + inflight 最小者（也可加权重）
        rows = await self.db.fetch(
            """
            select worker_id, inflight, weight
              from workers
             where is_healthy=true
             order by (inflight::float / greatest(weight,1)) asc, random()
            """
        )
        for r in rows:
            wid = r["worker_id"]
            if self.cooldown.in_cooldown(wid):
                continue
            return wid
        return None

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

            worker_id = await self._choose_worker()
            if not worker_id:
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
                "update workers set inflight=inflight+1, updated_at=now() where worker_id=$1",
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
