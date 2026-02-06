import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any

from app.db import DB
from app.models import WorkerProcessRequest
from app.settings import AppCfg
from app.worker_client import WorkerClient

logger = logging.getLogger(__name__)


def utcnow() -> datetime:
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
        self._reconcile_task: asyncio.Task | None = None
        self._running_jobs: set[asyncio.Task] = set()
        self._max_parallel_dispatch = max(1, len(cfg.workers))
        self._health_state: dict[str, bool] = {}
        self._health_error: dict[str, str | None] = {}

    async def start(self):
        for w in self.cfg.workers:
            self.clients[w.worker_id] = WorkerClient(w.base_url, self.cfg.dispatcher.http_timeout_sec)
            logger.info("worker client ready: worker_id=%s base_url=%s", w.worker_id, w.base_url)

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
                w.worker_id,
                w.base_url,
                w.device,
                w.weight,
            )

        await self._reconcile_running_tasks_once(startup=True)
        await self._sync_worker_inflight_from_tasks()

        self._healthcheck_task = asyncio.create_task(self._healthcheck_loop())
        self._reconcile_task = asyncio.create_task(self._reconcile_loop())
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
        if self._reconcile_task:
            await self._reconcile_task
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
                        w.worker_id,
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
                        w.worker_id,
                        err,
                    )
                    prev_ok = self._health_state.get(w.worker_id)
                    prev_err = self._health_error.get(w.worker_id)
                    if prev_ok is not False or prev_err != err:
                        logger.warning("healthcheck failed: worker_id=%s err=%s", w.worker_id, err)
                    self._health_state[w.worker_id] = False
                    self._health_error[w.worker_id] = err
            await asyncio.sleep(interval)

    async def _choose_worker(self) -> str | None:
        rows = await self.db.fetch(
            """
            select worker_id
              from workers
             where is_healthy=true
               and inflight=0
             order by random()
            """
        )
        for r in rows:
            wid = r["worker_id"]
            if self.cooldown.in_cooldown(wid):
                continue
            return wid
        return None

    async def _sync_worker_inflight_from_tasks(self):
        worker_ids = [w.worker_id for w in self.cfg.workers]
        if not worker_ids:
            return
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

    async def _claim_one_task(self):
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
                logger.debug("no idle healthy worker available for task_id=%s", row["task_id"])
                await tx.rollback()
                return None

            await conn.execute(
                """
                update tasks
                   set status='running',
                       started_at=now(),
                       worker_id=$2,
                       updated_at=now()
                 where task_id=$1
                """,
                row["task_id"],
                worker_id,
            )

            await conn.execute(
                "update workers set inflight=inflight+1, updated_at=now() where worker_id=$1",
                worker_id,
            )

            await tx.commit()
            logger.info("task claimed: task_id=%s worker_id=%s file=%s", row["task_id"], worker_id, row["file_name"])

            return {
                "task_id": row["task_id"],
                "file_name": row["file_name"],
                "file_path": row["file_path"],
                "options": row["options"],
                "retry_count": row["retry_count"],
                "worker_id": worker_id,
            }
        except Exception:
            await tx.rollback()
            raise
        finally:
            await self.db.pool.release(conn)  # type: ignore

    async def _finish_task(
        self,
        task_id: str,
        worker_id: str,
        ok: bool,
        result_path: str | None,
        err: str | None,
        retry: bool,
        backend_used: str | None = None,
    ):
        await self.db.execute(
            "update workers set inflight=greatest(inflight-1,0), updated_at=now() where worker_id=$1",
            worker_id,
        )

        if ok:
            await self.db.execute(
                """
                update tasks
                   set status='succeeded',
                       completed_at=now(),
                       result_path=$2,
                       backend=coalesce($3, backend),
                       error_message=null,
                       updated_at=now()
                 where task_id=$1
                """,
                task_id,
                result_path,
                backend_used,
            )
            logger.info("task succeeded: task_id=%s worker_id=%s result_path=%s", task_id, worker_id, result_path)
            return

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
                task_id,
                err,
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
                task_id,
                err,
            )
            logger.error("task failed permanently: task_id=%s worker_id=%s err=%s", task_id, worker_id, err)

    async def _requeue_task(self, task_id: str, worker_id: str | None, reason: str):
        if worker_id:
            await self.db.execute(
                "update workers set inflight=greatest(inflight-1,0), updated_at=now() where worker_id=$1",
                worker_id,
            )
        await self.db.execute(
            """
            update tasks
               set status='pending',
                   worker_id=null,
                   error_message=$2,
                   updated_at=now()
             where task_id=$1
            """,
            task_id,
            reason,
        )
        logger.warning("task requeued by reconcile: task_id=%s worker_id=%s reason=%s", task_id, worker_id, reason)

    async def _fail_old_pending_tasks_once(self):
        timeout_sec = int(self.cfg.dispatcher.pending_timeout_sec or 0)
        if timeout_sec <= 0:
            return

        rows = await self.db.fetch(
            """
            select task_id
              from tasks
             where status='pending'
               and created_at < now() - make_interval(secs => $1::int)
            """,
            timeout_sec,
        )
        for row in rows:
            await self.db.execute(
                """
                update tasks
                   set status='failed',
                       completed_at=now(),
                       error_message=$2,
                       updated_at=now()
                 where task_id=$1
                """,
                row["task_id"],
                f"pending timeout after {timeout_sec}s",
            )
            logger.error("task failed by pending timeout: task_id=%s timeout_sec=%s", row["task_id"], timeout_sec)

    def _task_age_sec(self, started_at: datetime | None) -> float:
        if not started_at:
            return 0.0
        return max(0.0, (utcnow() - started_at).total_seconds())

    async def _reconcile_running_tasks_once(self, startup: bool = False):
        rows = await self.db.fetch(
            """
            select task_id, worker_id, retry_count, started_at
              from tasks
             where status='running'
             order by started_at asc nulls first
            """
        )
        if startup and rows:
            logger.warning("reconcile startup: found %s running task(s)", len(rows))

        not_found_sec = int(self.cfg.dispatcher.reconcile_not_found_sec or 30)

        for row in rows:
            task_id = row["task_id"]
            worker_id = row["worker_id"]
            retry_count = int(row["retry_count"] or 0)
            started_at = row["started_at"]

            if not worker_id or worker_id not in self.clients:
                await self._requeue_task(task_id, worker_id, "reconcile: missing worker mapping")
                continue

            try:
                status_data = await self.clients[worker_id].task_status(task_id)
            except Exception as e:
                # Keep task as running for now; next reconcile tick will retry.
                if startup:
                    logger.warning(
                        "reconcile startup check failed: task_id=%s worker_id=%s err=%s",
                        task_id,
                        worker_id,
                        e,
                    )
                continue

            status = str(status_data.get("status") or "unknown")
            if status == "running":
                continue

            if status == "succeeded":
                await self._finish_task(
                    task_id=task_id,
                    worker_id=worker_id,
                    ok=True,
                    result_path=status_data.get("result_path"),
                    err=None,
                    retry=False,
                    backend_used=None,
                )
                logger.info("reconcile updated succeeded: task_id=%s worker_id=%s", task_id, worker_id)
                continue

            if status == "failed":
                err = str(status_data.get("error_message") or "reconcile: worker reported failed")
                can_retry = retry_count < self.cfg.dispatcher.max_retries
                await self._finish_task(
                    task_id=task_id,
                    worker_id=worker_id,
                    ok=False,
                    result_path=None,
                    err=err,
                    retry=can_retry,
                    backend_used=None,
                )
                logger.warning("reconcile updated failed: task_id=%s worker_id=%s err=%s", task_id, worker_id, err)
                continue

            if status == "not_found":
                age_sec = self._task_age_sec(started_at)
                if age_sec >= not_found_sec:
                    await self._requeue_task(
                        task_id,
                        worker_id,
                        f"reconcile: worker has no record after {int(age_sec)}s",
                    )
                continue

            logger.warning(
                "reconcile unknown status: task_id=%s worker_id=%s status=%s",
                task_id,
                worker_id,
                status,
            )

    async def _reconcile_loop(self):
        interval = max(1, int(self.cfg.dispatcher.reconcile_interval_sec or 5))
        while not self._stop.is_set():
            try:
                await self._reconcile_running_tasks_once(startup=False)
                await self._fail_old_pending_tasks_once()
                await self._sync_worker_inflight_from_tasks()
            except Exception as e:
                logger.exception("reconcile loop error: %s", e)
            await asyncio.sleep(interval)

    async def _dispatch_one(self, job: dict[str, Any]):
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
                options=job["options"],
            )
            resp = await asyncio.wait_for(
                self.clients[worker_id].process(req),
                timeout=self.cfg.dispatcher.task_timeout_sec,
            )
            backend_used = None
            if isinstance(resp.meta, dict) and resp.meta.get("backend") is not None:
                backend_used = str(resp.meta.get("backend"))
            await self._finish_task(
                task_id=task_id,
                worker_id=worker_id,
                ok=True,
                result_path=resp.result_path,
                err=None,
                retry=False,
                backend_used=backend_used,
            )
        except Exception as e:
            self.cooldown.set(worker_id, self.cfg.dispatcher.cooldown_sec)
            err = f"{type(e).__name__}: {e}"
            can_retry = retry_count < max_retries
            await self._finish_task(
                task_id=task_id,
                worker_id=worker_id,
                ok=False,
                result_path=None,
                err=err,
                retry=can_retry,
                backend_used=None,
            )

    async def _dispatch_loop(self):
        poll = self.cfg.dispatcher.poll_interval_ms / 1000.0

        while not self._stop.is_set():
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
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not done:
                continue

            self._running_jobs.difference_update(done)
            for task in done:
                if task.cancelled():
                    logger.warning("dispatch task cancelled")
                    continue
                exc = task.exception()
                if exc:
                    logger.exception("dispatch worker loop crashed: %s", exc)
