import os
import uuid
import json
import shutil
import logging
import hashlib
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, UploadFile, File, Form

from app.db import DB
from app.models import TaskCreate, TaskOut, WorkerOut
from app.settings import load_config
from app.scheduler import Scheduler

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("dispatcher")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

CFG_PATH = os.getenv("APP_CONFIG", "config.yaml")
cfg = load_config(CFG_PATH)

db = DB(cfg.database_url)
scheduler = Scheduler(db, cfg)

app = FastAPI(title="Mineru Dispatcher", version="1.0")

UPLOAD_DIR = Path(os.getenv("UPLOAD_DIR", "uploads")).resolve()
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

DEDUPE_VERSION = os.getenv("DEDUPE_VERSION", "v1")
DEFAULT_TASK_BACKEND = os.getenv("DEFAULT_TASK_BACKEND", "vlm-http-client")


def prepare_task_out(row) -> dict:
    if not row:
        return {}
    data = dict(row)
    if "options" in data and isinstance(data["options"], str):
        try:
            data["options"] = json.loads(data["options"])
        except json.JSONDecodeError:
            data["options"] = {"raw_value": data["options"]}
    return data


def compute_file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def normalize_options(options: dict[str, Any] | None) -> dict[str, Any]:
    return options if isinstance(options, dict) else {}


def resolve_dedupe_version(options: dict[str, Any]) -> str:
    val = options.get("version") or options.get("parser_version") or DEDUPE_VERSION
    return str(val)


def resolve_task_backend(request_backend: str | None, options: dict[str, Any]) -> str:
    option_backend = options.get("backend")
    if option_backend:
        return str(option_backend)
    if request_backend and request_backend != "pipeline":
        return str(request_backend)
    return DEFAULT_TASK_BACKEND


def build_dedupe_key(file_sha256: str, backend: str, options: dict[str, Any], version: str) -> str:
    payload = {
        "file_sha256": file_sha256,
        "backend": backend,
        "options": options,
        "version": version,
    }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


async def find_dedupe_hit(dedupe_key: str):
    return await db.fetchrow(
        """
        select *
          from tasks
         where dedupe_key=$1
           and (
                (status='succeeded' and result_path is not null and result_path <> '')
                or status in ('running', 'pending')
           )
         order by case status
                    when 'succeeded' then 0
                    when 'running' then 1
                    else 2
                  end,
                  updated_at desc
         limit 1
        """,
        dedupe_key,
    )


@app.on_event("startup")
async def startup():
    logger.info("dispatcher starting: config=%s upload_dir=%s", CFG_PATH, UPLOAD_DIR)
    await db.connect()
    await scheduler.start()


@app.on_event("shutdown")
async def shutdown():
    logger.info("dispatcher shutting down")
    await scheduler.stop()
    await db.close()


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/v1/tasks", response_model=TaskOut)
async def create_task(req: TaskCreate):
    task_id = str(uuid.uuid4())

    if req.request_id:
        row = await db.fetchrow("select * from tasks where request_id=$1", req.request_id)
        if row:
            logger.info("task deduplicated by request_id=%s -> task_id=%s", req.request_id, row["task_id"])
            return TaskOut(**prepare_task_out(row))

    options = normalize_options(req.options)
    options_str = json.dumps(options, ensure_ascii=False)
    backend = resolve_task_backend(req.backend, options)

    dedupe_key = None
    file_path = Path(req.file_path)
    if file_path.exists() and file_path.is_file():
        file_sha = compute_file_sha256(file_path)
        dedupe_key = build_dedupe_key(
            file_sha256=file_sha,
            backend=backend,
            options=options,
            version=resolve_dedupe_version(options),
        )
        row = await find_dedupe_hit(dedupe_key)
        if row:
            logger.info("task deduplicated by content key -> task_id=%s", row["task_id"])
            return TaskOut(**prepare_task_out(row))
    else:
        logger.warning("dedupe skipped: file_path not found or not file: %s", req.file_path)

    await db.execute(
        """
        insert into tasks(task_id, request_id, file_name, file_path, status, priority, backend, options, user_id, dedupe_key)
        values($1,$2,$3,$4,'pending',$5,$6,$7,$8,$9)
        """,
        task_id,
        req.request_id,
        req.file_name,
        req.file_path,
        req.priority,
        backend,
        options_str,
        req.user_id,
        dedupe_key,
    )
    logger.info("task created: task_id=%s file_name=%s priority=%s", task_id, req.file_name, req.priority)

    row = await db.fetchrow("select * from tasks where task_id=$1", task_id)
    return TaskOut(**prepare_task_out(row))


@app.get("/v1/tasks/{task_id}", response_model=TaskOut)
async def get_task(task_id: str):
    row = await db.fetchrow("select * from tasks where task_id=$1", task_id)
    if not row:
        raise HTTPException(status_code=404, detail="task not found")
    return TaskOut(**prepare_task_out(row))


@app.get("/v1/workers", response_model=list[WorkerOut])
async def list_workers():
    rows = await db.fetch("select * from workers order by worker_id asc")
    return [WorkerOut(**prepare_task_out(r)) for r in rows]


@app.post("/v1/tasks/upload", response_model=TaskOut)
async def upload_task(
    file: UploadFile = File(...),
    priority: int = Form(0),
    user_id: str | None = Form(None),
    request_id: str | None = Form(None),
    options_json: str | None = Form(None),
):
    if request_id:
        row = await db.fetchrow("select * from tasks where request_id=$1", request_id)
        if row:
            logger.info("upload deduplicated by request_id=%s -> task_id=%s", request_id, row["task_id"])
            return TaskOut(**prepare_task_out(row))

    task_id = str(uuid.uuid4())
    suffix = Path(file.filename or "").suffix or ".pdf"
    save_path = UPLOAD_DIR / f"{task_id}{suffix}"

    with save_path.open("wb") as f:
        shutil.copyfileobj(file.file, f)

    try:
        options = json.loads(options_json) if options_json else {"uploaded": True}
    except json.JSONDecodeError as e:
        save_path.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail=f"invalid options_json: {e}")

    options = normalize_options(options)
    backend = resolve_task_backend("pipeline", options)
    file_sha = compute_file_sha256(save_path)
    dedupe_key = build_dedupe_key(
        file_sha256=file_sha,
        backend=backend,
        options=options,
        version=resolve_dedupe_version(options),
    )

    row = await find_dedupe_hit(dedupe_key)
    if row:
        save_path.unlink(missing_ok=True)
        logger.info("upload deduplicated by content key -> task_id=%s", row["task_id"])
        return TaskOut(**prepare_task_out(row))

    await db.execute(
        """
        insert into tasks(task_id, request_id, file_name, file_path, status, priority, backend, options, user_id, dedupe_key)
        values ($1, $2, $3, $4, 'pending', $5, $6, $7, $8, $9)
        """,
        task_id,
        request_id,
        file.filename,
        str(save_path),
        priority,
        backend,
        json.dumps(options, ensure_ascii=False),
        user_id,
        dedupe_key,
    )
    logger.info("task uploaded: task_id=%s file_name=%s size_bytes=%s", task_id, file.filename, save_path.stat().st_size)

    row = await db.fetchrow("select * from tasks where task_id=$1", task_id)
    return TaskOut(**prepare_task_out(row))
