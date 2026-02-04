import os
import uuid
import json
import shutil
import logging
from pathlib import Path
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

# 配置加载
CFG_PATH = os.getenv("APP_CONFIG", "config.yaml")
cfg = load_config(CFG_PATH)

db = DB(cfg.database_url)
scheduler = Scheduler(db, cfg)

app = FastAPI(title="Mineru Dispatcher", version="1.0")

# 辅助函数：统一处理数据库行到 Pydantic 模型的转换
def prepare_task_out(row) -> dict:
    if not row:
        return {}
    data = dict(row)
    # 核心修复：如果数据库存的是 TEXT 字符串，转回 dict 供 Pydantic 验证
    if "options" in data and isinstance(data["options"], str):
        try:
            data["options"] = json.loads(data["options"])
        except json.JSONDecodeError:
            data["options"] = {"raw_value": data["options"]}
    return data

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

    # 幂等：如果 request_id 已存在则直接返回
    if req.request_id:
        row = await db.fetchrow("select * from tasks where request_id=$1", req.request_id)
        if row:
            logger.info("task deduplicated by request_id=%s -> task_id=%s", req.request_id, row["task_id"])
            return TaskOut(**prepare_task_out(row))

    # 存入数据库时将 dict 转为 JSON 字符串
    options_str = json.dumps(req.options) if req.options else "{}"

    await db.execute(
        """
        insert into tasks(task_id, request_id, file_name, file_path, status, priority, backend, options, user_id)
        values($1,$2,$3,$4,'pending',$5,$6,$7,$8)
        """,
        task_id, req.request_id, req.file_name, req.file_path, req.priority, req.backend, options_str, req.user_id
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

# 上传目录配置
UPLOAD_DIR = Path(os.getenv("UPLOAD_DIR", "uploads")).resolve()
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

@app.post("/v1/tasks/upload", response_model=TaskOut)
async def upload_task(
    file: UploadFile = File(...),
    priority: int = Form(0),
    user_id: str | None = Form(None),
    request_id: str | None = Form(None),          # 幂等用
    options_json: str | None = Form(None),        # 允许传 options
):
    # 幂等检查：防止重复上传
    if request_id:
        row = await db.fetchrow("select * from tasks where request_id=$1", request_id)
        if row:
            # 使用辅助函数解析，防止 Pydantic 验证字符串失败
            logger.info("upload deduplicated by request_id=%s -> task_id=%s", request_id, row["task_id"])
            return TaskOut(**prepare_task_out(row))

    task_id = str(uuid.uuid4())
    suffix = Path(file.filename).suffix or ".pdf"
    save_path = UPLOAD_DIR / f"{task_id}{suffix}"

    # 流式写入文件
    with save_path.open("wb") as f:
        shutil.copyfileobj(file.file, f)

    # 处理 options 数据
    options = json.loads(options_json) if options_json else {"uploaded": True}

    await db.execute(
        """
        insert into tasks(task_id, request_id, file_name, file_path, status, priority, backend, options, user_id)
        values ($1, $2, $3, $4, 'pending', $5, 'pipeline', $6, $7)
        """,
        task_id,
        request_id,
        file.filename,
        str(save_path),
        priority,
        json.dumps(options), # 存入数据库需转为字符串
        user_id
    )
    logger.info("task uploaded: task_id=%s file_name=%s size_bytes=%s", task_id, file.filename, save_path.stat().st_size)

    # 重新查询并返回
    row = await db.fetchrow("select * from tasks where task_id=$1", task_id)
    return TaskOut(**prepare_task_out(row))
