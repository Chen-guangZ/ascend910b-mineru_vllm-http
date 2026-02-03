from pydantic import BaseModel, Field, field_validator
from typing import Any, Literal
from datetime import datetime
import json

TaskStatus = Literal["pending", "running", "succeeded", "failed"]

# 提取一个通用的解析函数，方便多个模型复用
def auto_decode_json(v: Any) -> Any:
    if isinstance(v, str):
        try:
            return json.loads(v)
        except (json.JSONDecodeError, TypeError):
            return v
    return v

class TaskCreate(BaseModel):
    request_id: str | None = None
    file_name: str
    file_path: str
    priority: int = 0
    backend: str = "pipeline"
    options: dict[str, Any] | None = None
    user_id: str | None = None

    @field_validator("options", mode="before")
    @classmethod
    def decode_options(cls, v):
        return auto_decode_json(v)


class TaskOut(BaseModel):
    task_id: str
    request_id: str | None
    file_name: str
    file_path: str
    status: TaskStatus
    priority: int
    backend: str
    options: dict[str, Any] | None
    result_path: str | None
    error_message: str | None
    worker_id: str | None
    retry_count: int
    user_id: str | None
    created_at: datetime
    started_at: datetime | None
    completed_at: datetime | None
    updated_at: datetime

    @field_validator("options", mode="before")
    @classmethod
    def decode_options(cls, v):
        return auto_decode_json(v)


class WorkerOut(BaseModel):
    worker_id: str
    base_url: str
    device: str | None
    weight: int
    is_healthy: bool
    last_heartbeat: datetime
    inflight: int
    last_error: str | None
    updated_at: datetime


class WorkerProcessRequest(BaseModel):
    task_id: str
    file_path: str
    file_name: str
    options: dict[str, Any] | None = None

    # 关键点：Worker 拿到任务时，自动把字符串 options 转回字典
    @field_validator("options", mode="before")
    @classmethod
    def decode_options(cls, v):
        return auto_decode_json(v)


class WorkerProcessResponse(BaseModel):
    result_path: str
    meta: dict[str, Any] | None = None

    @field_validator("meta", mode="before")
    @classmethod
    def decode_meta(cls, v):
        return auto_decode_json(v)