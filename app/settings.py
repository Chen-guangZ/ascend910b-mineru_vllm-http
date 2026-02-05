from dataclasses import dataclass
from typing import Any
import yaml


@dataclass
class WorkerCfg:
    worker_id: str
    base_url: str
    device: str | None = None
    weight: int = 1


@dataclass
class DispatcherCfg:
    poll_interval_ms: int = 200
    max_retries: int = 3
    task_timeout_sec: int = 3600
    http_timeout_sec: int = 600
    cooldown_sec: int = 60
    healthcheck_interval_sec: int = 3
    reconcile_interval_sec: int = 5
    reconcile_not_found_sec: int = 30
    pending_timeout_sec: int = 0


@dataclass
class AppCfg:
    database_url: str
    dispatcher: DispatcherCfg
    workers: list[WorkerCfg]


def load_config(path: str) -> AppCfg:
    with open(path, "r", encoding="utf-8") as f:
        raw: dict[str, Any] = yaml.safe_load(f)

    disp = DispatcherCfg(**raw.get("dispatcher", {}))
    workers = [WorkerCfg(**w) for w in raw.get("workers", [])]
    return AppCfg(database_url=raw["database_url"], dispatcher=disp, workers=workers)
