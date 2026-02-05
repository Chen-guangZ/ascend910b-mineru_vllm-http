import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from threading import BoundedSemaphore, Lock
from typing import Any, Literal, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Mineru Worker Adapter", version="1.2")

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("worker_adapter")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

try:
    from mineru.cli.common import do_parse, read_fn

    MINERU_IMPORT_ERROR = None
except Exception as e:  # pragma: no cover
    do_parse = None  # type: ignore[assignment]
    read_fn = None  # type: ignore[assignment]
    MINERU_IMPORT_ERROR = f"{type(e).__name__}: {e}"

MINERU_BASE_URL = os.getenv("MINERU_BASE_URL")
if not MINERU_BASE_URL:
    raise RuntimeError("MINERU_BASE_URL is required, e.g. http://127.0.0.1:30000")

OUTPUT_ROOT = Path(os.getenv("OUTPUT_ROOT", "output")).resolve()
OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)

DEFAULT_BACKEND = os.getenv("MINERU_BACKEND", "vlm-http-client")
DEFAULT_P_LANG = os.getenv("MINERU_P_LANG", "ch")
DEFAULT_DUMP_ORIG_PDF = os.getenv("MINERU_DUMP_ORIG_PDF", "false")
DEFAULT_DRAW_LAYOUT_BBOX = os.getenv("MINERU_DRAW_LAYOUT_BBOX", "false")
DEFAULT_DUMP_MD = os.getenv("MINERU_DUMP_MD", "true")

try:
    ADAPTER_PARSE_CONCURRENCY = max(1, int(os.getenv("ADAPTER_PARSE_CONCURRENCY", "1")))
except ValueError:
    ADAPTER_PARSE_CONCURRENCY = 1

PARSE_SEM = BoundedSemaphore(ADAPTER_PARSE_CONCURRENCY)
STATUS_LOCK = Lock()
TASK_STATE: dict[str, dict[str, Any]] = {}


class ProcessReq(BaseModel):
    task_id: str
    file_path: str
    file_name: str
    options: Optional[dict[str, Any]] = None


class ProcessResp(BaseModel):
    result_path: str
    meta: Optional[dict[str, Any]] = None


class TaskStatusResp(BaseModel):
    task_id: str
    status: Literal["running", "succeeded", "failed", "not_found"]
    result_path: str | None = None
    error_message: str | None = None
    updated_at: str | None = None


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def as_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        v = value.strip().lower()
        if v in {"1", "true", "yes", "y", "on"}:
            return True
        if v in {"0", "false", "no", "n", "off"}:
            return False
    return default


def resolve_lang(options: dict[str, Any]) -> str:
    p_lang_list = options.get("p_lang_list")
    if isinstance(p_lang_list, list) and p_lang_list:
        return str(p_lang_list[0])
    if options.get("p_lang"):
        return str(options["p_lang"])
    if options.get("lang"):
        return str(options["lang"])
    return DEFAULT_P_LANG


def task_paths(task_id: str) -> tuple[Path, Path, Path, Path]:
    out_dir = OUTPUT_ROOT / task_id
    return (
        out_dir,
        out_dir / ".task_running.json",
        out_dir / ".task_done.json",
        out_dir / ".task_failed.json",
    )


def read_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def set_task_state(task_id: str, status: str, result_path: str | None = None, error: str | None = None) -> None:
    with STATUS_LOCK:
        TASK_STATE[task_id] = {
            "task_id": task_id,
            "status": status,
            "result_path": result_path,
            "error_message": error,
            "updated_at": now_iso(),
        }


def mark_running(task_id: str, out_dir: Path) -> None:
    _, running_f, done_f, failed_f = task_paths(task_id)
    payload = {"task_id": task_id, "status": "running", "updated_at": now_iso()}
    write_json(running_f, payload)
    if done_f.exists():
        done_f.unlink(missing_ok=True)
    if failed_f.exists():
        failed_f.unlink(missing_ok=True)
    set_task_state(task_id, "running")


def mark_succeeded(task_id: str, out_dir: Path) -> None:
    _, running_f, done_f, failed_f = task_paths(task_id)
    payload = {
        "task_id": task_id,
        "status": "succeeded",
        "result_path": str(out_dir),
        "updated_at": now_iso(),
    }
    write_json(done_f, payload)
    running_f.unlink(missing_ok=True)
    failed_f.unlink(missing_ok=True)
    set_task_state(task_id, "succeeded", result_path=str(out_dir))


def mark_failed(task_id: str, out_dir: Path, error_message: str) -> None:
    _, running_f, done_f, failed_f = task_paths(task_id)
    payload = {
        "task_id": task_id,
        "status": "failed",
        "error_message": error_message,
        "updated_at": now_iso(),
    }
    write_json(failed_f, payload)
    running_f.unlink(missing_ok=True)
    done_f.unlink(missing_ok=True)
    set_task_state(task_id, "failed", error=error_message)


def load_task_status(task_id: str) -> dict[str, Any]:
    with STATUS_LOCK:
        cached = TASK_STATE.get(task_id)
    if cached:
        return cached

    out_dir, running_f, done_f, failed_f = task_paths(task_id)

    done = read_json(done_f)
    if done:
        return {
            "task_id": task_id,
            "status": "succeeded",
            "result_path": done.get("result_path") or str(out_dir),
            "error_message": None,
            "updated_at": done.get("updated_at"),
        }

    failed = read_json(failed_f)
    if failed:
        return {
            "task_id": task_id,
            "status": "failed",
            "result_path": None,
            "error_message": failed.get("error_message"),
            "updated_at": failed.get("updated_at"),
        }

    running = read_json(running_f)
    if running:
        return {
            "task_id": task_id,
            "status": "running",
            "result_path": None,
            "error_message": None,
            "updated_at": running.get("updated_at"),
        }

    # Best effort: if output exists and has files, treat as succeeded.
    if out_dir.exists():
        try:
            if any(out_dir.iterdir()):
                return {
                    "task_id": task_id,
                    "status": "succeeded",
                    "result_path": str(out_dir),
                    "error_message": None,
                    "updated_at": None,
                }
        except Exception:
            pass

    return {
        "task_id": task_id,
        "status": "not_found",
        "result_path": None,
        "error_message": None,
        "updated_at": None,
    }


@app.get("/health")
def health():
    return {
        "ok": True,
        "mineru_base_url": MINERU_BASE_URL,
        "parse_mode": "do_parse",
        "mineru_ready": do_parse is not None and read_fn is not None,
        "parse_concurrency": ADAPTER_PARSE_CONCURRENCY,
    }


@app.get("/task/status/{task_id}", response_model=TaskStatusResp)
def task_status(task_id: str):
    return TaskStatusResp(**load_task_status(task_id))


@app.post("/process", response_model=ProcessResp)
def process(req: ProcessReq):
    if do_parse is None or read_fn is None:
        raise HTTPException(
            status_code=500,
            detail={"msg": "mineru import failed", "error": MINERU_IMPORT_ERROR},
        )

    file_path = Path(req.file_path).resolve()
    if not file_path.exists():
        raise HTTPException(
            status_code=400,
            detail={"msg": "file not found", "file_path": str(file_path)},
        )

    out_dir, _, _, _ = task_paths(req.task_id)
    out_dir.mkdir(parents=True, exist_ok=True)

    options = req.options or {}
    backend = str(options.get("backend") or DEFAULT_BACKEND)
    server_url = str(options.get("server_url") or options.get("mineru_base_url") or MINERU_BASE_URL)
    p_lang = resolve_lang(options)
    f_dump_orig_pdf = as_bool(options.get("f_dump_orig_pdf"), as_bool(DEFAULT_DUMP_ORIG_PDF, False))
    f_draw_layout_bbox = as_bool(options.get("f_draw_layout_bbox"), as_bool(DEFAULT_DRAW_LAYOUT_BBOX, False))
    f_dump_md = as_bool(options.get("f_dump_md"), as_bool(DEFAULT_DUMP_MD, True))

    logger.info(
        "task started: task_id=%s file_name=%s file_path=%s output=%s backend=%s server_url=%s p_lang=%s",
        req.task_id,
        req.file_name,
        file_path,
        out_dir,
        backend,
        server_url,
        p_lang,
    )

    mark_running(req.task_id, out_dir)
    start = time.monotonic()

    try:
        pdf_bytes = read_fn(file_path)
        with PARSE_SEM:
            do_parse(
                output_dir=str(OUTPUT_ROOT),
                pdf_file_names=[req.task_id],
                pdf_bytes_list=[pdf_bytes],
                p_lang_list=[p_lang],
                backend=backend,
                server_url=server_url,
                f_dump_orig_pdf=f_dump_orig_pdf,
                f_draw_layout_bbox=f_draw_layout_bbox,
                f_dump_md=f_dump_md,
            )
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        mark_failed(req.task_id, out_dir, err)
        logger.exception("task crashed: task_id=%s", req.task_id)
        raise HTTPException(
            status_code=500,
            detail={"msg": "mineru do_parse failed", "error": err},
        )

    elapsed = round(time.monotonic() - start, 2)
    mark_succeeded(req.task_id, out_dir)
    logger.info("task finished: task_id=%s elapsed_sec=%s output=%s", req.task_id, elapsed, out_dir)

    return ProcessResp(
        result_path=str(out_dir),
        meta={
            "mineru_base_url": server_url,
            "backend": backend,
            "p_lang": p_lang,
            "f_dump_orig_pdf": f_dump_orig_pdf,
            "f_draw_layout_bbox": f_draw_layout_bbox,
            "f_dump_md": f_dump_md,
            "elapsed_sec": elapsed,
        },
    )
