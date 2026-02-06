import json
import logging
import os
import faulthandler
import multiprocessing as mp
import sys
import threading
import time
import shutil
from datetime import datetime, timezone
from pathlib import Path
from threading import BoundedSemaphore, Lock
from typing import Any, Literal, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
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

FAULT_DUMP_FILE = os.getenv("ADAPTER_FAULT_DUMP_FILE", "").strip()
_FAULT_DUMP_FH = None


def _configure_runtime_diagnostics() -> None:
    global _FAULT_DUMP_FH
    try:
        if FAULT_DUMP_FILE:
            fault_path = Path(FAULT_DUMP_FILE).resolve()
            fault_path.parent.mkdir(parents=True, exist_ok=True)
            _FAULT_DUMP_FH = fault_path.open("a", encoding="utf-8")
            faulthandler.enable(file=_FAULT_DUMP_FH, all_threads=True)
        else:
            faulthandler.enable(all_threads=True)
    except Exception as e:
        logger.warning("faulthandler enable failed: %s", e)

    def _main_excepthook(exc_type, exc_value, exc_traceback):
        logger.critical("uncaught main-thread exception", exc_info=(exc_type, exc_value, exc_traceback))

    def _thread_excepthook(args):
        logger.critical(
            "uncaught thread exception: thread=%s",
            getattr(args.thread, "name", "unknown"),
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )

    def _unraisablehook(unraisable):
        logger.critical(
            "unraisable exception: %s",
            unraisable.err_msg,
            exc_info=(type(unraisable.exc_value), unraisable.exc_value, unraisable.exc_traceback),
        )

    sys.excepthook = _main_excepthook
    if hasattr(threading, "excepthook"):
        threading.excepthook = _thread_excepthook  # type: ignore[assignment]
    if hasattr(sys, "unraisablehook"):
        sys.unraisablehook = _unraisablehook  # type: ignore[assignment]


_configure_runtime_diagnostics()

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

try:
    ADAPTER_CHILD_TIMEOUT_SEC = max(0, int(os.getenv("ADAPTER_CHILD_TIMEOUT_SEC", "0")))
except ValueError:
    ADAPTER_CHILD_TIMEOUT_SEC = 0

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


def _move_or_merge_path(src: Path, dst: Path) -> bool:
    if src.resolve() == dst.resolve():
        return False

    if not dst.exists():
        shutil.move(str(src), str(dst))
        return True

    if src.is_dir() and dst.is_dir():
        changed = False
        for child in list(src.iterdir()):
            if _move_or_merge_path(child, dst / child.name):
                changed = True
        try:
            src.rmdir()
        except OSError:
            pass
        return changed

    logger.warning("skip flatten conflict: src=%s dst=%s", src, dst)
    return False


def _flatten_nested_output_if_needed(out_dir: Path, task_id: str) -> None:
    moved_total = 0
    max_depth = 4

    for depth in range(1, max_depth + 1):
        nested_dir = out_dir / task_id
        if not nested_dir.is_dir():
            break

        children = list(nested_dir.iterdir())
        if not children:
            try:
                nested_dir.rmdir()
            except OSError:
                pass
            break

        logger.warning(
            "nested output detected: task_id=%s depth=%s nested_dir=%s",
            task_id,
            depth,
            nested_dir,
        )
        moved_this_round = 0

        for child in children:
            target = out_dir / child.name
            if child.resolve() == target.resolve():
                if child.is_dir():
                    for grand in list(child.iterdir()):
                        if _move_or_merge_path(grand, out_dir / grand.name):
                            moved_this_round += 1
                    try:
                        child.rmdir()
                    except OSError:
                        pass
                continue

            if _move_or_merge_path(child, target):
                moved_this_round += 1

        try:
            nested_dir.rmdir()
        except OSError:
            pass

        moved_total += moved_this_round
        if moved_this_round == 0:
            break

    remain = out_dir / task_id
    if remain.is_dir():
        logger.warning("nested output remains after flatten: task_id=%s nested_dir=%s", task_id, remain)
    elif moved_total > 0:
        logger.info("flattened nested output: task_id=%s moved_entries=%s", task_id, moved_total)


def _do_parse_subprocess_worker(
    task_id: str,
    file_path: str,
    output_root: str,
    p_lang: str,
    backend: str,
    server_url: str,
    f_dump_orig_pdf: bool,
    f_draw_layout_bbox: bool,
    f_dump_md: bool,
    result_queue: Any,
) -> None:
    try:
        from mineru.cli.common import do_parse as child_do_parse, read_fn as child_read_fn

        pdf_bytes = child_read_fn(Path(file_path))
        child_do_parse(
            output_dir=output_root,
            pdf_file_names=[task_id],
            pdf_bytes_list=[pdf_bytes],
            p_lang_list=[p_lang],
            backend=backend,
            server_url=server_url,
            f_dump_orig_pdf=f_dump_orig_pdf,
            f_draw_layout_bbox=f_draw_layout_bbox,
            f_dump_md=f_dump_md,
        )
        result_queue.put({"ok": True})
    except BaseException as e:
        result_queue.put({"ok": False, "error": f"{type(e).__name__}: {e}"})


def _run_do_parse_in_subprocess(
    task_id: str,
    file_path: Path,
    p_lang: str,
    backend: str,
    server_url: str,
    f_dump_orig_pdf: bool,
    f_draw_layout_bbox: bool,
    f_dump_md: bool,
) -> tuple[bool, str | None, int | None]:
    ctx = mp.get_context("spawn")
    result_queue = ctx.Queue(maxsize=1)
    proc = ctx.Process(
        target=_do_parse_subprocess_worker,
        args=(
            task_id,
            str(file_path),
            str(OUTPUT_ROOT),
            p_lang,
            backend,
            server_url,
            f_dump_orig_pdf,
            f_draw_layout_bbox,
            f_dump_md,
            result_queue,
        ),
        daemon=False,
    )

    proc.start()
    timeout = ADAPTER_CHILD_TIMEOUT_SEC if ADAPTER_CHILD_TIMEOUT_SEC > 0 else None
    proc.join(timeout=timeout)

    if proc.is_alive():
        proc.terminate()
        proc.join(timeout=5)
        if proc.is_alive() and hasattr(proc, "kill"):
            proc.kill()
            proc.join(timeout=1)
        try:
            result_queue.close()
            result_queue.join_thread()
        except Exception:
            pass
        return False, f"TimeoutError: do_parse subprocess timeout after {ADAPTER_CHILD_TIMEOUT_SEC}s", proc.exitcode

    exit_code = proc.exitcode
    payload: dict[str, Any] | None = None
    try:
        payload = result_queue.get_nowait()
    except Exception:
        payload = None
    finally:
        try:
            result_queue.close()
            result_queue.join_thread()
        except Exception:
            pass

    if isinstance(payload, dict) and payload.get("ok") is True and exit_code == 0:
        return True, None, exit_code

    if isinstance(payload, dict) and payload.get("ok") is False:
        err = str(payload.get("error") or "do_parse subprocess failed")
        if exit_code not in (None, 0):
            err = f"{err} (exit_code={exit_code})"
        return False, err, exit_code

    if exit_code is None:
        return False, "RuntimeError: do_parse subprocess ended with unknown exit code", exit_code
    if exit_code < 0:
        return False, f"RuntimeError: do_parse subprocess killed by signal {-exit_code}", exit_code
    return False, f"RuntimeError: do_parse subprocess exited with code {exit_code}", exit_code


@app.get("/health")
def health():
    return {
        "ok": True,
        "mineru_base_url": MINERU_BASE_URL,
        "parse_mode": "do_parse",
        "mineru_ready": do_parse is not None and read_fn is not None,
        "parse_concurrency": ADAPTER_PARSE_CONCURRENCY,
        "child_timeout_sec": ADAPTER_CHILD_TIMEOUT_SEC,
    }


@app.on_event("startup")
def _on_startup():
    logger.info(
        "adapter startup: pid=%s output_root=%s mineru_base_url=%s parse_concurrency=%s fault_dump_file=%s",
        os.getpid(),
        OUTPUT_ROOT,
        MINERU_BASE_URL,
        ADAPTER_PARSE_CONCURRENCY,
        FAULT_DUMP_FILE or "<stderr>",
    )


@app.on_event("shutdown")
def _on_shutdown():
    logger.warning("adapter shutdown: pid=%s", os.getpid())
    if _FAULT_DUMP_FH is not None:
        try:
            _FAULT_DUMP_FH.flush()
            _FAULT_DUMP_FH.close()
        except Exception:
            pass


@app.exception_handler(Exception)
async def _unhandled_exception_handler(request: Request, exc: Exception):
    logger.exception("unhandled adapter exception: method=%s path=%s", request.method, request.url.path)
    return JSONResponse(status_code=500, content={"detail": "internal adapter error"})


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
        with PARSE_SEM:
            ok, subproc_err, subproc_exit = _run_do_parse_in_subprocess(
                task_id=req.task_id,
                file_path=file_path,
                p_lang=p_lang,
                backend=backend,
                server_url=server_url,
                f_dump_orig_pdf=f_dump_orig_pdf,
                f_draw_layout_bbox=f_draw_layout_bbox,
                f_dump_md=f_dump_md,
            )
        if not ok:
            logger.error(
                "do_parse subprocess failed: task_id=%s exit_code=%s err=%s",
                req.task_id,
                subproc_exit,
                subproc_err,
            )
            raise RuntimeError(subproc_err or "do_parse subprocess failed")
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        mark_failed(req.task_id, out_dir, err)
        logger.exception("task crashed: task_id=%s", req.task_id)
        raise HTTPException(
            status_code=500,
            detail={"msg": "mineru do_parse failed", "error": err},
        )

    elapsed = round(time.monotonic() - start, 2)
    _flatten_nested_output_if_needed(out_dir, req.task_id)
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
