import logging
import os
import time
from pathlib import Path
from threading import BoundedSemaphore
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Mineru Worker Adapter", version="1.1")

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
ADAPTER_PARSE_CONCURRENCY = max(1, int(os.getenv("ADAPTER_PARSE_CONCURRENCY", "1")))
PARSE_SEM = BoundedSemaphore(ADAPTER_PARSE_CONCURRENCY)


class ProcessReq(BaseModel):
    task_id: str
    file_path: str
    file_name: str
    options: Optional[dict[str, Any]] = None


class ProcessResp(BaseModel):
    result_path: str
    meta: Optional[dict[str, Any]] = None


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


@app.get("/health")
def health():
    return {
        "ok": True,
        "mineru_base_url": MINERU_BASE_URL,
        "parse_mode": "do_parse",
        "mineru_ready": do_parse is not None and read_fn is not None,
    }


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

    out_dir = OUTPUT_ROOT / req.task_id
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

    start = time.monotonic()
    try:
        pdf_bytes = read_fn(file_path)
        with PARSE_SEM:
            do_parse(
                output_dir=str(out_dir),
                pdf_file_names=[file_path.stem],
                pdf_bytes_list=[pdf_bytes],
                p_lang_list=[p_lang],
                backend=backend,
                server_url=server_url,
                f_dump_orig_pdf=f_dump_orig_pdf,
                f_draw_layout_bbox=f_draw_layout_bbox,
                f_dump_md=f_dump_md,
            )
    except Exception as e:
        logger.exception("task crashed: task_id=%s", req.task_id)
        raise HTTPException(
            status_code=500,
            detail={"msg": "mineru do_parse failed", "error": f"{type(e).__name__}: {e}"},
        )

    elapsed = round(time.monotonic() - start, 2)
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
