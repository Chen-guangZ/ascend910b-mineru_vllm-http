import os
import subprocess
import time
import logging
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Mineru Worker Adapter", version="1.0")

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("worker_adapter")

MINERU_BASE_URL = os.getenv("MINERU_BASE_URL")  # 必填，例如 http://127.0.0.1:30000
if not MINERU_BASE_URL:
    raise RuntimeError("MINERU_BASE_URL is required, e.g. http://127.0.0.1:30000")

OUTPUT_ROOT = Path(os.getenv("OUTPUT_ROOT", "output")).resolve()
OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)

MINERU_BIN = os.getenv("MINERU_BIN", "mineru")  # 确保 mineru 在 PATH，或写绝对路径
LOG_TAIL_LINES = int(os.getenv("LOG_TAIL_LINES", "200"))


class ProcessReq(BaseModel):
    task_id: str
    file_path: str
    file_name: str
    options: Optional[dict[str, Any]] = None


class ProcessResp(BaseModel):
    result_path: str
    meta: Optional[dict[str, Any]] = None


def run_command_and_stream_output(cmd: list[str], task_id: str) -> tuple[int, str]:
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    lines: list[str] = []
    assert process.stdout is not None
    for raw_line in process.stdout:
        line = raw_line.rstrip()
        if line:
            logger.info("[task_id=%s] %s", task_id, line)
        lines.append(line)
        if len(lines) > LOG_TAIL_LINES:
            lines.pop(0)
    return process.wait(), "\n".join(lines)


@app.get("/health")
def health():
    return {"ok": True, "mineru_base_url": MINERU_BASE_URL}


@app.post("/process", response_model=ProcessResp)
def process(req: ProcessReq):
    out_dir = OUTPUT_ROOT / req.task_id
    out_dir.mkdir(parents=True, exist_ok=True)

    cmd = [
        MINERU_BIN,
        "-p", req.file_path,
        "-o", str(out_dir),
        "-b", "vlm-http-client",
        "-u", MINERU_BASE_URL,
    ]

    logger.info(
        "task started: task_id=%s file_name=%s file_path=%s output=%s",
        req.task_id,
        req.file_name,
        req.file_path,
        out_dir,
    )
    start = time.monotonic()

    try:
        return_code, output_tail = run_command_and_stream_output(cmd, req.task_id)
    except FileNotFoundError:
        raise HTTPException(
            status_code=500,
            detail={"msg": "mineru binary not found", "cmd": cmd},
        )
    except Exception as e:
        logger.exception("task crashed: task_id=%s", req.task_id)
        raise HTTPException(
            status_code=500,
            detail={"msg": f"worker adapter crashed: {type(e).__name__}: {e}"},
        )

    if return_code != 0:
        logger.error("task failed: task_id=%s return_code=%s", req.task_id, return_code)
        raise HTTPException(
            status_code=500,
            detail={
                "msg": "mineru cli failed",
                "cmd": cmd,
                "return_code": return_code,
                "output_tail": output_tail[-4000:],
            },
        )

    elapsed = round(time.monotonic() - start, 2)
    logger.info("task finished: task_id=%s elapsed_sec=%s output=%s", req.task_id, elapsed, out_dir)

    return ProcessResp(
        result_path=str(out_dir),
        meta={"mineru_base_url": MINERU_BASE_URL, "elapsed_sec": elapsed}
    )
