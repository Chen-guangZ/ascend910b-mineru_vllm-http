import os
import subprocess
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Mineru Worker Adapter", version="1.0")

MINERU_BASE_URL = os.getenv("MINERU_BASE_URL")  # 必填，例如 http://127.0.0.1:30000
if not MINERU_BASE_URL:
    raise RuntimeError("MINERU_BASE_URL is required, e.g. http://127.0.0.1:30000")

OUTPUT_ROOT = Path(os.getenv("OUTPUT_ROOT", "output")).resolve()
OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)

MINERU_BIN = os.getenv("MINERU_BIN", "mineru")  # 确保 mineru 在 PATH，或写绝对路径


class ProcessReq(BaseModel):
    task_id: str
    file_path: str
    file_name: str
    options: Optional[dict[str, Any]] = None


class ProcessResp(BaseModel):
    result_path: str
    meta: Optional[dict[str, Any]] = None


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

    try:
        subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as e:
        raise HTTPException(
            status_code=500,
            detail={
                "msg": "mineru cli failed",
                "cmd": cmd,
                "stdout": (e.stdout or "")[-2000:],
                "stderr": (e.stderr or "")[-2000:],
            },
        )

    return ProcessResp(
        result_path=str(out_dir),
        meta={"mineru_base_url": MINERU_BASE_URL}
    )
