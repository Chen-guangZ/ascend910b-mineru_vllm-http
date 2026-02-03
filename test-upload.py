import asyncio
import json
import os
import time
from pathlib import Path

import httpx


API_BASE = os.getenv("DISPATCHER_URL", "http://127.0.0.1:8000")
UPLOAD_URL = f"{API_BASE}/v1/tasks/upload"
TASK_URL_TMPL = f"{API_BASE}/v1/tasks/{{task_id}}"


async def upload_file(client: httpx.AsyncClient, pdf_path: Path) -> dict:
    # Use a unique request_id so repeated runs always create a new task.
    request_id = f"req_{int(time.time())}"
    with pdf_path.open("rb") as f:
        files = {"file": (pdf_path.name, f, "application/pdf")}
        data = {
            "priority": "2",
            "user_id": "admin_test",
            "request_id": request_id,
        }
        resp = await client.post(UPLOAD_URL, data=data, files=files, timeout=120.0)
    resp.raise_for_status()
    return resp.json()


async def poll_task(client: httpx.AsyncClient, task_id: str, poll_sec: float = 2.0, timeout_sec: int = 1800) -> dict:
    start = time.monotonic()
    last_status = None
    last_worker = None

    while True:
        if (time.monotonic() - start) > timeout_sec:
            raise TimeoutError(f"Task {task_id} did not finish within {timeout_sec}s")

        resp = await client.get(TASK_URL_TMPL.format(task_id=task_id), timeout=30.0)
        resp.raise_for_status()
        task = resp.json()

        status = task.get("status")
        worker_id = task.get("worker_id")
        retry_count = task.get("retry_count")
        error_message = task.get("error_message")

        if status != last_status or worker_id != last_worker:
            print(
                f"[progress] task_id={task_id} status={status} worker_id={worker_id} retry_count={retry_count}"
            )
            last_status = status
            last_worker = worker_id

        if status in {"succeeded", "failed"}:
            if status == "succeeded":
                print(f"[done] result_path={task.get('result_path')}")
            else:
                print(f"[failed] error={error_message}")
            return task

        await asyncio.sleep(poll_sec)


async def main() -> None:
    pdf_path = Path(os.getenv("TEST_PDF_PATH", "D:/path/to/your.pdf"))
    if not pdf_path.exists():
        print(f"[error] file not found: {pdf_path}")
        print("Set TEST_PDF_PATH to your local PDF path, then run again.")
        return

    async with httpx.AsyncClient() as client:
        try:
            created = await upload_file(client, pdf_path)
            print("[upload-ok]")
            print(json.dumps(created, indent=2, ensure_ascii=False))

            task_id = created["task_id"]
            await poll_task(client, task_id)
        except httpx.HTTPStatusError as e:
            print(f"[http-error] status={e.response.status_code} body={e.response.text}")
        except Exception as e:
            print(f"[error] {type(e).__name__}: {e}")


if __name__ == "__main__":
    asyncio.run(main())
