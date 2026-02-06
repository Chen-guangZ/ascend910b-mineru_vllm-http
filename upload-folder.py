import asyncio
from pathlib import Path

import httpx


async def upload_single_file(client, url, file_path):
    """Upload one file and print key response fields."""
    path_obj = Path(file_path)

    with open(file_path, "rb") as f:
        files = {"file": (path_obj.name, f, "application/pdf")}
        data = {
            "priority": "2",
            "user_id": "admin_test1",
            "request_id": f"req_{path_obj.stem}",
        }

        try:
            response = await client.post(url, data=data, files=files, timeout=60.0)
            if response.status_code != 200:
                print(f"[FAIL] {path_obj.name} ({response.status_code}): {response.text}")
                return False

            payload = response.json()
            task_id = payload.get("task_id")
            status = payload.get("status")
            result_path = payload.get("result_path")
            worker_id = payload.get("worker_id")

            print(f"[OK] {path_obj.name} task_id={task_id} status={status} worker_id={worker_id}")
            if result_path:
                print(f"     result_path={result_path}")
            else:
                print(f"     result_path=<empty> (status={status}, query GET /v1/tasks/{task_id})")
            return True
        except Exception as e:
            print(f"[ERR] {path_obj.name}: {e}")
            return False


async def test_upload_folder():
    url = "http://127.0.0.1:8000/v1/tasks/upload"

    # Change this to your local folder path.
    folder_path = "/data/zcg/guoguan/upload-2.3/books/testbooks/"

    dir_obj = Path(folder_path)
    if not dir_obj.is_dir():
        print(f"[FAIL] folder not found: {folder_path}")
        return

    pdf_files = list(dir_obj.glob("*.pdf"))
    print(f"[INFO] found {len(pdf_files)} PDF files, start uploading...\n")

    async with httpx.AsyncClient() as client:
        # Option A: sequential upload.
        for file_path in pdf_files:
            await upload_single_file(client, url, file_path)

        # Option B: concurrent upload.
        # tasks = [upload_single_file(client, url, f) for f in pdf_files]
        # await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(test_upload_folder())
