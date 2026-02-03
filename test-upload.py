import httpx
import asyncio
import json
from pathlib import Path


async def test_upload_local_file():
    url = "http://127.0.0.1:8000/v1/tasks/upload"

    # --- 修改这里：填写你本地文件的实际路径 ---
    local_pdf_path = "/data/zcg/guoguan/1.19_pdf/9787030460820.pdf"
    # ---------------------------------------

    path_obj = Path(local_pdf_path)
    if not path_obj.exists():
        print(f"❌ 错误：找不到文件 {local_pdf_path}")
        return

    # 使用 with 语句确保文件读取后正常关闭
    with open(local_pdf_path, "rb") as f:
        files = {
            # 参数格式: (文件名, 文件对象, 内容类型)
            "file": (path_obj.name, f, "application/pdf")
        }

        data = {
            "priority": "2",
            "user_id": "admin_test",
            "request_id": "req_2024_002",
            #"options_json": json.dumps({"ocr": "auto"})
        }

        async with httpx.AsyncClient() as client:
            try:
                # 注意：files 必须在 client.post 内部，因为文件流在请求时被读取
                response = await client.post(url, data=data, files=files, timeout=60.0)

                if response.status_code == 200:
                    print("✅ 真实文件上传成功！")
                    print(json.dumps(response.json(), indent=4))
                else:
                    print(f"❌ 失败 ({response.status_code}): {response.text}")
            except Exception as e:
                print(f"🚀 运行出错: {e}")


if __name__ == "__main__":
    asyncio.run(test_upload_local_file())