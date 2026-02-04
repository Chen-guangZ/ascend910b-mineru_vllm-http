import httpx
import asyncio
import json
from pathlib import Path

async def upload_single_file(client, url, file_path):
    """封装单个文件的上传逻辑"""
    path_obj = Path(file_path)
    
    # 每次上传都需要重新打开文件流
    with open(file_path, "rb") as f:
        files = {
            "file": (path_obj.name, f, "application/pdf")
        }
        data = {
            "priority": "2",
            "user_id": "admin_test1",
            "request_id": f"req_{path_obj.stem}", # 使用文件名作为简易ID
        }

        try:
            response = await client.post(url, data=data, files=files, timeout=60.0)
            if response.status_code == 200:
                print(f"✅ {path_obj.name} 上传成功！")
                return True
            else:
                print(f"❌ {path_obj.name} 失败 ({response.status_code}): {response.text}")
                return False
        except Exception as e:
            print(f"🚀 {path_obj.name} 运行出错: {e}")
            return False

async def test_upload_folder():
    url = "http://127.0.0.1:8000/v1/tasks/upload"
    
    # --- 修改这里：填写你本地文件夹的实际路径 ---
    folder_path = "/data/zcg/guoguan/upload-2.3/books/testbooks/"
    # ---------------------------------------

    dir_obj = Path(folder_path)
    if not dir_obj.is_dir():
        print(f"❌ 错误：找不到文件夹 {folder_path}")
        return

    # 获取所有 pdf 后缀的文件
    pdf_files = list(dir_obj.glob("*.pdf"))
    print(f"📂 找到 {len(pdf_files)} 个 PDF 文件，准备开始上传...\n")

    async with httpx.AsyncClient() as client:
        # 方案 A：顺序上传（稳健，适合大文件）
        for file_path in pdf_files:
            await upload_single_file(client, url, file_path)
        
        # 方案 B：并发上传（速度快，适合小文件，但需注意服务器压力）
        # tasks = [upload_single_file(client, url, f) for f in pdf_files]
        # await asyncio.gather(*tasks)

if __name__ == "__main__":
    asyncio.run(test_upload_folder())