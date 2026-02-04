import httpx
from app.models import WorkerProcessRequest, WorkerProcessResponse


class WorkerClient:
    def __init__(self, base_url: str, timeout_sec: int):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout_sec
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_sec),
            trust_env=False,
        )

    async def close(self):
        await self._client.aclose()

    async def health(self) -> bool:
        # 约定 worker 必须提供 /health
        url = f"{self.base_url}/health"
        r = await self._client.get(url)
        return r.status_code == 200

    async def process(self, req: WorkerProcessRequest) -> WorkerProcessResponse:
        # 约定 worker 提供 /process
        url = f"{self.base_url}/process"
        r = await self._client.post(url, json=req.model_dump())
        r.raise_for_status()
        return WorkerProcessResponse(**r.json())
