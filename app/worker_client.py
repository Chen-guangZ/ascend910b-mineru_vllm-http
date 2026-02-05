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
        # Worker endpoint health check.
        url = f"{self.base_url}/health"
        r = await self._client.get(url)
        return r.status_code == 200

    async def process(self, req: WorkerProcessRequest) -> WorkerProcessResponse:
        # Worker process endpoint.
        url = f"{self.base_url}/process"
        r = await self._client.post(url, json=req.model_dump())
        r.raise_for_status()
        return WorkerProcessResponse(**r.json())

    async def task_status(self, task_id: str) -> dict:
        # Query adapter-side task state for reconciliation after dispatcher restart.
        url = f"{self.base_url}/task/status/{task_id}"
        r = await self._client.get(url)
        r.raise_for_status()
        data = r.json()
        return data if isinstance(data, dict) else {"status": "unknown"}
