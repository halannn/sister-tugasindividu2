import asyncio
from aiohttp import web, ClientSession
from typing import Dict, Any
from src.utils.metrics import metrics

class NodeRPC:
    def __init__(self, node_id: str):
        self.node_id = node_id
        self._session: ClientSession | None = None

    async def start(self):
        self._session = ClientSession()

    async def stop(self):
        if self._session:
            await self._session.close()

    async def call(self, peer: str, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """peer='host:port', path like '/rpc'"""
        url = f"http://{peer}{path}"
        metrics.inc_sent()
        async with self._session.post(url, json=payload, timeout=5) as resp:
            resp.raise_for_status()
            return await resp.json()

def build_app(rpc_handler):
    """
    rpc_handler: async def handle_rpc(dict)->dict
    """
    app = web.Application()

    async def health(_req):
        return web.json_response({"ok": True})

    async def rpc(req: web.Request):
        data = await req.json()
        metrics.inc_recv()
        result = await rpc_handler(data)
        return web.json_response(result)

    app.add_routes([web.get("/health", health), web.post("/rpc", rpc)])
    return app
