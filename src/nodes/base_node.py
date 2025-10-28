import asyncio
from aiohttp import web
from src.utils.config import load_config
from src.utils.logger import setup_logger
from src.communication.message_passing import NodeRPC, build_app
from src.communication.failure_detector import heartbeat_task
from src.consensus.raft import RaftNode

class BaseNode:
    def __init__(self):
        self.cfg = load_config()
        self.rpc = NodeRPC(self.cfg.node_id)
        self.log = setup_logger(self.cfg.node_id)
        self._runner = None
        self._site = None
        self._bg_tasks = []
        async def _send(peer: str, route: str, payload: dict) -> dict:
            return await self.rpc.call(peer, route, payload)
        self.raft = RaftNode(self.cfg.node_id, self.cfg.peers, self.cfg.redis_url, _send, logger=self.log)

    async def rpc_handler(self, payload: dict) -> dict:
        if payload.get("type") == "raft":
            return await self.raft.handle_rpc(payload.get("rpc"), payload.get("data", {}))
        self.log.debug("RPC echo", extra={"role": self.raft.role})
        return {"echo": payload, "from": self.cfg.node_id}

    async def _status_handler(self, _req: web.Request):
        state = await self.raft.status()
        return web.json_response({
            "node_id": self.cfg.node_id,
            "role": state["role"],
            "term": state["term"],
            "peers": self.cfg.peers,
            "last_leader_heartbeat": state["last_leader_heartbeat"],
        })

    async def start(self):
        await self.rpc.start()
        await self.raft.start()
        app = build_app(self.rpc_handler)
        app.router.add_get("/status", self._status_handler)  # NEW
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, "0.0.0.0", self.cfg.port)
        await self._site.start()
        self._bg_tasks.append(asyncio.create_task(heartbeat_task(self.rpc, self.cfg.peers)))
        self.log.info(f"node started on :{self.cfg.port}", extra={"role": self.raft.role})

    async def stop(self):
        for t in self._bg_tasks:
            t.cancel()
        await self.raft.stop()
        await self.rpc.stop()
        if self._runner:
            await self._runner.cleanup()

# --- entrypoint ---
async def _serve():
    node = BaseNode()
    await node.start()
    try:
        await asyncio.Event().wait()
    finally:
        await node.stop()

if __name__ == "__main__":
    import asyncio
    asyncio.run(_serve())
