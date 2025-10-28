import asyncio
from aiohttp import web
from src.utils.config import load_config
from src.communication.message_passing import NodeRPC, build_app
from src.communication.failure_detector import heartbeat_task

class BaseNode:
    def __init__(self):
        self.cfg = load_config()
        self.rpc = NodeRPC(self.cfg.node_id)
        self._runner = None
        self._site = None
        self._bg_tasks = []

    async def rpc_handler(self, payload: dict) -> dict:
        # override di turunan (Lock/Queue/Cache)
        return {"echo": payload, "from": self.cfg.node_id}

    async def start(self):
        await self.rpc.start()
        app = build_app(self.rpc_handler)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, "0.0.0.0", self.cfg.port)
        await self._site.start()

        # background heartbeat
        self._bg_tasks.append(asyncio.create_task(heartbeat_task(self.rpc, self.cfg.peers)))

    async def stop(self):
        for t in self._bg_tasks:
            t.cancel()
        await self.rpc.stop()
        if self._runner:
            await self._runner.cleanup()

async def main():
    node = BaseNode()
    await node.start()
    try:
        while True:
            await asyncio.sleep(3600)
    except asyncio.CancelledError:
        pass

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
