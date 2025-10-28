import pytest
from aiohttp import web
from src.communication.message_passing import build_app, NodeRPC

@pytest.mark.asyncio
async def test_health_and_rpc():
    async def handler(payload):
        return {"ok": True, "data": payload}

    # start server
    app = build_app(handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    sockets = site._server.sockets
    host, port = sockets[0].getsockname()[0], sockets[0].getsockname()[1]

    # test /health
    rpc = NodeRPC("test-node")
    await rpc.start()
    async with rpc._session.get(f"http://{host}:{port}/health", timeout=5) as resp:
        assert resp.status == 200
        data = await resp.json()
        assert data["ok"] is True

    # test /rpc
    out = await rpc.call(f"{host}:{port}", "/rpc", {"x": 1})
    await rpc.stop()
    assert out["ok"] is True
    assert out["data"]["x"] == 1

    # cleanup
    await runner.cleanup()
