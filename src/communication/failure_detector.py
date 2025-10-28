import asyncio
from src.utils.metrics import metrics

async def heartbeat_task(rpc_client, peers, interval=1.0):
    """Kirim ping ke /health tiap interval detik; catat waktu sukses."""
    while True:
        await asyncio.gather(*[
            _ping_peer(rpc_client, peer) for peer in peers
        ], return_exceptions=True)
        await asyncio.sleep(interval)

async def _ping_peer(rpc_client, peer):
    try:
        # gunakan GET /health
        # call() kita POST; untuk GET sederhana kita pakai session langsung:
        if rpc_client._session is None:
            await rpc_client.start()
        async with rpc_client._session.get(f"http://{peer}/health", timeout=2) as resp:
            if resp.status == 200:
                metrics.beat(peer)
    except Exception:
        # biarkan silent; status dicheck oleh komponen lain
        pass
