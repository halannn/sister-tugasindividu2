import os
from dataclasses import dataclass
from typing import List
from aiohttp import web

@dataclass
class AppConfig:
    node_id: str
    port: int
    peers: List[str]
    redis_url: str
    tls_enabled: bool
    tls_cert_path: str
    tls_key_path: str

def load_config() -> AppConfig:
    peers = [p.strip() for p in os.getenv("PEERS", "").split(",") if p.strip()]
    return AppConfig(
        node_id=os.getenv("NODE_ID", "node-1"),
        port=int(os.getenv("NODE_PORT", "8001")),
        peers=peers,
        redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        tls_enabled=os.getenv("TLS_ENABLED", "false").lower() == "true",
        tls_cert_path=os.getenv("TLS_CERT_PATH", "/certs/node.crt"),
        tls_key_path=os.getenv("TLS_KEY_PATH", "/certs/node.key"),
    )
