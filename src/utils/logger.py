import logging
import os
from typing import Optional

def setup_logger(node_id: str, level: Optional[str] = None) -> logging.Logger:
    log_level = (level or os.getenv("LOG_LEVEL", "INFO")).upper()
    logger = logging.getLogger(node_id)
    if logger.handlers:
        return logger

    logger.setLevel(getattr(logging, log_level, logging.INFO))
    handler = logging.StreamHandler()
    fmt = "[%(asctime)s] [%(levelname)s] [node=%(node_id)s] [role=%(role)s] %(message)s"
    handler.setFormatter(logging.Formatter(fmt, datefmt="%H:%M:%S"))
    handler.addFilter(lambda record: _inject_defaults(record, node_id))
    logger.addHandler(handler)
    return logger

def _inject_defaults(record: logging.LogRecord, node_id: str):
    if not hasattr(record, "node_id"):
        record.node_id = node_id
    if not hasattr(record, "role"):
        record.role = getattr(record, "role", "-")
    return True
