"""
Mongo client factory with timeouts.

pymongo's default socketTimeoutMS is "no timeout": a stalled server or network makes a find() wait forever, which
used to hang a brand thread (and, with max_instances=1, its whole cron group). Every Mongo client in the pipeline is
created here so connecting, picking a server and every socket read are all bounded. Queries should also pass
`.max_time_ms(mongo_query_max_time_ms())` so the server gives up on a slow query too.
"""

import os
from typing import Any, Dict


def _env_ms(name: str, default: int) -> int:
    try:
        return max(1, int(os.environ.get(name, default)))
    except ValueError:
        return default


def mongo_timeout_kwargs() -> Dict[str, int]:
    return {
        "connectTimeoutMS": _env_ms("MONGO_CONNECT_TIMEOUT_MS", 10000),
        "socketTimeoutMS": _env_ms("MONGO_SOCKET_TIMEOUT_MS", 120000),
        "serverSelectionTimeoutMS": _env_ms("MONGO_SERVER_SELECTION_TIMEOUT_MS", 10000),
    }


def mongo_query_max_time_ms() -> int:
    return _env_ms("MONGO_QUERY_MAX_TIME_MS", 120000)


def make_mongo_client(uri: str, **extra: Any):
    """MongoClient(uri) with the timeouts above; `extra` (e.g. tz_aware=True) is passed through and may override them."""
    from pymongo import MongoClient

    kwargs: Dict[str, Any] = mongo_timeout_kwargs()
    kwargs.update(extra)
    return MongoClient(uri, **kwargs)
