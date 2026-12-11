"""Helpers for building Zarr v2 ``RedisStore`` instances from Redis URLs.

The service talks to Redis only through zarr's standard :class:`zarr.storage.RedisStore`,
so every key it writes is an ordinary Zarr v2 key (``<prefix>:.zarray`` and
``<prefix>:<chunk-coords>``) readable by any stock Zarr v2 installation.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, Optional
from urllib.parse import parse_qs, urlparse

from zarr.storage import RedisStore

log = logging.getLogger("raster_service.redis")

DEFAULT_SOCKET_TIMEOUT = 3.0
DEFAULT_CONNECT_TIMEOUT = 2.0


def parse_redis_url(url: str) -> Dict[str, Any]:
    """Parse a ``redis://[user:pass@]host:port/db`` URL into redis-py kwargs."""
    if not url or "://" not in url:
        # Allow bare host:port forms as a convenience.
        if ":" in url:
            host, port = url.rsplit(":", 1)
            return {"host": host, "port": int(port), "db": 0}
        return {"host": url, "port": 6379, "db": 0}

    u = urlparse(url)
    if u.scheme not in ("redis", "rediss"):
        raise ValueError(f"unsupported Redis URL scheme: {u.scheme!r} (want redis://)")
    kwargs: Dict[str, Any] = {
        "host": u.hostname or "127.0.0.1",
        "port": int(u.port or 6379),
        "db": int((u.path or "/0").lstrip("/") or 0),
    }
    if u.password is not None:
        kwargs["password"] = u.password
    if u.username and u.username != "default":
        kwargs["username"] = u.username
    qs = parse_qs(u.query)
    if "socket_timeout" in qs:
        kwargs["socket_timeout"] = float(qs["socket_timeout"][0])
    if "socket_connect_timeout" in qs:
        kwargs["socket_connect_timeout"] = float(qs["socket_connect_timeout"][0])
    if u.scheme == "rediss":
        kwargs["ssl"] = True
    return kwargs


def make_redis_store(
    redis_url: str,
    prefix: str,
    *,
    socket_timeout: float = DEFAULT_SOCKET_TIMEOUT,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
    **extra: Any,
) -> RedisStore:
    """Create a :class:`RedisStore` with bounded socket timeouts.

    Bounded timeouts matter for the switch: the *target* Redis may be unreachable
    for tens of seconds while preparation retries; those attempts run on a
    background thread and must never pin a request thread. The *source* store
    used by the serving path is configured with the same sane bounds so a dead
    backend surfaces as a fast, explicit error instead of a >5 s hang.
    """
    kwargs = parse_redis_url(redis_url)
    kwargs.setdefault("socket_timeout", socket_timeout)
    kwargs.setdefault("socket_connect_timeout", connect_timeout)
    kwargs.setdefault("socket_keepalive", True)
    kwargs.update(extra)
    log.debug("opening RedisStore prefix=%r kwargs=%s", prefix,
              {k: v for k, v in kwargs.items() if k != "password"})
    return RedisStore(prefix=prefix, **kwargs)


def ping_store(store: RedisStore, timeout: float = 2.0) -> None:
    """Ping the backing Redis, raising the underlying connection error."""
    client = store.client
    # The client was constructed with socket timeouts; an explicit ping is enough.
    client.ping()
