"""Configuration loading and atomic persistence for the raster service.

The configuration is a small JSON document (no external framework needed)::

    {
      "server": {"host": "0.0.0.0", "port": 8080},
      "arrays": [
        {"id": "elev", "redis_url": "redis://127.0.0.1:6379/0",
         "prefix": "elev"}
      ]
    }

A successful switch updates the registered endpoint of the array so that a
service restart (or an explicit ``POST /admin/reload``) keeps using the new
Redis instance.
"""

from __future__ import annotations

import json
import os
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

DEFAULT_CONFIG_PATH = os.environ.get(
    "RASTER_SERVICE_CONFIG", "/workspace/raster_service.json"
)
DEFAULT_HOST = os.environ.get("RASTER_SERVICE_HOST", "0.0.0.0")
DEFAULT_PORT = int(os.environ.get("RASTER_SERVICE_PORT", "8080"))


@dataclass
class ArrayConfig:
    id: str
    redis_url: str
    prefix: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        d: Dict[str, Any] = {"id": self.id, "redis_url": self.redis_url}
        if self.prefix is not None:
            d["prefix"] = self.prefix
        return d

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "ArrayConfig":
        if "id" not in d or "redis_url" not in d:
            raise ValueError(f"array config requires 'id' and 'redis_url': {d!r}")
        return cls(id=str(d["id"]), redis_url=str(d["redis_url"]),
                   prefix=d.get("prefix"))


@dataclass
class ServiceConfig:
    host: str = DEFAULT_HOST
    port: int = DEFAULT_PORT
    arrays: List[ArrayConfig] = field(default_factory=list)
    path: Optional[str] = None

    @classmethod
    def load(cls, path: Optional[str] = None) -> "ServiceConfig":
        path = path or DEFAULT_CONFIG_PATH
        p = Path(path)
        if not p.exists():
            cfg = cls(path=str(p))
            return cfg
        with p.open("r", encoding="utf-8") as f:
            raw = json.load(f)
        server = raw.get("server", {}) or {}
        cfg = cls(
            host=str(server.get("host", DEFAULT_HOST)),
            port=int(server.get("port", DEFAULT_PORT)),
            arrays=[ArrayConfig.from_dict(a) for a in raw.get("arrays", [])],
            path=str(p),
        )
        return cfg

    def to_json(self) -> str:
        return json.dumps(
            {
                "server": {"host": self.host, "port": self.port},
                "arrays": [a.to_dict() for a in self.arrays],
            },
            indent=2,
            sort_keys=False,
        )

    def save(self) -> None:
        if not self.path:
            return
        path = Path(self.path)
        path.parent.mkdir(parents=True, exist_ok=True)
        # Atomic replace so a reload never observes a half-written config.
        fd, tmp = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp",
                                   dir=str(path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(self.to_json())
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def upsert_array(self, ac: ArrayConfig) -> None:
        for i, existing in enumerate(self.arrays):
            if existing.id == ac.id:
                self.arrays[i] = ac
                return
        self.arrays.append(ac)


class ConfigStore:
    """Thread-safe wrapper around :class:`ServiceConfig` with reload."""

    def __init__(self, path: Optional[str] = None):
        self._lock = threading.RLock()
        self.config = ServiceConfig.load(path)

    @property
    def path(self) -> Optional[str]:
        return self.config.path

    def get(self) -> ServiceConfig:
        with self._lock:
            return self.config

    def reload(self) -> ServiceConfig:
        with self._lock:
            self.config = ServiceConfig.load(self.config.path)
            return self.config

    def update_array(self, ac: ArrayConfig, persist: bool = True) -> ServiceConfig:
        with self._lock:
            self.config.upsert_array(ac)
            if persist:
                self.config.save()
            return self.config

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return json.loads(self.config.to_json())
