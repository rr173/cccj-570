"""Shared helpers for the representative 4097x4099 migration scenario.

This module is used by ``scripts/run_e2e.py`` and the pytest suite. It encodes
the exact load from the task specification:

* 4097 x 4099 int32 elevation grid with fill value -9999;
* source chunks 32 x 128 (tall, narrow read blocks are the old layout);
* target chunks 128 x 32 (higher, narrower blocks for long survey lines);
* a deterministic elevation field with a deliberate set of physically absent
  (unfilled) source blocks;
* coordinates on chunk edges and pairs of coordinates that live in different
  source chunks but the same target chunk.

It also provides unprivileged process helpers for running two independent
``redis-server`` processes and the raster service itself.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np

WORKSPACE = Path(__file__).resolve().parent.parent

ARRAY_ID = "elev"
SHAPE: Tuple[int, int] = (4097, 4099)
SOURCE_CHUNKS: Tuple[int, int] = (32, 128)
TARGET_CHUNKS: Tuple[int, int] = (128, 32)
DTYPE = "int32"
FILL_VALUE = -9999
SEED = 20261211

# Coordinates exercised explicitly by the collectors. Chosen to sit on source
# chunk edges and to make the rechunk collapse distinct source chunks into one
# target chunk (see cross_chunk_pairs()).
EDGE_COORDS: List[Tuple[int, int]] = [
    (0, 0),            # origin corner
    (31, 127),         # source chunk (0,0) bottom-right edge
    (32, 128),         # first coordinate of source chunk (1,1)
    (127, 31),         # target chunk (0,0) bottom-right edge under new layout
    (128, 32),         # first coordinate of target chunk (1,1)
    (4096, 4098),      # last row / last col of the grid (edge chunks)
    (4096, 0),
    (0, 4098),
    (1000, 2000),
    (2048, 1024),
]


def elevation_value(row: int, col: int) -> int:
    """Deterministic pseudo-elevation in [-100000, 100000] (safe int32)."""
    return int((row * 1000003 + col * 9176 + SEED) % 200001) - 100000


def elevation_block(r0: int, r1: int, c0: int, c1: int) -> np.ndarray:
    rr, cc = np.mgrid[r0:r1, c0:c1]
    block = ((rr.astype(np.int64) * 1000003 + cc.astype(np.int64) * 9176 + SEED)
             % 200001) - 100000
    return block.astype(np.int32)


def missing_source_chunks() -> set:
    """Deterministic set of source chunk coordinates left physically absent."""
    ncr = (SHAPE[0] + SOURCE_CHUNKS[0] - 1) // SOURCE_CHUNKS[0]
    ncc = (SHAPE[1] + SOURCE_CHUNKS[1] - 1) // SOURCE_CHUNKS[1]
    missing = set()
    for cr in range(ncr):
        for cc in range(ncc):
            if (cr * 5 + cc * 11) % 23 == 0:
                missing.add((cr, cc))
    # Guarantee a couple of edge blocks are unfilled too.
    missing.add((0, 0))
    missing.add((ncr - 1, ncc - 1))
    return missing


def build_expected_array(extra_writes: Optional[Sequence[Tuple[int, int, int]]] = None
                         ) -> np.ndarray:
    """Reference grid: fill everywhere, seeded blocks, then explicit writes."""
    expected = np.full(SHAPE, FILL_VALUE, dtype=np.int32)
    missing = missing_source_chunks()
    ncr = (SHAPE[0] + SOURCE_CHUNKS[0] - 1) // SOURCE_CHUNKS[0]
    ncc = (SHAPE[1] + SOURCE_CHUNKS[1] - 1) // SOURCE_CHUNKS[1]
    for cr in range(ncr):
        r0 = cr * SOURCE_CHUNKS[0]
        r1 = min(r0 + SOURCE_CHUNKS[0], SHAPE[0])
        for cc in range(ncc):
            if (cr, cc) in missing:
                continue
            c0 = cc * SOURCE_CHUNKS[1]
            c1 = min(c0 + SOURCE_CHUNKS[1], SHAPE[1])
            expected[r0:r1, c0:c1] = elevation_block(r0, r1, c0, c1)
    for r, c, v in (extra_writes or []):
        expected[r, c] = np.int32(v)
    return expected


def cross_chunk_pairs() -> List[Tuple[Tuple[int, int], Tuple[int, int]]]:
    """Pairs of coordinates in different SOURCE chunks but the SAME TARGET chunk.

    Target chunk (tr, tc) covers rows [128tr, 128tr+128) and cols [32tc, 32tc+32).
    Pick two points inside target chunk (2, 3): rows 256..383, cols 96..127.
    Row 256 -> source row chunk 8 (256//32); row 288 -> source row chunk 9.
    Col 96  -> source col chunk 0 (96//128); col 127 -> source col chunk 0 as
    well -- choose cols 96 and 127 both in source cc=0. To also differ in the
    source column chunk pick target chunk (0, 1): cols 32..63 -> source cc=0;
    hmm source col width 128 means any target col chunk within [0,128) maps to
    source cc 0. Target column chunk tc maps to source cc = tc // 4. So two
    points in the SAME target chunk always share the source column chunk but
    can be in different source ROW chunks (128/32 = 4 source row chunks per
    target row chunk). That already exercises "source two blocks -> target one
    block" for two collectors updating different coordinates. Additionally we
    pick a second pair in target chunk (5, 7) with rows in source cr 20 and 21.
    """
    return [
        ((260, 100), (300, 120)),   # target (2,3); source (8,0) vs (9,0)
        ((700, 240), (760, 250)),   # target (5,7): rows 640..767 cols 224..255
                                     # source cr 21 (672..703) vs cr 23 (736..767)
        ((130, 33), (190, 60)),     # target (1,1): rows 128..255 cols 32..63
                                     # source cr 4 vs cr 5
    ]


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])
    finally:
        s.close()


def find_redis_server() -> str:
    env = os.environ.get("RASTER_REDIS_SERVER")
    if env and Path(env).exists():
        return env
    found = shutil.which("redis-server")
    if found:
        return found
    candidate = Path("/home/node/local/redis-src/redis-7.4.2/src/redis-server")
    if candidate.exists():
        return str(candidate)
    raise FileNotFoundError(
        "redis-server not found; set RASTER_REDIS_SERVER or install Redis")


@dataclass
class RedisInstance:
    name: str
    port: int
    workdir: Path
    binary: str = field(default_factory=find_redis_server)
    proc: Optional[subprocess.Popen] = None
    log_path: Optional[Path] = None

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self.port}/0"

    def start(self) -> "RedisInstance":
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.log_path = self.workdir / f"{self.name}.redis.log"
        log_f = open(self.log_path, "ab", buffering=0)
        self.proc = subprocess.Popen(
            [self.binary,
             "--port", str(self.port),
             "--bind", "127.0.0.1",
             "--dir", str(self.workdir),
             "--save", "",
             "--appendonly", "no",
             "--daemonize", "no",
             "--loglevel", "notice"],
            stdout=log_f, stderr=subprocess.STDOUT,
            cwd=str(self.workdir),
        )
        self.wait_ping()
        return self

    def wait_ping(self, timeout: float = 15.0) -> None:
        import redis
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                raise RuntimeError(f"redis {self.name} exited early; see {self.log_path}")
            try:
                r = redis.Redis(host="127.0.0.1", port=self.port,
                                socket_connect_timeout=1.0, socket_timeout=1.0)
                if r.ping():
                    return
            except Exception as e:  # noqa: BLE001
                last = e
                time.sleep(0.1)
        raise TimeoutError(f"redis {self.name} on port {self.port} did not become "
                           f"ready: {last}; log={self.log_path}")

    def stop(self, timeout: float = 8.0) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            self.proc.terminate()  # SIGTERM: graceful shutdown
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    def kill(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()
        self.proc = None

    def __enter__(self) -> "RedisInstance":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()


@dataclass
class ServiceProcess:
    port: int
    config_path: Path
    workdir: Path = WORKSPACE
    proc: Optional[subprocess.Popen] = None
    log_path: Path = field(default_factory=lambda: Path("/tmp/raster-service.log"))

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> "ServiceProcess":
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        log_f = open(self.log_path, "ab", buffering=0)
        env = dict(os.environ)
        env["PYTHONUNBUFFERED"] = "1"
        env["PYTHONPATH"] = str(WORKSPACE) + os.pathsep + env.get("PYTHONPATH", "")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "raster_service", "serve",
             "--config", str(self.config_path), "--port", str(self.port), "--verbose"],
            cwd=str(self.workdir), env=env,
            stdout=log_f, stderr=subprocess.STDOUT,
        )
        from .client import RasterClient
        RasterClient(self.base_url, timeout=5).wait_ready(timeout=40)
        return self

    def stop(self) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    def __enter__(self) -> "ServiceProcess":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()


def write_config(path: Path, old_url: str, port: int) -> Path:
    import json
    path.parent.mkdir(parents=True, exist_ok=True)
    cfg = {
        "server": {"host": "127.0.0.1", "port": port},
        "arrays": [{"id": ARRAY_ID, "redis_url": old_url, "prefix": ARRAY_ID}],
    }
    path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    return path
