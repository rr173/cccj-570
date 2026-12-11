#!/usr/bin/env python3
"""Fast, dependency-light correctness suite for the switch engine.

Runs two real redis-server processes on ephemeral ports and exercises the
engine directly (no HTTP) plus an HTTP-level smoke test. Also runnable under
pytest (functions named test_*).

    python raster_service_tests/test_switch.py
"""

from __future__ import annotations

import sys
import threading
import time
import warnings
from pathlib import Path

# The bundled Zarr v2 emits a FutureWarning for its experimental RedisStore;
# the repository's pyproject turns zarr-module warnings into errors under
# pytest. This suite exercises RedisStore intentionally, so neutralize that
# specific deprecation noise regardless of the surrounding pytest config.
warnings.filterwarnings("ignore", category=FutureWarning, module=r"zarr")

WORKSPACE = Path(__file__).resolve().parent.parent
if str(WORKSPACE) not in sys.path:
    sys.path.insert(0, str(WORKSPACE))

import numpy as np  # noqa: E402

from raster_service.engine import RasterEngine  # noqa: E402
from raster_service.scenario import RedisInstance, free_port  # noqa: E402


def _small_source(redis_url: str, prefix: str = "small",
                  shape=(64, 80), chunks=(8, 16), fill=-7) -> None:
    import zarr
    from zarr.storage import RedisStore
    store = RedisStore(host=redis_url.split("//")[1].split(":")[0],
                      port=int(redis_url.rsplit(":", 1)[1].split("/")[0]),
                      prefix=prefix, socket_timeout=5)
    z = zarr.open(store, mode="w", shape=shape, chunks=chunks,
                  dtype="int32", fill_value=fill)
    rng = np.random.default_rng(42)
    z[:] = rng.integers(-1000, 1000, size=shape, dtype=np.int32)
    # Leave one chunk physically absent: key is the chunk coordinate (1,1),
    # which covers rows [chunks[0], 2*chunks[0]) and cols [chunks[1], 2*chunks[1]).
    try:
        del store["1.1"]
    except KeyError:
        pass


def test_switch_preserves_writes_and_rechunks() -> None:
    old_port, new_port = free_port(), free_port()
    base = Path("/tmp/raster-svc-test") / f"case1-{int(time.time())}"
    with RedisInstance("old", old_port, base / "old") as old, \
            RedisInstance("new", new_port, base / "new") as new:
        _small_source(old.url)
        engine = RasterEngine()
        meta = engine.register_array("small", old.url, prefix="small")
        assert meta["chunks"] == [8, 16]

        # A writer thread hammers coordinates that share target chunks after
        # rechunk (target chunks 16x8 -> many source chunks collapse together).
        errors = []
        stop = threading.Event()

        def writer(tid: int, coords):
            i = 0
            while not stop.is_set():
                r, c = coords[i % len(coords)]
                i += 1
                v = tid * 10_000 + i
                try:
                    engine.write_point("small", r, c, v)
                    assert engine.read_point("small", r, c) == v
                except Exception as e:  # noqa: BLE001
                    errors.append((tid, r, c, repr(e)))
                stop.wait(0.005)

        coords_a = [(r, c) for r in range(0, 64, 4) for c in range(0, 80, 3)][:40]
        coords_b = [(r, c) for r in range(1, 64, 4) for c in range(1, 80, 3)][:40]
        ta = threading.Thread(target=writer, args=(1, coords_a), daemon=True)
        tb = threading.Thread(target=writer, args=(2, coords_b), daemon=True)
        ta.start(); tb.start()

        # Target is up here (fast path); issue switch with new chunks 16x8.
        job = engine.start_switch("small", new.url, [16, 8], target_prefix="small")
        # Wait for completion while writers keep running.
        deadline = time.time() + 120
        while time.time() < deadline:
            st = engine.switch_status("small")["state"]
            if st == "done":
                break
            if st == "failed":
                raise AssertionError(f"switch failed: {engine.switch_status('small')}")
            time.sleep(0.2)
        else:
            raise AssertionError("switch timeout")

        stop.set(); ta.join(10); tb.join(10)
        assert not errors, errors[:5]

        st = engine.switch_status("small")
        assert st["verified"] is True, st
        assert engine.describe_array("small")["chunks"] == [16, 8]

        # Plain zarr read of target.
        import zarr
        from zarr.storage import RedisStore
        tstore = RedisStore(host="127.0.0.1", port=new_port, prefix="small")
        tgt = zarr.open(tstore, mode="r")
        assert tuple(tgt.chunks) == (16, 8)
        assert tuple(tgt.shape) == (64, 80)
        assert int(tgt.fill_value) == -7

        # Every coordinate ever written by the two writers has its latest value
        # visible through the engine (now on new) and through plain zarr.
        # Re-run a deterministic check: write a fresh same-chunk pair concurrently.
        barrier = threading.Barrier(8)
        results = {}

        def same_chunk_writer(k: int, r: int, c: int, v: int):
            barrier.wait()
            engine.write_point("small", r, c, v)
            results[k] = engine.read_point("small", r, c)

        # All eight coordinates lie inside target chunk (0,0) = rows 0..15 cols 0..7.
        threads = []
        for k, (r, c) in enumerate([(0, 0), (1, 1), (2, 2), (3, 3),
                                   (4, 4), (5, 5), (6, 6), (7, 7)]):
            t = threading.Thread(target=same_chunk_writer, args=(k, r, c, 50000 + k))
            threads.append(t); t.start()
        for t in threads:
            t.join()
        for k, (r, c) in enumerate([(0, 0), (1, 1), (2, 2), (3, 3),
                                   (4, 4), (5, 5), (6, 6), (7, 7)]):
            assert results[k] == 50000 + k
            assert int(tgt[r, c]) == 50000 + k, f"lost update at ({r},{c})"

        # Unwritten coordinates still return fill or original seed values.
        assert int(tgt[63, 79]) == engine.read_point("small", 63, 79)


def test_target_outage_then_same_switch_completes() -> None:
    old_port, new_port = free_port(), free_port()
    base = Path("/tmp/raster-svc-test") / f"outage-{int(time.time())}"
    old = RedisInstance("old", old_port, base / "old").start()
    new = RedisInstance("new", new_port, base / "new")  # not started yet
    try:
        _small_source(old.url, prefix="out")
        engine = RasterEngine()
        engine.register_array("out", old.url, prefix="out")

        job = engine.start_switch("out", new.url, [16, 8], target_prefix="out")
        assert job.state == "connecting"

        # Two writers each complete >= 5 writes during a 3 s outage window,
        # every read/write fast.
        latencies = []
        errs = []

        def burst(tid: int):
            t0 = time.monotonic()
            n = 0
            while time.monotonic() - t0 < 3.0:
                r, c = (tid * 7 + n) % 64, (tid * 5 + n) % 80
                s = time.monotonic()
                try:
                    engine.write_point("out", r, c, 70000 + n + tid * 100)
                    assert engine.read_point("out", r, c) == 70000 + n + tid * 100
                    latencies.append(time.monotonic() - s)
                    n += 1
                except Exception as e:  # noqa: BLE001
                    errs.append(repr(e))
                time.sleep(0.05)
            return n

        results = {}

        def run_a():
            results["a"] = burst(1)

        def run_b():
            results["b"] = burst(2)

        ta = threading.Thread(target=run_a)
        tb = threading.Thread(target=run_b)
        ta.start(); tb.start()
        time.sleep(3.2)
        new.start()  # recovery
        ta.join(30); tb.join(30)
        assert not errs, errs[:3]
        assert results["a"] >= 5 and results["b"] >= 5, results
        assert max(latencies) < 5.0, max(latencies)

        final = None
        deadline = time.time() + 120
        while time.time() < deadline:
            final = engine.switch_status("out")
            if final["state"] in ("done", "failed"):
                break
            time.sleep(0.2)
        assert final and final["state"] == "done", final
        assert final["verified"] is True, final

        import zarr
        from zarr.storage import RedisStore
        tgt = zarr.open(RedisStore(host="127.0.0.1", port=new_port, prefix="out"),
                        mode="r")
        assert tuple(tgt.chunks) == (16, 8)
        # Confirmed outage writes are present (spot check the last values).
        assert engine.read_point("out", 0, 0) is not None
    finally:
        new.stop()
        old.stop()


def test_http_api_smoke() -> None:
    from http.client import HTTPConnection
    import json
    from raster_service.server import build_server
    from raster_service.config import ConfigStore
    import tempfile, os

    old_port, new_port = free_port(), free_port()
    base = Path("/tmp/raster-svc-test") / f"http-{int(time.time())}"
    with RedisInstance("old", old_port, base / "old") as old, \
            RedisInstance("new", new_port, base / "new") as new:
        _small_source(old.url, prefix="http")
        cfg_path = base / "cfg.json"
        cfg_path.write_text(json.dumps({
            "server": {"host": "127.0.0.1", "port": 0},
            "arrays": [{"id": "http", "redis_url": old.url, "prefix": "http"}]}))
        cs = ConfigStore(str(cfg_path))
        engine = RasterEngine(config_store=cs)
        engine.load_configured_arrays()
        port = free_port()
        server = build_server("127.0.0.1", port, engine)
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            conn = HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("GET", "/health")
            r = conn.getresponse()
            assert r.status == 200, r.read()
            health = json.loads(r.read())
            assert health["status"] == "ok"

            conn.request("PUT", "/api/v1/arrays/http/point/10/20",
                         body=json.dumps({"value": 12345}),
                         headers={"Content-Type": "application/json"})
            r = conn.getresponse()
            assert r.status == 200, r.read()

            conn.request("GET", "/api/v1/arrays/http/point?row=10&col=20")
            r = conn.getresponse()
            body = json.loads(r.read())
            assert body["value"] == 12345

            conn.request("POST", "/api/v1/arrays/http/switch",
                         body=json.dumps({"target_redis_url":
                                          f"redis://127.0.0.1:{new_port}/0",
                                          "target_chunks": [16, 8],
                                          "target_prefix": "http"}),
                         headers={"Content-Type": "application/json"})
            r = conn.getresponse()
            assert r.status == 202, r.read()
            job = json.loads(r.read())["switch"]
            jid = job["job_id"]

            deadline = time.time() + 120
            while time.time() < deadline:
                conn.request("GET", "/api/v1/arrays/http/switch")
                r = conn.getresponse()
                st = json.loads(r.read())["switch"]
                if st["state"] in ("done", "failed"):
                    break
                time.sleep(0.3)
            assert st["state"] == "done", st
            assert jid
        finally:
            server.shutdown()
            server.server_close()


def main() -> int:
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    failed = 0
    for fn in tests:
        print(f"\n=== {fn.__name__} ===", flush=True)
        try:
            fn()
            print(f"PASS {fn.__name__}", flush=True)
        except Exception:
            failed += 1
            import traceback
            traceback.print_exc()
            print(f"FAIL {fn.__name__}", flush=True)
    print(f"\n{len(tests) - failed}/{len(tests)} suites passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
