#!/usr/bin/env python3
"""Full end-to-end verification of the online raster switch.

Runs the exact representative load from the task:

  * 4097 x 4099 int32 grid, source chunks 32 x 128 -> target chunks 128 x 32;
  * source contains physically absent (unfilled) blocks;
  * two concurrent collector workloads (threads acting as the two collection
    containers) using only the service HTTP address + array id;
  * target Redis is unreachable for exactly 10 s during switch preparation;
    during that window each collector completes >= 10 writes and every
    request returns in < 5 s with no error and no client retry;
  * after target recovery the SAME switch completes and all confirmed writes
    land in the target;
  * target opens with plain Zarr v2, has the new chunks, same shape / fill and
    every elevation;
  * coordinates in different source chunks that collapse into one target
    chunk (written by different collectors) are both preserved;
  * after config reload and after decommissioning the old Redis, writes and
    read-backs continue through the unchanged service address;
  * the service is restarted from the persisted config (now pointing at the new
    Redis) and keeps serving.

Exit code 0 only when every check passes.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
WORKSPACE = SCRIPT_DIR.parent
for p in (str(WORKSPACE), str(SCRIPT_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import numpy as np  # noqa: E402
import zarr  # noqa: E402
from zarr.storage import RedisStore  # noqa: E402

from raster_service.client import RasterClient, RasterClientError  # noqa: E402
from raster_service.scenario import (  # noqa: E402
    ARRAY_ID,
    EDGE_COORDS,
    FILL_VALUE,
    SHAPE,
    TARGET_CHUNKS,
    RedisInstance,
    ServiceProcess,
    cross_chunk_pairs,
    free_port,
    write_config,
)
import setup_source  # noqa: E402

OUTAGE_SECONDS = 10.0
REQUEST_SLA_SECONDS = 5.0


class CheckReport:
    def __init__(self) -> None:
        self.checks: List[Tuple[str, bool, str]] = []
        self.started = time.monotonic()

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append((name, bool(ok), detail))
        mark = "PASS" if ok else "FAIL"
        print(f"[{mark}] {name}" + (f" -- {detail}" if detail else ""), flush=True)
        return bool(ok)

    def summary(self) -> int:
        passed = sum(1 for _, ok, _ in self.checks if ok)
        failed = len(self.checks) - passed
        elapsed = time.monotonic() - self.started
        print("\n" + "=" * 78)
        print(f"CHECKS: {passed} passed, {failed} failed, elapsed {elapsed:.1f}s")
        print("=" * 78)
        for name, ok, detail in self.checks:
            if not ok:
                print(f"  FAILED: {name} -- {detail}")
        return 0 if failed == 0 else 1


@dataclass
class CallLatency:
    kind: str
    start: float
    elapsed: float
    ok: bool
    error: str = ""


class Collector(threading.Thread):
    """One collection container workload: continuous point writes + readbacks."""

    def __init__(self, name: str, client: RasterClient,
                 coords: List[Tuple[int, int]], stop_event: threading.Event,
                 all_writes: List[Tuple[int, int, int, int]],
                 writes_lock: threading.Lock, pace: float = 0.03):
        super().__init__(name=name, daemon=True)
        self.name = name
        self.client = client
        self.coords = coords
        self.stop_event = stop_event
        self.all_writes = all_writes  # (seq,row,col,value)
        self.writes_lock = writes_lock
        self.records: List[Dict[str, Any]] = []
        self.latencies: List[CallLatency] = []
        self.errors: List[str] = []
        self.read_mismatches: List[str] = []
        self.pace = pace

    def _timed_call(self, kind: str, fn):
        t0 = time.monotonic()
        try:
            out = fn()
            dt = time.monotonic() - t0
            self.latencies.append(CallLatency(kind, t0, dt, True))
            return out, dt, None
        except Exception as e:  # noqa: BLE001
            dt = time.monotonic() - t0
            self.latencies.append(CallLatency(kind, t0, dt, False, repr(e)))
            self.errors.append(f"{kind}: {type(e).__name__}: {e!r}")
            return None, dt, e

    def run(self) -> None:
        i = 0
        while not self.stop_event.is_set():
            r, c = self.coords[i % len(self.coords)]
            i += 1
            # Distinctive but deterministic values; always inside int32 and not
            # equal to the fill value.
            value = 1_000_000 + ((i * 7919 + r * 131 + c * 17) % 900_000)
            resp, dt_w, err = self._timed_call(
                "write", lambda: self.client.write_point(ARRAY_ID, r, c, value))
            if err is None and resp is not None:
                seq = int(resp["write"]["seq"])
                rec = {"seq": seq, "row": r, "col": c, "value": value,
                       "t_end": time.monotonic(), "write_latency": dt_w}
                self.records.append(rec)
                with self.writes_lock:
                    self.all_writes.append((seq, r, c, value))
                got, dt_r, rerr = self._timed_call(
                    "read", lambda: self.client.read_point(ARRAY_ID, r, c))
                if rerr is None and got != value:
                    self.read_mismatches.append(
                        f"{self.name} ({r},{c}) wrote {value} read {got}")
            self.stop_event.wait(self.pace)


def build_collector_coords() -> Tuple[List[Tuple[int, int]], List[Tuple[int, int]]]:
    """Disjoint coordinate sets; cross-chunk pairs split across collectors.

    The six cross-chunk pair coordinates are owned exclusively by the intended
    collector (pair member 0 -> A, member 1 -> B) so the acceptance check really
    exercises two collectors updating coordinates that collapse into one
    target chunk.
    """
    pairs = cross_chunk_pairs()
    pair_a = {p0 for p0, _ in pairs}
    pair_b = {p1 for _, p1 in pairs}
    pair_coords = pair_a | pair_b

    # Edge coordinates split round-robin.
    generic: List[Tuple[int, int]] = list(EDGE_COORDS)
    # A spread of interior coordinates, including chunk-border positions.
    for k in range(48):
        r = (k * 137 + 64) % SHAPE[0]
        c = (k * 251 + 17) % SHAPE[1]
        # Snap some to source/target borders.
        if k % 4 == 0:
            r = (r // 32) * 32 + (31 if k % 8 == 0 else 0)
        if k % 5 == 0:
            c = (c // 128) * 128 + (127 if k % 10 == 0 else 0)
        generic.append((min(r, SHAPE[0] - 1), min(c, SHAPE[1] - 1)))

    a: List[Tuple[int, int]] = []
    b: List[Tuple[int, int]] = []
    for i, coord in enumerate(generic):
        if coord in pair_coords:
            continue  # assigned explicitly below
        (a if i % 2 == 0 else b).append(coord)
    a.extend(sorted(pair_a))
    b.extend(sorted(pair_b))

    def dedup(xs):
        seen = set()
        out = []
        for x in xs:
            if x not in seen:
                seen.add(x)
                out.append(x)
        return out

    a, b = dedup(a), dedup(b)
    # Final hard disjointness guarantee (pair ownership must survive).
    set_a = set(a)
    b = [x for x in b if x not in set_a]
    set_b = set(b)
    a = [x for x in a if x not in set_b]
    return a, b


def open_target_plain(new_port: int) -> zarr.Array:
    """Open the target exactly as an ordinary Zarr v2 + Redis user would."""
    store = RedisStore(host="127.0.0.1", port=new_port, prefix=ARRAY_ID,
                       socket_timeout=10, socket_connect_timeout=5)
    return zarr.open(store, mode="r")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workdir", default=f"/tmp/raster-e2e-{int(time.time())}")
    ap.add_argument("--outage-seconds", type=float, default=OUTAGE_SECONDS)
    ap.add_argument("--keep-processes", action="store_true")
    args = ap.parse_args()

    workdir = Path(args.workdir)
    (workdir / "logs").mkdir(parents=True, exist_ok=True)
    report = CheckReport()
    failures: List[str] = []

    old_port = free_port()
    new_port = free_port()
    svc_port = free_port()
    config_path = workdir / "service-config.json"
    print(f"workdir={workdir}\nold redis port={old_port} new redis port={new_port} "
          f"service port={svc_port}\n", flush=True)

    old_redis = RedisInstance("old", old_port, workdir / "redis-old")
    new_redis = RedisInstance("new", new_port, workdir / "redis-new")
    svc: Optional[ServiceProcess] = None
    collectors: List[Collector] = []
    stop_load = threading.Event()
    all_writes: List[Tuple[int, int, int, int]] = []
    writes_lock = threading.Lock()
    outage_t0 = outage_t1 = 0.0

    try:
        # ------------------------------------------------------------ 1. old Redis
        old_redis.start()
        report.check("old Redis started", old_redis.proc is not None)

        # ------------------------------------------------- 2. source array setup
        print("\n--- creating representative source array (4097x4099, 32x128) ---",
              flush=True)
        t_setup = time.monotonic()
        src = setup_source.build_source(old_redis.url, ARRAY_ID)
        setup_dt = time.monotonic() - t_setup
        report.check(
            "source array shape/chunks/dtype/fill",
            tuple(src.shape) == SHAPE and tuple(src.chunks) == (32, 128)
            and str(src.dtype) == "int32" and int(src.fill_value) == FILL_VALUE,
            f"shape={src.shape} chunks={src.chunks} fill={src.fill_value} "
            f"setup={setup_dt:.1f}s")

        # ------------------------------------------------------- 3. service start
        write_config(config_path, old_redis.url, svc_port)
        svc = ServiceProcess(port=svc_port, config_path=config_path,
                             log_path=workdir / "logs" / "raster-service.log")
        svc.start()
        client = RasterClient(svc.base_url, timeout=10)
        health = client.health()
        report.check("service healthy at unchanged base URL",
                     health.get("status") == "ok" and ARRAY_ID in health.get("arrays", {}),
                     json.dumps(health)[:300])
        meta = client.array_meta(ARRAY_ID)["array"]
        report.check("service serves source metadata",
                     meta["shape"] == list(SHAPE) and meta["chunks"] == [32, 128]
                     and meta["dtype"] == "int32" and meta["fill_value"] == FILL_VALUE,
                     json.dumps({k: meta.get(k) for k in
                                 ("shape", "chunks", "dtype", "fill_value", "state")}))

        # Config reload during normal serving must be safe.
        rel = client.reload_config()
        report.check("config reload (pre-switch) succeeds",
                     rel.get("status") == "reloaded")

        # Explicit confirmed writes BEFORE the switch is even requested. They
        # live only in the old array at this point and must be carried by the
        # coordinate bulk copy (the service journal has not started a job).
        preswitch_writes: List[Tuple[int, int, int]] = [
            (7, 7, 4_100_001), (500, 500, 4_100_002),
            (4000, 3000, 4_100_003), (10, 4090, 4_100_004),
        ]
        for r, c, v in preswitch_writes:
            client.write_point(ARRAY_ID, r, c, v)
            assert client.read_point(ARRAY_ID, r, c) == v
        report.check("pre-switch writes acknowledged and readable on old backend",
                     True, f"{len(preswitch_writes)} coordinates")

        # ------------------------------ 4. switch with target down for 10 seconds
        a_coords, b_coords = build_collector_coords()
        print(f"collector coordinate sets: A={len(a_coords)} B={len(b_coords)} "
              f"(disjoint={set(a_coords).isdisjoint(b_coords)})", flush=True)
        report.check("collector coordinate sets are disjoint",
                     set(a_coords).isdisjoint(b_coords),
                     f"A={len(a_coords)} B={len(b_coords)}")

        # Target Redis is deliberately NOT started yet -> unreachable.
        t_post = time.monotonic()
        sw = client.switch(ARRAY_ID, new_redis.url, list(TARGET_CHUNKS), ARRAY_ID)
        job = sw["switch"]
        job_id = job["job_id"]
        report.check("switch accepted (HTTP 202) and job id issued",
                     bool(job_id) and job["state"] in ("connecting", "copying"),
                     f"job={job_id} state={job['state']}")

        # Reload while the target is down and the switch is in preparation.
        try:
            client.reload_config()
            reload_ok = True
        except Exception as e:  # noqa: BLE001
            reload_ok = False
            report.check("config reload during outage", False, repr(e))
        if reload_ok:
            report.check("config reload during target outage succeeds", True)

        outage_t0 = time.monotonic()
        cA = Collector("collector-A", client, a_coords, stop_load, all_writes,
                       writes_lock)
        cB = Collector("collector-B", client, b_coords, stop_load, all_writes,
                       writes_lock)
        collectors = [cA, cB]
        cA.start()
        cB.start()
        print(f"\n--- target unreachable for {args.outage_seconds:.0f}s; "
              f"two collectors writing concurrently ---", flush=True)

        # Hold the outage window. Python time.sleep inside the scenario process
        # is unrestricted (the shell's `sleep` binary restriction does not apply).
        time.sleep(args.outage_seconds)
        outage_t1 = time.monotonic()

        # Restore the target: the same switch job must pick it up.
        print("--- starting target Redis (recovery) ---", flush=True)
        new_redis.start()
        recover_dt = time.monotonic() - outage_t1
        report.check("target Redis recovered", new_redis.proc is not None,
                     f"start+ping {recover_dt:.2f}s")

        # Count each collector's confirmed writes inside the outage window and
        # inspect every request latency/error in that window.
        for c in collectors:
            in_window = [r for r in c.records
                          if outage_t0 <= r["t_end"] <= outage_t1 + 1.0]
            report.check(
                f"{c.name} completed >=10 writes during the 10s outage",
                len(in_window) >= 10,
                f"writes in window={len(in_window)} total={len(c.records)}")
        outage_calls = []
        for c in collectors:
            for lat in c.latencies:
                if outage_t0 - 1.0 <= lat.start <= outage_t1 + 1.0:
                    outage_calls.append((c.name, lat))
        slow = [l for _, l in outage_calls if l.elapsed >= REQUEST_SLA_SECONDS]
        failed_calls = [(n, l) for n, l in outage_calls if not l.ok]
        report.check("all outage-window requests returned in <5s",
                     not slow,
                     f"calls={len(outage_calls)} slow={[round(l.elapsed,3) for _,l in slow[:5]]}")
        report.check("all outage-window requests succeeded without retry",
                     not failed_calls,
                     f"failures={[(n, l.error) for n,l in failed_calls[:5]]}")

        # ------------------------------------------------- 5. wait for switch done
        print("\n--- waiting for the same switch job to finish ---", flush=True)
        job_final = client.wait_switch_done(ARRAY_ID, timeout=600, poll=0.5)
        switch_dt = job_final.get("finished_at") and (
            job_final["finished_at"] - job_final["created_at"])
        report.check("switch reached done on the SAME job after recovery",
                     job_final["state"] == "done" and job_final["job_id"] == job_id,
                     f"state={job_final['state']} id={job_final['job_id']} "
                     f"elapsed~{switch_dt:.1f}s error={job_final.get('error')}")
        report.check("service cutover coordinate spot-check passed (job.verified)",
                     job_final.get("verified") is True,
                     f"verified={job_final.get('verified')} warnings={job_final.get('warnings')}")
        ntr = (SHAPE[0] + TARGET_CHUNKS[0] - 1) // TARGET_CHUNKS[0]
        ntc = (SHAPE[1] + TARGET_CHUNKS[1] - 1) // TARGET_CHUNKS[1]
        expected_target_chunks = ntr * ntc
        report.check("bulk copy covered every target chunk",
                     job_final.get("copied_chunks") == expected_target_chunks
                     == job_final.get("total_chunks"),
                     f"copied={job_final.get('copied_chunks')} "
                     f"total={job_final.get('total_chunks')} "
                     f"expected={expected_target_chunks} ({ntr}x{ntc})")
        report.check("journal writes were replayed into target",
                     int(job_final.get("journal_replayed", 0)) >= 20,
                     f"replayed={job_final.get('journal_replayed')}")

        # Let the collectors run a little longer across the post-cutover period.
        time.sleep(3.0)

        # Stop the load and join so the reference comparison is quiescent.
        stop_load.set()
        for c in collectors:
            c.join(timeout=60)
        for c in collectors:
            report.check(f"{c.name} had no failed HTTP calls", not c.errors,
                         "; ".join(c.errors[:3]))
            report.check(f"{c.name} read-after-write always matched",
                         not c.read_mismatches, "; ".join(c.read_mismatches[:3]))
        all_writes.sort(key=lambda x: x[0])
        print(f"collector writes total: A={len(cA.records)} B={len(cB.records)} "
              f"seq range={all_writes[0][0] if all_writes else '-'}"
              f"..{all_writes[-1][0] if all_writes else '-'}", flush=True)

        # ------------------------------------------- 6. plain Zarr v2 target check
        print("\n--- verifying target with ordinary Zarr v2 reads ---", flush=True)
        tgt = open_target_plain(new_port)
        zarray_raw = json.loads(
            redis_py_client(new_port).get(ARRAY_ID + ":.zarray"))
        raw_dtype = np.dtype(zarray_raw.get("dtype"))
        report.check("target .zarray is Zarr v2 with new chunks",
                     zarray_raw.get("zarr_format") == 2
                     and zarray_raw.get("chunks") == [128, 32]
                     and zarray_raw.get("shape") == list(SHAPE)
                     and raw_dtype == np.dtype("int32")
                     and zarray_raw.get("fill_value") == FILL_VALUE,
                     json.dumps({k: zarray_raw.get(k) for k in
                                 ("zarr_format", "chunks", "shape", "dtype", "fill_value")}))
        report.check("plain zarr.open sees new chunks/shape/fill",
                     tuple(tgt.chunks) == TARGET_CHUNKS and tuple(tgt.shape) == SHAPE
                     and str(tgt.dtype) == "int32" and int(tgt.fill_value) == FILL_VALUE)

        # Master full-grid comparison against seed + every confirmed write,
        # applied in real chronological order: pre-switch wave first, then
        # collector writes ordered by service sequence number.
        collector_ordered = [(r, c, v) for _seq, r, c, v
                             in sorted(all_writes, key=lambda x: x[0])]
        expected = build_expected_from_writes(preswitch_writes + collector_ordered)
        actual = np.asarray(tgt[:])
        mismatch = int(np.count_nonzero(actual != expected))
        report.check("target grid equals reference (seed + all confirmed writes)",
                     mismatch == 0,
                     f"mismatched elements={mismatch}; "
                     f"sample diffs={find_diffs(actual, expected)[:5]}")

        # Explicitly confirm the pre-switch wave survived the copy.
        for r, c, v in preswitch_writes:
            got = int(tgt[r, c])
            report.check(f"pre-switch write ({r},{c}) carried into target",
                         got == v, f"got={got} expected={v}")

        # Specific cross-source-chunk -> same-target-chunk preservation.
        for idx, (p0, p1) in enumerate(cross_chunk_pairs()):
            v0 = expected[p0[0], p0[1]]
            v1 = expected[p1[0], p1[1]]
            got0 = int(tgt[p0[0], p0[1]])
            got1 = int(tgt[p1[0], p1[1]])
            src_chunk0 = (p0[0] // 32, p0[1] // 128)
            src_chunk1 = (p1[0] // 32, p1[1] // 128)
            tgt_chunk = (p0[0] // 128, p0[1] // 32)
            same_tgt = (p1[0] // 128, p1[1] // 32) == tgt_chunk
            report.check(
                f"cross-chunk pair {idx}: {p0}({src_chunk0}) & {p1}({src_chunk1}) "
                f"share target chunk {tgt_chunk}",
                src_chunk0 != src_chunk1 and same_tgt and got0 == int(v0)
                and got1 == int(v1),
                f"values=({got0},{got1}) expected=({int(v0)},{int(v1)})")

        # Service metadata now reports the new layout.
        meta2 = client.array_meta(ARRAY_ID)["array"]
        report.check("service reports serving_new with target chunks/URL",
                     meta2.get("state") == "serving_new"
                     and meta2.get("active_backend") == "new"
                     and meta2.get("chunks") == [128, 32]
                     and meta2.get("redis_url") == new_redis.url,
                     json.dumps({k: meta2.get(k) for k in
                                 ("state", "active_backend", "chunks", "redis_url")}))

        # Config reload after cutover must expose the persisted new endpoint.
        client.reload_config()
        cfg = client._request("GET", "/admin/config")["config"]
        cfg_arr = next(a for a in cfg["arrays"] if a["id"] == ARRAY_ID)
        report.check("config file/API persisted new Redis endpoint after switch",
                     cfg_arr["redis_url"] == new_redis.url, json.dumps(cfg_arr))

        # ------------------------------- 7. decommission old Redis, keep serving
        print("\n--- stopping old Redis (decommission) ---", flush=True)
        old_redis.stop()
        time.sleep(1.0)
        report.check("old Redis stopped; service still healthy",
                     client.health().get("status") == "ok")

        # Final write/read wave entirely on the new backend via the unchanged URL.
        final_writes: List[Tuple[int, int, int]] = []
        final_coords = [
            (4096, 4098), (4096, 0), (0, 4098), (128, 32), (127, 31),
            (255, 31), (256, 32), (383, 127), (384, 0), (1024, 2048),
            (7, 4095), (4090, 9), (333, 777), (2047, 1023), (2048, 1024),
            (1, 1), (64, 64), (999, 3999), (3000, 1500), (4095, 4097),
        ]
        wave_max_lat = 0.0
        wave_fail = 0
        for i, (r, c) in enumerate(final_coords):
            v = 2_000_000 + i
            t0 = time.monotonic()
            try:
                client.write_point(ARRAY_ID, r, c, v)
                wave_max_lat = max(wave_max_lat, time.monotonic() - t0)
                got = client.read_point(ARRAY_ID, r, c)
                wave_max_lat = max(wave_max_lat, time.monotonic() - t0)
                if got != v:
                    wave_fail += 1
                    report.check(f"post-decommission readback ({r},{c})", False,
                                 f"wrote {v} read {got}")
                final_writes.append((r, c, v))
            except Exception as e:  # noqa: BLE001
                wave_fail += 1
                report.check(f"post-decommission write ({r},{c})", False, repr(e))
        report.check("20 post-decommission writes+readbacks succeed <5s",
                     wave_fail == 0 and wave_max_lat < REQUEST_SLA_SECONDS,
                     f"failures={wave_fail} max_latency={wave_max_lat:.3f}s")

        expected2 = build_expected_from_writes(
            preswitch_writes + collector_ordered + final_writes)
        actual2 = np.asarray(open_target_plain(new_port)[:])
        mismatch2 = int(np.count_nonzero(actual2 != expected2))
        report.check("target grid correct after old Redis decommission wave",
                     mismatch2 == 0,
                     f"mismatched={mismatch2} diffs={find_diffs(actual2, expected2)[:5]}")

        # --------------------------------------- 8. service restart from config
        print("\n--- restarting service using persisted config (new Redis) ---",
              flush=True)
        svc.stop()
        svc = ServiceProcess(port=svc_port, config_path=config_path,
                             log_path=workdir / "logs" / "raster-service-restart.log")
        svc.start()
        client = RasterClient(svc.base_url, timeout=10)
        client.wait_ready(40)
        v = client.read_point(ARRAY_ID, 4096, 4098)
        report.check("restarted service opens array from new Redis and reads",
                     v == final_writes[0][2], f"got {v} expected {final_writes[0][2]}")
        rv = 3_000_001
        client.write_point(ARRAY_ID, 1234, 2345, rv)
        got = client.read_point(ARRAY_ID, 1234, 2345)
        report.check("restarted service write+read works on new Redis", got == rv,
                     f"got={got}")
        direct = int(open_target_plain(new_port)[1234, 2345])
        report.check("restarted-service write is visible via plain zarr v2",
                     direct == rv, f"direct={direct}")

        # Overall latency summary across all collector calls.
        all_lat = [l.elapsed for c in collectors for l in c.latencies]
        if all_lat:
            report.check("no collector call exceeded 5s (whole run)",
                         max(all_lat) < REQUEST_SLA_SECONDS,
                         f"max={max(all_lat):.3f}s p99={sorted(all_lat)[int(len(all_lat)*0.99)-1]:.3f}s "
                         f"calls={len(all_lat)}")

        rc = report.summary()
        if rc == 0 and not args.keep_processes:
            # Leave logs/workdir for inspection; stop everything.
            pass
        return rc

    except Exception as e:  # noqa: BLE001
        traceback.print_exc()
        report.check("scenario runner completed without harness exception", False,
                     f"{type(e).__name__}: {e}")
        return report.summary() + 1
    finally:
        stop_load.set()
        for c in collectors:
            c.join(timeout=10)
        if svc is not None:
            svc.stop()
        if not args.keep_processes:
            new_redis.stop()
            old_redis.stop()
        print(f"\nartifacts kept under: {workdir}")
        print(f"service log: {workdir/'logs'/'raster-service.log'}")


def redis_py_client(port: int):
    import redis
    return redis.Redis(host="127.0.0.1", port=port, socket_timeout=5)


def build_expected_from_writes(writes: List[Tuple[int, int, int]]) -> np.ndarray:
    """Reference grid from seed plus explicit (row,col,value) writes in order."""
    from raster_service.scenario import build_expected_array
    return build_expected_array(extra_writes=writes)


def find_diffs(actual: np.ndarray, expected: np.ndarray, limit: int = 8):
    idx = np.argwhere(actual != expected)
    out = []
    for r, c in idx[:limit]:
        out.append((int(r), int(c), int(actual[r, c]), int(expected[r, c])))
    return out


if __name__ == "__main__":
    raise SystemExit(main())
