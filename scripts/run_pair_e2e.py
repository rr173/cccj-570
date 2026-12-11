#!/usr/bin/env python3
"""End-to-end acceptance driver for the paired local-Zarr handoff service.

It creates a fresh pair of deterministic local int32 Zarr v2 arrays, launches
``python -m raster_service pair-serve`` as a real subprocess, and exercises the
whole advertised contract over HTTP:

  * numbered rectangle handoff with fill-only skipping and conflict/empty/bounds
    rejection;
  * idempotent resend and same-id/different-parameter rejection;
  * credential snapshots pinned to a revision, cross-sheet reads, release;
  * per-sheet organize delivered to the ORIGINAL directory and readable with
    ordinary ``zarr.open``;
  * a SIGKILL crash at the middle of a handoff followed by restart, recovery,
    idempotent resend (one revision) and continued operation.

Usage:
    python3 scripts/run_pair_e2e.py [--workdir /tmp/xxx] [--keep]

Exit code 0 means every check passed.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parent.parent
if str(WORKSPACE) not in sys.path:
    sys.path.insert(0, str(WORKSPACE))

import numpy as np  # noqa: E402
import zarr  # noqa: E402
from raster_service.pair_client import PairClient, PairClientError  # noqa: E402

FILL = -9999
RECT_A = [2, 3, 6, 9]
START_A = [10, 18]
A_POINTS = {(2, 3): 101, (2, 4): 102, (3, 5): 103, (5, 8): 104}
RECT_B = [8, 2, 12, 7]
START_B = [0, 0]
B_POINTS = {(9, 3): 201, (11, 6): 202}

CHECKS = 0
FAILURES = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global CHECKS
    CHECKS += 1
    if cond:
        print(f"  PASS  {name}")
    else:
        FAILURES.append((name, detail))
        print(f"  FAIL  {name}  {detail}")


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def seed(work: Path):
    src = work / "pending.zarr"
    tgt = work / "official.zarr"
    s = zarr.open(str(src), mode="w", shape=(16, 20), chunks=(4, 5),
                  dtype="int32", fill_value=FILL)
    t = zarr.open(str(tgt), mode="w", shape=(24, 24), chunks=(6, 6),
                  dtype="int32", fill_value=FILL)
    s[:] = np.int32(FILL)
    t[:] = np.int32(FILL)
    for (r, c), v in A_POINTS.items():
        s[r, c] = np.int32(v)
    for (r, c), v in B_POINTS.items():
        s[r, c] = np.int32(v)
    s[7, 7] = np.int32(300)
    t[10, 23] = np.int32(777)  # empty source slot (2,8) maps here; must persist
    return src, tgt


def write_config(work: Path, src: Path, tgt: Path, port: int) -> Path:
    cfg = work / "pair-config.json"
    cfg.write_text(json.dumps({
        "pair_id": "e2e-pair",
        "source_dir": str(src),
        "target_dir": str(tgt),
        "state_dir": str(work / "pair-state"),
        "host": "127.0.0.1",
        "port": port,
    }, indent=2), encoding="utf-8")
    return cfg


def spawn(cfg: Path, log: Path, fault: str | None = None):
    env = os.environ.copy()
    pp = [str(WORKSPACE)]
    pydeps = WORKSPACE / ".pydeps"
    if pydeps.is_dir():
        pp.append(str(pydeps))
    if env.get("PYTHONPATH"):
        pp.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(pp)
    env["PYTHONUNBUFFERED"] = "1"
    if fault:
        env["RASTER_PAIR_FAULT"] = fault
    fh = log.open("wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "raster_service", "pair-serve", "--config", str(cfg)],
        cwd=str(WORKSPACE), env=env, stdout=fh, stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL)
    proc._log_fh = fh  # type: ignore[attr-defined]
    return proc


def stop(proc) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    fh = getattr(proc, "_log_fh", None)
    if fh:
        fh.close()


def expect_error(fn, status: int, code: str, name: str) -> None:
    try:
        fn()
        check(name, False, "expected PairClientError")
    except PairClientError as e:
        check(name, e.status == status and e.code == code,
              f"got status={e.status} code={e.code} body={e.body}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()
    work = Path(args.workdir) if args.workdir else Path(tempfile.mkdtemp(prefix="raster-pair-e2e-"))
    work.mkdir(parents=True, exist_ok=True)
    print(f"workdir: {work}")

    src, tgt = seed(work)
    port = free_port()
    cfg = write_config(work, src, tgt, port)
    log = work / "service.log"
    proc = spawn(cfg, log)
    cli = PairClient(f"http://127.0.0.1:{port}", timeout=15)
    try:
        cli.wait_ready(40)
        check("health", cli.health()["status"] == "ok")

        r = cli.handoff("E2E-1", RECT_A, START_A)
        check("first handoff revision=1", r["revision"] == 1 and r["moved_points"] == 4,
              str(r.get("revision")))
        rdup = cli.handoff("E2E-1", RECT_A, START_A)
        check("idempotent resend same revision",
              rdup["revision"] == 1 and rdup["idempotent"] is True)

        expect_error(lambda: cli.handoff("E2E-1", [2, 3, 6, 10], START_A),
                     409, "order_id_param_mismatch", "same id different params -> 409")
        expect_error(lambda: cli.handoff("E2E-C", [7, 7, 8, 8], [10, 18]),
                     409, "target_conflict", "target collision -> 409 whole order")
        expect_error(lambda: cli.handoff("E2E-E", [0, 0, 1, 1], [0, 0]),
                     422, "no_transferable_points", "empty source rect -> 422")
        expect_error(lambda: cli.handoff("E2E-B", RECT_A, [22, 20]),
                     400, "rectangle_out_of_bounds", "target out of bounds -> 400")

        check("target values landed",
              cli.read_current("target", 10, 18) == 101
              and cli.read_current("target", 10, 19) == 102
              and cli.read_current("target", 11, 20) == 103
              and cli.read_current("target", 13, 23) == 104)
        check("source cells restored to fill",
              all(cli.read_current("source", r, c) == FILL for (r, c) in A_POINTS))
        check("skipped empty slot target preserved",
              cli.read_current("target", 10, 23) == 777)
        check("head revision stays 1 after rejections", cli.status()["head_revision"] == 1)

        snap = cli.claim_snapshot(label="reviewer-1")
        check("snapshot pinned at rev 1", snap["revision"] == 1 and bool(snap["token"]))
        check("snapshot reads source attribution",
              cli.snapshot_read(snap, "source", 2, 3) == FILL)
        check("same credential reads target",
              cli.snapshot_read(snap, "target", 10, 18) == 101)
        snap0 = cli.claim_snapshot()
        check("second snapshot pinned at rev 1 too", snap0["revision"] == 1)

        r2 = cli.handoff("E2E-2", RECT_B, START_B)
        check("second handoff revision=2", r2["revision"] == 2)
        check("rev-1 snapshot keeps old source attribution (9,3 still 201)",
              cli.snapshot_read(snap, "source", 9, 3) == 201)
        check("rev-1 snapshot target (1,1) still fill (O2 not visible)",
              cli.snapshot_read(snap, "target", 1, 1) == FILL)
        check("second snapshot pinned at rev1 likewise",
              cli.snapshot_read(snap0, "target", 1, 1) == FILL)
        # A fresh snapshot after E2E-2 sees the rev-2 landing.
        snap2 = cli.claim_snapshot()
        check("rev-2 snapshot sees O2 target value",
              cli.snapshot_read(snap2, "target", 1, 1) == 201)

        pub_s = cli.organize("source")
        check("organize source delivers rev 2 (head at call)",
              pub_s["revision"] == 2 and cli.published_revision("source") == 2)
        pub_t = cli.organize("target")
        check("organize target independent rev 2", pub_t["revision"] == 2)

        # Ordinary Zarr v2 reads of the original directories.
        es = np.full((16, 20), FILL, dtype=np.int32)
        for (r, c), v in list(A_POINTS.items()) + list(B_POINTS.items()):
            es[r, c] = np.int32(v)
        es[7, 7] = np.int32(300)
        for (r, c) in list(A_POINTS) + list(B_POINTS):
            es[r, c] = np.int32(FILL)
        ps = zarr.open(str(src), mode="r")[:]
        check("published source original dir equals rev2 grid", np.array_equal(ps, es))
        pt = zarr.open(str(tgt), mode="r")
        check("published target is Zarr v2 int32 fill",
              json.loads((tgt / ".zarray").read_text())["zarr_format"] == 2
              and int(pt.fill_value) == FILL and int(pt[1, 1]) == 201
              and int(pt[10, 23]) == 777)

        check("release snapshot works", cli.release_snapshot(snap)["released"] is True)
        expect_error(lambda: cli.snapshot_read(snap, "source", 0, 0),
                     410, "snapshot_released", "released credential rejected")

        stop(proc)
    finally:
        stop(proc)

    # ---- crash cycle: fault kills mid-handoff, restart reconciles --------
    crash_work = work / "crash"
    crash_work.mkdir(exist_ok=True)
    csrc, ctgt = seed(crash_work)
    cport = free_port()
    ccfg = write_config(crash_work, csrc, ctgt, cport)
    clog = crash_work / "svc-crash.log"
    cproc = spawn(ccfg, clog, fault="after_source_apply")
    try:
        ccli = PairClient(f"http://127.0.0.1:{cport}", timeout=10)
        ccli.wait_ready(40)
        csnap = ccli.claim_snapshot()
        try:
            ccli.handoff("CRASH-1", RECT_A, START_A)
            check("crash fault terminates before response", False)
        except PairClientError:
            check("unanswered handoff raises client connection error", True)
        cproc.wait(timeout=30)
        check("process killed by fault (signal)", cproc.returncode is not None
              and cproc.returncode < 0, f"rc={cproc.returncode}")
    finally:
        stop(cproc)

    clog2 = crash_work / "svc-restart.log"
    rproc = spawn(ccfg, clog2)
    try:
        rcli = PairClient(f"http://127.0.0.1:{cport}", timeout=15)
        rcli.wait_ready(40)
        check("restart finds committed revision 1", rcli.status()["head_revision"] == 1)
        again = rcli.handoff("CRASH-1", RECT_A, START_A)
        check("resend after crash returns same revision",
              again["revision"] == 1 and again["idempotent"] is True)
        check("recovered data correct",
              rcli.read_current("target", 10, 18) == 101
              and rcli.read_current("source", 2, 3) == FILL)
        check("snapshot from before crash survives",
              rcli.snapshot_read(csnap, "source", 2, 3) == 101)
        p = rcli.organize("source")
        check("organize after recovery works", p["revision"] == 1)
        check("published dir readable after recovery",
              int(zarr.open(str(csrc), mode="r")[2, 3]) == FILL)
        r2 = rcli.handoff("AFTER-RECOVERY", RECT_B, START_B)
        check("handoff continues after recovery (rev 2)", r2["revision"] == 2)
    finally:
        stop(rproc)

    print(f"\nCHECKS: {CHECKS - len(FAILURES)} passed, {len(FAILURES)} failed")
    if FAILURES:
        for name, detail in FAILURES:
            print(f"  FAILED {name}: {detail}")
        print(f"logs under {work}")
        return 1
    print(f"ALL CHECKS PASSED. Workdir retained at {work}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
