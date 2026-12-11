#!/usr/bin/env python3
"""Acceptance suite for the paired local-Zarr v2 handoff service.

Runs both under pytest (``python3 -m pytest raster_service_tests/test_pair_handoff.py``)
and as a standalone script (``python3 raster_service_tests/test_pair_handoff.py``),
mirroring ``test_switch.py``.

Coverage:
  * rectangle move semantics, shared fill, skipped empty slots preserving targets;
  * bounds validation for both rectangles;
  * whole-order target conflict with no partial effect;
  * empty source rectangle report;
  * common monotonic revision; idempotent order resend; same-id/different-param;
  * credential snapshots pinned at claim revision, cross-sheet reads, coexistence,
    release and persistence across restart;
  * per-sheet organize -> ordinary Zarr v2 read at the original directory with the
    pinned revision; independent sheet progress;
  * handoff during an in-flight organize confirms before it completes and the
    delivery still pins the start revision;
  * SIGKILL crash injection at every handoff/publish persistence point plus
    restart reconciliation, idempotent resend and continued operation;
  * HTTP API smoke with the stdlib client and the combined legacy+pair server.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import warnings
from pathlib import Path
from typing import Any, Dict, Optional

warnings.filterwarnings("ignore")

WORKSPACE = Path(__file__).resolve().parent.parent
if str(WORKSPACE) not in sys.path:
    sys.path.insert(0, str(WORKSPACE))

import numpy as np  # noqa: E402
import zarr  # noqa: E402

from raster_service.pair import (  # noqa: E402
    PairService,
    PairConfig,
    PairError,
    TargetConflict,
    NoTransferablePoints,
    OrderParamMismatch,
    RectangleOutOfBounds,
    BadPairRequest,
    SnapshotNotFound,
    SnapshotReleased,
)
from raster_service.engine import ArrayNotFound  # noqa: E402
from raster_service.pair_server import build_pair_server  # noqa: E402
from raster_service.pair_client import PairClient, PairClientError  # noqa: E402

FILL = -9999

# Canonical scenario coordinates (see make_pair).
RECT_A = [2, 3, 6, 9]          # source rows [2,6), cols [3,9)  (4x6)
START_A = [10, 18]             # target top-left; target rect [10,14)x[18,24)
A_POINTS = {                   # source coord -> elevation
    (2, 3): 101, (2, 4): 102, (3, 5): 103, (5, 8): 104,
}
PRESERVE_TARGET = (10, 23, 777)  # maps from source (2,8), an empty slot

RECT_B = [8, 2, 12, 7]         # source rows [8,12), cols [2,7) (4x5)
START_B = [0, 0]
B_POINTS = {(9, 3): 201, (11, 6): 202}

CONFLICT_SRC = (7, 7, 300)     # single-cell order mapping onto (10,18)=101


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])
    finally:
        s.close()


def seed_scenario(s, t) -> None:
    """Seed the canonical fixture into freshly opened zarr arrays."""
    s[:] = np.int32(FILL)
    t[:] = np.int32(FILL)
    for (r, c), v in A_POINTS.items():
        s[r, c] = np.int32(v)
    for (r, c), v in B_POINTS.items():
        s[r, c] = np.int32(v)
    s[CONFLICT_SRC[0], CONFLICT_SRC[1]] = np.int32(CONFLICT_SRC[2])
    tr, tc, tv = PRESERVE_TARGET
    t[tr, tc] = np.int32(tv)


def make_pair(tag: str = "case", *, with_scenario: bool = True,
              shape_src=(16, 20), shape_tgt=(24, 24),
              chunks_src=(4, 5), chunks_tgt=(6, 6)):
    work = Path(tempfile.mkdtemp(prefix=f"pairtest-{tag}-"))
    src = work / "pending.zarr"
    tgt = work / "official.zarr"
    state = work / "pair-state"
    s = zarr.open(str(src), mode="w", shape=shape_src, chunks=chunks_src,
                  dtype="int32", fill_value=FILL)
    t = zarr.open(str(tgt), mode="w", shape=shape_tgt, chunks=chunks_tgt,
                  dtype="int32", fill_value=FILL)
    if with_scenario:
        seed_scenario(s, t)
    svc = PairService.open(pair_id=f"pair-{tag}", source_dir=src,
                           target_dir=tgt, state_dir=state)
    return work, src, tgt, state, svc


def close_pair(svc: PairService) -> None:
    try:
        svc.close()
    except Exception:  # noqa: BLE001
        pass


def assert_zarr_equal(path: Path, expected: np.ndarray) -> None:
    meta = json.loads((path / ".zarray").read_text(encoding="utf-8"))
    assert meta.get("zarr_format") == 2
    assert meta.get("dtype") in ("int32", "<i4", ">i4")
    assert int(meta.get("fill_value")) == FILL
    arr = zarr.open(str(path), mode="r")
    actual = arr[:]
    assert actual.shape == expected.shape
    mismatch = np.argwhere(actual != expected)
    assert mismatch.size == 0, f"published mismatch at {mismatch[:10].tolist()}"


# ---------------------------------------------------------------------------
# 1. core move semantics
# ---------------------------------------------------------------------------


def test_handoff_moves_only_nonfill_and_preserves_skipped_target() -> None:
    work, src, tgt, state, svc = make_pair("move")
    try:
        receipt = svc.handoff({"order_id": "ORD-A", "source_rect": RECT_A,
                               "target_start": START_A})
        assert receipt["revision"] == 1
        assert receipt["moved_points"] == 4
        assert receipt["idempotent"] is False

        # Target receives values at relative positions.
        tr, tc = START_A
        rel = {(2, 3): (0, 0), (2, 4): (0, 1), (3, 5): (1, 2), (5, 8): (3, 5)}
        for (sr, sc), (i, j) in rel.items():
            assert svc.read_current("target", tr + i, tc + j) == A_POINTS[(sr, sc)]
        # Source positions restored to fill.
        for (sr, sc) in A_POINTS:
            assert svc.read_current("source", sr, sc) == FILL
        # Empty source slot (2,8) -> target (10,23) keeps pre-existing 777.
        assert svc.read_current("target", 10, 23) == 777
        # Other untouched cells remain fill.
        assert svc.read_current("target", 0, 0) == FILL
        assert svc.read_current("source", 0, 0) == FILL

        # The private live arrays (the service's managed state) are real Zarr v2.
        live_t = zarr.open(str(state / "live" / "target"), mode="r")
        assert int(live_t[10, 18]) == 101
        live_s = zarr.open(str(state / "live" / "source"), mode="r")
        assert int(live_s[2, 3]) == FILL

        # The original directories are still the untouched revision-0 products.
        orig_s = zarr.open(str(src), mode="r")
        assert int(orig_s[2, 3]) == 101  # service works on live copies
        orig_t = zarr.open(str(tgt), mode="r")
        assert int(orig_t[10, 18]) == FILL
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


def test_idempotent_resend_and_param_mismatch() -> None:
    work, src, tgt, state, svc = make_pair("idem")
    try:
        body = {"order_id": "DUP-1", "source_rect": RECT_A, "target_start": START_A}
        r1 = svc.handoff(body)
        r2 = svc.handoff(dict(body))
        assert r1["revision"] == 1 and r2["revision"] == 1
        assert r2["idempotent"] is True
        assert svc.head_revision == 1
        order = svc.get_order("DUP-1")
        assert order["status"] == "committed" and order["revision"] == 1

        # Same id, different rectangle -> error, no new revision.
        try:
            svc.handoff({"order_id": "DUP-1",
                         "source_rect": [2, 3, 6, 10], "target_start": START_A})
            raise AssertionError("expected OrderParamMismatch")
        except OrderParamMismatch:
            pass
        assert svc.head_revision == 1

        # Same id with different start also mismatches.
        try:
            svc.handoff({"order_id": "DUP-1", "source_rect": RECT_A,
                         "target_start": [1, 1]})
            raise AssertionError("expected OrderParamMismatch")
        except OrderParamMismatch:
            pass
        assert svc.head_revision == 1

        # Resend after a rejected (conflict) same-id/different-param is caught.
        try:
            svc.handoff({"order_id": "BAD-1", "source_rect": [7, 7, 8, 8],
                         "target_start": [10, 18]})
            raise AssertionError("conflict expected")
        except TargetConflict:
            pass
        try:
            svc.handoff({"order_id": "BAD-1", "source_rect": [7, 7, 8, 9],
                         "target_start": [0, 0]})
            raise AssertionError("mismatch expected")
        except OrderParamMismatch:
            pass
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


def test_target_conflict_is_whole_order_atomic() -> None:
    work, src, tgt, state, svc = make_pair("conflict")
    try:
        svc.handoff({"order_id": "A", "source_rect": RECT_A, "target_start": START_A})
        head_before = svc.head_revision
        # CONFLICT_SRC (7,7)=300 maps with start (10,18) onto occupied (10,18)=101.
        try:
            svc.handoff({"order_id": "C", "source_rect": [7, 7, 8, 8],
                         "target_start": [10, 18]})
            raise AssertionError("TargetConflict expected")
        except TargetConflict as e:
            codes = [(tuple(c["target"]), c["current"], c["incoming"])
                     for c in e.details["conflicts"]]
            assert ((10, 18), 101, 300) in codes, codes
        # No revision, no source reset, no target overwrite.
        assert svc.head_revision == head_before == 1
        assert svc.read_current("target", 10, 18) == 101
        assert svc.read_current("source", 7, 7) == 300
        assert svc.get_order("C")["status"] == "rejected"

        # Conflict detected even when another slot of the same order is clean.
        # Rect [7,7,9,9] includes (7,7)=300 -> (10,18) conflict and (8,8) fill
        # and (8,? ) etc; nothing may move.
        try:
            svc.handoff({"order_id": "C2", "source_rect": [7, 7, 9, 9],
                         "target_start": [10, 18]})
            raise AssertionError("conflict expected")
        except TargetConflict:
            pass
        assert svc.read_current("source", 7, 7) == 300
        assert svc.head_revision == 1
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


def test_empty_source_rectangle_reported() -> None:
    work, src, tgt, state, svc = make_pair("empty")
    try:
        try:
            svc.handoff({"order_id": "E", "source_rect": [0, 0, 2, 2],
                         "target_start": [0, 0]})
            raise AssertionError("NoTransferablePoints expected")
        except NoTransferablePoints as e:
            assert "无可移交测点" in e.message
        assert svc.head_revision == 0
        assert svc.get_order("E")["status"] == "rejected"
        # Same id/params can be retried (still empty) and id reuse with changed
        # params is rejected.
        try:
            svc.handoff({"order_id": "E", "source_rect": [0, 0, 2, 2],
                         "target_start": [0, 0]})
            raise AssertionError("empty expected again")
        except NoTransferablePoints:
            pass
        try:
            svc.handoff({"order_id": "E", "source_rect": [0, 0, 3, 3],
                         "target_start": [0, 0]})
            raise AssertionError("mismatch expected")
        except OrderParamMismatch:
            pass
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


def test_rectangle_bounds_validated_for_both_sheets() -> None:
    work, src, tgt, state, svc = make_pair("bounds")
    try:
        bad_cases = [
            {"order_id": "B1", "source_rect": [0, 0, 17, 4], "target_start": [0, 0]},
            {"order_id": "B2", "source_rect": [0, 0, 4, 21], "target_start": [0, 0]},
            {"order_id": "B3", "source_rect": [-1, 0, 2, 2], "target_start": [0, 0]},
            # target rect 4x6 from (22,20) -> rows to 26 > 24
            {"order_id": "B4", "source_rect": RECT_A, "target_start": [22, 20]},
            # target rect width 6 from col 20 -> 26 > 24
            {"order_id": "B5", "source_rect": RECT_A, "target_start": [0, 20]},
            {"order_id": "B6", "source_rect": [2, 3, 2, 9], "target_start": [0, 0]},
        ]
        for body in bad_cases:
            try:
                svc.handoff(body)
                raise AssertionError(f"bounds error expected for {body}")
            except RectangleOutOfBounds:
                pass
            except BadPairRequest as e:
                # Structural invalidity (e.g. zero-height rectangle) is also a
                # rejected 4xx and must not create a revision.
                assert e.status_code == 400
        assert svc.head_revision == 0
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


def test_common_revision_monotonic_across_pair() -> None:
    work, src, tgt, state, svc = make_pair("rev")
    try:
        r1 = svc.handoff({"order_id": "O1", "source_rect": RECT_A, "target_start": START_A})
        r2 = svc.handoff({"order_id": "O2", "source_rect": RECT_B, "target_start": START_B})
        assert (r1["revision"], r2["revision"]) == (1, 2)
        assert svc.head_revision == 2
        # O2 landed.
        assert svc.read_current("target", 1, 1) == 201
        assert svc.read_current("target", 3, 4) == 202
        assert svc.read_current("source", 9, 3) == FILL
        assert svc.read_current("source", 11, 6) == FILL
        # Order list reflects both.
        ids = {o["order_id"]: o["revision"] for o in svc.list_orders()}
        assert ids == {"O1": 1, "O2": 2}
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# 2. snapshots
# ---------------------------------------------------------------------------


def test_snapshot_pinning_coexistence_release_and_restart() -> None:
    work, src, tgt, state, svc = make_pair("snap")
    try:
        # Snapshot at revision 0.
        snap0 = svc.claim_snapshot(label="initial")
        assert snap0["revision"] == 0 and snap0["token"]
        # First handoff (rev 1).
        svc.handoff({"order_id": "O1", "source_rect": RECT_A, "target_start": START_A})
        # Second snapshot at revision 1.
        snap1 = svc.claim_snapshot(label="after-o1")
        assert snap1["revision"] == 1
        # Another handoff (rev 2) using RECT_B.
        svc.handoff({"order_id": "O2", "source_rect": RECT_B, "target_start": START_B})

        # snap0 still sees the revision-0 attribution on BOTH sheets.
        d = svc.snapshot_read(snap0["token"], "source", 2, 3)
        assert d["value"] == 101 and d["revision"] == 0
        assert svc.snapshot_read(snap0["token"], "target", 10, 18)["value"] == FILL
        assert svc.snapshot_read(snap0["token"], "source", 9, 3)["value"] == 201
        assert svc.snapshot_read(snap0["token"], "target", 1, 1)["value"] == FILL

        # snap1 sees O1 but not O2.
        assert svc.snapshot_read(snap1["token"], "source", 2, 3)["value"] == FILL
        assert svc.snapshot_read(snap1["token"], "target", 10, 18)["value"] == 101
        assert svc.snapshot_read(snap1["token"], "source", 9, 3)["value"] == 201  # pre-O2
        assert svc.snapshot_read(snap1["token"], "target", 1, 1)["value"] == FILL

        # Current head sees everything.
        assert svc.read_current("source", 2, 3) == FILL
        assert svc.read_current("target", 1, 1) == 201

        # Both unreleased snapshots coexist and are listed.
        active = svc.list_snapshots()
        assert {s["snapshot_id"] for s in active} == {
            snap0["snapshot_id"], snap1["snapshot_id"]}
        assert svc.status()["snapshots_active"] == 2

        # Bad credential / released credential behavior.
        try:
            svc.snapshot_read("not-a-token", "source", 0, 0)
            raise AssertionError("SnapshotNotFound expected")
        except SnapshotNotFound:
            pass
        svc.release_snapshot(snap1["token"])
        try:
            svc.snapshot_read(snap1["token"], "source", 0, 0)
            raise AssertionError("SnapshotReleased expected")
        except SnapshotReleased:
            pass
        # Release is idempotent.
        svc.release_snapshot(snap1["token"])
        assert svc.status()["snapshots_active"] == 1
    finally:
        close_pair(svc)

    # Reopen the same state directory: unreleased snapshot(s) persist and work.
    svc2 = PairService.open(pair_id="pair-snap", source_dir=src, target_dir=tgt,
                            state_dir=state)
    try:
        assert svc2.head_revision == 2
        rows = svc2.list_snapshots()
        assert len(rows) == 1 and rows[0]["snapshot_id"] == snap0["snapshot_id"]
        out = svc2.snapshot_read(snap0["token"], "target", 10, 18)
        assert out["revision"] == 0 and out["value"] == FILL
        out = svc2.snapshot_read(snap0["token"], "source", 5, 8)
        assert out["value"] == 104
        # Released snapshot stays released after restart.
        try:
            svc2.snapshot_read(snap1["token"], "source", 0, 0)
            raise AssertionError("released snapshot should stay released")
        except SnapshotReleased:
            pass
        # New snapshot after recovery pins rev 2.
        snap2 = svc2.claim_snapshot()
        assert snap2["revision"] == 2
        out = svc2.snapshot_read(snap2["token"], "target", 3, 4)
        assert out["value"] == 202  # O2 moved (11,6) -> (3,4)
    finally:
        close_pair(svc2)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# 3. organize / publish
# ---------------------------------------------------------------------------


def _expected_source_at(orders_up_to: int) -> np.ndarray:
    """Reference: fixture source after the first N canonical orders."""
    exp = np.full((16, 20), FILL, dtype=np.int32)
    for (r, c), v in A_POINTS.items():
        exp[r, c] = np.int32(v)
    for (r, c), v in B_POINTS.items():
        exp[r, c] = np.int32(v)
    exp[CONFLICT_SRC[0], CONFLICT_SRC[1]] = np.int32(CONFLICT_SRC[2])
    if orders_up_to >= 1:
        for (r, c) in A_POINTS:
            exp[r, c] = np.int32(FILL)
    if orders_up_to >= 2:
        for (r, c) in B_POINTS:
            exp[r, c] = np.int32(FILL)
    return exp


def _expected_target_at(orders_up_to: int) -> np.ndarray:
    exp = np.full((24, 24), FILL, dtype=np.int32)
    exp[PRESERVE_TARGET[0], PRESERVE_TARGET[1]] = np.int32(PRESERVE_TARGET[2])
    if orders_up_to >= 1:
        tr, tc = START_A
        for (sr, sc), v in A_POINTS.items():
            i, j = (sr - RECT_A[0], sc - RECT_A[1])
            exp[tr + i, tc + j] = np.int32(v)
    if orders_up_to >= 2:
        tr, tc = START_B
        for (sr, sc), v in B_POINTS.items():
            i, j = (sr - RECT_B[0], sc - RECT_B[1])
            exp[tr + i, tc + j] = np.int32(v)
    return exp


def test_organize_delivers_pinned_revision_to_original_dir() -> None:
    work, src, tgt, state, svc = make_pair("pub")
    try:
        svc.handoff({"order_id": "O1", "source_rect": RECT_A, "target_start": START_A})
        pub_src = svc.organize("source")
        assert pub_src["revision"] == 1 and pub_src["delivered_revision"] == 1
        assert pub_src["dir"] == str(src.resolve())
        # Cartographers read the delivered revision with ordinary Zarr v2.
        assert_zarr_equal(src, _expected_source_at(1))
        assert svc.published_revision("source") == 1
        # Target not organized yet -> original target still revision 0 product.
        assert svc.published_revision("target") == 0
        orig_t = zarr.open(str(tgt), mode="r")
        assert int(orig_t[10, 23]) == 777 and int(orig_t[10, 18]) == FILL

        # Advance to rev 2 and organize the TARGET independently.
        svc.handoff({"order_id": "O2", "source_rect": RECT_B, "target_start": START_B})
        pub_tgt = svc.organize("target")
        assert pub_tgt["revision"] == 2
        assert_zarr_equal(tgt, _expected_target_at(2))
        # Source original still at revision 1 until its next organize.
        assert_zarr_equal(src, _expected_source_at(1))
        assert svc.published_revision("source") == 1
        assert svc.published_revision("target") == 2

        # Re-organize source -> delivers rev 2.
        pub_src2 = svc.organize("source")
        assert pub_src2["revision"] == 2
        assert_zarr_equal(src, _expected_source_at(2))

        jobs = svc.list_publish_jobs()
        assert {j["sheet"] for j in jobs if j["status"] == "done"} == {"source", "target"}
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


def test_organize_pins_start_revision_but_handoff_confirms_midway() -> None:
    work, src, tgt, state, svc = make_pair("concurrent-pub")
    try:
        svc.handoff({"order_id": "O1", "source_rect": RECT_A, "target_start": START_A})

        started = threading.Event()
        release_build = threading.Event()

        def hook(sheet, rev):
            started.set()
            assert release_build.wait(timeout=15), "build hook was not released"

        svc.build_hook = hook
        box: Dict[str, Any] = {}

        def organize_worker():
            box["org"] = svc.organize("source")

        th = threading.Thread(target=organize_worker, daemon=True)
        th.start()
        assert started.wait(timeout=15), "organize build hook never ran"

        # Organize is still building (pinned rev 1); a new conflict-free
        # handoff issued now must confirm before the organize completes.
        t0 = time.time()
        r2 = svc.handoff({"order_id": "O2", "source_rect": RECT_B, "target_start": START_B})
        elapsed = time.time() - t0
        assert r2["revision"] == 2 and r2["idempotent"] is False
        assert elapsed < 10, f"handoff blocked by organize for {elapsed:.2f}s"
        assert th.is_alive(), "organize should still be in its build phase"

        release_build.set()
        th.join(timeout=20)
        assert not th.is_alive(), "organize thread did not finish"
        org = box["org"]
        # Delivery is the revision pinned at organize start (1), not head 2.
        assert org["revision"] == 1
        assert_zarr_equal(src, _expected_source_at(1))
        # Existing snapshots remain readable throughout (covered by other tests;
        # here just assert service still healthy and head is 2).
        assert svc.head_revision == 2

        # Next organize delivers the newer revision.
        svc.build_hook = None
        org2 = svc.organize("source")
        assert org2["revision"] == 2
        assert_zarr_equal(src, _expected_source_at(2))
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


def test_snapshot_stays_readable_during_organize_swap() -> None:
    work, src, tgt, state, svc = make_pair("snap-pub")
    try:
        snap = svc.claim_snapshot()  # rev 0
        svc.handoff({"order_id": "O1", "source_rect": RECT_A, "target_start": START_A})
        svc.organize("source")
        svc.organize("target")
        # Snapshot at rev 0 still answers after both swaps.
        assert svc.snapshot_read(snap["token"], "source", 2, 3)["value"] == 101
        assert svc.snapshot_read(snap["token"], "target", 10, 18)["value"] == FILL
        # Published dirs are ordinary readable Zarr.
        assert_zarr_equal(src, _expected_source_at(1))
        assert_zarr_equal(tgt, _expected_target_at(1))
    finally:
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# 4. HTTP API
# ---------------------------------------------------------------------------


def _start_http(svc: PairService):
    httpd = build_pair_server("127.0.0.1", 0, svc)
    port = httpd.server_address[1]
    th = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05},
                          daemon=True)
    th.start()
    return httpd, th, PairClient(f"http://127.0.0.1:{port}", timeout=15)


def test_http_api_end_to_end() -> None:
    work, src, tgt, state, svc = make_pair("http")
    httpd, thread, cli = _start_http(svc)
    try:
        cli.wait_ready(20)
        health = cli.health()
        assert health["status"] == "ok" and health["head_revision"] == 0

        r = cli.handoff("HTTP-1", RECT_A, START_A)
        assert r["revision"] == 1 and r["moved_points"] == 4
        # Idempotent over HTTP returns the same revision.
        r2 = cli.handoff("HTTP-1", RECT_A, START_A)
        assert r2["revision"] == 1 and r2["idempotent"] is True

        assert cli.read_current("target", 10, 18) == 101
        assert cli.read_current("source", 2, 3) == FILL
        grid = cli.read_rectangle("target", 10, 18, 14, 24)
        assert grid[0][0] == 101 and grid[0][5] == 777

        snap = cli.claim_snapshot(label="http-reviewer")
        assert snap["revision"] == 1
        assert cli.snapshot_read(snap, "source", 2, 3) == FILL
        assert cli.snapshot_read(snap, "target", 10, 18) == 101
        # Same credential queries the other sheet / arbitrary coordinate.
        assert cli.snapshot_read(snap, "target", 0, 0) == FILL
        # Bad token -> HTTP 404 with code.
        try:
            bad = PairClient(cli.base_url).snapshot_read(
                {"token": "bogus", "snapshot_id": "x"}, "source", 0, 0)
            raise AssertionError(f"expected 404, got {bad}")
        except PairClientError as e:
            assert e.status == 404 and e.code == "snapshot_not_found"

        # Conflict over HTTP -> 409 target_conflict.
        try:
            cli.handoff("HTTP-C", [7, 7, 8, 8], [10, 18])
            raise AssertionError("409 expected")
        except PairClientError as e:
            assert e.status == 409 and e.code == "target_conflict", e.body

        # Empty over HTTP -> 422.
        try:
            cli.handoff("HTTP-E", [0, 0, 1, 1], [0, 0])
            raise AssertionError("422 expected")
        except PairClientError as e:
            assert e.status == 422 and e.code == "no_transferable_points"

        pub = cli.organize("source")
        assert pub["revision"] == 1
        assert cli.published_revision("source") == 1
        assert_zarr_equal(src, _expected_source_at(1))

        released = cli.release_snapshot(snap)
        assert released["released"] is True
        try:
            cli.snapshot_read(snap, "source", 0, 0)
            raise AssertionError("410 expected after release")
        except PairClientError as e:
            assert e.status == 410 and e.code == "snapshot_released"

        st = cli.status()
        assert st["head_revision"] == 1
    finally:
        httpd.shutdown()
        httpd.server_close()
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


def test_combined_server_mounts_pair_alongside_legacy_routes() -> None:
    from raster_service.pair_server import build_combined_server

    class FakeEngine:
        def list_arrays(self):
            return []

        def describe_array(self, aid):
            raise ArrayNotFound(f"array {aid} not found")

        def shutdown(self):
            pass

    work, src, tgt, state, svc = make_pair("combined")
    httpd = build_combined_server("127.0.0.1", 0, FakeEngine(), svc)
    port = httpd.server_address[1]
    th = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05},
                          daemon=True)
    th.start()
    try:
        cli = PairClient(f"http://127.0.0.1:{port}", timeout=15)
        cli.wait_ready(20)
        # Combined /health is the legacy handler plus a pair summary.
        import urllib.request
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=10) as resp:
            health = json.loads(resp.read().decode())
        assert health["status"] == "ok" and "pair" in health
        assert health["pair"]["head_revision"] == 0
        r = cli.handoff("COMBO-1", RECT_A, START_A)
        assert r["revision"] == 1
        # Legacy route still present (unknown array -> 404 JSON from old handler).
        try:
            urllib.request.urlopen(
                f"http://127.0.0.1:{port}/api/v1/arrays/nope", timeout=10)
            raise AssertionError("expected 404")
        except Exception as e:  # noqa: BLE001
            assert getattr(e, "code", None) == 404 or "HTTP Error 404" in str(e)
    finally:
        httpd.shutdown()
        httpd.server_close()
        close_pair(svc)
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# 5. real subprocess crash / restart recovery
# ---------------------------------------------------------------------------


def _write_pair_config(work: Path, src: Path, tgt: Path, state: Path, port: int) -> Path:
    cfg = work / "pair-config.json"
    cfg.write_text(json.dumps({
        "pair_id": "crash-pair",
        "source_dir": str(src),
        "target_dir": str(tgt),
        "state_dir": str(state),
        "host": "127.0.0.1",
        "port": port,
    }), encoding="utf-8")
    return cfg


def _spawn_service(cfg: Path, port: int, log_path: Path,
                   fault: Optional[str] = None) -> subprocess.Popen:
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
    log_f = log_path.open("wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "raster_service", "pair-serve", "--config", str(cfg)],
        cwd=str(WORKSPACE), env=env, stdout=log_f, stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
    )
    proc._log_f = log_f  # type: ignore[attr-defined]
    return proc


def _stop_proc(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    log_f = getattr(proc, "_log_f", None)
    if log_f is not None:
        try:
            log_f.close()
        except Exception:  # noqa: BLE001
            pass


def _crash_handoff_case(fault: str, *, claim_snapshot: bool = False) -> None:
    tag = f"crash-{fault}"
    work = Path(tempfile.mkdtemp(prefix=f"pairtest-{tag}-"))
    try:
        src = work / "pending.zarr"
        tgt = work / "official.zarr"
        state = work / "state"
        # Build the two arrays directly (no in-process service).
        s = zarr.open(str(src), mode="w", shape=(16, 20), chunks=(4, 5),
                      dtype="int32", fill_value=FILL)
        t = zarr.open(str(tgt), mode="w", shape=(24, 24), chunks=(6, 6),
                      dtype="int32", fill_value=FILL)
        seed_scenario(s, t)
        port = free_port()
        cfg = _write_pair_config(work, src, tgt, state, port)
        log1 = work / "svc1.log"

        proc = _spawn_service(cfg, port, log1, fault=fault)
        snap_token = snap_id = None
        try:
            cli = PairClient(f"http://127.0.0.1:{port}", timeout=10)
            cli.wait_ready(30)
            if claim_snapshot:
                snap = cli.claim_snapshot(label="before-crash")
                snap_token, snap_id = snap["token"], snap["snapshot_id"]
                assert snap["revision"] == 0
            try:
                cli.handoff("CRASH-1", RECT_A, START_A)
                # The after_commit fault kills after the response is committed
                # but before the HTTP reply is flushed; either outcome is valid.
                if fault != "after_commit":
                    raise AssertionError("crash fault should terminate the process")
            except PairClientError as e:
                assert e.status == 0 or e.status in (500, 502, 503), e
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                raise AssertionError(f"service did not die at fault {fault}")
            assert proc.returncode is not None and proc.returncode < 0, \
                f"expected signal death, got rc={proc.returncode}; log:\n" \
                f"{log1.read_text(errors='replace')[-2000:]}"
        finally:
            _stop_proc(proc)

        # Restart cleanly and reconcile.
        log2 = work / "svc2.log"
        proc2 = _spawn_service(cfg, port, log2, fault=None)
        try:
            cli2 = PairClient(f"http://127.0.0.1:{port}", timeout=15)
            cli2.wait_ready(40)
            st = cli2.status()
            assert st["head_revision"] == 1, (st, log2.read_text(errors="replace")[-3000:])
            order = cli2.get_order("CRASH-1")
            assert order["status"] == "committed" and order["revision"] == 1, order

            # Resend the unanswered order: exactly one successful revision.
            again = cli2.handoff("CRASH-1", RECT_A, START_A)
            assert again["revision"] == 1 and again["idempotent"] is True
            assert cli2.status()["head_revision"] == 1

            # Data converged to the intended move.
            assert cli2.read_current("target", 10, 18) == 101
            assert cli2.read_current("target", 10, 19) == 102
            assert cli2.read_current("target", 11, 20) == 103
            assert cli2.read_current("target", 13, 23) == 104
            assert cli2.read_current("target", 10, 23) == 777
            assert cli2.read_current("source", 2, 3) == FILL
            assert cli2.read_current("source", 5, 8) == FILL

            # Snapshot claimed before the crash survives and stays pinned at 0.
            if snap_token:
                detail = cli2.snapshot_read_detail(
                    {"token": snap_token, "snapshot_id": snap_id},
                    "source", 2, 3)
                assert detail["revision"] == 0 and detail["value"] == 101
                assert cli2.snapshot_read(
                    {"token": snap_token, "snapshot_id": snap_id},
                    "target", 10, 18) == FILL
                snaps = cli2.list_snapshots()
                assert any(s["snapshot_id"] == snap_id and not s["released"]
                           for s in snaps)

            # Recovery supports further handoffs and organize.
            r2 = cli2.handoff("RECOVER-2", RECT_B, START_B)
            assert r2["revision"] == 2
            pub = cli2.organize("source")
            assert pub["revision"] == 2
            assert_zarr_equal(src, _expected_source_at(2))
            pub_t = cli2.organize("target")
            assert pub_t["revision"] == 2
            assert_zarr_equal(tgt, _expected_target_at(2))
        finally:
            _stop_proc(proc2)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def test_crash_after_plan() -> None:
    _crash_handoff_case("after_plan", claim_snapshot=True)


def test_crash_after_target_apply() -> None:
    _crash_handoff_case("after_target_apply")


def test_crash_after_source_apply() -> None:
    _crash_handoff_case("after_source_apply")


def test_crash_after_commit() -> None:
    _crash_handoff_case("after_commit", claim_snapshot=True)


def _crash_publish_case(fault: str, expected_delivered: int,
                        expected_source: np.ndarray) -> None:
    tag = f"crash-pub-{fault}"
    work = Path(tempfile.mkdtemp(prefix=f"pairtest-{tag}-"))
    try:
        src = work / "pending.zarr"
        tgt = work / "official.zarr"
        state = work / "state"
        s = zarr.open(str(src), mode="w", shape=(16, 20), chunks=(4, 5),
                      dtype="int32", fill_value=FILL)
        t = zarr.open(str(tgt), mode="w", shape=(24, 24), chunks=(6, 6),
                      dtype="int32", fill_value=FILL)
        seed_scenario(s, t)
        port = free_port()
        cfg = _write_pair_config(work, src, tgt, state, port)

        # First process: commit O1 with the requested publish fault armed.
        # Publish fault points do not match handoff fault points, so the P1
        # handoff completes normally before the organize reaches the crash.
        proc0 = _spawn_service(cfg, port, work / "svc0.log", fault=fault)
        try:
            cli = PairClient(f"http://127.0.0.1:{port}", timeout=10)
            cli.wait_ready(30)
            cli.handoff("P1", RECT_A, START_A)
            assert cli.status()["head_revision"] == 1
            # Trigger the publish crash.
            try:
                cli.organize("source")
            except PairClientError:
                pass
            try:
                proc0.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc0.kill()
                raise AssertionError("publish fault did not kill process")
            assert proc0.returncode is not None and proc0.returncode < 0, \
                (proc0.returncode, (work / "svc0.log").read_text(errors="replace")[-2000:])
        finally:
            _stop_proc(proc0)

        # Restart: reconcile the interrupted delivery.
        proc1 = _spawn_service(cfg, port, work / "svc1.log", fault=None)
        try:
            cli2 = PairClient(f"http://127.0.0.1:{port}", timeout=15)
            cli2.wait_ready(40)
            delivered = cli2.published_revision("source")
            assert delivered == expected_delivered, \
                (delivered, (work / "svc1.log").read_text(errors="replace")[-3000:])
            arr = zarr.open(str(src), mode="r")[:]
            assert np.array_equal(arr, expected_source), \
                f"published source after {fault} wrong"
            # Service still works.
            r = cli2.handoff("P2", RECT_B, START_B)
            assert r["revision"] == 2
            cli2.organize("source")
            assert_zarr_equal(src, _expected_source_at(2))
        finally:
            _stop_proc(proc1)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def test_crash_during_publish_swap_first_rename() -> None:
    # Crashed after orig->backup, before staging->orig: recovery finishes the
    # rev-1 delivery forward.
    _crash_publish_case("publish_after_first_rename", 1, _expected_source_at(1))


def test_crash_during_publish_swap_second_rename() -> None:
    # Crashed after staging->orig: recovery finalizes rev 1.
    _crash_publish_case("publish_after_second_rename", 1, _expected_source_at(1))


def test_crash_during_publish_build_keeps_previous_delivery() -> None:
    # Fault after the staging tree is built but before any rename: the original
    # directory stays at revision 0 (the seeded arrays).
    _crash_publish_case("publish_built", 0, _expected_source_at(0))


def test_crash_after_swap_before_delivery_db_commit() -> None:
    # Fault after both renames and backup cleanup, before the publishes table
    # is updated: marker-based recovery finalizes revision 1.
    _crash_publish_case("publish_after_swap", 1, _expected_source_at(1))


# ---------------------------------------------------------------------------
# runner
# ---------------------------------------------------------------------------


def main() -> int:
    tests = [v for k, v in sorted(globals().items())
             if k.startswith("test_") and callable(v)]
    failed = 0
    for fn in tests:
        print(f"\n=== {fn.__name__} ===", flush=True)
        try:
            fn()
            print(f"PASS {fn.__name__}", flush=True)
        except Exception:  # noqa: BLE001
            failed += 1
            traceback.print_exc()
            print(f"FAIL {fn.__name__}", flush=True)
    print(f"\n{len(tests) - failed}/{len(tests)} pair suites passed", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
