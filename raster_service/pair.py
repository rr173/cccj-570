"""Paired local Zarr v2 sheet handoff service.

This module implements the domain core of the "pairwise raster handoff" task:

* a **pair** of existing local two-dimensional ``int32`` Zarr v2 arrays with a
  shared fill value -- the *pending handover sheet* (``source``, 待交接图幅) and
  the *official sheet* (``target``, 正式图幅);
* atomic, order-numbered rectangle handoffs that move only non-fill cells by
  relative position, restore the source cells to the shared fill value and
  reject the whole order on any target collision, out-of-range rectangle or
  empty source rectangle;
* idempotent order numbers (same id + same parameters returns the original
  common revision; same id + different parameters is an error);
* durable, credential-bound read-only snapshots pinned to the confirmed
  revision at claim time;
* per-sheet *organize / publish* (整理) that materialises the revision pinned at
  the start of the operation into an ordinary Zarr v2 directory at the sheet's
  original path, atomically swapped in;
* crash recovery driven by a SQLite write-ahead log plus idempotent plan
  replay and publish-job reconciliation.

All state that must survive a process exit lives under ``state_dir``; the two
original Zarr directories are the cartographer-facing published products and
are only rewritten by ``organize()`` (atomic directory swap).  Handoffs mutate
private working copies under ``state_dir/live`` so that a published revision
stays frozen until the next organize of that same sheet, while handoffs issued
after an organize started still confirm against the live pair.

The module is framework independent; :mod:`raster_service.pair_server` exposes
it over HTTP and :mod:`raster_service.pair_client` is a stdlib client.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import logging
import os
import secrets
import shutil
import signal
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

log = logging.getLogger("raster_service.pair")

SHEET_SOURCE = "source"  # 待交接图幅
SHEET_TARGET = "target"  # 正式图幅
SHEETS: Tuple[str, str] = (SHEET_SOURCE, SHEET_TARGET)

#: Marker file written inside a published Zarr directory (ignored by Zarr).
PUBLISH_MARKER = "raster-publish.json"

FAULT_ENV = "RASTER_PAIR_FAULT"


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class PairError(RuntimeError):
    """Base class for all pair-service errors."""

    status_code = 500
    code = "pair_error"

    def __init__(self, message: str = "", *, code: Optional[str] = None,
                 details: Optional[Dict[str, Any]] = None):
        super().__init__(message or self.code)
        self.message = message or self.code
        if code:
            self.code = code
        self.details = details or {}

    def to_dict(self) -> Dict[str, Any]:
        out = {"error": self.message, "code": self.code}
        if self.details:
            out["details"] = self.details
        return out


class BadPairRequest(PairError):
    status_code = 400
    code = "bad_request"


class RectangleOutOfBounds(PairError):
    status_code = 400
    code = "rectangle_out_of_bounds"


class SheetNotFound(PairError):
    status_code = 404
    code = "sheet_not_found"


class OrderParamMismatch(PairError):
    """Same order number reused with different parameters."""

    status_code = 409
    code = "order_id_param_mismatch"


class TargetConflict(PairError):
    """A target coordinate that the order would write already has a value."""

    status_code = 409
    code = "target_conflict"

    def __init__(self, conflicts: Sequence[Dict[str, Any]]):
        super().__init__(
            f"目标矩形中有 {len(conflicts)} 个待写入坐标已有高程，整单冲突",
            code=self.code,
            details={"conflicts": list(conflicts)},
        )
        self.conflicts = list(conflicts)


class NoTransferablePoints(PairError):
    """The source rectangle contains no non-fill cell."""

    status_code = 422
    code = "no_transferable_points"

    def __init__(self, source_rect: Sequence[int]):
        super().__init__(
            "来源矩形全空，无可移交测点（矩形内没有非填充值）",
            code=self.code,
            details={"source_rect": list(source_rect), "moved_points": 0},
        )


class SnapshotNotFound(PairError):
    status_code = 404
    code = "snapshot_not_found"


class SnapshotReleased(PairError):
    status_code = 410
    code = "snapshot_released"


class PublishConflict(PairError):
    status_code = 409
    code = "publish_in_progress"


# ---------------------------------------------------------------------------
# Configuration and request normalization
# ---------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class PairConfig:
    pair_id: str
    source_dir: str
    target_dir: str
    state_dir: str
    host: str = "127.0.0.1"
    port: int = 8090

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "PairConfig":
        """Build from a JSON document.

        Accepts either a flat pair document or the ``{"pair": {...}}`` section
        embedded in the raster service config.
        """
        if not isinstance(raw, dict):
            raise BadPairRequest("pair config must be a JSON object")
        if isinstance(raw.get("pair"), dict):
            raw = raw["pair"]
        server = raw.get("server") if isinstance(raw.get("server"), dict) else {}
        sheets = raw.get("sheets") if isinstance(raw.get("sheets"), dict) else {}
        source_dir = raw.get("source_dir") or raw.get("source_path")
        target_dir = raw.get("target_dir") or raw.get("target_path")
        if not source_dir and isinstance(sheets.get(SHEET_SOURCE), dict):
            source_dir = sheets[SHEET_SOURCE].get("dir") or sheets[SHEET_SOURCE].get("path")
        if not target_dir and isinstance(sheets.get(SHEET_TARGET), dict):
            target_dir = sheets[SHEET_TARGET].get("dir") or sheets[SHEET_TARGET].get("path")
        state_dir = raw.get("state_dir") or raw.get("state_path")
        if not state_dir:
            raise BadPairRequest("pair config requires 'state_dir'")
        if not source_dir or not target_dir:
            raise BadPairRequest(
                "pair config requires 'source_dir' (待交接图幅) and "
                "'target_dir' (正式图幅)"
            )
        return cls(
            pair_id=str(raw.get("pair_id") or raw.get("id") or "elev-pair"),
            source_dir=str(source_dir),
            target_dir=str(target_dir),
            state_dir=str(state_dir),
            host=str(raw.get("host") or server.get("host") or "127.0.0.1"),
            port=int(raw.get("port") or server.get("port") or 8090),
        )

    def to_dict(self) -> Dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class HandoffRequest:
    order_id: str
    source_rect: Tuple[int, int, int, int]  # half-open [r0, r1) x [c0, c1)
    target_start: Tuple[int, int]           # (row, col) top-left of target rect

    @property
    def target_rect(self) -> Tuple[int, int, int, int]:
        r0, c0, r1, c1 = self.source_rect
        tr, tc = self.target_start
        return (tr, tc, tr + (r1 - r0), tc + (c1 - c0))

    def semantic_dict(self) -> Dict[str, Any]:
        return {
            "source_rect": list(self.source_rect),
            "target_start": list(self.target_start),
        }

    def param_hash(self) -> str:
        canon = json.dumps(self.semantic_dict(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def _as_int(value: Any, name: str) -> int:
    if isinstance(value, bool):
        raise BadPairRequest(f"{name} must be an integer, got boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError as e:
            raise BadPairRequest(f"{name} must be an integer, got {value!r}") from e
    raise BadPairRequest(f"{name} must be an integer, got {type(value).__name__}")


def _pick(d: Dict[str, Any], names: Sequence[str]) -> Any:
    for name in names:
        if name in d and d[name] is not None:
            return d[name]
    return None


def _parse_point(value: Any, name: str) -> Tuple[int, int]:
    if isinstance(value, (list, tuple)) and len(value) == 2:
        return _as_int(value[0], f"{name}[0]"), _as_int(value[1], f"{name}[1]")
    if isinstance(value, dict):
        r = _pick(value, ("row", "r", "top", "start_row", "y"))
        c = _pick(value, ("col", "c", "left", "start_col", "x", "column"))
        if r is not None and c is not None:
            return _as_int(r, f"{name}.row"), _as_int(c, f"{name}.col")
    raise BadPairRequest(
        f"{name} must be [row, col] or an object with row/col, got {value!r}"
    )


def _parse_rect(value: Any, name: str) -> Tuple[int, int, int, int]:
    """Parse a rectangle as half-open ``(r0, c0, r1, c1)``.

    Accepted forms:

    * ``[r0, c0, r1, c1]``;
    * ``{"row0","col0","row1","col1"}`` / ``{"r0","c0","r1","c1"}`` /
      ``{"top","left","bottom","right"}``;
    * ``{"row","col","height","width"}`` (aliases ``r/c/h/w``).
    """
    if isinstance(value, (list, tuple)) and len(value) == 4:
        r0, c0, r1, c1 = [_as_int(v, f"{name}[{i}]") for i, v in enumerate(value)]
    elif isinstance(value, dict):
        r0 = _pick(value, ("row0", "r0", "top", "start_row", "y0"))
        c0 = _pick(value, ("col0", "c0", "left", "start_col", "x0"))
        r1 = _pick(value, ("row1", "r1", "bottom", "end_row", "y1"))
        c1 = _pick(value, ("col1", "c1", "right", "end_col", "x1"))
        if None not in (r0, c0, r1, c1):
            r0, c0, r1, c1 = (_as_int(r0, f"{name}.row0"),
                               _as_int(c0, f"{name}.col0"),
                               _as_int(r1, f"{name}.row1"),
                               _as_int(c1, f"{name}.col1"))
        else:
            row = _pick(value, ("row", "r", "top", "y"))
            col = _pick(value, ("col", "c", "left", "x", "column"))
            height = _pick(value, ("height", "h", "rows"))
            width = _pick(value, ("width", "w", "cols"))
            if None in (row, col, height, width):
                raise BadPairRequest(
                    f"{name} must provide row0/col0/row1/col1 or "
                    f"row/col/height/width, got {value!r}"
                )
            r0 = _as_int(row, f"{name}.row")
            c0 = _as_int(col, f"{name}.col")
            r1 = r0 + _as_int(height, f"{name}.height")
            c1 = c0 + _as_int(width, f"{name}.width")
    else:
        raise BadPairRequest(f"{name} must be a rectangle object/array, got {value!r}")

    if r1 <= r0 or c1 <= c0:
        raise BadPairRequest(
            f"{name} must have positive height/width: "
            f"got [{r0}, {c0}, {r1}, {c1}]"
        )
    return (r0, c0, r1, c1)


def normalize_handoff(body: Dict[str, Any]) -> HandoffRequest:
    if not isinstance(body, dict):
        raise BadPairRequest("request body must be a JSON object")
    order_id = _pick(body, ("order_id", "order", "order_no", "order_number",
                            "ticket_no", "ticket", "handoff_id", "单号", "移交单号"))
    if order_id is None:
        raise BadPairRequest("missing 'order_id' (移交单号)")
    order_id = str(order_id).strip()
    if not order_id:
        raise BadPairRequest("'order_id' must be a non-empty string")
    if len(order_id) > 256:
        raise BadPairRequest("'order_id' too long (max 256)")

    rect_raw = _pick(body, ("source_rect", "source", "pending_rect",
                            "source_rectangle", "源矩形", "待交接矩形", "待交接图幅矩形"))
    if rect_raw is None:
        raise BadPairRequest("missing 'source_rect' (待交接图幅上的矩形)")
    source_rect = _parse_rect(rect_raw, "source_rect")

    start_raw = _pick(body, ("target_start", "target_origin", "origin",
                             "target", "start", "target_start_coord",
                             "目标起始", "目标起点", "正式图幅起始坐标"))
    if start_raw is None:
        raise BadPairRequest("missing 'target_start' (正式图幅上的起始坐标)")
    target_start = _parse_point(start_raw, "target_start")
    return HandoffRequest(order_id=order_id, source_rect=source_rect,
                          target_start=target_start)


# ---------------------------------------------------------------------------
# Small filesystem / sqlite helpers
# ---------------------------------------------------------------------------


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        # Some filesystems do not support directory fsync; durability of the
        # rename itself is still guaranteed by the kernel.
        pass
    finally:
        os.close(fd)


def _fault(point: str) -> None:
    configured = os.environ.get(FAULT_ENV)
    if configured == point:
        log.error("fault injection point %s reached; killing process", point)
        sys_stream = None
        try:
            import sys as _sys
            _sys.stderr.flush()
        except Exception:  # noqa: BLE001
            pass
        os.kill(os.getpid(), signal.SIGKILL)
        # If SIGKILL is somehow blocked, exit hard.
        os._exit(137)  # pragma: no cover


def read_publish_marker(directory: Path) -> Optional[Dict[str, Any]]:
    marker = directory / PUBLISH_MARKER
    try:
        with marker.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def write_publish_marker(directory: Path, payload: Dict[str, Any]) -> None:
    path = directory / PUBLISH_MARKER
    tmp = path.with_name(path.name + f".{uuid.uuid4().hex}.tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    _fsync_dir(directory)


# ---------------------------------------------------------------------------
# Core service
# ---------------------------------------------------------------------------


class PairService:
    """Manage one pair of local Zarr v2 sheets with handoffs/snapshots/publish.

    Use :meth:`open` (or :class:`PairConfig`) rather than the constructor.
    """

    SCHEMA = """
    CREATE TABLE IF NOT EXISTS meta (
        k TEXT PRIMARY KEY,
        v TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS orders (
        order_id TEXT PRIMARY KEY,
        param_hash TEXT NOT NULL,
        request_json TEXT NOT NULL,
        status TEXT NOT NULL,              -- planned | committed | rejected
        plan_json TEXT,
        revision INTEGER,
        moved_count INTEGER NOT NULL DEFAULT 0,
        error_code TEXT,
        error_message TEXT,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL,
        committed_at REAL
    );
    CREATE TABLE IF NOT EXISTS revisions (
        revision INTEGER PRIMARY KEY,
        order_id TEXT NOT NULL,
        created_at REAL NOT NULL
    );
    CREATE TABLE IF NOT EXISTS deltas (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id TEXT NOT NULL,
        revision INTEGER NOT NULL,
        sheet TEXT NOT NULL,
        row INTEGER NOT NULL,
        col INTEGER NOT NULL,
        old_value INTEGER,
        new_value INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_deltas_coord
        ON deltas(sheet, row, col, revision);
    CREATE INDEX IF NOT EXISTS idx_deltas_rev ON deltas(revision);
    CREATE TABLE IF NOT EXISTS snapshots (
        token TEXT PRIMARY KEY,
        snapshot_id TEXT UNIQUE NOT NULL,
        revision INTEGER NOT NULL,
        label TEXT,
        created_at REAL NOT NULL,
        released INTEGER NOT NULL DEFAULT 0,
        released_at REAL
    );
    CREATE TABLE IF NOT EXISTS publish_jobs (
        job_id TEXT PRIMARY KEY,
        sheet TEXT NOT NULL,
        revision INTEGER NOT NULL,
        status TEXT NOT NULL,             -- building | swapping | done | interrupted
        orig_path TEXT NOT NULL,
        staging_path TEXT,
        backup_path TEXT,
        error TEXT,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL,
        finished_at REAL
    );
    CREATE TABLE IF NOT EXISTS publishes (
        sheet TEXT PRIMARY KEY,
        delivered_revision INTEGER NOT NULL,
        job_id TEXT,
        dir TEXT NOT NULL,
        updated_at REAL NOT NULL
    );
    """

    def __init__(self, config: PairConfig):
        self.config = config
        self.pair_id = config.pair_id
        self.source_orig = Path(config.source_dir).expanduser().resolve()
        self.target_orig = Path(config.target_dir).expanduser().resolve()
        self.state_dir = Path(config.state_dir).expanduser().resolve()

        self._lock = threading.RLock()
        self._db_lock = threading.RLock()
        self._publish_locks: Dict[str, threading.Lock] = {
            SHEET_SOURCE: threading.Lock(),
            SHEET_TARGET: threading.Lock(),
        }
        #: Test seam: called as ``hook(sheet, revision)`` while building a
        #: publish staging tree (before the swap).  Production stays None.
        self.build_hook: Optional[Any] = None

        self.base_dir = self.state_dir / "base"
        self.live_dir = self.state_dir / "live"
        for sheet in SHEETS:
            (self.base_dir / sheet).mkdir(parents=True, exist_ok=True)
            (self.live_dir / sheet).mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)

        self.db_path = self.state_dir / "pair.sqlite3"
        self._db = self._connect_db()
        with self._db_lock:
            self._db.executescript(self.SCHEMA)
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("PRAGMA busy_timeout=10000")
            self._db.commit()

        self._meta: Dict[str, Any] = {}
        self._load_or_init_meta()
        self._prepare_working_copies()
        # Reconcile interrupted publish swaps BEFORE verifying/opening the
        # original directories: a crash between the two atomic renames can
        # temporarily leave the original path absent while the staging tree
        # (or the backup) is on disk.  This recovery only touches the
        # filesystem and the SQLite state, not the Zarr handles below.
        self._recover_publish_jobs()
        self._verify_orig_arrays()

        # Open Zarr handles after the copies exist.
        import zarr  # bundled source tree is put on sys.path by entry points/tests
        self._zarr = zarr
        self.orig_arrays: Dict[str, Any] = {
            SHEET_SOURCE: zarr.open(str(self.source_orig), mode="r"),
            SHEET_TARGET: zarr.open(str(self.target_orig), mode="r"),
        }
        self.base_arrays: Dict[str, Any] = {
            s: zarr.open(str(self.base_dir / s), mode="r") for s in SHEETS
        }
        self.live_arrays: Dict[str, Any] = {
            s: zarr.open(str(self.live_dir / s), mode="r+") for s in SHEETS
        }
        self.shape: Dict[str, Tuple[int, int]] = {
            s: (int(self.live_arrays[s].shape[0]), int(self.live_arrays[s].shape[1]))
            for s in SHEETS
        }
        self.chunks: Dict[str, Tuple[int, int]] = {
            s: (int(self.live_arrays[s].chunks[0]), int(self.live_arrays[s].chunks[1]))
            for s in SHEETS
        }
        self.dtype: Dict[str, str] = {s: str(self.live_arrays[s].dtype) for s in SHEETS}
        self.fill_value: int = int(self.live_arrays[SHEET_SOURCE].fill_value)
        target_fill = int(self.live_arrays[SHEET_TARGET].fill_value)
        if target_fill != self.fill_value:
            raise BadPairRequest(
                f"两份数组填充值不一致: source={self.fill_value}, target={target_fill}"
            )
        for s in SHEETS:
            dt = self.live_arrays[s].dtype
            if dt.kind != "i" or dt.itemsize != 4:
                raise BadPairRequest(
                    f"图幅 {s} 必须是二维 int32 数组，实际 dtype={dt}"
                )
        if self.shape[SHEET_SOURCE] != self.shape[SHEET_TARGET]:
            # Rectangles are independent per sheet, but the pair is a pair of
            # elevation sheets; shapes may legitimately differ.  The spec only
            # requires each rectangle inside its own sheet, so do not reject.
            log.info("pair sheets have different shapes: %s", self.shape)

        self._recover_planned_orders()
        log.info(
            "PairService '%s' ready: source=%s shape=%s fill=%s; target=%s shape=%s",
            self.pair_id, self.source_orig, self.shape[SHEET_SOURCE], self.fill_value,
            self.target_orig, self.shape[SHEET_TARGET],
        )

    # -- construction -------------------------------------------------------

    @classmethod
    def open(cls, *, pair_id: str = "elev-pair", source_dir: str | Path,
             target_dir: str | Path, state_dir: str | Path,
             host: str = "127.0.0.1", port: int = 8090) -> "PairService":
        cfg = PairConfig(pair_id=pair_id, source_dir=str(source_dir),
                         target_dir=str(target_dir), state_dir=str(state_dir),
                         host=host, port=port)
        return cls(cfg)

    @classmethod
    def from_config(cls, config: Any) -> "PairService":
        if isinstance(config, PairConfig):
            cfg = config
        elif isinstance(config, (str, os.PathLike)):
            with Path(config).open("r", encoding="utf-8") as f:
                cfg = PairConfig.from_dict(json.load(f))
        elif isinstance(config, dict):
            cfg = PairConfig.from_dict(config)
        else:
            raise BadPairRequest(f"unsupported pair config: {type(config)!r}")
        return cls(cfg)

    def close(self) -> None:
        with self._db_lock:
            try:
                self._db.close()
            except Exception:  # noqa: BLE001
                pass

    def __enter__(self) -> "PairService":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # -- db / metadata ------------------------------------------------------

    def _connect_db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), check_same_thread=False,
                                 isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

    def _load_or_init_meta(self) -> None:
        with self._db_lock:
            rows = self._db.execute("SELECT k, v FROM meta").fetchall()
            self._meta = {r["k"]: r["v"] for r in rows}
            if "pair_id" not in self._meta:
                self._meta["pair_id"] = self.pair_id
                self._meta["source_dir"] = str(self.source_orig)
                self._meta["target_dir"] = str(self.target_orig)
                self._meta["created_at"] = str(time.time())
                self._db.execute("INSERT INTO meta(k,v) VALUES('pair_id',?)",
                                  (self.pair_id,))
                self._db.execute("INSERT INTO meta(k,v) VALUES('source_dir',?)",
                                  (str(self.source_orig),))
                self._db.execute("INSERT INTO meta(k,v) VALUES('target_dir',?)",
                                  (str(self.target_orig),))
                self._db.execute("INSERT INTO meta(k,v) VALUES('head_rev','0')")
                self._db.commit()
            else:
                self.pair_id = self._meta.get("pair_id", self.pair_id)
                self._meta["head_rev"] = self._meta.get("head_rev", "0")

    @property
    def head_revision(self) -> int:
        with self._db_lock:
            row = self._db.execute("SELECT v FROM meta WHERE k='head_rev'").fetchone()
        return int(row["v"]) if row else 0

    def _set_head_revision(self, conn: sqlite3.Connection, rev: int) -> None:
        conn.execute(
            "INSERT INTO meta(k,v) VALUES('head_rev',?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (str(rev),),
        )

    # -- filesystem preparation --------------------------------------------

    def _verify_orig_arrays(self) -> None:
        for sheet, path in ((SHEET_SOURCE, self.source_orig),
                            (SHEET_TARGET, self.target_orig)):
            zarray = path / ".zarray"
            if not zarray.is_file():
                raise BadPairRequest(
                    f"{sheet} 原目录不是 Zarr v2 数组（缺少 .zarray）: {path}"
                )
            try:
                meta = json.loads(zarray.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as e:
                raise BadPairRequest(f"cannot read {zarray}: {e}") from e
            if meta.get("zarr_format") != 2:
                raise BadPairRequest(
                    f"{sheet} 原目录必须是 Zarr v2（zarr_format=2）: {path} "
                    f"got {meta.get('zarr_format')}"
                )
            if str(meta.get("dtype")) != "<i4" and meta.get("dtype") != "int32":
                # numpy dtype string for int32 is typically '<i4'; zarr also
                # accepts the textual 'int32' in some metadata.
                if not str(meta.get("dtype", "")).endswith("i4"):
                    raise BadPairRequest(
                        f"{sheet} 数组 dtype 必须是 int32，实际 {meta.get('dtype')!r}"
                    )

    def _prepare_working_copies(self) -> None:
        """Seed immutable base and mutable live copies from the originals."""
        for sheet, orig in ((SHEET_SOURCE, self.source_orig),
                            (SHEET_TARGET, self.target_orig)):
            base = self.base_dir / sheet
            live = self.live_dir / sheet
            if not (base / ".zarray").is_file():
                shutil.copytree(orig, base, dirs_exist_ok=True)
                log.info("seeded immutable base for %s from %s", sheet, orig)
            if not (live / ".zarray").is_file():
                shutil.copytree(orig, live, dirs_exist_ok=True)
                log.info("seeded live working copy for %s from %s", sheet, orig)
            # Remove stale temp artifacts from interrupted copies/writes.
            for d in (base, live):
                for child in d.parent.glob(d.name + ".*.partial"):
                    try:
                        if child.is_dir():
                            shutil.rmtree(child, ignore_errors=True)
                        else:
                            child.unlink()
                    except OSError:
                        pass

    # -- public status / reads ---------------------------------------------

    def status(self) -> Dict[str, Any]:
        with self._db_lock:
            orders = self._db.execute(
                "SELECT status, COUNT(*) c FROM orders GROUP BY status"
            ).fetchall()
            snaps_active = self._db.execute(
                "SELECT COUNT(*) c FROM snapshots WHERE released=0"
            ).fetchone()["c"]
            snaps_total = self._db.execute("SELECT COUNT(*) c FROM snapshots").fetchone()["c"]
            pubs = {r["sheet"]: r for r in self._db.execute(
                "SELECT * FROM publishes").fetchall()}
        return {
            "service": "raster-pair-service",
            "pair_id": self.pair_id,
            "head_revision": self.head_revision,
            "fill_value": self.fill_value,
            "sheets": {
                SHEET_SOURCE: {
                    "role": "pending_handover",
                    "orig_dir": str(self.source_orig),
                    "live_dir": str(self.live_dir / SHEET_SOURCE),
                    "shape": list(self.shape[SHEET_SOURCE]),
                    "chunks": list(self.chunks[SHEET_SOURCE]),
                    "dtype": self.dtype[SHEET_SOURCE],
                    "published_revision": self._published_rev_row(SHEET_SOURCE, pubs),
                },
                SHEET_TARGET: {
                    "role": "official",
                    "orig_dir": str(self.target_orig),
                    "live_dir": str(self.live_dir / SHEET_TARGET),
                    "shape": list(self.shape[SHEET_TARGET]),
                    "chunks": list(self.chunks[SHEET_TARGET]),
                    "dtype": self.dtype[SHEET_TARGET],
                    "published_revision": self._published_rev_row(SHEET_TARGET, pubs),
                },
            },
            "order_counts": {r["status"]: r["c"] for r in orders},
            "snapshots_active": int(snaps_active),
            "snapshots_total": int(snaps_total),
            "state_dir": str(self.state_dir),
        }

    def _published_rev_row(self, sheet: str, pubs: Optional[Dict[str, sqlite3.Row]] = None) -> int:
        if pubs is None:
            with self._db_lock:
                row = self._db.execute(
                    "SELECT delivered_revision FROM publishes WHERE sheet=?", (sheet,)
                ).fetchone()
            return int(row["delivered_revision"]) if row else 0
        row = pubs.get(sheet)
        return int(row["delivered_revision"]) if row else 0

    def published_revision(self, sheet: str) -> int:
        self._check_sheet(sheet)
        return self._published_rev_row(sheet)

    def _check_sheet(self, sheet: str) -> str:
        if sheet not in SHEETS:
            raise SheetNotFound(
                f"未知图幅 {sheet!r}，只支持 {SHEET_SOURCE!r}（待交接）和 "
                f"{SHEET_TARGET!r}（正式）",
                details={"sheets": list(SHEETS)},
            )
        return sheet

    def read_current(self, sheet: str, row: int, col: int) -> int:
        sheet = self._check_sheet(sheet)
        self._check_coord(sheet, row, col)
        with self._lock:
            return int(self.live_arrays[sheet][row, col])

    def read_rectangle(self, sheet: str, r0: int, c0: int, r1: int, c1: int) -> List[List[int]]:
        sheet = self._check_sheet(sheet)
        if r1 <= r0 or c1 <= c0:
            raise BadPairRequest("rectangle must have positive size")
        if r0 < 0 or c0 < 0 or r1 > self.shape[sheet][0] or c1 > self.shape[sheet][1]:
            raise RectangleOutOfBounds(
                f"rectangle [{r0},{c0},{r1},{c1}] out of {sheet} shape "
                f"{self.shape[sheet]}",
                details={"sheet": sheet, "shape": list(self.shape[sheet]),
                         "rect": [r0, c0, r1, c1]},
            )
        with self._lock:
            arr = self.live_arrays[sheet][r0:r1, c0:c1]
        return [[int(v) for v in row] for row in arr.tolist()]

    def _check_coord(self, sheet: str, row: int, col: int) -> None:
        h, w = self.shape[sheet]
        if not (0 <= row < h and 0 <= col < w):
            raise RectangleOutOfBounds(
                f"坐标 ({row},{col}) 超出 {sheet} 范围 shape={self.shape[sheet]}",
                details={"sheet": sheet, "row": row, "col": col,
                         "shape": [h, w]},
            )

    # -- handoff ------------------------------------------------------------

    def handoff(self, body: Dict[str, Any] | HandoffRequest) -> Dict[str, Any]:
        """Submit one numbered handoff order.

        Returns the receipt with the common revision.  Safe to resend the same
        order id with the same parameters.
        """
        req = normalize_handoff(body) if isinstance(body, dict) else body
        with self._lock:
            return self._handoff_locked(req)

    def _handoff_locked(self, req: HandoffRequest) -> Dict[str, Any]:
        phash = req.param_hash()
        with self._db_lock:
            row = self._db.execute(
                "SELECT * FROM orders WHERE order_id=?", (req.order_id,)
            ).fetchone()

        if row is not None and row["param_hash"] != phash:
            raise OrderParamMismatch(
                f"单号 {req.order_id} 已存在但参数不同：同号换参数被拒绝",
                details={"order_id": req.order_id,
                         "stored_request": json.loads(row["request_json"]),
                         "new_request": req.semantic_dict()},
            )

        if row is not None and row["status"] == "committed":
            return self._receipt(row, idempotent=True)

        if row is not None and row["status"] == "planned":
            # Crash / lost-response leftover: the plan is durable; finish it.
            plan = json.loads(row["plan_json"])
            return self._finish_planned(row["order_id"], plan, phash)

        # Either a brand-new order or a previously rejected one.  Business
        # rejections are persisted so same-id/different-param is detected even
        # for orders that never produced a revision.
        return self._submit_with_rejection_record(req)

    def _process_order(self, req: HandoffRequest, phash: str,
                       existed_rejected: bool) -> Dict[str, Any]:
        plan = self._build_plan(req)  # may raise business errors
        now = time.time()
        request_json = json.dumps(
            {"order_id": req.order_id, **req.semantic_dict()},
            ensure_ascii=False, sort_keys=True,
        )
        plan_json = json.dumps(plan, ensure_ascii=False, sort_keys=True)
        with self._db_lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                existing = self._db.execute(
                    "SELECT status, param_hash FROM orders WHERE order_id=?",
                    (req.order_id,),
                ).fetchone()
                if existing is not None and existing["param_hash"] != phash:
                    self._db.execute("ROLLBACK")
                    raise OrderParamMismatch(
                        f"单号 {req.order_id} 已存在但参数不同")
                if existing is not None and existing["status"] == "committed":
                    self._db.execute("COMMIT")
                    row = self._db.execute(
                        "SELECT * FROM orders WHERE order_id=?", (req.order_id,)
                    ).fetchone()
                    return self._receipt(row, idempotent=True)
                self._db.execute(
                    "INSERT INTO orders(order_id, param_hash, request_json, status, "
                    "plan_json, moved_count, created_at, updated_at) "
                    "VALUES(?,?,?,'planned',?,?,?,?) "
                    "ON CONFLICT(order_id) DO UPDATE SET param_hash=excluded.param_hash, "
                    "request_json=excluded.request_json, status='planned', "
                    "plan_json=excluded.plan_json, moved_count=excluded.moved_count, "
                    "error_code=NULL, error_message=NULL, updated_at=excluded.updated_at",
                    (req.order_id, phash, request_json, plan_json,
                     len(plan["moves"]), now, now),
                )
                self._db.execute("COMMIT")
            except Exception:
                try:
                    self._db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

        _fault("after_plan")

        # _apply_plan fires after_target_apply / after_source_apply itself.
        self._apply_plan(plan)
        receipt = self._commit_plan(plan)
        _fault("after_commit")
        return receipt

    def _record_rejection(self, req: HandoffRequest, phash: str,
                          exc: PairError) -> None:
        now = time.time()
        request_json = json.dumps(
            {"order_id": req.order_id, **req.semantic_dict()},
            ensure_ascii=False, sort_keys=True,
        )
        with self._db_lock:
            self._db.execute(
                "INSERT INTO orders(order_id, param_hash, request_json, status, "
                "moved_count, error_code, error_message, created_at, updated_at) "
                "VALUES(?,?,?,'rejected',0,?,?,?,?) "
                "ON CONFLICT(order_id) DO UPDATE SET param_hash=excluded.param_hash, "
                "request_json=excluded.request_json, status='rejected', "
                "error_code=excluded.error_code, error_message=excluded.error_message, "
                "updated_at=excluded.updated_at",
                (req.order_id, phash, request_json, exc.code, exc.message, now, now),
            )

    # Wrap _process_order so planning rejections are persisted.  Rather than
    # complicate the call chain, do it in handoff via a helper wrapper.
    def _submit_with_rejection_record(self, req: HandoffRequest) -> Dict[str, Any]:
        phash = req.param_hash()
        try:
            return self._process_order(req, phash, False)
        except PairError as exc:
            if exc.status_code < 500:
                try:
                    self._record_rejection(req, phash, exc)
                except Exception:  # noqa: BLE001
                    log.exception("failed to record rejection for %s", req.order_id)
            raise

    def _build_plan(self, req: HandoffRequest) -> Dict[str, Any]:
        r0, c0, r1, c1 = req.source_rect
        tr, tc = req.target_start
        h, w = r1 - r0, c1 - c0
        sh, sw = self.shape[SHEET_SOURCE]
        th, tw = self.shape[SHEET_TARGET]
        if not (0 <= r0 < r1 <= sh and 0 <= c0 < c1 <= sw):
            raise RectangleOutOfBounds(
                f"待交接矩形 {list(req.source_rect)} 超出待交接图幅 shape={[sh, sw]}",
                details={"sheet": SHEET_SOURCE, "shape": [sh, sw],
                         "rect": list(req.source_rect)},
            )
        tr2, tc2 = tr + h, tc + w
        if not (0 <= tr <= tr2 <= th and 0 <= tc <= tc2 <= tw):
            raise RectangleOutOfBounds(
                f"目标矩形 {[tr, tc, tr2, tc2]}（起始 {[tr, tc]} + 尺寸 {[h, w]}）"
                f"超出正式图幅 shape={[th, tw]}",
                details={"sheet": SHEET_TARGET, "shape": [th, tw],
                         "target_start": [tr, tc], "target_rect": [tr, tc, tr2, tc2]},
            )

        src_patch = self.live_arrays[SHEET_SOURCE][r0:r1, c0:c1]
        fill = np_int(self.fill_value)
        mask = src_patch != fill
        if not bool(mask.any()):
            raise NoTransferablePoints(req.source_rect)

        tgt_patch = self.live_arrays[SHEET_TARGET][tr:tr2, tc:tc2]
        conflicts: List[Dict[str, Any]] = []
        moves: List[Dict[str, Any]] = []
        for i in range(h):
            for j in range(w):
                if not bool(mask[i, j]):
                    continue  # source empty slot: skip, target keeps its value
                sv = int(src_patch[i, j])
                dr, dc = tr + i, tc + j
                tv = int(tgt_patch[i, j])
                if tv != self.fill_value:
                    conflicts.append({
                        "source": [r0 + i, c0 + j],
                        "target": [dr, dc],
                        "current": tv,
                        "incoming": sv,
                    })
                moves.append({
                    "sr": r0 + i, "sc": c0 + j,
                    "dr": dr, "dc": dc,
                    "value": sv,
                    "old_target": tv,
                })
        if conflicts:
            raise TargetConflict(conflicts)

        return {
            "pair_id": self.pair_id,
            "order_id": req.order_id,
            "source_rect": [r0, c0, r1, c1],
            "target_start": [tr, tc],
            "target_rect": [tr, tc, tr2, tc2],
            "fill_value": self.fill_value,
            "moves": moves,
        }

    def _apply_plan(self, plan: Dict[str, Any]) -> None:
        """Idempotently apply a persisted plan to the live Zarr arrays."""
        fill = np_int(self.fill_value)
        sr0, sc0, sr1, sc1 = plan["source_rect"]
        tr, tc = plan["target_start"]
        moves = plan["moves"]

        # 1) Official sheet: write incoming elevations at relative positions.
        tgt = self.live_arrays[SHEET_TARGET]
        h, w = sr1 - sr0, sc1 - sc0
        tpatch = tgt[tr:tr + h, tc:tc + w].copy()
        for m in moves:
            i, j = m["dr"] - tr, m["dc"] - tc
            tpatch[i, j] = np_int(m["value"])
        tgt[tr:tr + h, tc:tc + w] = tpatch
        _fault("after_target_apply")

        # 2) Pending sheet: restore moved source cells to the shared fill.
        src = self.live_arrays[SHEET_SOURCE]
        spatch = src[sr0:sr1, sc0:sc1].copy()
        for m in moves:
            i, j = m["sr"] - sr0, m["sc"] - sc0
            spatch[i, j] = fill
        src[sr0:sr1, sc0:sc1] = spatch
        _fault("after_source_apply")

    def _commit_plan(self, plan: Dict[str, Any]) -> Dict[str, Any]:
        order_id = plan["order_id"]
        now = time.time()
        with self._db_lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                head_row = self._db.execute(
                    "SELECT v FROM meta WHERE k='head_rev'"
                ).fetchone()
                head = int(head_row["v"]) if head_row else 0
                rev = head + 1
                self._db.execute(
                    "UPDATE orders SET status='committed', revision=?, "
                    "updated_at=?, committed_at=? WHERE order_id=?",
                    (rev, now, now, order_id),
                )
                self._db.execute(
                    "INSERT INTO revisions(revision, order_id, created_at) VALUES(?,?,?)",
                    (rev, order_id, now),
                )
                for m in plan["moves"]:
                    self._db.execute(
                        "INSERT INTO deltas(order_id, revision, sheet, row, col, "
                        "old_value, new_value) VALUES(?,?,?,?,?,?,?)",
                        (order_id, rev, SHEET_TARGET, m["dr"], m["dc"],
                         int(m.get("old_target", self.fill_value)), int(m["value"])),
                    )
                    self._db.execute(
                        "INSERT INTO deltas(order_id, revision, sheet, row, col, "
                        "old_value, new_value) VALUES(?,?,?,?,?,?,?)",
                        (order_id, rev, SHEET_SOURCE, m["sr"], m["sc"],
                         int(m["value"]), self.fill_value),
                    )
                self._set_head_revision(self._db, rev)
                self._db.execute("COMMIT")
            except Exception:
                try:
                    self._db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            row = self._db.execute(
                "SELECT * FROM orders WHERE order_id=?", (order_id,)
            ).fetchone()
        return self._receipt(row, idempotent=False)

    def _finish_planned(self, order_id: str, plan: Dict[str, Any],
                        phash: str) -> Dict[str, Any]:
        log.warning("recovering unfinished order %s by replaying its plan", order_id)
        self._apply_plan(plan)
        return self._commit_plan(plan)

    def _receipt(self, row: sqlite3.Row, *, idempotent: bool) -> Dict[str, Any]:
        req = json.loads(row["request_json"])
        plan = json.loads(row["plan_json"]) if row["plan_json"] else None
        moves = plan["moves"] if plan else []
        return {
            "ok": True,
            "pair_id": self.pair_id,
            "order_id": row["order_id"],
            "id": row["order_id"],
            "revision": int(row["revision"]) if row["revision"] is not None else None,
            "rev": int(row["revision"]) if row["revision"] is not None else None,
            "idempotent": idempotent,
            "status": row["status"],
            "moved_points": int(row["moved_count"] or len(moves)),
            "moved": int(row["moved_count"] or len(moves)),
            "fill_value": self.fill_value,
            "source_rect": req.get("source_rect")
            or (plan or {}).get("source_rect"),
            "target_start": req.get("target_start")
            or (plan or {}).get("target_start"),
            "target_rect": (plan or {}).get("target_rect"),
            "moves": moves,
            "committed_at": row["committed_at"],
        }

    def get_order(self, order_id: str) -> Dict[str, Any]:
        with self._db_lock:
            row = self._db.execute(
                "SELECT * FROM orders WHERE order_id=?", (order_id,)
            ).fetchone()
        if row is None:
            raise PairError(f"未知单号 {order_id}", code="order_not_found",
                            status_code=404)
        return {
            "order_id": row["order_id"],
            "status": row["status"],
            "revision": row["revision"],
            "moved_points": row["moved_count"],
            "request": json.loads(row["request_json"]),
            "error_code": row["error_code"],
            "error_message": row["error_message"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "committed_at": row["committed_at"],
        }

    def list_orders(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._db_lock:
            rows = self._db.execute(
                "SELECT order_id, status, revision, moved_count, error_code, "
                "created_at, committed_at FROM orders ORDER BY rowid DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
        return [dict(r) for r in rows]

    # -- recovery -----------------------------------------------------------

    def _recover_planned_orders(self) -> None:
        with self._db_lock:
            rows = self._db.execute(
                "SELECT order_id, plan_json FROM orders WHERE status='planned' "
                "ORDER BY rowid"
            ).fetchall()
        for row in rows:
            try:
                plan = json.loads(row["plan_json"])
                with self._lock:
                    self._finish_planned(row["order_id"], plan, "")
                log.info("recovered planned order %s", row["order_id"])
            except Exception:  # noqa: BLE001
                log.exception("failed to recover planned order %s", row["order_id"])
                raise

    # -- snapshots ----------------------------------------------------------

    def claim_snapshot(self, label: Optional[str] = None) -> Dict[str, Any]:
        """Claim a read-only snapshot pinned at the current confirmed revision."""
        rev = self.head_revision
        snapshot_id = "snap-" + uuid.uuid4().hex[:16]
        token = secrets.token_urlsafe(32)
        now = time.time()
        with self._db_lock:
            self._db.execute(
                "INSERT INTO snapshots(token, snapshot_id, revision, label, "
                "created_at, released) VALUES(?,?,?,?,?,0)",
                (token, snapshot_id, rev, label, now),
            )
            self._db.commit()
        return {
            "ok": True,
            "snapshot_id": snapshot_id,
            "id": snapshot_id,
            "token": token,
            "credential": token,
            "api_key": token,
            "revision": rev,
            "rev": rev,
            "version": rev,
            "covers": list(SHEETS),
            "label": label,
            "created_at": now,
            "read_paths": [
                "/api/v1/pair/snapshot/point?sheet=source&row=..&col=..",
                "/api/v1/pair/snapshot/point?sheet=target&row=..&col=..",
            ],
        }

    def _authenticate_snapshot(self, token: Optional[str]) -> sqlite3.Row:
        if not token:
            raise SnapshotNotFound("缺少快照凭据 token")
        with self._db_lock:
            row = self._db.execute(
                "SELECT * FROM snapshots WHERE token=?", (token,)
            ).fetchone()
        if row is None:
            raise SnapshotNotFound("快照凭据无效或不存在")
        if int(row["released"]):
            raise SnapshotReleased("快照已释放")
        return row

    def snapshot_info(self, token: Optional[str] = None,
                      snapshot_id: Optional[str] = None) -> Dict[str, Any]:
        with self._db_lock:
            if token:
                row = self._db.execute(
                    "SELECT * FROM snapshots WHERE token=?", (token,)).fetchone()
            elif snapshot_id:
                row = self._db.execute(
                    "SELECT * FROM snapshots WHERE snapshot_id=?", (snapshot_id,)).fetchone()
            else:
                raise BadPairRequest("需要 token 或 snapshot_id")
        if row is None:
            raise SnapshotNotFound("快照不存在")
        return {
            "snapshot_id": row["snapshot_id"],
            "revision": int(row["revision"]),
            "label": row["label"],
            "created_at": row["created_at"],
            "released": bool(row["released"]),
            "released_at": row["released_at"],
            "covers": list(SHEETS),
        }

    def snapshot_read(self, token: Optional[str], sheet: str,
                      row: int, col: int) -> Dict[str, Any]:
        snap = self._authenticate_snapshot(token)
        sheet = self._check_sheet(sheet)
        self._check_coord(sheet, row, col)
        rev = int(snap["revision"])
        with self._db_lock:
            delta = self._db.execute(
                "SELECT new_value FROM deltas "
                "WHERE sheet=? AND row=? AND col=? AND revision<=? "
                "ORDER BY revision DESC, id DESC LIMIT 1",
                (sheet, row, col, rev),
            ).fetchone()
        if delta is not None:
            value = int(delta["new_value"])
            source = "handoff_delta"
        else:
            value = int(self.base_arrays[sheet][row, col])
            source = "base_revision_0"
        return {
            "ok": True,
            "snapshot_id": snap["snapshot_id"],
            "revision": rev,
            "rev": rev,
            "sheet": sheet,
            "row": row,
            "col": col,
            "value": value,
            "fill_value": self.fill_value,
            "source": source,
        }

    def release_snapshot(self, token: str) -> Dict[str, Any]:
        if not token:
            raise SnapshotNotFound("缺少快照凭据 token")
        now = time.time()
        with self._db_lock:
            row = self._db.execute(
                "SELECT snapshot_id, released FROM snapshots WHERE token=?", (token,)
            ).fetchone()
            if row is None:
                raise SnapshotNotFound("快照不存在")
            self._db.execute(
                "UPDATE snapshots SET released=1, released_at=? WHERE token=? AND released=0",
                (now, token),
            )
            self._db.commit()
        return {"ok": True, "snapshot_id": row["snapshot_id"], "released": True}

    def list_snapshots(self, include_released: bool = False) -> List[Dict[str, Any]]:
        sql = ("SELECT snapshot_id, revision, label, created_at, released, released_at "
               "FROM snapshots ORDER BY rowid")
        if not include_released:
            sql = sql.replace("FROM snapshots", "FROM snapshots WHERE released=0")
        with self._db_lock:
            rows = self._db.execute(sql).fetchall()
        return [dict(r) for r in rows]

    # -- organize / publish -------------------------------------------------

    def organize(self, sheet: str) -> Dict[str, Any]:
        """Deliver the latest confirmed revision at call start to the orig dir.

        The export is built from the immutable revision-0 base plus committed
        deltas up to the pinned revision, so concurrent handoffs (which keep
        mutating the private live copies) do not affect the delivery.
        """
        sheet = self._check_sheet(sheet)
        lock = self._publish_locks[sheet]
        if not lock.acquire(blocking=False):
            raise PublishConflict(
                f"图幅 {sheet} 正在整理中，请等待本次整理完成",
                details={"sheet": sheet},
            )
        try:
            return self._organize_locked(sheet)
        finally:
            lock.release()

    def _organize_locked(self, sheet: str) -> Dict[str, Any]:
        # Pin the latest CONFIRMED revision at the start of this organize.
        rev = self.head_revision
        job_id = "pub-" + uuid.uuid4().hex[:12]
        now = time.time()
        orig = self.source_orig if sheet == SHEET_SOURCE else self.target_orig
        parent = orig.parent
        staging = parent / f".{orig.name}.stage-{job_id}"
        backup = parent / f".{orig.name}.bak-{job_id}"
        with self._db_lock:
            self._db.execute(
                "INSERT INTO publish_jobs(job_id, sheet, revision, status, orig_path, "
                "staging_path, backup_path, created_at, updated_at) "
                "VALUES(?,?,?,'building',?,?,?,?,?)",
                (job_id, sheet, rev, str(orig), str(staging), str(backup), now, now),
            )
            self._db.commit()

        try:
            self._build_publish_tree(sheet, rev, staging, job_id)
            if self.build_hook is not None:
                self.build_hook(sheet, rev)
            _fault("publish_built")

            with self._db_lock:
                self._db.execute(
                    "UPDATE publish_jobs SET status='swapping', updated_at=? WHERE job_id=?",
                    (time.time(), job_id),
                )
                self._db.commit()

            # Atomic directory swap on the same filesystem as the orig dir.
            if backup.exists():
                shutil.rmtree(backup, ignore_errors=True)
            os.rename(orig, backup)
            _fault("publish_after_first_rename")
            os.rename(staging, orig)
            _fault("publish_after_second_rename")
            _fsync_dir(parent)
            shutil.rmtree(backup, ignore_errors=True)
            _fsync_dir(parent)
            _fault("publish_after_swap")

            finished = time.time()
            with self._db_lock:
                self._db.execute("BEGIN IMMEDIATE")
                try:
                    self._db.execute(
                        "INSERT INTO publishes(sheet, delivered_revision, job_id, dir, "
                        "updated_at) VALUES(?,?,?,?,?) "
                        "ON CONFLICT(sheet) DO UPDATE SET delivered_revision=excluded."
                        "delivered_revision, job_id=excluded.job_id, dir=excluded.dir, "
                        "updated_at=excluded.updated_at",
                        (sheet, rev, job_id, str(orig), finished),
                    )
                    self._db.execute(
                        "UPDATE publish_jobs SET status='done', finished_at=?, "
                        "updated_at=? WHERE job_id=?",
                        (finished, finished, job_id),
                    )
                    self._db.execute("COMMIT")
                except Exception:
                    try:
                        self._db.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                    raise
            log.info("organize sheet=%s delivered revision %s -> %s (job %s)",
                     sheet, rev, orig, job_id)
            return {
                "ok": True,
                "sheet": sheet,
                "revision": rev,
                "rev": rev,
                "version": rev,
                "delivered_revision": rev,
                "job_id": job_id,
                "dir": str(orig),
                "completed_at": finished,
            }
        except PairError:
            self._mark_publish_interrupted(job_id, str(exc_info_message()))
            raise
        except Exception as e:  # noqa: BLE001
            log.exception("organize failed for sheet %s", sheet)
            self._mark_publish_interrupted(job_id, f"{type(e).__name__}: {e}")
            # Best-effort cleanup of a staging tree we own.
            shutil.rmtree(staging, ignore_errors=True)
            raise PairError(f"整理图幅 {sheet} 失败: {e}", code="publish_failed",
                            status_code=500) from e

    def _mark_publish_interrupted(self, job_id: str, error: str) -> None:
        try:
            with self._db_lock:
                self._db.execute(
                    "UPDATE publish_jobs SET status='interrupted', error=?, "
                    "updated_at=?, finished_at=? WHERE job_id=?",
                    (error[:1000], time.time(), time.time(), job_id),
                )
                self._db.commit()
        except Exception:  # noqa: BLE001
            log.exception("could not mark publish job %s interrupted", job_id)

    def _build_publish_tree(self, sheet: str, rev: int, staging: Path,
                            job_id: str) -> None:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
        # Start from the immutable revision-0 byte copy so metadata, chunks,
        # compressor and filters are exactly those of the existing array.
        shutil.copytree(self.base_dir / sheet, staging)
        import zarr
        za = zarr.open(str(staging), mode="r+")
        data = self.base_arrays[sheet][:]  # full revision-0 grid
        with self._db_lock:
            deltas = self._db.execute(
                "SELECT row, col, new_value FROM deltas WHERE sheet=? AND revision<=? "
                "ORDER BY revision ASC, id ASC",
                (sheet, rev),
            ).fetchall()
        for d in deltas:
            data[int(d["row"]), int(d["col"])] = np_int(int(d["new_value"]))
        za[:] = data
        # Ensure all chunk writes are durable before the swap.
        _fsync_dir(staging)
        write_publish_marker(staging, {
            "pair_id": self.pair_id,
            "sheet": sheet,
            "revision": rev,
            "job_id": job_id,
            "format": "zarr-v2-int32",
            "fill_value": self.fill_value,
            "delivered_at": time.time(),
        })

    def list_publish_jobs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._db_lock:
            rows = self._db.execute(
                "SELECT job_id, sheet, revision, status, error, created_at, "
                "updated_at, finished_at FROM publish_jobs ORDER BY rowid DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
        return [dict(r) for r in rows]

    # -- crash recovery of publish swaps -----------------------------------

    def _recover_publish_jobs(self) -> None:
        with self._db_lock:
            rows = self._db.execute(
                "SELECT * FROM publish_jobs WHERE status IN ('building','swapping') "
                "ORDER BY rowid"
            ).fetchall()
        for row in rows:
            job_id = row["job_id"]
            sheet = row["sheet"]
            rev = int(row["revision"])
            orig = Path(row["orig_path"])
            staging = Path(row["staging_path"]) if row["staging_path"] else None
            backup = Path(row["backup_path"]) if row["backup_path"] else None
            try:
                self._recover_one_publish(job_id, sheet, rev, orig, staging, backup)
            except Exception:  # noqa: BLE001
                log.exception("publish recovery failed for job %s", job_id)

    def _recover_one_publish(self, job_id, sheet, rev, orig: Path,
                            staging: Optional[Path], backup: Optional[Path]) -> None:
        orig_is_array = (orig / ".zarray").is_file()
        stage_is_array = bool(staging and (staging / ".zarray").is_file())
        backup_exists = bool(backup and backup.exists())
        # Only a marker INSIDE orig proves the swapped tree is in place; the
        # staging marker must never be used for that conclusion.
        orig_marker = read_publish_marker(orig) if orig_is_array else None

        new_in_place = (
            orig_is_array and orig_marker is not None
            and orig_marker.get("job_id") == job_id
            and int(orig_marker.get("revision", -1)) == rev
        )
        if new_in_place:
            # Second rename (staging -> orig) completed; only cleanup + DB finalize.
            if backup_exists:
                shutil.rmtree(backup, ignore_errors=True)
            if staging and staging.exists() and staging != orig:
                shutil.rmtree(staging, ignore_errors=True)
            _fsync_dir(orig.parent)
            self._finalize_publish_recovery(sheet, rev, job_id, str(orig))
            log.info("recovered publish %s: new revision %s already in place", job_id, rev)
            return

        if (not orig.exists()) and staging and stage_is_array:
            # Crashed between orig->backup and staging->orig: finish forward.
            os.rename(staging, orig)
            _fsync_dir(orig.parent)
            if backup_exists:
                shutil.rmtree(backup, ignore_errors=True)
            _fsync_dir(orig.parent)
            self._finalize_publish_recovery(sheet, rev, job_id, str(orig))
            log.info("recovered publish %s: completed pending rename to rev %s",
                     job_id, rev)
            return

        if orig_is_array and backup_exists and not (staging and staging.exists()):
            # Second rename happened (staging is gone) but the marker in orig
            # does not match this job: roll the previous delivery back.
            shutil.rmtree(orig, ignore_errors=True)
            os.rename(backup, orig)
            _fsync_dir(orig.parent)
            self._mark_publish_interrupted(job_id, "recovered by rolling back partial swap")
            return

        # Build phase or pre-swap crash: discard staging; ensure old orig exists.
        if staging and staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
        if (not orig.exists()) and backup_exists:
            os.rename(backup, orig)
            _fsync_dir(orig.parent)
        if backup_exists and orig_is_array:
            # Old orig untouched (backup is a stale duplicate from a rename that
            # ... normally impossible; remove it).
            shutil.rmtree(backup, ignore_errors=True)
        self._mark_publish_interrupted(job_id, "interrupted before swap; previous delivery kept")
        log.info("recovered publish %s: kept previous delivery for %s", job_id, sheet)

    def _finalize_publish_recovery(self, sheet: str, rev: int, job_id: str,
                                   orig_dir: str) -> None:
        now = time.time()
        with self._db_lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "INSERT INTO publishes(sheet, delivered_revision, job_id, dir, "
                    "updated_at) VALUES(?,?,?,?,?) "
                    "ON CONFLICT(sheet) DO UPDATE SET delivered_revision=excluded."
                    "delivered_revision, job_id=excluded.job_id, dir=excluded.dir, "
                    "updated_at=excluded.updated_at",
                    (sheet, rev, job_id, orig_dir, now),
                )
                self._db.execute(
                    "UPDATE publish_jobs SET status='done', finished_at=?, "
                    "updated_at=? WHERE job_id=?",
                    (now, now, job_id),
                )
                self._db.execute("COMMIT")
            except Exception:
                try:
                    self._db.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise


def exc_info_message() -> str:
    import sys
    return repr(sys.exc_info()[1])


def np_int(value: int):
    """Return a numpy int32 scalar (numpy is a declared runtime dependency)."""
    import numpy as np
    return np.int32(value)


# ---------------------------------------------------------------------------
# Convenience aliases / factory for integrations that prefer other names
# ---------------------------------------------------------------------------


def open_pair(*, source_dir: "str | Path", target_dir: "str | Path",
              state_dir: "str | Path", pair_id: str = "elev-pair",
              host: str = "127.0.0.1", port: int = 8090) -> "PairService":
    """Open (or reopen) the managed pair; see :class:`PairService`."""
    return PairService.open(pair_id=pair_id, source_dir=source_dir,
                            target_dir=target_dir, state_dir=state_dir,
                            host=host, port=port)


#: Alternative class names for the same pair manager.
PairHandoffService = PairService
PairRasterService = PairService
PairManager = PairService
HandoffPair = PairService
PairSheets = PairService

