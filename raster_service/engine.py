"""Core raster engine: point I/O plus the online switch/rechunk state machine.

Consistency protocol (why a switch can never lose a confirmed write)
--------------------------------------------------------------------

Every managed point write, for a given array, is serialized by one per-array
``RLock`` and performs two steps atomically with respect to other managed
operations:

1. write the int32 value into the *active* Zarr array (the old Redis during a
   switch, the new Redis after cutover);
2. append a ``WriteRec(seq, row, col, value)`` to the in-memory journal.

The switch worker runs in a background thread and never blocks request threads:

* **connecting** -- polls the target Redis with short timeouts until it is
  reachable. A 10 s target outage only delays this phase; request traffic keeps
  hitting the healthy old Redis.
* **copying** -- creates the target array with the new chunks and copies the
  raster at *target-chunk coordinate windows* (never by Redis key name, so
  equal chunk numbers in the two stores cannot be confused with different
  coordinate ranges). Concurrent writes to the source may race individual
  reads; the journal repairs that.
* **draining** -- replays journal entries produced since the switch started
  onto the target in sequence order. Replaying a write that the bulk copy also
  captured is idempotent because entries are applied in write order.
* **cutting_over** -- under the same per-array lock used by every request,
  replays the tiny journal tail, runs a deterministic coordinate spot-check
  against both handles, and atomically swaps the active array handle from old
  to new. No write can be acknowledged between the last old-array write and
  the journal tail replay.
* **done** -- reports progress, replay accounting and the spot-check result via
  the status endpoint. The bundled ``scripts/run_e2e.py`` performs the
  authoritative full-grid comparison after quiescing its load.

After ``done`` all reads and writes are served by the new Redis; the old Redis
can be decommissioned.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

import numpy as np
import zarr
from zarr.storage import RedisStore

from .config import ArrayConfig, ConfigStore
from .redisutil import make_redis_store

log = logging.getLogger("raster_service.engine")

INT32_MIN = -(2 ** 31)
INT32_MAX = 2 ** 31 - 1


class RasterError(Exception):
    """Base class for expected, client-visible service errors."""

    status_code = 400
    code = "raster_error"

    def __init__(self, message: str, *, code: Optional[str] = None):
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code

    def to_dict(self) -> Dict[str, Any]:
        return {"error": self.message, "code": self.code}


class BadRequest(RasterError):
    status_code = 400
    code = "bad_request"


class ArrayNotFound(RasterError):
    status_code = 404
    code = "array_not_found"


class Conflict(RasterError):
    status_code = 409
    code = "conflict"


class BackendUnavailable(RasterError):
    status_code = 502
    code = "backend_unavailable"


@dataclass
class WriteRec:
    seq: int
    row: int
    col: int
    value: int

    def to_dict(self) -> Dict[str, Any]:
        return {"seq": self.seq, "row": self.row, "col": self.col, "value": self.value}


@dataclass
class MigrationJob:
    id: str
    array_id: str
    target_url: str
    target_prefix: str
    target_chunks: List[int]
    start_seq: int
    state: str = "connecting"
    created_at: float = field(default_factory=time.time)
    finished_at: Optional[float] = None
    total_chunks: int = 0
    copied_chunks: int = 0
    replayed: int = 0
    last_replayed_seq: int = 0
    cutover_seq: int = 0
    last_error: Optional[str] = None
    error: Optional[str] = None
    verified: Optional[bool] = None
    warnings: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        progress = None
        if self.total_chunks:
            progress = round(self.copied_chunks / self.total_chunks, 4)
        return {
            "job_id": self.id,
            "array_id": self.array_id,
            "state": self.state,
            "target_redis_url": self.target_url,
            "target_prefix": self.target_prefix,
            "target_chunks": list(self.target_chunks),
            "total_chunks": self.total_chunks,
            "copied_chunks": self.copied_chunks,
            "progress": progress,
            "journal_replayed": self.replayed,
            "verified": self.verified,
            "warnings": list(self.warnings),
            "last_error": self.last_error,
            "error": self.error,
            "created_at": self.created_at,
            "finished_at": self.finished_at,
        }


def _jsonable_scalar(v: Any) -> Any:
    if v is None:
        return None
    if hasattr(v, "item"):
        try:
            return v.item()
        except Exception:
            return str(v)
    return v


def array_meta(array_id: str, arr: zarr.Array, extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    meta: Dict[str, Any] = {
        "id": array_id,
        "zarr_format": int(getattr(arr, "_version", 2) or 2),
        "shape": [int(x) for x in arr.shape],
        "chunks": [int(x) for x in arr.chunks],
        "dtype": str(arr.dtype),
        "fill_value": _jsonable_scalar(arr.fill_value),
        "compressor": arr.compressor.codec_id if getattr(arr, "compressor", None) else None,
        "filters": [f.codec_id for f in (getattr(arr, "filters", None) or [])],
    }
    if extra:
        meta.update(extra)
    return meta


@dataclass
class ArrayRuntime:
    array_id: str
    redis_url: str
    prefix: str
    store: RedisStore
    arr: zarr.Array
    lock: threading.RLock = field(default_factory=threading.RLock)
    log: List[WriteRec] = field(default_factory=list)
    next_seq: int = 1
    state: str = "serving_old"  # serving_old | migrating | serving_new
    active_backend: str = "old"  # old | new
    migration: Optional[MigrationJob] = None
    old_store: Optional[RedisStore] = None
    old_arr: Optional[zarr.Array] = None
    meta: Dict[str, Any] = field(default_factory=dict)

    def latest_seq(self) -> int:
        return self.next_seq - 1


class RasterEngine:
    """Owns all managed arrays and serializes their point mutations."""

    def __init__(self, config_store: Optional[ConfigStore] = None):
        self.config_store = config_store
        self._runtimes: Dict[str, ArrayRuntime] = {}
        self._registry_lock = threading.RLock()
        self._workers: List[threading.Thread] = []

    # ------------------------------------------------------------------ config

    def load_configured_arrays(self) -> List[str]:
        """Register every array declared in the config file at startup."""
        if self.config_store is None:
            return []
        cfg = self.config_store.get()
        registered: List[str] = []
        for ac in cfg.arrays:
            try:
                self.register_array(ac.id, ac.redis_url, prefix=ac.prefix)
                registered.append(ac.id)
            except Exception:
                log.exception("failed to register configured array %s", ac.id)
        return registered

    def reload_config(self) -> Dict[str, Any]:
        if self.config_store is None:
            raise RasterError("service was started without a config file", code="no_config")
        cfg = self.config_store.reload()
        added: List[str] = []
        for ac in cfg.arrays:
            with self._registry_lock:
                if ac.id not in self._runtimes:
                    try:
                        self.register_array(ac.id, ac.redis_url, prefix=ac.prefix)
                        added.append(ac.id)
                    except Exception:
                        log.exception("reload: failed to register %s", ac.id)
        return {"config": self.config_store.snapshot(), "added": added}

    # ------------------------------------------------------------- registration

    def register_array(
        self,
        array_id: str,
        redis_url: str,
        prefix: Optional[str] = None,
        *,
        create: bool = False,
        shape: Optional[List[int]] = None,
        chunks: Optional[List[int]] = None,
        dtype: str = "int32",
        fill_value: Any = None,
    ) -> Dict[str, Any]:
        if not array_id or not isinstance(array_id, str) or "/" in array_id:
            raise BadRequest("array id must be a non-empty string without '/'")
        prefix = prefix or array_id
        with self._registry_lock:
            existing = self._runtimes.get(array_id)
            if existing is not None:
                if existing.redis_url == redis_url and existing.prefix == prefix:
                    return self.describe_array(array_id)
                raise Conflict(
                    f"array {array_id!r} is already registered at "
                    f"{existing.redis_url!r} (use the switch API to move it)"
                )

            try:
                store = make_redis_store(redis_url, prefix)
                store.client.ping()
            except Exception as e:  # redis connection failure
                raise BackendUnavailable(f"cannot connect to Redis {redis_url}: {e!r}") from e

            try:
                if create:
                    if not shape or not chunks:
                        raise BadRequest("creating an array requires shape and chunks")
                    shape_t = tuple(int(x) for x in shape)
                    chunks_t = tuple(int(x) for x in chunks)
                    dt = np.dtype(dtype)
                    if dt != np.dtype("int32"):
                        raise BadRequest("this service only manages int32 elevation arrays")
                    arr = zarr.open(
                        store,
                        mode="w",
                        shape=shape_t,
                        chunks=chunks_t,
                        dtype=dt,
                        fill_value=fill_value,
                    )
                else:
                    try:
                        arr = zarr.open(store, mode="r+")
                    except Exception as e:
                        raise ArrayNotFound(
                            f"no readable Zarr v2 array {array_id!r} at {redis_url} "
                            f"with prefix {prefix!r}: {e!r}"
                        ) from e
                    if str(arr.dtype) != "int32":
                        raise BadRequest(
                            f"array {array_id!r} has dtype {arr.dtype}; this service "
                            "manages int32 elevation arrays only"
                        )
            except RasterError:
                raise
            except Exception as e:
                raise RasterError(f"cannot open Zarr array: {e!r}") from e

            rt = ArrayRuntime(
                array_id=array_id,
                redis_url=redis_url,
                prefix=prefix,
                store=store,
                arr=arr,
                meta=array_meta(array_id, arr, {"state": "serving_old",
                                                "active_backend": "old"}),
            )
            self._runtimes[array_id] = rt
            log.info("registered array %s shape=%s chunks=%s at %s prefix=%s",
                     array_id, arr.shape, arr.chunks, redis_url, prefix)
            if self.config_store is not None:
                try:
                    self.config_store.update_array(
                        ArrayConfig(id=array_id, redis_url=redis_url, prefix=prefix),
                        persist=True,
                    )
                except Exception:
                    log.exception("could not persist registration to config")
            return self.describe_array(array_id)

    def _runtime(self, array_id: str) -> ArrayRuntime:
        rt = self._runtimes.get(array_id)
        if rt is None:
            raise ArrayNotFound(f"unknown array id {array_id!r}; register it first")
        return rt

    def list_arrays(self) -> List[Dict[str, Any]]:
        with self._registry_lock:
            return [self.describe_array(aid) for aid in sorted(self._runtimes)]

    def describe_array(self, array_id: str) -> Dict[str, Any]:
        rt = self._runtime(array_id)
        with rt.lock:
            meta = dict(rt.meta)
            meta["state"] = rt.state
            meta["active_backend"] = rt.active_backend
            meta["redis_url"] = rt.redis_url
            meta["prefix"] = rt.prefix
            meta["journal_size"] = len(rt.log)
            if rt.migration is not None:
                meta["switch"] = rt.migration.to_dict()
            return meta

    # ------------------------------------------------------------- point I/O

    @staticmethod
    def _validate_coord(rt: ArrayRuntime, row: int, col: int) -> None:
        shape = rt.meta["shape"]
        if not isinstance(row, int) or not isinstance(col, int):
            raise BadRequest("row and col must be integers")
        if row < 0 or row >= shape[0] or col < 0 or col >= shape[1]:
            raise BadRequest(
                f"coordinate ({row},{col}) out of range for shape {tuple(shape)}"
            )

    def read_point(self, array_id: str, row: int, col: int) -> int:
        rt = self._runtime(array_id)
        self._validate_coord(rt, row, col)
        with rt.lock:
            arr = rt.arr
            try:
                value = arr[int(row), int(col)]
            except Exception as e:
                raise BackendUnavailable(f"read failed: {e!r}") from e
            return int(value)

    def write_point(self, array_id: str, row: int, col: int, value: Any) -> Dict[str, Any]:
        rt = self._runtime(array_id)
        self._validate_coord(rt, row, col)
        if isinstance(value, bool) or not isinstance(value, int):
            # Accept numeric strings? Keep the API strict but coerce real ints.
            if isinstance(value, str):
                try:
                    value = int(value)
                except ValueError:
                    raise BadRequest("value must be an int32 integer")
            else:
                try:
                    value = int(value)
                except (TypeError, ValueError):
                    raise BadRequest("value must be an int32 integer")
        if not (INT32_MIN <= value <= INT32_MAX):
            raise BadRequest(
                f"value {value} is outside int32 range [{INT32_MIN}, {INT32_MAX}]"
            )
        with rt.lock:
            arr = rt.arr
            try:
                # The lock makes the chunk read-modify-write atomic across all
                # managed writers (important when two coordinates share a chunk
                # after the rechunk).
                arr[int(row), int(col)] = np.int32(value)
            except Exception as e:
                raise BackendUnavailable(f"write failed: {e!r}") from e
            rec = WriteRec(seq=rt.next_seq, row=int(row), col=int(col), value=int(value))
            rt.next_seq += 1
            rt.log.append(rec)
            return {
                "array": array_id,
                "row": rec.row,
                "col": rec.col,
                "value": rec.value,
                "seq": rec.seq,
                "state": rt.state,
            }

    # --------------------------------------------------------------- switching

    def start_switch(
        self,
        array_id: str,
        target_redis_url: str,
        target_chunks: List[int],
        target_prefix: Optional[str] = None,
    ) -> MigrationJob:
        rt = self._runtime(array_id)
        if not target_redis_url or "://" not in target_redis_url:
            raise BadRequest("target_redis_url must be a redis:// URL")
        try:
            tc = [int(x) for x in target_chunks]
        except (TypeError, ValueError):
            raise BadRequest("target_chunks must be two positive integers [rows, cols]")
        if len(tc) != 2 or any(c <= 0 for c in tc):
            raise BadRequest("target_chunks must be exactly [chunk_rows, chunk_cols] > 0")
        shape = rt.meta["shape"]
        if tc[0] > shape[0] or tc[1] > shape[1]:
            raise BadRequest(
                f"target_chunks {tc} must not exceed array shape {shape}"
            )
        target_prefix = target_prefix or array_id

        with rt.lock:
            if rt.state == "serving_new":
                raise Conflict(
                    "array has already been switched to the new Redis; this "
                    "service performs a single one-way switch per array"
                )
            job = rt.migration
            if job is not None and job.state not in ("failed",):
                # Idempotent start: the same operator retry returns the running job.
                if (job.target_url == target_redis_url
                        and job.target_prefix == target_prefix
                        and list(job.target_chunks) == tc):
                    return job
                raise Conflict(
                    f"a switch job {job.id} is already active (state={job.state}); "
                    "wait for it or use its status endpoint"
                )
            job = MigrationJob(
                id=uuid.uuid4().hex[:12],
                array_id=array_id,
                target_url=target_redis_url,
                target_prefix=target_prefix,
                target_chunks=tc,
                start_seq=rt.latest_seq(),
                last_replayed_seq=rt.latest_seq(),
            )
            rt.migration = job
            rt.state = "migrating"
            worker = threading.Thread(
                target=self._migration_worker,
                args=(rt, job),
                name=f"switch-{array_id}-{job.id}",
                daemon=True,
            )
            self._workers.append(worker)
            worker.start()
            log.info("switch %s started for %s -> %s chunks=%s (start_seq=%d)",
                     job.id, array_id, target_redis_url, tc, job.start_seq)
            return job

    def switch_status(self, array_id: str) -> Dict[str, Any]:
        rt = self._runtime(array_id)
        with rt.lock:
            if rt.migration is None:
                return {"array_id": array_id, "state": "none"}
            return rt.migration.to_dict()

    # ------------------------------------------------------- migration worker

    def _migration_worker(self, rt: ArrayRuntime, job: MigrationJob) -> None:
        try:
            target_store = self._connect_target(rt, job)
            job.state = "copying"
            src = rt.arr  # active old array; request traffic keeps using it

            # The task only covers a one-way switch onto a Redis that has no
            # same-named array yet; fail loudly instead of overwriting metadata.
            if target_store.client.exists(target_store._key(".zarray")):
                raise Conflict(
                    f"target Redis {job.target_url} prefix {job.target_prefix!r} "
                    "already contains a .zarray; refusing to overwrite"
                )

            tgt = zarr.open(
                target_store,
                mode="w",
                shape=tuple(rt.meta["shape"]),
                chunks=tuple(job.target_chunks),
                dtype=np.dtype(rt.meta["dtype"]),
                fill_value=rt.meta["fill_value"],
                compressor=src.compressor,
                filters=getattr(src, "filters", None),
            )

            # Preserve user attributes as ordinary Zarr v2 metadata too.
            try:
                zattrs = src.store[".zattrs"]
                if zattrs is not None:
                    target_store[".zattrs"] = zattrs
            except KeyError:
                pass

            self._bulk_copy(rt, job, src, tgt)
            self._drain_journal_rounds(rt, job, tgt)
            self._final_cutover(rt, job, target_store, tgt)
            self._persist_after_switch(rt, job)
            job.state = "done"
            job.finished_at = time.time()
            log.info("switch %s for %s completed (copied %d/%d chunks, replayed %d, "
                     "spot-verified=%s)", job.id, rt.array_id, job.copied_chunks,
                     job.total_chunks, job.replayed, job.verified)
        except Exception as e:
            log.exception("switch %s for %s failed", job.id, rt.array_id)
            job.state = "failed"
            job.error = f"{type(e).__name__}: {e}"
            job.finished_at = time.time()
            # Serving remains on the old array; clear the migrating flag only
            # if this job is still the current one so a future retry can start.
            with rt.lock:
                if rt.migration is job and rt.state == "migrating":
                    rt.state = "serving_old"

    def _connect_target(self, rt: ArrayRuntime, job: MigrationJob) -> RedisStore:
        """Poll the target until reachable; survives an arbitrary outage."""
        job.state = "connecting"
        attempt = 0
        while True:
            attempt += 1
            try:
                store = make_redis_store(
                    job.target_url,
                    job.target_prefix,
                    socket_timeout=2.0,
                    connect_timeout=1.5,
                )
                store.client.ping()
                if attempt > 1:
                    log.info("switch %s: target reachable after %d attempts",
                             job.id, attempt)
                job.last_error = None
                return store
            except Exception as e:
                job.last_error = f"attempt {attempt}: {type(e).__name__}: {e!r}"
                log.warning("switch %s: target not reachable: %s", job.id, job.last_error)
                time.sleep(1.0)

    def _source_chunk_coords(self, src: zarr.Array) -> set:
        """Return the set of existing source chunk coordinate tuples.

        Using the store key listing (rather than copying keys verbatim) gives
        coordinate truth and is independent of the '.'/'/' separator.
        """
        coords = set()
        try:
            keys = src.store.keylist()
        except Exception:
            return coords
        for key in keys:
            if key.startswith("."):
                continue
            parts = key.replace("/", ".").split(".")
            if len(parts) >= 2 and all(p.lstrip("-").isdigit() for p in parts[:2]):
                coords.add((int(parts[0]), int(parts[1])))
        return coords

    def _bulk_copy(self, rt: ArrayRuntime, job: MigrationJob,
                   src: zarr.Array, tgt: zarr.Array) -> None:
        """Copy coordinate windows at target chunk granularity with rechunk.

        Only target windows that overlap at least one *physically present*
        source chunk are written, so entirely unfilled blocks stay absent in
        the target and Zarr reproduces the fill value for them.
        """
        shape = rt.meta["shape"]
        src_chunks = tuple(int(x) for x in src.chunks)
        tgt_chunks = tuple(job.target_chunks)
        ntr = (shape[0] + tgt_chunks[0] - 1) // tgt_chunks[0]
        ntc = (shape[1] + tgt_chunks[1] - 1) // tgt_chunks[1]
        job.total_chunks = ntr * ntc
        existing = self._source_chunk_coords(src)
        log.info("switch %s: bulk copy %dx%d target chunks; source has %d chunk keys",
                 job.id, ntr, ntc, len(existing))

        copied = 0
        for tr in range(ntr):
            rs = tr * tgt_chunks[0]
            re = min(rs + tgt_chunks[0], shape[0])
            for tc in range(ntc):
                cs = tc * tgt_chunks[1]
                ce = min(cs + tgt_chunks[1], shape[1])

                cr0 = rs // src_chunks[0]
                cr1 = (re - 1) // src_chunks[0]
                cc0 = cs // src_chunks[1]
                cc1 = (ce - 1) // src_chunks[1]
                overlaps_data = any(
                    (cr, cc) in existing
                    for cr in range(cr0, cr1 + 1)
                    for cc in range(cc0, cc1 + 1)
                )
                if overlaps_data:
                    # Coordinate-based copy: zarr reads the (possibly multiple)
                    # source chunks and assembles exactly this target window.
                    block = np.asarray(src[rs:re, cs:ce])
                    tgt[rs:re, cs:ce] = block
                copied += 1
                job.copied_chunks = copied
                if copied % 500 == 0:
                    log.info("switch %s: copied %d/%d chunks", job.id, copied,
                             job.total_chunks)

    def _replay_entries(self, tgt: zarr.Array, entries: List[WriteRec]) -> int:
        n = 0
        for rec in entries:
            tgt[int(rec.row), int(rec.col)] = np.int32(rec.value)
            n += 1
        return n

    def _drain_journal_rounds(self, rt: ArrayRuntime, job: MigrationJob,
                             tgt: zarr.Array) -> None:
        """Replay journal entries in rounds until the log stops growing.

        These rounds touch only the target array (request writes still go to
        the old active array), so no engine lock is needed for target RMW
        serialization -- the worker is the sole target writer here.
        """
        job.state = "draining"
        last = job.last_replayed_seq
        while True:
            with rt.lock:
                cur = rt.latest_seq()
                entries = [e for e in rt.log if last < e.seq <= cur]
            if not entries:
                break
            self._replay_entries(tgt, entries)
            last = entries[-1].seq
            job.last_replayed_seq = last
            job.replayed += len(entries)

    def _final_cutover(self, rt: ArrayRuntime, job: MigrationJob,
                       target_store: RedisStore, tgt: zarr.Array) -> None:
        """Drain the tail, spot-verify under the write lock, flip the handle.

        The whole critical section runs under ``rt.lock`` -- the same lock every
        request point write/read takes -- so no managed mutation can interleave
        with the tail replay, the verification samples or the handle swap.
        """
        job.state = "cutting_over"
        with rt.lock:
            # Every request write takes rt.lock across its old-array mutation
            # and journal append, so holding the lock here makes the tail drain
            # and the handle flip linearizable with respect to all writes.
            tail = [e for e in rt.log if e.seq > job.last_replayed_seq]
            self._replay_entries(tgt, tail)
            job.replayed += len(tail)
            if tail:
                job.last_replayed_seq = tail[-1].seq
            job.cutover_seq = rt.latest_seq()

            # Replay accounting invariant: every journal entry created since the
            # switch started must have been applied exactly once.
            expected_replayed = job.cutover_seq - job.start_seq
            if job.replayed != expected_replayed:
                job.warnings.append(
                    f"journal replay count {job.replayed} != expected "
                    f"{expected_replayed}")

            # Bounded coordinate-level verification of the migrated array while
            # both handles represent the same cutover state and no writer can
            # move either array. The end-to-end script additionally performs a
            # full 16.8M-element comparison after quiescing its load.
            mismatches = self._spot_check_locked(
                rt.arr, tgt, rt.meta["shape"],
                src_chunks=rt.meta.get("chunks"), tgt_chunks=job.target_chunks)
            job.verified = not mismatches
            if mismatches:
                job.warnings.append(
                    f"cutover spot check mismatches: {mismatches[:8]}")
                log.error("switch %s cutover spot check failures: %s", job.id,
                          mismatches[:8])
                raise RasterError(
                    f"cutover verification failed at {len(mismatches)} sampled "
                    f"coordinates: {mismatches[:3]}", code="cutover_verify_failed")

            # Flip the serving handle. From this instant on, every managed read
            # and write uses the new Redis / new chunks.
            rt.old_store = rt.store
            rt.old_arr = rt.arr
            rt.store = target_store
            rt.arr = tgt
            rt.redis_url = job.target_url
            rt.prefix = job.target_prefix
            rt.active_backend = "new"
            rt.state = "serving_new"
            rt.meta = array_meta(rt.array_id, tgt, {
                "state": "serving_new",
                "active_backend": "new",
            })

    @staticmethod
    def _spot_check_coords(shape: Tuple[int, int],
                           src_chunks: Optional[List[int]] = None,
                           tgt_chunks: Optional[List[int]] = None) -> List[Tuple[int, int]]:
        """Deterministic sample: corners, chunk borders of both layouts, LCG."""
        rows, cols = int(shape[0]), int(shape[1])
        coords = {
            (0, 0), (0, cols - 1), (rows - 1, 0), (rows - 1, cols - 1),
            (rows // 2, cols // 2), (max(0, rows // 2 - 1), cols // 2 + 1),
        }

        def add(r: Any, c: Any) -> None:
            coords.add((max(0, min(int(r), rows - 1)),
                        max(0, min(int(c), cols - 1))))

        # Coordinates on chunk borders for both the old and new chunk layouts.
        for chunks in (src_chunks, tgt_chunks):
            if not chunks:
                continue
            ch_r, ch_c = int(chunks[0]), int(chunks[1])
            for r in (ch_r - 1, ch_r, rows - 1 - (rows % ch_r)):
                add(r, cols // 2)
            for c in (ch_c - 1, ch_c, cols - 1 - (cols % ch_c)):
                add(rows // 2, c)

        # Deterministic LCG spread across the whole grid (always in range).
        state = 0x12345678
        for _ in range(160):
            state = (state * 1103515245 + 12345) & 0x7FFFFFFF
            r = state % rows
            state = (state * 1103515245 + 12345) & 0x7FFFFFFF
            c = state % cols
            coords.add((r, c))
        return sorted(coords)

    def _spot_check_locked(self, old_arr: zarr.Array, new_arr: zarr.Array,
                           shape: Tuple[int, int],
                           src_chunks: Optional[List[int]] = None,
                           tgt_chunks: Optional[List[int]] = None
                           ) -> List[Tuple[int, int, int, int]]:
        mismatches: List[Tuple[int, int, int, int]] = []
        for r, c in self._spot_check_coords(shape, src_chunks, tgt_chunks):
            ov = int(old_arr[r, c])
            nv = int(new_arr[r, c])
            if ov != nv:
                mismatches.append((r, c, ov, nv))
        return mismatches

    def _persist_after_switch(self, rt: ArrayRuntime, job: MigrationJob) -> None:
        if self.config_store is not None:
            try:
                self.config_store.update_array(
                    ArrayConfig(id=rt.array_id,
                                redis_url=job.target_url,
                                prefix=job.target_prefix),
                    persist=True,
                )
            except Exception:
                log.exception("failed to persist switched endpoint config")

    # ------------------------------------------------------------- lifecycle

    def shutdown(self) -> None:
        # Worker threads are daemons; nothing to flush because every write is
        # acknowledged only after the Redis mutation and journal append.
        log.info("RasterEngine shutting down")
