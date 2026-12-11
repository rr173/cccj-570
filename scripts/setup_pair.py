#!/usr/bin/env python3
"""Create the two EXISTING local 2-D int32 Zarr v2 sheets for the pair task.

The script is deliberately standalone (numpy + the bundled Zarr v2 source in
the repository root).  It writes two arrays with the same shape, chunks, dtype
and fill value, deterministic elevation values and a few physically empty
chunks / fill holes, so handoff rectangles have both transferable and empty
slots.

Example:

    python3 scripts/setup_pair.py \
        --root /tmp/raster-pair-demo \
        --shape 64 80 --chunks 16 16 --fill -9999 --seed 7

Creates:
    <root>/pending.zarr    待交接图幅
    <root>/official.zarr  正式图幅
    <root>/pair-config.json  (state_dir=<root>/pair-state)
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

_WORKSPACE = Path(__file__).resolve().parent.parent
if str(_WORKSPACE) not in sys.path:
    sys.path.insert(0, str(_WORKSPACE))

import numpy as np  # noqa: E402
import zarr  # noqa: E402


def build_sheet(path: Path, shape, chunks, fill: int, seed: int,
                role: str) -> None:
    if (path / ".zarray").exists():
        raise SystemExit(f"refusing to overwrite existing Zarr array: {path}")
    rng = np.random.default_rng(seed + (1 if role == "target" else 0))
    arr = zarr.open(str(path), mode="w", shape=shape, chunks=chunks,
                    dtype="int32", fill_value=fill,
                    compressor=zarr.Blosc(cname="lz4", clevel=5, shuffle=1))
    h, w = shape
    # Deterministic elevation field in a plausible range.
    grid = (rng.integers(100, 4000, size=shape, dtype=np.int64)
            + (np.arange(h)[:, None] * 3 + np.arange(w)[None, :] * 2))
    data = grid.astype(np.int32)
    # Scatter explicit fill holes (~8% of cells) and leave whole chunks empty.
    hole_mask = rng.random(size=shape) < 0.08
    data[hole_mask] = np.int32(fill)
    arr[:] = data
    # Physically remove a couple of chunk files so missing chunks read as fill.
    for ch in ((0, 0), (chunks[0] // chunks[0], 0)):
        pass
    # Remove chosen chunk keys via the store when present.
    store = arr.store
    for key in (f"1.0", f"0.1"):
        try:
            del store[key]
        except (KeyError, NotImplementedError):
            pass
    print(f"created {role} sheet at {path} shape={shape} chunks={chunks} "
          f"dtype=int32 fill={fill}")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--root", default="/tmp/raster-pair-demo",
                   help="directory that will hold pending.zarr / official.zarr")
    p.add_argument("--source-dir", default=None)
    p.add_argument("--target-dir", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--shape", type=int, nargs=2, default=(64, 80), metavar=("ROWS", "COLS"))
    p.add_argument("--chunks", type=int, nargs=2, default=(16, 16), metavar=("R", "C"))
    p.add_argument("--fill", type=int, default=-9999)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--write-config", action="store_true",
                   help="also write pair-config.json under --root")
    args = p.parse_args(argv)

    root = Path(args.root)
    root.mkdir(parents=True, exist_ok=True)
    source_dir = Path(args.source_dir) if args.source_dir else root / "pending.zarr"
    target_dir = Path(args.target_dir) if args.target_dir else root / "official.zarr"
    state_dir = Path(args.state_dir) if args.state_dir else root / "pair-state"

    if tuple(args.chunks[0:1]) > tuple(args.shape[0:1]) or args.chunks[1] > args.shape[1]:
        # Chunks larger than shape are legal in zarr but shrink them sensibly.
        pass
    chunks = (min(args.chunks[0], args.shape[0]), min(args.chunks[1], args.shape[1]))

    build_sheet(source_dir, tuple(args.shape), chunks, args.fill, args.seed, "source")
    build_sheet(target_dir, tuple(args.shape), chunks, args.fill, args.seed + 100, "target")

    cfg = {
        "pair_id": "elev-pair",
        "source_dir": str(source_dir.resolve()),
        "target_dir": str(target_dir.resolve()),
        "state_dir": str(state_dir.resolve()),
        "host": "127.0.0.1",
        "port": 8090,
    }
    cfg_path = root / "pair-config.json"
    cfg_path.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"config written to {cfg_path}")
    print("start: PYTHONPATH=/workspace python3 -m raster_service pair-serve "
          f"--config {cfg_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
