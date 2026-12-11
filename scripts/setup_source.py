#!/usr/bin/env python3
"""Create the representative source Zarr v2 array on a Redis instance.

Usage:
    python scripts/setup_source.py --redis-url redis://127.0.0.1:16379/0 \
        --prefix elev [--workdir /tmp/raster-e2e]

The array is 4097x4099 int32, source chunks 32x128, fill value -9999, with a
deterministic elevation field and a set of physically absent blocks (the
"未填块" of the task). Safe to run repeatedly: an existing array is replaced.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parent.parent
if str(WORKSPACE) not in sys.path:
    sys.path.insert(0, str(WORKSPACE))

import numpy as np  # noqa: E402
import zarr  # noqa: E402
from zarr.storage import RedisStore  # noqa: E402

from raster_service.scenario import (  # noqa: E402
    ARRAY_ID,
    DTYPE,
    FILL_VALUE,
    SHAPE,
    SOURCE_CHUNKS,
    elevation_block,
    missing_source_chunks,
)
from raster_service.redisutil import parse_redis_url  # noqa: E402


def build_source(redis_url: str, prefix: str = ARRAY_ID,
                 replace: bool = True) -> zarr.Array:
    kwargs = parse_redis_url(redis_url)
    kwargs.setdefault("socket_timeout", 10.0)
    kwargs.setdefault("socket_connect_timeout", 5.0)
    store = RedisStore(prefix=prefix, **kwargs)
    store.client.ping()

    if replace:
        # Remove any previous namespace so the setup is idempotent.
        for key in store.keylist():
            del store[key]

    arr = zarr.open(
        store,
        mode="w",
        shape=SHAPE,
        chunks=SOURCE_CHUNKS,
        dtype=np.dtype(DTYPE),
        fill_value=FILL_VALUE,
    )
    arr.attrs.update({
        "station": "survey-station-01",
        "grid": "elevation",
        "units": "metres",
        "source_chunks": list(SOURCE_CHUNKS),
        "note": "representative online-switch load",
    })

    missing = missing_source_chunks()
    ncr = (SHAPE[0] + SOURCE_CHUNKS[0] - 1) // SOURCE_CHUNKS[0]
    ncc = (SHAPE[1] + SOURCE_CHUNKS[1] - 1) // SOURCE_CHUNKS[1]
    written = 0
    for cr in range(ncr):
        r0 = cr * SOURCE_CHUNKS[0]
        r1 = min(r0 + SOURCE_CHUNKS[0], SHAPE[0])
        for cc in range(ncc):
            if (cr, cc) in missing:
                continue  # leave the chunk key absent -> fill value on read
            c0 = cc * SOURCE_CHUNKS[1]
            c1 = min(c0 + SOURCE_CHUNKS[1], SHAPE[1])
            arr[r0:r1, c0:c1] = elevation_block(r0, r1, c0, c1)
            written += 1

    # Metadata sanity report.
    zarray = json.loads(store[".zarray"])
    print(f"source array ready at {redis_url} prefix={prefix!r}")
    print(f"  .zarray chunks={zarray['chunks']} shape={zarray['shape']} "
          f"dtype={zarray['dtype']} fill_value={zarray.get('fill_value')}")
    print(f"  source chunk blocks written={written}, absent blocks={len(missing)}")
    print(f"  total Redis keys={len(store.keylist())}")
    return arr


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--redis-url", default="redis://127.0.0.1:16379/0")
    p.add_argument("--prefix", default=ARRAY_ID)
    p.add_argument("--keep", action="store_true",
                   help="do not delete an existing namespace first")
    args = p.parse_args(argv)
    build_source(args.redis_url, args.prefix, replace=not args.keep)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
