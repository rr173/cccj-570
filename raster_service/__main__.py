"""Command line entry point: ``python -m raster_service serve [options]``."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

# Make the bundled Zarr v2 source tree (repository root containing ./zarr)
# importable regardless of the caller's working directory.
_WORKSPACE = Path(__file__).resolve().parent.parent
if (_WORKSPACE / "zarr" / "__init__.py").exists() and str(_WORKSPACE) not in sys.path:
    sys.path.insert(0, str(_WORKSPACE))

from .config import ConfigStore, ServiceConfig  # noqa: E402
from .server import serve  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m raster_service",
                                description="Online Zarr-on-Redis raster switch service")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run the HTTP raster service")
    s.add_argument("--config", default=None,
                   help="path to JSON config (default: $RASTER_SERVICE_CONFIG or "
                        "/workspace/raster_service.json)")
    s.add_argument("--host", default=None, help="bind host (config default 0.0.0.0)")
    s.add_argument("--port", type=int, default=None, help="bind port (config default 8080)")
    s.add_argument("--verbose", action="store_true")

    sub.add_parser("version", help="print versions of key components")
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if args.cmd == "version":
        import numpy
        import redis
        import zarr
        import numcodecs
        print(f"raster_service 1.0.0")
        print(f"python {sys.version.split()[0]}")
        print(f"zarr {zarr.__version__} at {Path(zarr.__file__).parent}")
        print(f"numpy {numpy.__version__}")
        print(f"numcodecs {numcodecs.__version__}")
        print(f"redis-py {redis.__version__}")
        return 0

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config_store = ConfigStore(args.config)
    cfg: ServiceConfig = config_store.get()
    host = args.host or cfg.host
    port = args.port or cfg.port
    serve(host=host, port=port, config=cfg, config_store=config_store)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
