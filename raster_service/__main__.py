"""Command line entry point: ``python -m raster_service serve [options]``."""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import os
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
                                description="Zarr raster services (Redis switch + paired local handoff)")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run the HTTP raster service (Redis switch)")
    s.add_argument("--config", default=None,
                   help="path to JSON config (default: $RASTER_SERVICE_CONFIG or "
                        "/workspace/raster_service.json)")
    s.add_argument("--host", default=None, help="bind host (config default 0.0.0.0)")
    s.add_argument("--port", type=int, default=None, help="bind port (config default 8080)")
    s.add_argument("--verbose", action="store_true")

    pr = sub.add_parser("pair-serve",
                        help="run the paired local Zarr v2 sheet handoff service")
    pr.add_argument("--config", default=None,
                    help="pair JSON config (flat pair document or a config with a "
                         "'pair' section)")
    pr.add_argument("--pair-id", default="elev-pair")
    pr.add_argument("--source-dir", default=None,
                    help="待交接图幅 existing local Zarr v2 array directory")
    pr.add_argument("--target-dir", default=None,
                    help="正式图幅 existing local Zarr v2 array directory")
    pr.add_argument("--state-dir", default=None,
                    help="durable service state directory (journal, live copies)")
    pr.add_argument("--host", default=None)
    pr.add_argument("--port", type=int, default=None)
    pr.add_argument("--verbose", action="store_true")

    sub.add_parser("version", help="print versions of key components")
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if args.cmd == "version":
        import numpy
        import redis
        import zarr
        import numcodecs
        from . import __version__ as pkg_version
        print(f"raster_service {pkg_version}")
        print(f"python {sys.version.split()[0]}")
        print(f"zarr {zarr.__version__} at {Path(zarr.__file__).parent}")
        print(f"numpy {numpy.__version__}")
        print(f"numcodecs {numcodecs.__version__}")
        print(f"redis-py {redis.__version__}")
        return 0

    logging.basicConfig(
        level=logging.DEBUG if getattr(args, "verbose", False) else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    if args.cmd == "pair-serve":
        from .pair import PairConfig
        from .pair_server import serve_pair
        if args.config:
            cfg = PairConfig.from_dict(json.loads(Path(args.config).read_text(encoding="utf-8")))
            # Explicit CLI flags override the config file.
            if args.host:
                cfg = dataclasses.replace(cfg, host=args.host)
            if args.port:
                cfg = dataclasses.replace(cfg, port=args.port)
            serve_pair(cfg)
            return 0
        if not (args.source_dir and args.target_dir and args.state_dir):
            print("pair-serve requires --config or "
                  "--source-dir/--target-dir/--state-dir", file=sys.stderr)
            return 2
        cfg = PairConfig(
            pair_id=args.pair_id,
            source_dir=args.source_dir,
            target_dir=args.target_dir,
            state_dir=args.state_dir,
            host=args.host or "127.0.0.1",
            port=args.port or int(os.environ.get("RASTER_PAIR_PORT", "8090")),
        )
        serve_pair(cfg)
        return 0

    config_store = ConfigStore(args.config)
    cfg: ServiceConfig = config_store.get()
    host = args.host or cfg.host
    port = args.port or cfg.port
    # Optional paired local-Zarr handoff section in the same config file.
    pair_config = None
    if cfg.path and Path(cfg.path).exists():
        try:
            raw = json.loads(Path(cfg.path).read_text(encoding="utf-8"))
            if isinstance(raw, dict) and (
                raw.get("pair")
                or (raw.get("source_dir") and raw.get("target_dir")
                    and raw.get("state_dir"))
            ):
                # Either {"pair": {...}} or a flat PairConfig document.
                pair_config = raw
        except (OSError, json.JSONDecodeError):
            pair_config = None
    serve(host=host, port=port, config=cfg, config_store=config_store,
          pair_config=pair_config)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
