"""HTTP frontend for :class:`raster_service.pair.PairService`.

JSON-over-HTTP, stdlib only (plus the pair engine).  It provides:

* :class:`PairHTTPHandler` / :func:`build_pair_server` -- a standalone server
  started by ``python -m raster_service pair-serve`` or
  ``python -m raster_service.pair_server``;
* :class:`PairRoutesMixin` -- the same routes as a mixin that can be combined
  with the legacy Redis-switch :class:`raster_service.server.RasterHTTPHandler`
  so ``python -m raster_service serve --config pair-config.json`` (with a
  ``"pair"`` section) serves both APIs on one port;
* :func:`build_combined_server` for that integration.

Primary endpoints (all request/response bodies are JSON)::

    GET  /health
    GET  /api/v1/pair                         pair status / revisions
    POST /api/v1/pair/handoffs               numbered rectangle handoff
    GET  /api/v1/pair/orders/{order_id}      order status / receipt
    POST /api/v1/pair/snapshots              claim pinned read-only snapshot
    GET  /api/v1/pair/snapshot/point         snapshot coordinate read
                                             (?sheet=source|target&row=&col=,
                                             credential via Authorization
                                             Bearer / X-Snapshot-Token / token)
    GET  /api/v1/pair/snapshots/{sid}        snapshot metadata
    GET  /api/v1/pair/snapshots/{sid}/points/{sheet}/{row}/{col}
    DELETE /api/v1/pair/snapshots/{sid}       release (token credential)
    POST /api/v1/pair/snapshots/{sid}/release
    POST /api/v1/pair/sheets/{sheet}/organize   整理 / publish one sheet
    GET  /api/v1/pair/sheets/{sheet}/published  latest delivered revision
    GET  /api/v1/pair/sheets/{sheet}/point?row=&col= current live value
    GET  /api/v1/pair/sheets/{sheet}/rectangle?...
    GET  /api/v1/pair/publishes              per-sheet delivery state

Several path aliases (``/api/v1/pairs/{pair_id}/...``, ``/publish``,
``/deliver``, ...) are accepted so the API is easy to integrate with.
"""

from __future__ import annotations

import json
import logging
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import parse_qs, unquote, urlparse

from .pair import (
    PairConfig,
    PairError,
    PairService,
    SnapshotNotFound,
    normalize_handoff,
)

log = logging.getLogger("raster_service.pair_server")

MAX_BODY_BYTES = 8 << 20

_SHEET = r"(?P<sheet>source|target|pending|official|待交接|正式)"

_ROUTES_GET = [
    (re.compile(r"^/health$"), "health"),
    (re.compile(r"^/(?:api/v1/)?pair/?$"), "status"),
    (re.compile(r"^/api/v1/pairs/?$"), "status"),
    (re.compile(r"^/api/v1/pairs/(?P<pid>[^/]+)/?$"), "status"),
    (re.compile(r"^/api/v1/pair/orders/(?P<oid>[^/]+)$"), "order"),
    (re.compile(r"^/api/v1/pairs/(?P<pid>[^/]+)/orders/(?P<oid>[^/]+)$"), "order"),
    (re.compile(r"^/api/v1/pair/snapshots$"), "snapshots_list"),
    (re.compile(r"^/api/v1/pair/snapshots/(?P<sid>[^/]+)/points/"
                r"(?P<sheet>source|target|pending|official)/(?P<row>-?\d+)/(?P<col>-?\d+)$"),
     "snapshot_point_path"),
    (re.compile(r"^/api/v1/pair/snapshots/(?P<sid>[^/]+)/read$"),
     "snapshot_read_subpath"),
    (re.compile(r"^/api/v1/pair/snapshots/(?P<sid>[^/]+)$"), "snapshot_info"),
    (re.compile(r"^/api/v1/pair/snapshot/point$"), "snapshot_point_query"),
    (re.compile(r"^/api/v1/snapshots/point$"), "snapshot_point_query"),
    (re.compile(r"^/api/v1/pair/sheets/" + _SHEET + r"/point/(?P<row>-?\d+)/(?P<col>-?\d+)$"),
     "live_point_path"),
    (re.compile(r"^/api/v1/pair/sheets/" + _SHEET + r"/point$"), "live_point_query"),
    (re.compile(r"^/api/v1/sheets/" + _SHEET + r"/point$"), "live_point_query"),
    (re.compile(r"^/api/v1/pair/sheets/" + _SHEET + r"/rectangle$"), "live_rect"),
    (re.compile(r"^/api/v1/pair/sheets/" + _SHEET +
                r"/(?:published|published-revision|revision)$"), "published"),
    (re.compile(r"^/api/v1/pair/sheets/" + _SHEET + r"/published$"), "published"),
    (re.compile(r"^/api/v1/pair/publishes$"), "publishes"),
    (re.compile(r"^/api/v1/pair/jobs$"), "jobs"),
]

_ROUTES_POST = [
    (re.compile(r"^/api/v1/pair/handoffs$"), "handoff"),
    (re.compile(r"^/api/v1/pair/handoff$"), "handoff"),
    (re.compile(r"^/api/v1/pairs/(?P<pid>[^/]+)/handoffs$"), "handoff"),
    (re.compile(r"^/api/v1/handoffs$"), "handoff"),
    (re.compile(r"^/api/v1/handoff$"), "handoff"),
    (re.compile(r"^/api/v1/pair/handover$"), "handoff"),
    (re.compile(r"^/api/v1/pair/snapshots$"), "snapshot_claim"),
    (re.compile(r"^/api/v1/snapshots$"), "snapshot_claim"),
    (re.compile(r"^/api/v1/pairs/(?P<pid>[^/]+)/snapshots$"), "snapshot_claim"),
    (re.compile(r"^/api/v1/pair/snapshots/read$"), "snapshot_read_post"),
    (re.compile(r"^/api/v1/pair/snapshots/(?P<sid>[^/]+)/release$"), "snapshot_release"),
    (re.compile(r"^/api/v1/pair/sheets/" + _SHEET +
                r"/(?:organize|publish|deliver|zhengli|整理)$"), "organize"),
    (re.compile(r"^/api/v1/sheets/" + _SHEET +
                r"/(?:organize|publish|deliver)$"), "organize"),
    (re.compile(r"^/api/v1/pair/(?:organize|publish)$"), "organize_body"),
]

_ROUTES_DELETE = [
    (re.compile(r"^/api/v1/pair/snapshots/(?P<sid>[^/]+)$"), "snapshot_delete"),
]

_SHEET_ALIASES = {
    "source": "source", "pending": "source", "待交接": "source",
    "target": "target", "official": "target", "正式": "target",
}


def normalize_sheet(name: str) -> str:
    if name in _SHEET_ALIASES:
        return _SHEET_ALIASES[name]
    return _SHEET_ALIASES.get(str(name).strip().lower(), str(name))


class PairRoutesMixin:
    """Route table + handlers for the pair API.  The host handler must provide
    ``service`` (a :class:`PairService`) and ``_send_json(status, payload)``."""

    service: PairService = None  # type: ignore[assignment]
    #: When mixed into the legacy server, its own /health also reports pair.
    pair_handle_health = True

    # -- pair-specific helpers (namespaced to avoid clashes) ---------------

    def _pair_query(self) -> Dict[str, str]:
        q = parse_qs(urlparse(self.path).query)
        return {k: v[0] for k, v in q.items()}

    def _pair_read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > MAX_BODY_BYTES:
            raise PairError("request body too large", code="body_too_large",
                            status_code=413)
        raw = self.rfile.read(length)
        if not raw:
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            raise PairError(f"invalid JSON body: {e}", code="bad_json",
                            status_code=400) from e
        if not isinstance(data, dict):
            raise PairError("JSON body must be an object", code="bad_request",
                            status_code=400)
        return data

    def _pair_token(self, query: Dict[str, str],
                     body: Optional[Dict[str, Any]] = None) -> Optional[str]:
        auth = self.headers.get("Authorization", "")
        if auth.startswith("Bearer "):
            return auth[7:].strip() or None
        for header in ("X-Snapshot-Token", "X-Credential", "X-Auth-Token", "X-Token"):
            val = self.headers.get(header)
            if val:
                return val.strip()
        for key in ("token", "credential", "snapshot_token", "key"):
            if query.get(key):
                return query[key].strip()
        if body:
            if isinstance(body.get("token"), str):
                return body["token"].strip()
            if isinstance(body.get("credential"), str):
                return body["credential"].strip()
        return None

    @staticmethod
    def _pair_int(query: Dict[str, str], key: str) -> int:
        if key not in query:
            raise PairError(f"missing query parameter '{key}'", code="bad_request",
                            status_code=400)
        try:
            return int(query[key])
        except ValueError as e:
            raise PairError(f"query parameter '{key}' must be an integer",
                            code="bad_request", status_code=400) from e

    def _pair_root(self) -> None:
        self._send_json(200, {
            "service": "raster-pair-service",
            "version": "1.0.0",
            "description": "Paired local int32 Zarr v2 sheet handoff with "
                           "revisions, pinned snapshots and per-sheet organize",
            "endpoints": [
                "GET  /health",
                "GET  /api/v1/pair",
                "POST /api/v1/pair/handoffs",
                "GET  /api/v1/pair/orders/{order_id}",
                "POST /api/v1/pair/snapshots",
                "GET  /api/v1/pair/snapshot/point?sheet=&row=&col=",
                "DELETE /api/v1/pair/snapshots/{snapshot_id}",
                "POST /api/v1/pair/sheets/{source|target}/organize",
                "GET  /api/v1/pair/sheets/{sheet}/published",
                "GET  /api/v1/pair/sheets/{sheet}/point?row=&col=",
            ],
        })

    # -- dispatch entry point ----------------------------------------------

    def dispatch_pair(self, method: str) -> bool:
        """Handle the request if it matches a pair route.

        Returns ``True`` when the request was handled (including a pair error
        response), ``False`` when no pair route matches so the host handler can
        fall back to its own routing.
        """
        try:
            parsed = urlparse(self.path)
            path = unquote(parsed.path).rstrip("/") or "/"
            if path in ("/", "/api", "/api/v1"):
                self._pair_root()
                return True
            if path == "/health" and not self.pair_handle_health:
                return False
            routes = {"GET": _ROUTES_GET, "POST": _ROUTES_POST,
                      "DELETE": _ROUTES_DELETE}.get(method, [])
            for regex, name in routes:
                m = regex.match(path)
                if m:
                    self._pair_route(name, m.groupdict(), method)
                    return True
            return False
        except PairError as e:
            self._send_json(e.status_code, e.to_dict())
            return True
        except (BrokenPipeError, ConnectionResetError):
            return True
        except Exception as e:  # noqa: BLE001
            log.exception("unhandled pair error handling %s %s", method, self.path)
            try:
                self._send_json(500, {"error": f"internal error: {type(e).__name__}: {e}",
                                      "code": "internal"})
            except Exception:  # noqa: BLE001
                pass
            return True

    # -- route handlers -----------------------------------------------------

    def _pair_route(self, name: str, kwargs: Dict[str, str], method: str) -> None:
        svc: PairService = self.service
        query = self._pair_query()
        body: Dict[str, Any] = {}
        if method == "POST" and name in (
                "handoff", "snapshot_claim", "snapshot_read_post",
                "snapshot_release", "organize", "organize_body"):
            body = self._pair_read_json_body()

        if name == "health":
            st = svc.status()
            self._send_json(200, {"status": "ok", "service": "raster-pair-service",
                                  "pair_id": st["pair_id"],
                                  "head_revision": st["head_revision"],
                                  "sheets": {
                                      k: {"published_revision": v["published_revision"],
                                          "shape": v["shape"]}
                                      for k, v in st["sheets"].items()}})
        elif name == "status":
            self._send_json(200, {"pair": svc.status()})
        elif name == "order":
            self._send_json(200, {"order": svc.get_order(kwargs["oid"])})
        elif name == "handoff":
            req = normalize_handoff(body)
            receipt = svc.handoff(req)
            # Always 200 for a successfully processed order; the body carries
            # ``idempotent`` so resends are distinguishable.
            self._send_json(200, receipt)
        elif name == "snapshot_claim":
            snap = svc.claim_snapshot(label=body.get("label") if body else None)
            self._send_json(200, snap)
        elif name == "snapshots_list":
            include = query.get("include_released", "0") in ("1", "true", "yes")
            self._send_json(200, {"snapshots": svc.list_snapshots(include)})
        elif name == "snapshot_info":
            token = self._pair_token(query, body)
            info = svc.snapshot_info(token=token, snapshot_id=kwargs["sid"])
            self._send_json(200, {"snapshot": info})
        elif name == "snapshot_point_query":
            token = self._pair_token(query, body)
            sheet = normalize_sheet(query.get("sheet", ""))
            row = self._pair_int(query, "row")
            col = self._pair_int(query, "col")
            self._send_json(200, svc.snapshot_read(token, sheet, row, col))
        elif name == "snapshot_point_path":
            token = self._pair_token(query, body)
            sheet = normalize_sheet(kwargs["sheet"])
            out = svc.snapshot_read(token, sheet, int(kwargs["row"]), int(kwargs["col"]))
            self._send_json(200, out)
        elif name == "snapshot_read_subpath":
            token = self._pair_token(query, body)
            sheet = normalize_sheet(query.get("sheet", ""))
            row = self._pair_int(query, "row")
            col = self._pair_int(query, "col")
            out = svc.snapshot_read(token, sheet, row, col)
            out["snapshot_id_path"] = kwargs["sid"]
            self._send_json(200, out)
        elif name == "snapshot_read_post":
            token = body.get("token") or body.get("credential") or self._pair_token(query, body)
            sheet = normalize_sheet(str(body.get("sheet") or query.get("sheet") or ""))
            row = int(body["row"]) if "row" in body else self._pair_int(query, "row")
            col = int(body["col"]) if "col" in body else self._pair_int(query, "col")
            self._send_json(200, svc.snapshot_read(token, sheet, row, col))
        elif name == "snapshot_release":
            token = body.get("token") or body.get("credential") or self._pair_token(query, body)
            self._send_json(200, svc.release_snapshot(token or ""))
        elif name == "snapshot_delete":
            token = self._pair_token(query, None)
            if not token:
                raise SnapshotNotFound("释放快照需要凭据 token")
            self._send_json(200, svc.release_snapshot(token))
        elif name == "organize":
            sheet = normalize_sheet(kwargs["sheet"])
            result = svc.organize(sheet)
            self._send_json(200, {"ok": True, "publish": result})
        elif name == "organize_body":
            raw_sheet = (body.get("sheet") or body.get("sheet_id") or body.get("name")
                         or body.get("图幅") or body.get("sheet_name"))
            if not raw_sheet:
                raise PairError("organize body must contain 'sheet' "
                                "(source|target)", code="bad_request", status_code=400)
            sheet = normalize_sheet(str(raw_sheet))
            result = svc.organize(sheet)
            self._send_json(200, {"ok": True, "publish": result})
        elif name == "published":
            sheet = normalize_sheet(kwargs["sheet"])
            orig = svc.source_orig if sheet == "source" else svc.target_orig
            self._send_json(200, {"sheet": sheet,
                                 "published_revision": svc.published_revision(sheet),
                                 "dir": str(orig)})
        elif name == "publishes":
            st = svc.status()
            self._send_json(200, {"publishes": {
                s: {"sheet": s,
                    "published_revision": st["sheets"][s]["published_revision"],
                    "dir": st["sheets"][s]["orig_dir"]}
                for s in ("source", "target")}})
        elif name == "jobs":
            self._send_json(200, {"jobs": svc.list_publish_jobs()})
        elif name == "live_point_query":
            sheet = normalize_sheet(kwargs["sheet"])
            row = self._pair_int(query, "row")
            col = self._pair_int(query, "col")
            self._send_json(200, {"sheet": sheet, "row": row, "col": col,
                                  "value": svc.read_current(sheet, row, col)})
        elif name == "live_point_path":
            sheet = normalize_sheet(kwargs["sheet"])
            self._send_json(200, {"sheet": sheet, "row": int(kwargs["row"]),
                                  "col": int(kwargs["col"]),
                                  "value": svc.read_current(
                                      sheet, int(kwargs["row"]), int(kwargs["col"]))})
        elif name == "live_rect":
            sheet = normalize_sheet(kwargs["sheet"])
            r0 = self._pair_int(query, "r0")
            c0 = self._pair_int(query, "c0")
            r1 = self._pair_int(query, "r1")
            c1 = self._pair_int(query, "c1")
            grid = svc.read_rectangle(sheet, r0, c0, r1, c1)
            self._send_json(200, {"sheet": sheet, "rect": [r0, c0, r1, c1],
                                  "values": grid})
        else:  # pragma: no cover - defensive
            self._send_json(404, {"error": f"unknown pair route {name}",
                                  "code": "not_found"})


class PairHTTPHandler(PairRoutesMixin, BaseHTTPRequestHandler):
    server_version = "PairRasterService/1.0"

    def log_message(self, fmt: str, *args: Any) -> None:
        log.info("%s - %s", self.address_string(), fmt % args)

    def _send_json(self, status: int, payload: Dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        if not self.dispatch_pair("GET"):
            self._send_json(404, {"error": f"no route for GET {urlparse(self.path).path}",
                                  "code": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        if not self.dispatch_pair("POST"):
            self._send_json(404, {"error": f"no route for POST {urlparse(self.path).path}",
                                  "code": "not_found"})

    def do_DELETE(self) -> None:  # noqa: N802
        if not self.dispatch_pair("DELETE"):
            self._send_json(404, {"error": f"no route for DELETE {urlparse(self.path).path}",
                                  "code": "not_found"})


def build_pair_server(host: str, port: int, service: PairService) -> ThreadingHTTPServer:
    handler = type("BoundPairHTTPHandler", (PairHTTPHandler,), {"service": service})
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    return httpd


def build_combined_server(host: str, port: int, engine: Any,
                          pair_service: PairService) -> ThreadingHTTPServer:
    """One HTTP server hosting both the legacy Redis-switch API and pair API."""
    from .server import RasterHTTPHandler

    class CombinedHandler(PairRoutesMixin, RasterHTTPHandler):
        service = pair_service
        pair_handle_health = False

        def do_GET(self) -> None:  # noqa: N802
            if self.dispatch_pair("GET"):
                return
            RasterHTTPHandler._dispatch(self, "GET")

        def do_POST(self) -> None:  # noqa: N802
            if self.dispatch_pair("POST"):
                return
            RasterHTTPHandler._dispatch(self, "POST")

        def do_PUT(self) -> None:  # noqa: N802
            RasterHTTPHandler._dispatch(self, "PUT")

        def do_DELETE(self) -> None:  # noqa: N802
            if self.dispatch_pair("DELETE"):
                return
            RasterHTTPHandler._dispatch(self, "DELETE")

    handler = type("BoundCombinedHandler", (CombinedHandler,), {"engine": engine})
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    return httpd


def serve_pair(config: PairConfig | str | Path | Dict[str, Any]) -> None:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    service = PairService.from_config(config)
    cfg = service.config
    httpd = build_pair_server(cfg.host, cfg.port, service)
    log.info("pair raster service '%s' listening on http://%s:%d "
             "(source=%s, target=%s, state=%s)",
             service.pair_id, cfg.host, cfg.port, service.source_orig,
             service.target_orig, service.state_dir)
    try:
        httpd.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        httpd.shutdown()
        httpd.server_close()
        service.close()


def main(argv: Optional[list[str]] = None) -> int:
    import argparse
    p = argparse.ArgumentParser(prog="python -m raster_service.pair_server",
                                description="Paired Zarr v2 sheet handoff service")
    p.add_argument("--config", default=None, help="pair JSON config file")
    p.add_argument("--pair-id", default="elev-pair")
    p.add_argument("--source-dir", default=None, help="待交接图幅 Zarr v2 目录")
    p.add_argument("--target-dir", default=None, help="正式图幅 Zarr v2 目录")
    p.add_argument("--state-dir", default=None, help="service state directory")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8090)
    args = p.parse_args(argv)
    if args.config:
        serve_pair(Path(args.config))
        return 0
    if not (args.source_dir and args.target_dir and args.state_dir):
        p.error("either --config or --source-dir/--target-dir/--state-dir is required")
    cfg = PairConfig(pair_id=args.pair_id, source_dir=args.source_dir,
                     target_dir=args.target_dir, state_dir=args.state_dir,
                     host=args.host, port=args.port)
    serve_pair(cfg)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
