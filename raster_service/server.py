"""Threaded HTTP frontend for :class:`raster_service.engine.RasterEngine`.

The API is JSON over HTTP and deliberately small -- every request addresses one
array id and one coordinate (or administers one switch)::

    GET  /health
    GET  /api/v1/arrays                         list managed arrays
    PUT  /api/v1/arrays/{id}                    register/open an existing array
                                                (or create with "create": true)
    GET  /api/v1/arrays/{id}                    metadata + switch status
    GET  /api/v1/arrays/{id}/point?row=&col=    read one int32 value
    GET  /api/v1/arrays/{id}/point/{row}/{col}  same, path form
    PUT  /api/v1/arrays/{id}/point/{row}/{col}  write {"value": int}
    POST /api/v1/arrays/{id}/point              write {"row","col","value"}
    POST /api/v1/arrays/{id}/switch             {"target_redis_url",
                                                 "target_chunks":[r,c],
                                                 "target_prefix"?}
    GET  /api/v1/arrays/{id}/switch             switch job status
    POST /admin/reload                          reload config file
    GET  /admin/config                          effective config

Clients always use the same service base URL and array id; the engine decides
which Redis generation serves each request.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional
from urllib.parse import parse_qs, urlparse

from .config import ConfigStore, ServiceConfig
from .engine import RasterEngine, RasterError

log = logging.getLogger("raster_service.server")

MAX_BODY_BYTES = 1 << 20  # 1 MiB; point payloads are tiny

_ROUTE_POINT_PATH = re.compile(r"^/api/v1/arrays/(?P<aid>[^/]+)/point/(?P<row>-?\d+)/(?P<col>-?\d+)$")
_ROUTE_ARRAY_PATH = re.compile(r"^/api/v1/arrays/(?P<aid>[^/]+)$")
_ROUTE_SWITCH_PATH = re.compile(r"^/api/v1/arrays/(?P<aid>[^/]+)/switch$")
_ROUTE_POINT_COLLECTION = re.compile(r"^/api/v1/arrays/(?P<aid>[^/]+)/point$")


class RasterHTTPHandler(BaseHTTPRequestHandler):
    server_version = "RasterService/1.0"
    engine: RasterEngine = None  # type: ignore[assignment]  # set by build_server

    # ------------------------------------------------------------------ utils

    def log_message(self, fmt: str, *args: Any) -> None:
        log.info("%s - %s", self.address_string(), fmt % args)

    def _send_json(self, status: int, payload: Dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, exc: RasterError) -> None:
        self._send_json(exc.status_code, exc.to_dict())

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > MAX_BODY_BYTES:
            raise RasterError("request body too large", code="body_too_large")
        raw = self.rfile.read(length)
        if not raw:
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            raise RasterError(f"invalid JSON body: {e}") from e
        if not isinstance(data, dict):
            raise RasterError("JSON body must be an object")
        return data

    def _query(self) -> Dict[str, str]:
        q = parse_qs(urlparse(self.path).query)
        return {k: v[0] for k, v in q.items()}

    def _coord_from_query(self) -> tuple[int, int]:
        q = self._query()
        if "row" not in q or "col" not in q:
            raise RasterError("query parameters 'row' and 'col' are required")
        try:
            return int(q["row"]), int(q["col"])
        except ValueError as e:
            raise RasterError("row and col must be integers") from e

    # ------------------------------------------------------------------ dispatch

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_PUT(self) -> None:  # noqa: N802
        self._dispatch("PUT")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    def _dispatch(self, method: str) -> None:
        try:
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            if path == "/health":
                self._handle_health()
            elif path == "/" or path == "/api":
                self._handle_root()
            elif path == "/admin/config" and method == "GET":
                self._handle_admin_config()
            elif path == "/admin/reload" and method == "POST":
                self._handle_admin_reload()
            elif (m := _ROUTE_ARRAY_PATH.match(path)):
                self._handle_array(method, m.group("aid"))
            elif (m := _ROUTE_POINT_PATH.match(path)):
                self._handle_point_path(method, m.group("aid"),
                                        int(m.group("row")), int(m.group("col")))
            elif (m := _ROUTE_POINT_COLLECTION.match(path)):
                self._handle_point_collection(method, m.group("aid"))
            elif (m := _ROUTE_SWITCH_PATH.match(path)):
                self._handle_switch(method, m.group("aid"))
            else:
                self._send_json(404, {"error": f"no route for {method} {path}",
                                       "code": "not_found"})
        except RasterError as e:
            self._send_error(e)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:  # noqa: BLE001 - never leak a raw 500 to clients
            log.exception("unhandled error handling %s %s", method, self.path)
            try:
                self._send_json(500, {"error": f"internal error: {type(e).__name__}: {e}",
                                      "code": "internal"})
            except Exception:
                pass

    # ------------------------------------------------------------------ handlers

    def _handle_root(self) -> None:
        self._send_json(200, {
            "service": "raster-service",
            "version": "1.0.0",
            "endpoints": [
                "GET /health",
                "PUT /api/v1/arrays/{id}",
                "GET /api/v1/arrays/{id}",
                "GET /api/v1/arrays/{id}/point?row=&col=",
                "PUT /api/v1/arrays/{id}/point/{row}/{col}",
                "POST /api/v1/arrays/{id}/point",
                "POST /api/v1/arrays/{id}/switch",
                "GET /api/v1/arrays/{id}/switch",
                "POST /admin/reload",
                "GET /admin/config",
            ],
        })

    def _handle_health(self) -> None:
        arrays = {}
        for meta in self.engine.list_arrays():
            arrays[meta["id"]] = {
                "state": meta.get("state"),
                "active_backend": meta.get("active_backend"),
                "shape": meta.get("shape"),
                "chunks": meta.get("chunks"),
            }
        payload: Dict[str, Any] = {"status": "ok", "arrays": arrays}
        pair = getattr(self, "service", None)
        if pair is not None:
            try:
                st = pair.status()
                payload["pair"] = {
                    "pair_id": st["pair_id"],
                    "head_revision": st["head_revision"],
                    "sheets": {k: {"published_revision": v["published_revision"],
                                   "shape": v["shape"]}
                               for k, v in st["sheets"].items()},
                    "snapshots_active": st["snapshots_active"],
                }
            except Exception:  # noqa: BLE001
                log.exception("pair health summary failed")
        self._send_json(200, payload)

    def _handle_admin_config(self) -> None:
        if self.engine.config_store is None:
            self._send_json(200, {"config": None, "note": "started without config file"})
            return
        self._send_json(200, {"config": self.engine.config_store.snapshot()})

    def _handle_admin_reload(self) -> None:
        result = self.engine.reload_config()
        self._send_json(200, {"status": "reloaded", **result})

    def _handle_array(self, method: str, aid: str) -> None:
        if method == "GET":
            self._send_json(200, {"array": self.engine.describe_array(aid)})
            return
        if method == "PUT":
            body = self._read_json_body()
            meta = self.engine.register_array(
                aid,
                redis_url=str(body.get("redis_url") or ""),
                prefix=body.get("prefix"),
                create=bool(body.get("create", False)),
                shape=body.get("shape"),
                chunks=body.get("chunks"),
                dtype=str(body.get("dtype", "int32")),
                fill_value=body.get("fill_value"),
            )
            self._send_json(200, {"array": meta})
            return
        if method == "DELETE":
            self._send_json(405, {"error": "array deletion is not supported",
                                  "code": "method_not_allowed"})
            return
        self._send_json(405, {"error": f"method {method} not allowed here",
                              "code": "method_not_allowed"})

    def _handle_point_path(self, method: str, aid: str, row: int, col: int) -> None:
        if method == "GET":
            value = self.engine.read_point(aid, row, col)
            self._send_json(200, {"array": aid, "row": row, "col": col, "value": value})
            return
        if method == "PUT":
            body = self._read_json_body()
            if "value" not in body:
                raise RasterError("body must contain 'value'")
            result = self.engine.write_point(aid, row, col, body["value"])
            self._send_json(200, {"ok": True, "write": result})
            return
        self._send_json(405, {"error": f"method {method} not allowed",
                              "code": "method_not_allowed"})

    def _handle_point_collection(self, method: str, aid: str) -> None:
        if method == "GET":
            row, col = self._coord_from_query()
            value = self.engine.read_point(aid, row, col)
            self._send_json(200, {"array": aid, "row": row, "col": col, "value": value})
            return
        if method == "POST":
            body = self._read_json_body()
            if "row" not in body or "col" not in body or "value" not in body:
                raise RasterError("body must contain row, col and value")
            result = self.engine.write_point(aid, int(body["row"]), int(body["col"]),
                                              body["value"])
            self._send_json(200, {"ok": True, "write": result})
            return
        self._send_json(405, {"error": f"method {method} not allowed",
                              "code": "method_not_allowed"})

    def _handle_switch(self, method: str, aid: str) -> None:
        if method == "GET":
            self._send_json(200, {"switch": self.engine.switch_status(aid)})
            return
        if method == "POST":
            body = self._read_json_body()
            job = self.engine.start_switch(
                aid,
                target_redis_url=str(body.get("target_redis_url") or ""),
                target_chunks=body.get("target_chunks") or [],
                target_prefix=body.get("target_prefix"),
            )
            self._send_json(202, {"ok": True, "switch": job.to_dict()})
            return
        self._send_json(405, {"error": f"method {method} not allowed",
                              "code": "method_not_allowed"})


def build_server(host: str, port: int, engine: RasterEngine) -> ThreadingHTTPServer:
    handler = type("BoundRasterHTTPHandler", (RasterHTTPHandler,), {"engine": engine})
    server = ThreadingHTTPServer((host, port), handler)
    server.daemon_threads = True
    return server


def serve(host: str, port: int, config: Optional[ServiceConfig] = None,
          config_store: Optional[ConfigStore] = None,
          pair_config: Optional[Dict[str, Any]] = None) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if config_store is None:
        config_store = ConfigStore(getattr(config, "path", None))
    engine = RasterEngine(config_store=config_store)
    registered = engine.load_configured_arrays()

    pair_service = None
    if pair_config:
        # Optional paired local-Zarr handoff API hosted on the same port.
        from .pair import PairService
        from .pair_server import build_combined_server
        pair_service = PairService.from_config(pair_config)
        server = build_combined_server(host, port, engine, pair_service)
        log.info("raster-service (redis + pair) listening on http://%s:%d "
                 "(configured redis arrays: %s; pair '%s')",
                 host, port, registered or "none", pair_service.pair_id)
    else:
        server = build_server(host, port, engine)
        log.info("raster-service listening on http://%s:%d (configured arrays: %s)",
                 host, port, registered or "none")
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()
        engine.shutdown()
        if pair_service is not None:
            pair_service.close()
