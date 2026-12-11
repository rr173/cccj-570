"""Minimal stdlib HTTP client for the raster service (used by collectors/tests)."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, Optional


class RasterClientError(RuntimeError):
    def __init__(self, status: int, body: Any, url: str):
        self.status = status
        self.body = body
        self.url = url
        super().__init__(f"HTTP {status} for {url}: {body}")


class RasterClient:
    def __init__(self, base_url: str, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(self, method: str, path: str, payload: Optional[Dict[str, Any]] = None,
                 timeout: Optional[float] = None) -> Dict[str, Any]:
        url = self.base_url + path
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read()
                if not raw:
                    return {}
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            try:
                body = json.loads(raw)
            except json.JSONDecodeError:
                body = raw
            raise RasterClientError(e.code, body, url) from e
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise RasterClientError(0, f"connection error: {e!r}", url) from e

    def health(self) -> Dict[str, Any]:
        return self._request("GET", "/health", timeout=5)

    def wait_ready(self, timeout: float = 30.0) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                self.health()
                return
            except RasterClientError as e:
                last = e
                time.sleep(0.2)
        raise RuntimeError(f"service did not become ready: {last}")

    def register_array(self, array_id: str, redis_url: str, prefix: Optional[str] = None,
                       **kwargs: Any) -> Dict[str, Any]:
        body: Dict[str, Any] = {"redis_url": redis_url}
        if prefix is not None:
            body["prefix"] = prefix
        body.update(kwargs)
        return self._request("PUT", f"/api/v1/arrays/{urllib.parse.quote(array_id)}", body)

    def array_meta(self, array_id: str) -> Dict[str, Any]:
        return self._request("GET", f"/api/v1/arrays/{urllib.parse.quote(array_id)}")

    def read_point(self, array_id: str, row: int, col: int) -> int:
        out = self._request(
            "GET",
            f"/api/v1/arrays/{urllib.parse.quote(array_id)}/point"
            f"?row={int(row)}&col={int(col)}",
        )
        return int(out["value"])

    def write_point(self, array_id: str, row: int, col: int, value: int) -> Dict[str, Any]:
        return self._request(
            "PUT",
            f"/api/v1/arrays/{urllib.parse.quote(array_id)}/point/"
            f"{int(row)}/{int(col)}",
            {"value": int(value)},
        )

    def switch(self, array_id: str, target_redis_url: str, target_chunks,
               target_prefix: Optional[str] = None) -> Dict[str, Any]:
        body: Dict[str, Any] = {
            "target_redis_url": target_redis_url,
            "target_chunks": [int(target_chunks[0]), int(target_chunks[1])],
        }
        if target_prefix is not None:
            body["target_prefix"] = target_prefix
        return self._request(
            "POST", f"/api/v1/arrays/{urllib.parse.quote(array_id)}/switch", body
        )

    def switch_status(self, array_id: str) -> Dict[str, Any]:
        return self._request(
            "GET", f"/api/v1/arrays/{urllib.parse.quote(array_id)}/switch"
        )

    def wait_switch_done(self, array_id: str, timeout: float = 600.0,
                          poll: float = 0.5) -> Dict[str, Any]:
        deadline = time.time() + timeout
        last: Dict[str, Any] = {}
        while time.time() < deadline:
            last = self.switch_status(array_id)["switch"]
            state = last.get("state")
            if state == "done":
                return last
            if state == "failed":
                raise RuntimeError(f"switch failed: {last.get('error')}")
            time.sleep(poll)
        raise TimeoutError(f"switch did not finish within {timeout}s: {last}")

    def reload_config(self) -> Dict[str, Any]:
        return self._request("POST", "/admin/reload", {})
