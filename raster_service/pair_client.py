"""Stdlib HTTP client for the paired raster handoff service.

Mirrors :class:`raster_service.client.RasterClient` style so test scripts and
the survey-station tooling can drive the pair API without third-party deps.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, Optional, Sequence


class PairClientError(RuntimeError):
    def __init__(self, status: int, body: Any, url: str):
        self.status = status
        self.body = body
        self.url = url
        code = None
        if isinstance(body, dict):
            code = body.get("code")
        self.code = code
        super().__init__(f"HTTP {status} for {url}: {body}")


class PairClient:
    def __init__(self, base_url: str, timeout: float = 30.0, token: Optional[str] = None):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.token = token

    def _request(self, method: str, path: str, payload: Optional[Dict[str, Any]] = None,
                 *, token: Optional[str] = None, timeout: Optional[float] = None,
                 query: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = self.base_url + path
        if query:
            url += "?" + urllib.parse.urlencode(
                {k: v for k, v in query.items() if v is not None})
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        cred = token or self.token
        if cred:
            headers["Authorization"] = f"Bearer {cred}"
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
            raise PairClientError(e.code, body, url) from e
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise PairClientError(0, f"connection error: {e!r}", url) from e

    def health(self) -> Dict[str, Any]:
        return self._request("GET", "/health", timeout=5)

    def wait_ready(self, timeout: float = 30.0) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                self.health()
                return
            except PairClientError as e:
                last = e
                time.sleep(0.15)
        raise RuntimeError(f"pair service did not become ready: {last}")

    def status(self) -> Dict[str, Any]:
        return self._request("GET", "/api/v1/pair")["pair"]

    # -- handoff -------------------------------------------------------------

    def handoff(self, order_id: str, source_rect: Sequence[int],
                target_start: Sequence[int], **extra: Any) -> Dict[str, Any]:
        body: Dict[str, Any] = {
            "order_id": order_id,
            "source_rect": list(source_rect),
            "target_start": list(target_start),
        }
        body.update(extra)
        return self._request("POST", "/api/v1/pair/handoffs", body)

    def get_order(self, order_id: str) -> Dict[str, Any]:
        return self._request("GET", f"/api/v1/pair/orders/{urllib.parse.quote(order_id)}")["order"]

    def read_current(self, sheet: str, row: int, col: int) -> int:
        out = self._request("GET", f"/api/v1/pair/sheets/{sheet}/point",
                            query={"row": row, "col": col})
        return int(out["value"])

    def read_rectangle(self, sheet: str, r0: int, c0: int, r1: int, c1: int) -> list:
        out = self._request("GET", f"/api/v1/pair/sheets/{sheet}/rectangle",
                            query={"r0": r0, "c0": c0, "r1": r1, "c1": c1})
        return out["values"]

    # -- snapshots -----------------------------------------------------------

    def claim_snapshot(self, label: Optional[str] = None) -> Dict[str, Any]:
        return self._request("POST", "/api/v1/pair/snapshots",
                             {"label": label} if label else {})

    def snapshot_read(self, snapshot: Dict[str, Any] | str, sheet: str,
                       row: int, col: int) -> int:
        token = snapshot["token"] if isinstance(snapshot, dict) else snapshot
        out = self._request("GET", "/api/v1/pair/snapshot/point",
                            token=token, query={"sheet": sheet, "row": row, "col": col})
        return int(out["value"])

    def snapshot_read_detail(self, snapshot: Dict[str, Any] | str, sheet: str,
                             row: int, col: int) -> Dict[str, Any]:
        token = snapshot["token"] if isinstance(snapshot, dict) else snapshot
        return self._request("GET", "/api/v1/pair/snapshot/point",
                             token=token, query={"sheet": sheet, "row": row, "col": col})

    def release_snapshot(self, snapshot: Dict[str, Any] | str) -> Dict[str, Any]:
        token = snapshot["token"] if isinstance(snapshot, dict) else snapshot
        sid = snapshot.get("snapshot_id") if isinstance(snapshot, dict) else None
        if sid:
            return self._request("DELETE",
                                 f"/api/v1/pair/snapshots/{urllib.parse.quote(sid)}",
                                 token=token)
        return self._request("POST", "/api/v1/pair/snapshots/read",
                             {"token": token})  # not a release; fallback unused

    def list_snapshots(self, include_released: bool = False) -> list:
        return self._request("GET", "/api/v1/pair/snapshots",
                             query={"include_released": 1 if include_released else 0})["snapshots"]

    # -- organize / publish --------------------------------------------------

    def organize(self, sheet: str) -> Dict[str, Any]:
        out = self._request("POST", f"/api/v1/pair/sheets/{sheet}/organize", {})
        return out["publish"]

    def published_revision(self, sheet: str) -> int:
        return int(self._request("GET",
                                 f"/api/v1/pair/sheets/{sheet}/published")["published_revision"])

    def publish_jobs(self) -> list:
        return self._request("GET", "/api/v1/pair/jobs")["jobs"]
