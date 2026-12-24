from __future__ import annotations

import json
from typing import Any, Union
from urllib.request import Request, urlopen

from .builder import KPlanBuilder


class KibaClient:
    """Zero-dependency HTTP client for Kiba's binary KPLN v1, KQL DSL, and ingest APIs."""

    def __init__(self, base_url: str, timeout: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def query_plan(self, plan: Union[bytes, KPlanBuilder]) -> dict[str, Any]:
        payload = plan.build() if isinstance(plan, KPlanBuilder) else plan
        req = Request(
            f"{self.base_url}/v1/query/plan",
            data=payload,
            headers={"Content-Type": "application/octet-stream"},
            method="POST",
        )
        with urlopen(req, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def query_dsl(self, dsl: str, now_ns: int = 0) -> dict[str, Any]:
        body = json.dumps({"dsl": dsl, "now_ns": now_ns}).encode("utf-8")
        req = Request(
            f"{self.base_url}/v1/query",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urlopen(req, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def ingest(self, events: list[dict[str, Any]]) -> dict[str, Any]:
        body = json.dumps(events).encode("utf-8")
        req = Request(
            f"{self.base_url}/v1/ingest",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urlopen(req, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
