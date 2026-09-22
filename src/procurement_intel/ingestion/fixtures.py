"""Offline HTTP transport that answers from recorded fixture files (sample pipeline and tests).

A fixture directory holds ``routes.json``::

    {"routes": [{"path": "/api/...", "params": {"pagina": "1"},
                 "responses": [{"status": 200, "body": "file.json", "headers": {...}}]}]}

Each call to a route consumes the next response; the last one repeats. A request with no
matching route raises FixtureMissError, so an offline run can never silently reach the network.
"""

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import httpx2


class FixtureMissError(Exception):
    """The code under test made a request that no fixture describes."""


class FixtureTransport(httpx2.AsyncBaseTransport):
    def __init__(self, directory: Path) -> None:
        self.directory = directory
        spec = json.loads((directory / "routes.json").read_text(encoding="utf-8"))
        self.routes: dict[tuple[str, tuple[tuple[str, str], ...]], list[dict[str, Any]]] = {}
        for route in spec["routes"]:
            key = (
                route["path"],
                tuple(sorted((k, str(v)) for k, v in route.get("params", {}).items())),
            )
            self.routes[key] = route["responses"]
        self.calls: defaultdict[tuple[str, tuple[tuple[str, str], ...]], int] = defaultdict(int)

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        key = (request.url.path, tuple(sorted(request.url.params.multi_items())))
        responses = self.routes.get(key)
        if responses is None:
            raise FixtureMissError(f"no fixture for GET {request.url}")
        index = min(self.calls[key], len(responses) - 1)
        self.calls[key] += 1
        answer = responses[index]
        body = b""
        if answer.get("body"):
            body = (self.directory / answer["body"]).read_bytes()
        headers = {"Content-Type": "application/json", **answer.get("headers", {})}
        if answer.get("raise") == "read_timeout":
            raise httpx2.ReadTimeout("fixture read timeout", request=request)
        if answer.get("raise") == "connect_error":
            raise httpx2.ConnectError("fixture connection refused", request=request)
        return httpx2.Response(answer["status"], headers=headers, content=body, request=request)
