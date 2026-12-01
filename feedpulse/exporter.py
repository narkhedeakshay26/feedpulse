"""The long-running process: three reader threads per connector plus an HTTP endpoint.

    GET /metrics   Prometheus exposition
    GET /status    the per-tenant verdict as JSON (used by `feedpulse status`)
    GET /healthz   liveness
"""
from __future__ import annotations

import json
import logging
import os
import signal
import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

from .adapters import Inventory, KafkaSink, make_runtime
from .config import Connector
from .loki import Loki, Positions
from .metrics import render
from .state import ConnectorState

log = logging.getLogger("feedpulse")


@dataclass
class Settings:
    listen: str = field(default_factory=lambda: os.environ.get("FEEDPULSE_LISTEN", "0.0.0.0:9464"))
    loki_url: str | None = field(default_factory=lambda: os.environ.get("FEEDPULSE_LOKI_URL") or None)
    state_dir: str | None = field(default_factory=lambda: os.environ.get("FEEDPULSE_STATE_DIR") or None)


def _every(stop: threading.Event, interval: float, fn: Callable[[], Any], state: ConnectorState, component: str) -> None:
    name = state.connector.name

    def loop() -> None:
        while not stop.is_set():
            try:
                fn()
            except Exception as exc:  # noqa: BLE001 - keep the last good data, report, retry
                state.fail(component, exc)
                log.warning("%s: %s pass failed: %s", name, component, exc)
            stop.wait(interval)

    threading.Thread(target=loop, name=f"{name}-{component}", daemon=True).start()


def _sink_forever(stop: threading.Event, sink: KafkaSink, state: ConnectorState) -> None:
    def loop() -> None:
        while not stop.is_set():
            try:
                sink.run(stop)
            except Exception as exc:  # noqa: BLE001
                state.fail("sink", exc)
                log.warning("%s: sink reader failed, reconnecting in 15 s: %s", state.connector.name, exc)
                stop.wait(15)

    threading.Thread(target=loop, name=f"{state.connector.name}-sink", daemon=True).start()


def status_document(states: dict[str, ConnectorState]) -> dict[str, Any]:
    doc = {}
    for name, st in states.items():
        rows = []
        for row in st.snapshot():
            row = dict(row)
            row["dims_24h"] = {f"{k}={v}": n for (k, v), n in row["dims_24h"].items()}
            rows.append(row)
        doc[name] = {
            "display_name": st.connector.display_name,
            "stall_after_seconds": st.connector.stall_after,
            "components": st.components_snapshot(),
            "tenants": rows,
        }
    return doc


def serve(connectors: list[Connector], settings: Settings | None = None) -> None:
    settings = settings or Settings()
    loki = Loki(settings.loki_url)
    positions = Positions(Path(settings.state_dir) / "positions.json" if settings.state_dir else None)
    stop = threading.Event()
    states: dict[str, ConnectorState] = {}

    for c in connectors:
        state = ConnectorState(c)
        states[c.name] = state
        _every(stop, c.inventory["refresh_seconds"], Inventory(c, state).poll_once, state, "inventory")
        _every(stop, c.runtime["poll_seconds"], make_runtime(c, state, loki, positions).poll_once, state, "runtime")
        _sink_forever(stop, KafkaSink(c, state, loki, positions), state)
        log.info("watching %s: runtime=%s inventory=%s topics=%s stall_after=%ss",
                 c.name, c.runtime["type"], c.inventory["type"], ",".join(c.sink["topics"]), c.stall_after)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - http.server naming
            path = self.path.split("?", 1)[0]
            if path == "/metrics":
                body, ctype = render(states, loki).encode(), "text/plain; version=0.0.4; charset=utf-8"
            elif path == "/status":
                body, ctype = json.dumps(status_document(states), default=str, indent=2).encode(), "application/json"
            elif path in ("/", "/healthz"):
                body, ctype = b"ok\n", "text/plain"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: Any) -> None:
            pass

    host, port = settings.listen.rsplit(":", 1)
    server = ThreadingHTTPServer((host, int(port)), Handler)

    def shutdown(*_: Any) -> None:
        stop.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    log.info("feedpulse listening on %s (/metrics, /status), loki=%s", settings.listen, settings.loki_url or "off")
    server.serve_forever()
