"""Batched pushes to Loki, plus a tiny position store so restarts don't push duplicates."""
from __future__ import annotations

import json
import logging
import os
import threading
import urllib.request
from pathlib import Path
from typing import Any

log = logging.getLogger("feedpulse.loki")

Entry = tuple[dict[str, str], float, str]  # (labels, timestamp, line)


class Loki:
    """Loki rejects gRPC messages over 4 MB by default, so pushes are cut at about 1 MB."""

    def __init__(self, url: str | None = None, job: str = "feedpulse", max_batch_bytes: int = 1_000_000, timeout: int = 15):
        self.url = url.rstrip("/") + "/loki/api/v1/push" if url else None
        self.job = job
        self.max_batch_bytes = max_batch_bytes
        self.timeout = timeout
        self.lines_total = 0
        self.errors_total = 0

    @property
    def enabled(self) -> bool:
        return self.url is not None

    def push(self, entries: list[Entry]) -> bool:
        if not self.url or not entries:
            return True
        batch: list[Entry] = []
        size = 0
        for entry in entries:
            batch.append(entry)
            size += len(entry[2]) + 64
            if size >= self.max_batch_bytes:
                if not self._send(batch):
                    return False
                batch, size = [], 0
        return self._send(batch) if batch else True

    def _send(self, batch: list[Entry]) -> bool:
        streams: dict[tuple, list[list[str]]] = {}
        for labels, ts, line in batch:
            key = tuple(sorted({"job": self.job, **labels}.items()))
            streams.setdefault(key, []).append([str(int(ts * 1e9)), line])
        body = json.dumps({"streams": [{"stream": dict(k), "values": sorted(v)} for k, v in streams.items()]}).encode()
        req = urllib.request.Request(self.url, data=body, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                resp.read()
        except Exception as exc:  # noqa: BLE001 - Loki trouble must never stop the readers
            self.errors_total += 1
            log.warning("loki push of %d lines failed: %s", len(batch), exc)
            return False
        self.lines_total += len(batch)
        return True


class Positions:
    """Last position pushed to Loki per stream (Kafka offset or log timestamp). JSON on disk."""

    def __init__(self, path: str | Path | None):
        self.path = Path(path) if path else None
        self.lock = threading.Lock()
        self.data: dict[str, Any] = {}
        if self.path and self.path.exists():
            try:
                self.data = json.loads(self.path.read_text())
            except (OSError, ValueError) as exc:
                log.warning("ignoring unreadable positions file %s: %s", self.path, exc)

    def get(self, key: str, default: Any = None) -> Any:
        with self.lock:
            return self.data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        with self.lock:
            self.data[key] = value

    def save(self) -> None:
        if not self.path:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            with self.lock:
                payload = json.dumps(self.data)
            tmp.write_text(payload)
            os.replace(tmp, self.path)
        except OSError as exc:
            log.warning("cannot write %s (%s); keeping positions in memory only", self.path, exc)
            self.path = None
