"""Signal 3, DELIVERED: did each tenant's records actually land in the stream.

Read-only by design:
  * group_id=None and no commits, so the real consumers' groups and lag are never touched;
  * partitions are assigned (not subscribed) and sought by timestamp to now - window_hours,
    so 1h / 24h counts are right immediately after a restart;
  * only summary fields ever go to Loki, never the record payload.
The topic may be shared with other sources, so every record is checked against sink.filter.
"""
from __future__ import annotations

import json
import logging
import time
from threading import Event
from typing import Any

from ..config import Connector
from ..loki import Loki, Positions
from ..state import ConnectorState
from ..util import get_path

log = logging.getLogger("feedpulse.sink")

SECURITY_KEYS = {
    "protocol": "security_protocol",
    "cafile": "ssl_cafile",
    "certfile": "ssl_certfile",
    "keyfile": "ssl_keyfile",
    "check_hostname": "ssl_check_hostname",
    "sasl_mechanism": "sasl_mechanism",
    "username": "sasl_plain_username",
    "password": "sasl_plain_password",
}


def _logfmt_value(value: Any) -> str:
    text = str(value).replace("\n", " ")
    if text and all(ch not in text for ch in ' "='):
        return text
    return '"' + text.replace('"', "'") + '"'


class KafkaSink:
    def __init__(self, connector: Connector, state: ConnectorState, loki: Loki, positions: Positions):
        self.connector = connector
        self.cfg = connector.sink
        self.state = state
        self.loki = loki
        self.positions = positions
        self.window = float(self.cfg["window_hours"]) * 3600
        self.assigned: set = set()
        flt = self.cfg.get("filter") or {}
        self.filter_path = flt.get("path")
        self.filter_equals = str(flt["equals"]) if "equals" in flt else None
        self.filter_in = {str(v) for v in flt.get("in") or []}
        self._hook_accept = connector.hook("accept")
        self._hook_tenant = connector.hook("tenant")
        self._hook_record_id = connector.hook("record_id")
        self._hook_summary = connector.hook("summary")

    # ---- record logic (pure, unit-tested) -----------------------------------------------
    def accept(self, record: dict) -> bool:
        if self._hook_accept:
            return bool(self._hook_accept(record))
        if not self.filter_path:
            return True  # dedicated topic: everything belongs to this connector
        value = get_path(record, self.filter_path)
        if self.filter_equals is not None:
            return value is not None and str(value) == self.filter_equals
        if self.filter_in:
            return str(value) in self.filter_in
        return value is not None

    def tenant(self, record: dict, key: bytes | None = None) -> str | None:
        if self._hook_tenant:
            value = self._hook_tenant(record)
        elif self.cfg.get("tenant_path") == "@key":
            value = key.decode("utf-8", "replace") if key else None
        else:
            value = get_path(record, self.cfg.get("tenant_path"))
        return None if value in (None, "") else str(value)

    def record_id(self, record: dict) -> str | None:
        value = self._hook_record_id(record) if self._hook_record_id else get_path(record, self.cfg.get("record_id_path"))
        return None if value in (None, "") else str(value)

    def dimensions(self, record: dict) -> dict[str, str]:
        out = {}
        for name, path in self.cfg["dimensions"].items():
            value = get_path(record, path)
            out[name] = "unknown" if value in (None, "") else str(value)
        return out

    def summary(self, record: dict) -> dict[str, Any]:
        if self._hook_summary:
            return self._hook_summary(record) or {}
        return {k: get_path(record, p) for k, p in (self.cfg.get("summary_fields") or {}).items()}

    def handle(self, msg: Any) -> tuple[str, float, dict] | None:
        """Process one Kafka message. Returns (tenant, ts, record) when it belongs to this connector."""
        try:
            record = json.loads(msg.value)
        except (TypeError, ValueError, UnicodeDecodeError):
            return None
        if not isinstance(record, dict) or not self.accept(record):
            return None
        tenant = self.tenant(record, getattr(msg, "key", None))
        if tenant is None or self.state.excluded(tenant):
            return None
        ts = msg.timestamp / 1000 if getattr(msg, "timestamp", None) and msg.timestamp > 0 else time.time()
        self.state.add_record(tenant, ts, self.record_id(record), self.dimensions(record))
        return tenant, ts, record

    def loki_line(self, msg: Any, record: dict) -> str:
        fields = [f"{k}={_logfmt_value(v)}" for k, v in self.summary(record).items() if v not in (None, "")]
        fields += [f"partition={msg.partition}", f"offset={msg.offset}"]
        return " ".join(fields)

    # ---- Kafka plumbing ----------------------------------------------------------------
    def _consumer(self) -> Any:
        from kafka import KafkaConsumer  # imported lazily: the rest of feedpulse works without it

        kwargs: dict[str, Any] = {
            "bootstrap_servers": self.cfg["bootstrap"],
            "group_id": None,
            "enable_auto_commit": False,
            "client_id": f"feedpulse-{self.connector.name}",
        }
        for key, value in (self.cfg.get("security") or {}).items():
            if key in SECURITY_KEYS and value not in (None, ""):
                kwargs[SECURITY_KEYS[key]] = value
        return KafkaConsumer(**kwargs)

    def _sync_assignment(self, consumer: Any, since: float) -> None:
        from kafka import TopicPartition

        existing = consumer.topics()  # listing topics never auto-creates one
        want = set()
        for topic in self.cfg["topics"]:
            if topic in existing:
                for p in consumer.partitions_for_topic(topic) or ():
                    want.add(TopicPartition(topic, p))
        new = want - self.assigned
        if not new:
            return
        keep = {tp: consumer.position(tp) for tp in self.assigned}
        consumer.assign(list(self.assigned | new))
        for tp, offset in keep.items():
            consumer.seek(tp, offset)
        found = consumer.offsets_for_times({tp: int(since * 1000) for tp in new})
        for tp in new:
            hit = found.get(tp)
            if hit is None:
                consumer.seek_to_end(tp)
            else:
                consumer.seek(tp, hit.offset)
        self.assigned |= new

    def run(self, stop: Event) -> None:
        consumer = self._consumer()
        try:
            last_sync, last_flush = 0.0, time.time()
            pending: list = []
            pending_pos: dict[str, int] = {}
            while not stop.is_set():
                if time.time() - last_sync > 60:
                    self._sync_assignment(consumer, time.time() - self.window)
                    last_sync = time.time()
                if not self.assigned:
                    self.state.fail("sink", f"none of the topics exist yet: {', '.join(self.cfg['topics'])}")
                    last_sync = 0.0
                    stop.wait(10)
                    continue
                batch = consumer.poll(timeout_ms=1000, max_records=1000)
                for tp, messages in batch.items():
                    pos_key = f"sink:{self.connector.name}:{tp.topic}:{tp.partition}"
                    pushed = int(self.positions.get(pos_key, -1))
                    for msg in messages:
                        hit = self.handle(msg)
                        if hit and self.loki.enabled and msg.offset > pushed:
                            labels = {"connector": self.connector.name, "stream": "sink", "tenant": hit[0]}
                            pending.append((labels, hit[1], self.loki_line(msg, hit[2])))
                            pending_pos[pos_key] = msg.offset
                self.state.ok("sink")
                if pending and (time.time() - last_flush > 5 or len(pending) > 2000):
                    if self.loki.push(pending):
                        for key, offset in pending_pos.items():
                            self.positions.set(key, offset)
                        self.positions.save()
                    pending, pending_pos, last_flush = [], {}, time.time()
        finally:
            consumer.close()

    def scan(self, seconds: float, max_wait: float = 60) -> int:
        """One-shot read of the last `seconds` (used by `feedpulse validate`). Returns messages read."""
        consumer = self._consumer()
        try:
            self._sync_assignment(consumer, time.time() - seconds)
            if not self.assigned:
                raise RuntimeError(f"none of the topics exist: {', '.join(self.cfg['topics'])}")
            end = consumer.end_offsets(list(self.assigned))
            read, deadline = 0, time.time() + max_wait
            while time.time() < deadline:
                for messages in consumer.poll(timeout_ms=1000, max_records=2000).values():
                    for msg in messages:
                        read += 1
                        self.handle(msg)
                if all(consumer.position(tp) >= end[tp] for tp in self.assigned):
                    break
            self.state.ok("sink")
            return read
        finally:
            consumer.close()
