"""In-memory state for one connector. The three readers write to it; metrics and the CLI read it."""
from __future__ import annotations

import threading
import time
from collections import Counter, defaultdict, deque
from dataclasses import dataclass
from typing import Any

from .config import Connector
from .cycles import CycleTracker
from .status import STATE_LABEL, decide

DAY = 86400.0
HOUR = 3600.0


@dataclass
class Instance:
    """One running (or stopped) poller: a container, a pod or a systemd unit."""
    key: str
    name: str
    tenant: str
    running: bool
    restarts: int = 0
    started_at: float | None = None
    started: bool = True  # False while a container/pod has never started (no logs to read yet)


class ConnectorState:
    COMPONENTS = ("inventory", "runtime", "sink")

    def __init__(self, connector: Connector):
        self.connector = connector
        self.lock = threading.RLock()
        self.inventory: dict[str, dict[str, Any]] = {}
        self.inventory_loaded = False
        self.instances: dict[str, list[Instance]] = {}
        self.trackers: dict[str, CycleTracker] = {}
        self.records: dict[str, deque] = defaultdict(deque)  # tenant -> (ts, record_id, dims)
        self.components = {k: {"up": 0, "last_run": 0.0, "errors": 0, "last_error": ""} for k in self.COMPONENTS}

    # ---- writers -------------------------------------------------------------------------
    def excluded(self, tenant: str) -> bool:
        return tenant in self.connector.exclude

    def set_inventory(self, tenants: dict[str, dict[str, Any]]) -> None:
        with self.lock:
            self.inventory = {t: v for t, v in tenants.items() if not self.excluded(t)}
            self.inventory_loaded = True

    def set_instances(self, by_tenant: dict[str, list[Instance]]) -> None:
        with self.lock:
            self.instances = by_tenant

    def feed_line(self, tenant: str, ts: float, line: str) -> None:
        with self.lock:
            tracker = self.trackers.get(tenant)
            if tracker is None:
                tracker = self.trackers[tenant] = CycleTracker(self.connector.cycle, self.connector.errors)
            tracker.feed(ts, line)

    def add_record(self, tenant: str, ts: float, record_id: str | None, dims: dict[str, str]) -> None:
        with self.lock:
            dq = self.records[tenant]
            dq.append((ts, record_id, dims))
            if len(dq) % 256 == 0:
                self._prune(dq, time.time())

    @staticmethod
    def _prune(dq: deque, now: float) -> None:
        while dq and dq[0][0] < now - DAY:
            dq.popleft()

    def ok(self, component: str) -> None:
        with self.lock:
            c = self.components[component]
            c["up"], c["last_run"] = 1, time.time()

    def fail(self, component: str, error: Any) -> None:
        with self.lock:
            c = self.components[component]
            c["up"] = 0
            c["errors"] += 1
            c["last_error"] = str(error)[:300]

    # ---- reader --------------------------------------------------------------------------
    def snapshot(self, now: float | None = None) -> list[dict[str, Any]]:
        now = now or time.time()
        conn = self.connector
        inv_type = conn.inventory["type"]
        with self.lock:
            for dq in self.records.values():
                self._prune(dq, now)
            with_data = {t for t, dq in self.records.items() if dq}
            enabled = {t for t, v in self.inventory.items() if v["expected"]}
            tenants = set(self.instances) | with_data | enabled
            rows = []
            for tenant in sorted(tenants):
                if self.excluded(tenant):
                    continue
                inv = self.inventory.get(tenant)
                if inv_type == "none":
                    expected, ready = True, None
                elif not self.inventory_loaded:
                    expected, ready = None, None  # inventory unknown: don't call anything an orphan
                else:
                    expected = bool(inv and inv["expected"])
                    ready = inv.get("ready") if inv else None

                insts = self.instances.get(tenant, [])
                starts = [i.started_at for i in insts if i.started_at]
                tracker = self.trackers.get(tenant)
                last = tracker.last if tracker else None
                recs = [r for r in self.records.get(tenant, ()) if r[0] >= now - DAY]
                dims: Counter = Counter()
                for _, _, d in recs:
                    for key, value in d.items():
                        dims[(key, value)] += 1

                row: dict[str, Any] = {
                    "tenant": tenant,
                    "name": (inv or {}).get("name") or tenant,
                    "expected": expected,
                    "ready": ready,
                    "deployed": bool(insts),
                    "instances": [i.name for i in insts],
                    "running": any(i.running for i in insts),
                    "restarts": sum(i.restarts for i in insts),
                    "started_at": max(starts) if starts else None,
                    "cycles_1h": tracker.count(now, HOUR) if tracker else 0,
                    "cycles_24h": tracker.count(now, DAY) if tracker else 0,
                    "failed_1h": tracker.count(now, HOUR, failed=True) if tracker else 0,
                    "failed_24h": tracker.count(now, DAY, failed=True) if tracker else 0,
                    "failed_by_cause_24h": dict(tracker.failed_by_cause(now, DAY)) if tracker else {},
                    "last_cycle_end": last.end if last else None,
                    "last_cycle_cause": last.cause if last else None,
                    "last_cycle_error": last.error if last else None,
                    "last_ok_cycle_end": tracker.last_ok_end if tracker else None,
                    "last_fetched": last.fetched if last else None,
                    "last_sent": last.sent if last else None,
                    "records_1h": sum(1 for r in recs if r[0] >= now - HOUR),
                    "records_24h": len(recs),
                    "unique_ids_24h": len({r[1] for r in recs if r[1] is not None}),
                    "dims_24h": dims,
                    "last_record_ts": max((r[0] for r in recs), default=None),
                }
                state, code, reason, owner = decide(row, now, conn.stall_after)
                row.update(state=state, state_label=STATE_LABEL[state], alert_code=code, reason=reason, owner=owner)
                rows.append(row)
        return rows

    def components_snapshot(self) -> dict[str, dict[str, Any]]:
        with self.lock:
            return {k: dict(v) for k, v in self.components.items()}
