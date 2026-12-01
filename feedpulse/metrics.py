"""Prometheus text exposition, written by hand so the exporter has no client-library dependency."""
from __future__ import annotations

import time
from typing import Any

from . import __version__
from .config import CAUSES
from .loki import Loki
from .state import ConnectorState
from .status import STATE_CODE


def _esc(value: Any) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _num(value: Any) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        return str(value)
    return repr(float(value))


def _yes_no(value: bool | None) -> str:
    return "unknown" if value is None else ("yes" if value else "no")


class Families:
    """Collects samples and renders them grouped by metric family, as Prometheus requires."""

    def __init__(self) -> None:
        self._families: dict[str, tuple[str, str, list[str]]] = {}

    def add(self, name: str, help_text: str, kind: str, labels: dict[str, Any], value: Any) -> None:
        if value is None:
            return
        family = self._families.setdefault(name, (help_text, kind, []))
        if labels:
            body = ",".join(f'{k}="{_esc(v)}"' for k, v in labels.items())
            family[2].append(f"{name}{{{body}}} {_num(value)}")
        else:
            family[2].append(f"{name} {_num(value)}")

    def render(self) -> str:
        out: list[str] = []
        for name, (help_text, kind, lines) in self._families.items():
            out += [f"# HELP {name} {help_text}", f"# TYPE {name} {kind}", *lines]
        return "\n".join(out) + "\n"


def render(states: dict[str, ConnectorState], loki: Loki | None = None, now: float | None = None) -> str:
    now = now or time.time()
    f = Families()
    g = "gauge"
    f.add("feedpulse_build_info", "feedpulse version.", g, {"version": __version__}, 1)

    for name, st in states.items():
        for component, c in st.components_snapshot().items():
            labels = {"connector": name, "component": component}
            f.add("feedpulse_component_up", "1 when the reader's last pass succeeded.", g, labels, c["up"])
            f.add("feedpulse_component_last_run_timestamp_seconds", "End of the reader's last successful pass.", g, labels, c["last_run"])
            f.add("feedpulse_component_errors_total", "Failed passes since start.", "counter", labels, c["errors"])

        for r in st.snapshot(now):
            t = {"connector": name, "tenant": r["tenant"]}
            f.add("feedpulse_tenant_status", "Tenant state: 0 flowing, 1 quiet, 2 not_deployed, 3 orphan, 4 failing, 5 stalled, 6 down, 7 starting.", g, t, STATE_CODE[r["state"]])
            f.add("feedpulse_tenant_row", "Always 1. Carries the text fields for dashboard tables.", g,
                  {**t, "name": r["name"], "state": r["state_label"], "reason": r["reason"], "owner": r["owner"],
                   "expected": _yes_no(r["expected"]), "ready": _yes_no(r["ready"]), "deployed": _yes_no(r["deployed"])}, 1)
            if r["deployed"] and r["state"] != "orphan":
                f.add("feedpulse_tenant_alert_code", "0 healthy, 10+cause failing, 20 stalled, 30 down. Alert on > 0.", g, t, r["alert_code"])

            f.add("feedpulse_records_1h", "Records that landed in the sink in the last hour.", g, t, r["records_1h"])
            f.add("feedpulse_records_24h", "Records that landed in the sink in the last 24 hours.", g, t, r["records_24h"])
            f.add("feedpulse_unique_ids_24h", "Distinct record ids in the last 24 hours (updates of one item count once).", g, t, r["unique_ids_24h"])
            for (dim, value), n in sorted(r["dims_24h"].items()):
                f.add("feedpulse_records_24h_by_dim", "24h records broken down by a configured dimension.", g, {**t, "dim": dim, "value": value}, n)
            f.add("feedpulse_last_record_timestamp_seconds", "Sink timestamp of the newest record (inside the window).", g, t, r["last_record_ts"])

            if not r["deployed"]:
                continue
            f.add("feedpulse_runtime_running", "1 when the poller is running (and ready, on Kubernetes).", g, t, r["running"])
            f.add("feedpulse_runtime_restarts", "Restart count reported by the runtime.", g, t, r["restarts"])
            f.add("feedpulse_cycles_1h", "Completed cycles in the last hour.", g, t, r["cycles_1h"])
            f.add("feedpulse_cycles_24h", "Completed cycles in the last 24 hours.", g, t, r["cycles_24h"])
            f.add("feedpulse_failed_cycles_1h", "Failed cycles in the last hour.", g, t, r["failed_1h"])
            f.add("feedpulse_failed_cycles_24h", "Failed cycles in the last 24 hours.", g, t, r["failed_24h"])
            for cause, n in sorted(r["failed_by_cause_24h"].items()):
                f.add("feedpulse_failed_cycles_by_cause_24h", "Failed cycles in the last 24 hours, by cause.", g, {**t, "cause": cause}, n)
            if r["last_cycle_end"] is not None:
                f.add("feedpulse_last_cycle_timestamp_seconds", "End of the last completed cycle.", g, t, r["last_cycle_end"])
                f.add("feedpulse_last_cycle_status", "Last cycle result: " + ", ".join(f"{i} {c}" for i, c in enumerate(CAUSES)) + ".", g, t, CAUSES.index(r["last_cycle_cause"]))
            f.add("feedpulse_last_ok_cycle_timestamp_seconds", "End of the last successful cycle.", g, t, r["last_ok_cycle_end"])
            f.add("feedpulse_last_fetched", "Items the last cycle said it fetched.", g, t, r["last_fetched"])
            f.add("feedpulse_last_sent", "Items the last cycle said it sent.", g, t, r["last_sent"])

    if loki is not None and loki.enabled:
        f.add("feedpulse_loki_lines_total", "Lines pushed to Loki since start.", "counter", {}, loki.lines_total)
        f.add("feedpulse_loki_errors_total", "Failed Loki pushes since start.", "counter", {}, loki.errors_total)
    return f.render()
