"""Generates Grafana provisioning from the connector packs: datasources, one dashboard per
connector, a fleet overview, and the alert rules + contact point + notification policy.

Nothing here talks to Grafana. Output is plain files Grafana reads at start-up, so the
dashboards and alerts are versioned with the connectors and can't drift from them.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import yaml

from .config import CAUSE_TEXT, CAUSES, OWNER, Connector
from .status import ALERT_DOWN, ALERT_FAILING_BASE, ALERT_STALLED, STATE_LABEL

PROM_UID = "feedpulse-prom"
LOKI_UID = "feedpulse-loki"
PROM = {"type": "prometheus", "uid": PROM_UID}
LOKI = {"type": "loki", "uid": LOKI_UID}
FOLDER = "feedpulse"
OVERVIEW_UID = "feedpulse-overview"

STATE_COLORS = {
    "FLOWING": "green",
    "QUIET": "blue",
    "STARTING": "text",
    "NOT DEPLOYED": "orange",
    "ORPHAN": "purple",
    "FAILING": "red",
    "STALLED": "red",
    "DOWN": "dark-red",
}
assert set(STATE_COLORS) == set(STATE_LABEL.values())

RED_IF_ANY = [{"color": "green", "value": None}, {"color": "red", "value": 1}]
ORANGE_IF_ANY = [{"color": "green", "value": None}, {"color": "orange", "value": 1}]


def dashboard_uid(connector_name: str) -> str:
    return f"feedpulse-{connector_name}"


# ---- panel helpers ---------------------------------------------------------------------
def _target(expr: str, ref: str = "A", legend: str = "", instant: bool = False, table: bool = False) -> dict:
    t = {"datasource": PROM, "refId": ref, "expr": expr, "legendFormat": legend, "instant": instant, "range": not instant}
    if table:
        t["format"] = "table"
    return t


class _Ids:
    def __init__(self) -> None:
        self.n = 0

    def __call__(self) -> int:
        self.n += 1
        return self.n


def _pos(x: int, y: int, w: int, h: int) -> dict:
    return {"x": x, "y": y, "w": w, "h": h}


def _text(pid: int, pos: dict, content: str) -> dict:
    return {"id": pid, "type": "text", "title": "", "gridPos": pos, "options": {"mode": "markdown", "content": content}}


def _stat(pid: int, title: str, expr: str, pos: dict, desc: str, steps: list | None = None, unit: str = "none") -> dict:
    return {
        "id": pid, "type": "stat", "title": title, "description": desc, "datasource": PROM, "gridPos": pos,
        "targets": [_target(expr, instant=True)],
        "fieldConfig": {"defaults": {"unit": unit, "decimals": 0, "color": {"mode": "thresholds"},
                                     "thresholds": {"mode": "absolute", "steps": steps or [{"color": "text", "value": None}]}},
                        "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                    "colorMode": "background" if steps else "value", "graphMode": "none",
                    "justifyMode": "center", "textMode": "value", "orientation": "auto"},
    }


def _value_map(options: dict[str, dict]) -> list[dict]:
    return [{"type": "value", "options": options}]


# ---- per-connector dashboard ----------------------------------------------------------
TABLE_COLUMNS = [  # (refId, header, expression with {sel} = connector selector)
    ("A", None, "feedpulse_tenant_status{{{sel}}}"),
    ("B", "Result", "feedpulse_last_cycle_status{{{sel}}}"),
    ("C", "Last cycle", "time() - feedpulse_last_cycle_timestamp_seconds{{{sel}}}"),
    ("D", "Failed 24h", "feedpulse_failed_cycles_24h{{{sel}}}"),
    ("E", "Cycles 24h", "feedpulse_cycles_24h{{{sel}}}"),
    ("F", "Records 1h", "feedpulse_records_1h{{{sel}}}"),
    ("G", "Records 24h", "feedpulse_records_24h{{{sel}}}"),
    ("H", "Unique ids 24h", "feedpulse_unique_ids_24h{{{sel}}}"),
    ("I", "Last record", "time() - feedpulse_last_record_timestamp_seconds{{{sel}}}"),
    ("J", "Fetched (last cycle)", "feedpulse_last_fetched{{{sel}}}"),
    ("K", "Restarts", "feedpulse_runtime_restarts{{{sel}}}"),
]


def _row_join(expr: str, name: str) -> str:
    """Give every table query the same label set so Grafana's merge lines rows up by tenant."""
    return (f"max by (tenant, name, state, owner, reason) (({expr}) * on (connector, tenant) "
            f'group_left (name, state, owner, reason) feedpulse_tenant_row{{connector="{name}", tenant=~"$tenant"}})')


def _tenant_table(pid: int, c: Connector, pos: dict) -> dict:
    sel = f'connector="{c.name}"'
    targets = [_target(_row_join(expr.format(sel=sel), c.name), ref=ref, instant=True, table=True) for ref, _, expr in TABLE_COLUMNS]
    rename = {"tenant": "Tenant", "name": "Name", "state": "State", "owner": "Owner", "reason": "Reason"}
    rename.update({f"Value #{ref}": header for ref, header, _ in TABLE_COLUMNS if header})
    order = ["Tenant", "Name", "State", "Owner", "Result", "Last cycle", "Failed 24h", "Cycles 24h", "Records 1h",
             "Records 24h", "Unique ids 24h", "Last record", "Fetched (last cycle)", "Restarts", "Reason"]
    index_by_name = {}
    for raw, new in rename.items():
        index_by_name[raw] = order.index(new)
    state_map = _value_map({label: {"color": color, "index": i} for i, (label, color) in enumerate(STATE_COLORS.items())})
    result_map = _value_map({str(i): {"text": cause.upper(), "color": "green" if cause == "ok" else "red", "index": i}
                             for i, cause in enumerate(CAUSES)})
    return {
        "id": pid, "type": "table", "title": "Tenants", "datasource": PROM, "gridPos": pos,
        "description": "One row per tenant. State is the verdict; Owner is who has to act; Reason says why.",
        "targets": targets,
        "transformations": [
            {"id": "merge", "options": {}},
            {"id": "organize", "options": {"excludeByName": {"Time": True, "Value #A": True},
                                           "indexByName": index_by_name, "renameByName": rename}},
            {"id": "sortBy", "options": {"sort": [{"field": "Tenant"}]}},
        ],
        "fieldConfig": {
            "defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}, "unit": "short", "decimals": 0},
            "overrides": [
                {"matcher": {"id": "byName", "options": "State"},
                 "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                {"id": "mappings", "value": state_map}, {"id": "custom.width", "value": 130}]},
                {"matcher": {"id": "byName", "options": "Result"},
                 "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                {"id": "mappings", "value": result_map}]},
                {"matcher": {"id": "byRegexp", "options": "Last cycle|Last record"},
                 "properties": [{"id": "unit", "value": "s"}]},
                {"matcher": {"id": "byName", "options": "Reason"}, "properties": [{"id": "custom.width", "value": 420}]},
            ],
        },
        "options": {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
    }


def _logs(pid: int, title: str, name: str, stream: str, pos: dict, desc: str) -> dict:
    expr = f'{{job="feedpulse", connector="{name}", stream="{stream}", tenant=~"$tenant"}} |~ "(?i)$search"'
    return {
        "id": pid, "type": "logs", "title": title, "description": desc, "datasource": LOKI, "gridPos": pos,
        "targets": [{"datasource": LOKI, "refId": "A", "expr": expr, "queryType": "range"}],
        "options": {"showTime": True, "wrapLogMessage": True, "sortOrder": "Descending", "enableLogDetails": True,
                    "prettifyLogMessage": False, "dedupStrategy": "none"},
    }


HEADER = """\
**{display}** — one row per tenant, built from three signals: the **inventory** (who should run), the
**runtime** (is the poller alive and do its cycles succeed) and the **stream** (did records land).

`FLOWING` cycles OK + data · `QUIET` cycles OK, no data — *a quiet tenant, not a fault* · `FAILING` last cycle
failed (see Result / Owner) · `STALLED` no cycle in {stall} · `DOWN` poller not running · `STARTING` first
cycle (or first inventory load) pending · `NOT DEPLOYED` enabled but no poller · `ORPHAN` poller or data with
no inventory entry."""


def connector_dashboard(c: Connector) -> dict:
    n = c.name
    sel = f'connector="{n}"'
    tsel = f'connector="{n}", tenant=~"$tenant"'
    pid = _Ids()

    def count(code_expr: str) -> str:
        return f"count(feedpulse_tenant_status{{{tsel}}} {code_expr}) or vector(0)"

    stall = f"{c.stall_after // 60} min" if c.stall_after >= 120 else f"{c.stall_after} s"
    panels = [_text(pid(), _pos(0, 0, 24, 3), HEADER.format(display=c.display_name, stall=stall))]
    stats = [
        ("Tenants", f"count(feedpulse_tenant_status{{{tsel}}}) or vector(0)", None, "Enabled in the inventory, running a poller, or seen in the stream."),
        ("Flowing", count("== 0"), [{"color": "green", "value": None}], "Cycles succeed and records are landing."),
        ("Quiet", count("== 1"), [{"color": "blue", "value": None}], "Cycles succeed, no records in 24 h. Not a fault."),
        ("Failing", count("== 4"), RED_IF_ANY, "Last cycle failed. The table says why and who acts."),
        ("Stalled / down", f"({count('== 5')}) + ({count('== 6')})", RED_IF_ANY, "No completed cycle in the stall window, or poller not running."),
        ("Not deployed", count("== 2"), ORANGE_IF_ANY, "Enabled in the inventory but no poller runs."),
        ("Records 24h", f"sum(feedpulse_records_24h{{{tsel}}}) or vector(0)", None, "Records that landed in the stream."),
        ("Monitor age", f'time() - min(feedpulse_component_last_run_timestamp_seconds{{{sel}, component=~"runtime|sink"}})',
         [{"color": "green", "value": None}, {"color": "orange", "value": 120}, {"color": "red", "value": 600}],
         "Seconds since feedpulse last read this connector. Over 10 minutes = the monitor itself is blind."),
    ]
    for i, (title, expr, steps, desc) in enumerate(stats):
        unit = "s" if title == "Monitor age" else "none"
        panels.append(_stat(pid(), title, expr, _pos(i * 3, 3, 3, 4), desc, steps, unit))

    panels.append(_tenant_table(pid(), c, _pos(0, 7, 24, 12)))

    panels.append({
        "id": pid(), "type": "timeseries", "title": "Records per hour, by tenant", "datasource": PROM, "gridPos": _pos(0, 19, 12, 8),
        "targets": [_target(f"feedpulse_records_1h{{{tsel}}}", legend="{{tenant}}")],
        "fieldConfig": {"defaults": {"unit": "short", "custom": {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 8, "showPoints": "never"}},
                        "overrides": []},
        "options": {"legend": {"displayMode": "table", "placement": "right", "calcs": ["lastNotNull", "max"]},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
    })
    panels.append({
        "id": pid(), "type": "bargauge", "title": "Failed cycles (24h) by cause", "datasource": PROM, "gridPos": _pos(12, 19, 12, 8),
        "description": "Empty means no failed cycles in the last 24 hours.",
        "targets": [_target(f"sum by (cause) (feedpulse_failed_cycles_by_cause_24h{{{tsel}}})", legend="{{cause}}", instant=True)],
        "fieldConfig": {"defaults": {"unit": "short", "noValue": "no failed cycles", "color": {"mode": "thresholds"},
                                     "thresholds": {"mode": "absolute", "steps": [{"color": "orange", "value": None}]}},
                        "overrides": []},
        "options": {"displayMode": "gradient", "orientation": "horizontal", "showUnfilled": True,
                    "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}},
    })

    dims = list(c.sink["dimensions"])[:2]
    gap_width = 24 - 6 * len(dims)
    panels.append({
        "id": pid(), "type": "table", "title": "Inventory gaps", "datasource": PROM, "gridPos": _pos(0, 27, gap_width, 8),
        "description": "NOT DEPLOYED: enabled in the inventory but no poller (Owner customer = credentials/consent missing, "
                       "platform = ready to deploy). ORPHAN: poller or data with no inventory entry (offboarded customer?).",
        "targets": [_target(f'feedpulse_tenant_row{{{tsel}, state=~"NOT DEPLOYED|ORPHAN"}}', instant=True, table=True)],
        "transformations": [{"id": "organize", "options": {
            "excludeByName": {k: True for k in ("Time", "Value", "__name__", "connector", "job", "instance", "expected", "deployed")},
            "renameByName": {"tenant": "Tenant", "name": "Name", "state": "State", "owner": "Owner", "ready": "Credentials ready", "reason": "Reason"}}}],
        "fieldConfig": {"defaults": {}, "overrides": []},
        "options": {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
    })
    for i, dim in enumerate(dims):
        panels.append({
            "id": pid(), "type": "piechart", "title": f"Records 24h by {dim}", "datasource": PROM, "gridPos": _pos(gap_width + 6 * i, 27, 6, 8),
            "targets": [_target(f'sum by (value) (feedpulse_records_24h_by_dim{{{tsel}, dim="{dim}"}})', legend="{{value}}", instant=True)],
            "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
            "options": {"pieType": "donut", "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "legend": {"displayMode": "table", "placement": "right", "values": ["value"]}},
        })

    panels.append(_logs(pid(), "Records landing in the stream (summary fields only)", n, "sink", _pos(0, 35, 24, 10),
                        "One line per record that matched this connector. Payloads are never shipped."))
    panels.append(_logs(pid(), "Poller logs", n, "runtime", _pos(0, 45, 24, 10),
                        "Log lines of every poller instance. Use the search box, e.g. 403 or throttl."))
    health = _stat(pid(), "Monitor components", f"feedpulse_component_up{{{sel}}}", _pos(0, 55, 24, 3),
                   "inventory / runtime / sink readers inside feedpulse for this connector.", RED_IF_ANY)
    health["targets"][0]["legendFormat"] = "{{component}}"
    health["options"]["textMode"] = "value_and_name"
    health["fieldConfig"]["defaults"]["thresholds"]["steps"] = [{"color": "red", "value": None}, {"color": "green", "value": 1}]
    health["fieldConfig"]["defaults"]["mappings"] = _value_map({"1": {"text": "UP", "index": 0}, "0": {"text": "DOWN", "index": 1}})
    panels.append(health)

    return {
        "uid": dashboard_uid(n), "title": f"feedpulse · {c.display_name}", "tags": ["feedpulse"],
        "timezone": "browser", "schemaVersion": 39, "editable": True, "refresh": "1m",
        "time": {"from": "now-6h", "to": "now"},
        "links": [{"title": "Fleet overview", "type": "link", "url": f"/d/{OVERVIEW_UID}", "icon": "dashboard"}],
        "templating": {"list": [
            {"name": "tenant", "label": "Tenant", "type": "query", "datasource": PROM,
             "query": {"query": f"label_values(feedpulse_tenant_status{{{sel}}}, tenant)", "refId": "tenant"},
             "definition": f"label_values(feedpulse_tenant_status{{{sel}}}, tenant)",
             "includeAll": True, "multi": True, "allValue": ".*", "refresh": 2, "sort": 1,
             "current": {"selected": True, "text": ["All"], "value": ["$__all"]}},
            {"name": "search", "label": "Log search", "type": "textbox", "query": "", "current": {"text": "", "value": ""}},
        ]},
        "panels": panels,
    }


# ---- fleet overview --------------------------------------------------------------------
def overview_dashboard(connectors: list[Connector]) -> dict:
    pid = _Ids()

    def by_connector(cond: str) -> str:
        return f"count by (connector) ({cond}) or (count by (connector) (feedpulse_tenant_status) * 0)"

    columns = [
        ("A", "Tenants", "count by (connector) (feedpulse_tenant_status)"),
        ("B", "Flowing", by_connector("feedpulse_tenant_status == 0")),
        ("C", "Quiet", by_connector("feedpulse_tenant_status == 1")),
        ("D", "Failing", by_connector("feedpulse_tenant_status == 4")),
        ("E", "Stalled / down", by_connector("(feedpulse_tenant_status == 5) or (feedpulse_tenant_status == 6)")),
        ("F", "Not deployed", by_connector("feedpulse_tenant_status == 2")),
        ("G", "Orphans", by_connector("feedpulse_tenant_status == 3")),
        ("H", "Records 24h", "sum by (connector) (feedpulse_records_24h)"),
        ("I", "Monitor up", "min by (connector) (feedpulse_component_up)"),
    ]
    rename = {"connector": "Connector", **{f"Value #{ref}": header for ref, header, _ in columns}}
    bad_if_any = [{"matcher": {"id": "byName", "options": col},
                   "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                  {"id": "thresholds", "value": {"mode": "absolute", "steps": RED_IF_ANY}}]}
                  for col in ("Failing", "Stalled / down")]
    table = {
        "id": pid(), "type": "table", "title": "Connectors", "datasource": PROM, "gridPos": _pos(0, 7, 24, 9),
        "description": "Click a connector to open its dashboard.",
        "targets": [_target(expr, ref=ref, instant=True, table=True) for ref, _, expr in columns],
        "transformations": [{"id": "merge", "options": {}},
                            {"id": "organize", "options": {"excludeByName": {"Time": True}, "renameByName": rename}}],
        "fieldConfig": {"defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}, "decimals": 0},
                        "overrides": [
                            {"matcher": {"id": "byName", "options": "Connector"},
                             "properties": [{"id": "links", "value": [{"title": "Open dashboard", "url": "/d/feedpulse-${__value.raw}"}]}]},
                            {"matcher": {"id": "byName", "options": "Monitor up"},
                             "properties": [{"id": "mappings", "value": _value_map({"1": {"text": "UP", "color": "green", "index": 0},
                                                                                     "0": {"text": "DOWN", "color": "red", "index": 1}})},
                                            {"id": "custom.cellOptions", "value": {"type": "color-text"}}]},
                            *bad_if_any]},
        "options": {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
    }
    intro = ("**feedpulse fleet overview** — every connector, every tenant, one verdict each. "
             "Red numbers need someone; open the connector to see who (Owner) and why (Reason).")
    stats = [
        ("Connectors", "count(count by (connector) (feedpulse_tenant_status)) or vector(0)", None),
        ("Tenants", "count(feedpulse_tenant_status) or vector(0)", None),
        ("Failing", "count(feedpulse_tenant_status == 4) or vector(0)", RED_IF_ANY),
        ("Stalled / down", "count((feedpulse_tenant_status == 5) or (feedpulse_tenant_status == 6)) or vector(0)", RED_IF_ANY),
        ("Not deployed", "count(feedpulse_tenant_status == 2) or vector(0)", ORANGE_IF_ANY),
        ("Orphans", "count(feedpulse_tenant_status == 3) or vector(0)", ORANGE_IF_ANY),
    ]
    panels = [_text(pid(), _pos(0, 0, 24, 3), intro)]
    panels += [_stat(pid(), t, e, _pos(i * 4, 3, 4, 4), "", s) for i, (t, e, s) in enumerate(stats)]
    panels.append(table)
    return {
        "uid": OVERVIEW_UID, "title": "feedpulse · Fleet overview", "tags": ["feedpulse"], "timezone": "browser",
        "schemaVersion": 39, "editable": True, "refresh": "1m", "time": {"from": "now-6h", "to": "now"},
        "links": [{"title": f"feedpulse · {c.display_name}", "type": "link", "url": f"/d/{dashboard_uid(c.name)}"} for c in connectors],
        "templating": {"list": []}, "panels": panels,
    }


# ---- alerting ----------------------------------------------------------------------------
def _rule_data(expr: str) -> list[dict]:
    expr_ds = {"type": "__expr__", "uid": "__expr__"}
    return [
        {"refId": "A", "relativeTimeRange": {"from": 600, "to": 0}, "datasourceUid": PROM_UID,
         "model": {"refId": "A", "expr": expr, "instant": True, "range": False, "intervalMs": 1000,
                   "maxDataPoints": 43200, "datasource": PROM}},
        {"refId": "B", "relativeTimeRange": {"from": 0, "to": 0}, "datasourceUid": "__expr__",
         "model": {"refId": "B", "type": "reduce", "expression": "A", "reducer": "last", "datasource": expr_ds}},
        {"refId": "C", "relativeTimeRange": {"from": 0, "to": 0}, "datasourceUid": "__expr__",
         "model": {"refId": "C", "type": "threshold", "expression": "B", "datasource": expr_ds,
                   "conditions": [{"evaluator": {"type": "gt", "params": [0]}}]}},
    ]


def _summary_template() -> str:
    """Alert text from the value. Uses .Labels/.Values (no '$'), so provisioning env
    interpolation can't eat it."""
    code = '(printf "%.0f" .Values.B.Value)'
    branches = [(str(ALERT_DOWN), "poller is not running"), (str(ALERT_STALLED), "no completed cycle within the stall window")]
    for i, cause in enumerate(CAUSES):
        if cause != "ok":
            branches.append((str(ALERT_FAILING_BASE + i), f"cycles failing: {CAUSE_TEXT[cause]} ({OWNER[cause]} side)"))
    text = "{{ .Labels.connector }} / {{ .Labels.tenant }}: "
    for j, (value, meaning) in enumerate(branches):
        text += ("{{ if " if j == 0 else "{{ else if ") + f'eq {code} "{value}"' + " }}" + meaning
    return text + "{{ else }}unhealthy{{ end }}"


def _tenant_rule(c: Connector) -> dict:
    return {
        "uid": f"fp-tenant-{c.name}"[:40],
        "title": f"feedpulse {c.name}: tenant unhealthy",
        "condition": "C",
        "data": _rule_data(f'max by (connector, tenant) (feedpulse_tenant_alert_code{{connector="{c.name}"}}) > 0'),
        # Healthy returns no series at all, so NoData must mean OK.
        "noDataState": "OK",
        "execErrState": "Error",
        "for": str(c.alerts.get("for", "20m")),
        "labels": {"feedpulse": "tenant"},
        "annotations": {
            "summary": _summary_template(),
            "description": "One alert per tenant: it fires once and resolves once. The value is the cause: "
                           "30 down, 20 stalled, 11 permission, 12 token/consent, 13 throttled, 14 sink, "
                           "15 inventory, 16 vendor API, 17 other.",
            "dashboard": f"/d/{dashboard_uid(c.name)}",
        },
        "isPaused": False,
    }


def _blind_rule() -> dict:
    expr = (
        'max by (connector) ('
        '(min by (connector) (feedpulse_component_up{component=~"runtime|sink"}) < bool 1) + on (connector) '
        '((time() - max by (connector) (feedpulse_component_last_run_timestamp_seconds{component="runtime"})) > bool 600)'
        ') or label_replace(absent(feedpulse_build_info), "connector", "all", "", "")'
    )
    return {
        "uid": "fp-monitor-blind", "title": "feedpulse: monitor is blind", "condition": "C", "data": _rule_data(expr),
        "noDataState": "OK", "execErrState": "Error", "for": "10m", "labels": {"feedpulse": "self"},
        "annotations": {
            "summary": "feedpulse cannot see {{ .Labels.connector }}: a reader is failing or the exporter is gone.",
            "description": "Without this rule a dead monitor looks exactly like a healthy fleet (no alerts).",
        },
        "isPaused": False,
    }


def alerting(connectors: list[Connector], receiver: str, webhook_url: str) -> dict:
    if receiver == "slack":
        settings = {"url": "${SLACK_WEBHOOK_URL}",
                    "title": "{{ .Status | toUpper }}: {{ .CommonLabels.connector }} / {{ .CommonLabels.tenant }}",
                    "text": "{{ range .Alerts }}{{ .Annotations.summary }}\n{{ end }}"}
    else:
        settings = {"url": webhook_url, "httpMethod": "POST"}
    rules = [_tenant_rule(c) for c in connectors if c.alerts.get("enabled", True)] + [_blind_rule()]
    return {
        "apiVersion": 1,
        "contactPoints": [{"orgId": 1, "name": "feedpulse", "receivers": [
            {"uid": "feedpulse-receiver", "type": receiver, "settings": settings, "disableResolveMessage": False}]}],
        "policies": [{"orgId": 1, "receiver": "feedpulse", "group_by": ["alertname", "connector", "tenant"],
                      "group_wait": "30s", "group_interval": "5m", "repeat_interval": "720h"}],
        "groups": [{"orgId": 1, "name": "feedpulse", "folder": FOLDER, "interval": "1m", "rules": rules}],
    }


# ---- write everything ------------------------------------------------------------------
def render_all(connectors: list[Connector], out: str | Path, receiver: str = "webhook",
               webhook_url: str = "http://alert-sink:8080/alerts", prometheus_url: str = "http://prometheus:9090",
               loki_url: str = "http://loki:3100", dashboards_path: str | None = None) -> list[Path]:
    out = Path(out)
    dash_dir = out / "dashboards"
    prov = out / "provisioning"
    for d in (dash_dir, prov / "datasources", prov / "dashboards", prov / "alerting", prov / "plugins"):
        d.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []

    def dump_yaml(path: Path, doc: Any) -> None:
        path.write_text("# Generated by `feedpulse render`. Edit the connector packs, not this file.\n"
                        + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=1000))
        written.append(path)

    dump_yaml(prov / "datasources" / "feedpulse.yaml", {"apiVersion": 1, "datasources": [
        {"name": "feedpulse-prometheus", "uid": PROM_UID, "type": "prometheus", "access": "proxy", "url": prometheus_url, "isDefault": True},
        {"name": "feedpulse-loki", "uid": LOKI_UID, "type": "loki", "access": "proxy", "url": loki_url},
    ]})
    dump_yaml(prov / "dashboards" / "feedpulse.yaml", {"apiVersion": 1, "providers": [
        {"name": "feedpulse", "folder": FOLDER, "type": "file", "disableDeletion": False, "allowUiUpdates": False,
         "options": {"path": dashboards_path or os.path.abspath(dash_dir)}}]})
    dump_yaml(prov / "alerting" / "feedpulse.yaml", alerting(connectors, receiver, webhook_url))

    for doc, filename in [(overview_dashboard(connectors), "overview.json")] + [
            (connector_dashboard(c), f"{c.name}.json") for c in connectors]:
        path = dash_dir / filename
        path.write_text(json.dumps(doc, indent=2) + "\n")
        written.append(path)
    return written
