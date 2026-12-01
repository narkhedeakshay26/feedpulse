"""feedpulse command line.

    feedpulse run                       start the exporter (all connectors)
    feedpulse validate <connector>      check one connector pack against the live systems
    feedpulse classify <connector> TEXT which failure cause a log line gets
    feedpulse new <connector>           scaffold connectors/<connector>/ from the template
    feedpulse render --out DIR          write Grafana provisioning (dashboards + alerts)
    feedpulse status                    print the verdict table from a running exporter
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any

from .config import HOOK_NAMES, OWNER, ConfigError, find_connector, load_connectors
from .util import human_age


# ---- output helpers --------------------------------------------------------------------
def _line(mark: str, what: str, text: str) -> None:
    print(f"  {mark} {what:<10} {text}")


def print_rows(rows: list[dict[str, Any]], now: float) -> None:
    columns = [
        ("TENANT", lambda r: r["tenant"]),
        ("NAME", lambda r: r["name"]),
        ("STATE", lambda r: r["state_label"]),
        ("OWNER", lambda r: r["owner"]),
        ("LAST CYCLE", lambda r: human_age(now - r["last_cycle_end"]) if r["last_cycle_end"] else "-"),
        ("RESULT", lambda r: r["last_cycle_cause"] or "-"),
        ("FAILED/24H", lambda r: f"{r['failed_24h']}/{r['cycles_24h']}" if r["deployed"] else "-"),
        ("RECORDS/24H", lambda r: str(r["records_24h"])),
        ("LAST RECORD", lambda r: human_age(now - r["last_record_ts"]) if r["last_record_ts"] else "-"),
        ("REASON", lambda r: r["reason"]),
    ]
    if not rows:
        print("  (no tenants: nothing enabled in the inventory, running, or seen in the stream)")
        return
    table = [[h for h, _ in columns]] + [[str(fn(r)) for _, fn in columns] for r in rows]
    widths = [max(len(row[i]) for row in table) for i in range(len(columns) - 1)]
    for row in table:
        print("  " + "  ".join(cell.ljust(w) for cell, w in zip(row, widths)) + "  " + row[-1])


# ---- commands --------------------------------------------------------------------------
def cmd_run(args: argparse.Namespace) -> int:
    from .exporter import serve

    connectors = load_connectors(args.connectors, args.only or None)
    if not connectors:
        print(f"no connector packs found in {args.connectors}", file=sys.stderr)
        return 2
    serve(connectors)
    return 0


def cmd_validate(args: argparse.Namespace) -> int:
    from .adapters import Inventory, KafkaSink, make_runtime
    from .loki import Loki, Positions
    from .state import ConnectorState

    print(f"feedpulse validate {args.name}\n")
    try:
        c = find_connector(args.connectors, args.name)
    except ConfigError as exc:
        _line("✗", "config", str(exc))
        return 2
    hooks = ", ".join(h for h in HOOK_NAMES if c.hook(h)) or "none"
    _line("✓", "config", f"{c.directory}  runtime={c.runtime['type']}  inventory={c.inventory['type']}  "
                         f"topics={','.join(c.sink['topics'])}  error rules={len(c.errors)}  hooks={hooks}")
    state, loki, positions = ConnectorState(c), Loki(None), Positions(None)
    failures = 0

    try:
        Inventory(c, state).poll_once()
        if c.inventory["type"] == "none":
            _line("✓", "inventory", "type=none: every running poller counts as expected")
        else:
            inv = state.inventory
            enabled = [t for t, v in inv.items() if v["expected"]]
            ready = [t for t in enabled if inv[t]["ready"] is not False]
            _line("✓", "inventory", f"{len(inv)} tenants listed, {len(enabled)} enabled for this connector, {len(ready)} ready")
            if inv and not enabled:
                _line("!", "inventory", "no tenant matches enabled_when: check its field and value")
    except Exception as exc:  # noqa: BLE001
        failures += 1
        _line("✗", "inventory", str(exc))

    try:
        stats = make_runtime(c, state, loki, positions).poll_once()
        cycles = sum(len(t.closed) for t in state.trackers.values())
        _line("✓", "runtime", f"{stats['instances']} instances match {c.runtime['match'].pattern!r}; "
                              f"{stats['lines']} log lines read, {cycles} complete cycles found")
        if stats["instances"] == 0:
            _line("!", "runtime", "nothing matched: compare runtime.match with the real container/pod/unit names")
        elif stats["lines"] and cycles == 0:
            _line("!", "runtime", "lines were read but no cycle completed: compare cycle.start / cycle.end with the log")
    except Exception as exc:  # noqa: BLE001
        failures += 1
        _line("✗", "runtime", str(exc))

    try:
        scanned = KafkaSink(c, state, loki, positions).scan(args.sink_minutes * 60)
        accepted = sum(len(v) for v in state.records.values())
        _line("✓", "sink", f"{scanned} messages in the last {args.sink_minutes} min, "
                           f"{accepted} belong to this connector across {sum(1 for v in state.records.values() if v)} tenants")
        if scanned and not accepted:
            _line("!", "sink", "messages exist but none matched: check sink.filter and sink.tenant_path")
    except ImportError:
        failures += 1
        _line("✗", "sink", "kafka-python is not installed (pip install -r requirements.txt)")
    except Exception as exc:  # noqa: BLE001
        failures += 1
        _line("✗", "sink", str(exc))

    now = time.time()
    print()
    print_rows(state.snapshot(now), now)
    print()
    print("  Result: " + ("all three signals readable. Next: feedpulse render, then restart feedpulse and Grafana."
                          if not failures else f"{failures} signal(s) unreadable. Fix the ✗ lines above and run again."))
    return 1 if failures else 0


def cmd_classify(args: argparse.Namespace) -> int:
    c = find_connector(args.connectors, args.name)
    text = " ".join(args.text)
    if not c.cycle.error.search(text):
        print(f"note: this line does not match cycle.error ('{c.cycle.error.pattern}'),\n"
              "      so feedpulse would not treat it as an error at all.")
    for rule in c.errors:
        if rule.pattern.search(text):
            print(f"cause={rule.cause}  owner={OWNER[rule.cause]}  matched rule '{rule.pattern.pattern}'")
            return 0
    print("cause=other  owner=platform  (no rule matched: add one to errors.yaml)")
    return 0


def cmd_new(args: argparse.Namespace) -> int:
    from .config import NAME_RE, RESERVED_NAMES

    name = args.name
    if not NAME_RE.match(name) or name in RESERVED_NAMES:
        print(f"invalid name {name!r}: use 2-30 characters of a-z, 0-9 and '-'", file=sys.stderr)
        return 2
    root = Path(args.connectors)
    src, dst = root / "_template", root / name
    if dst.exists():
        print(f"{dst} already exists", file=sys.stderr)
        return 2
    shutil.copytree(src, dst)
    for path in dst.iterdir():
        if path.is_file():
            path.write_text(path.read_text().replace("__NAME__", name))
    print(f"created {dst}/")
    for path in sorted(dst.iterdir()):
        print(f"  {path.name}")
    print("\nNext: fill in connector.yaml (every field is explained inline), then errors.yaml,"
          f"\nthen run: feedpulse validate {name}")
    return 0


def cmd_render(args: argparse.Namespace) -> int:
    from .grafana import render_all

    connectors = load_connectors(args.connectors, args.only or None)
    for path in render_all(connectors, args.out, args.receiver, args.webhook_url, args.prometheus_url,
                           args.loki_url, args.dashboards_path):
        print(f"wrote {path}")
    print(f"{len(connectors)} connector(s): {', '.join(c.name for c in connectors)}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    with urllib.request.urlopen(args.url.rstrip("/") + "/status", timeout=10) as resp:
        doc = json.loads(resp.read())
    now = time.time()
    for name, conn in doc.items():
        if args.connector and name != args.connector:
            continue
        comps = "  ".join(f"{k}={'up' if v['up'] else 'DOWN'}" for k, v in conn["components"].items())
        print(f"\n{conn['display_name']} ({name})   {comps}\n")
        print_rows(conn["tenants"], now)
    print()
    return 0


def main(argv: list[str] | None = None) -> int:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--connectors", default=os.environ.get("FEEDPULSE_CONNECTORS_DIR", "connectors"),
                        help="directory holding the connector packs (default: ./connectors)")
    common.add_argument("--only", default=os.environ.get("FEEDPULSE_ONLY", ""), help="comma-separated connector names")
    common.add_argument("-v", "--verbose", action="store_true")

    parser = argparse.ArgumentParser(prog="feedpulse", description="Per-tenant data-feed health for connector fleets.")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run", parents=[common], help="start the exporter").set_defaults(fn=cmd_run)

    p = sub.add_parser("validate", parents=[common], help="check one connector against the live systems")
    p.add_argument("name")
    p.add_argument("--sink-minutes", type=int, default=60, help="how far back to read the stream (default 60)")
    p.set_defaults(fn=cmd_validate)

    p = sub.add_parser("classify", parents=[common], help="show which failure cause a log line gets")
    p.add_argument("name")
    p.add_argument("text", nargs="+")
    p.set_defaults(fn=cmd_classify)

    p = sub.add_parser("new", parents=[common], help="scaffold a connector pack from the template")
    p.add_argument("name")
    p.set_defaults(fn=cmd_new)

    p = sub.add_parser("render", parents=[common], help="write Grafana provisioning")
    p.add_argument("--out", default="build/grafana")
    p.add_argument("--receiver", choices=["webhook", "slack"], default=os.environ.get("FEEDPULSE_RECEIVER", "webhook"))
    p.add_argument("--webhook-url", default="http://alert-sink:8080/alerts")
    p.add_argument("--prometheus-url", default="http://prometheus:9090")
    p.add_argument("--loki-url", default="http://loki:3100")
    p.add_argument("--dashboards-path", default=None, help="where Grafana will see the dashboards dir (default: <out>/dashboards)")
    p.set_defaults(fn=cmd_render)

    p = sub.add_parser("status", parents=[common], help="print the verdict table from a running exporter")
    p.add_argument("--url", default="http://localhost:9464")
    p.add_argument("--connector")
    p.set_defaults(fn=cmd_status)

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        return args.fn(args)
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
