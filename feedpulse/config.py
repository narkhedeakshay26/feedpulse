"""Loads and validates connector packs.

A connector pack is one directory under connectors/:

    connectors/<name>/connector.yaml   required  what to watch and how to read it
    connectors/<name>/errors.yaml      optional  vendor error text -> failure cause
    connectors/<name>/hooks.py         optional  Python for record shapes YAML can't express

Every error message names the file and the field to fix.
"""
from __future__ import annotations

import importlib.util
import re
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any, Callable

import yaml

from .util import expand_env

# Why a cycle failed. The index is part of the wire format: feedpulse_last_cycle_status
# and the alert code (10 + index) use it. Append new causes at the end only.
CAUSES = ("ok", "permission", "token", "throttled", "sink", "inventory", "api", "other")

# Who has to act when a cycle fails for this cause.
OWNER = {
    "ok": "-",
    "permission": "customer",
    "token": "customer",
    "throttled": "vendor",
    "api": "vendor",
    "sink": "platform",
    "inventory": "platform",
    "other": "platform",
}

CAUSE_TEXT = {
    "ok": "ok",
    "permission": "permission denied (401/403)",
    "token": "token or consent problem",
    "throttled": "throttled by the vendor API",
    "sink": "could not write to the sink",
    "inventory": "inventory lookup failed",
    "api": "vendor API error",
    "other": "unclassified error",
}

# Built-in classification. First match wins, so the specific rules come first.
DEFAULT_ERROR_RULES = (
    ("token", r"invalid_client|invalid_grant|unauthorized_client|consent|token (request|refresh|endpoint|expired)"),
    ("permission", r"\b40[13]\b|forbidden|unauthori[sz]ed|access.?denied|insufficient.(scope|privilege)"),
    ("throttled", r"\b429\b|throttl|too many requests|rate.?limit"),
    ("sink", r"kafka|producer|broker|delivery fail"),
    ("inventory", r"inventory|catalog|registry"),
    ("api", r"\b5\d\d\b|timed? ?out|connection (reset|refused|error|aborted)|unavailable"),
)

# A log line that marks the current cycle as failed. Case-sensitive on purpose:
# "0 errors" must not fail a cycle.
DEFAULT_ERROR_LINE = r"\[(ERROR|CRITICAL|FATAL)\]|\blevel=(error|fatal|critical)\b|^Traceback \(most recent call last\)"

HOOK_NAMES = ("accept", "tenant", "record_id", "summary")
NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,29}$")
RESERVED_NAMES = {"overview"}
RUNTIMES = ("docker", "kubernetes", "systemd")
INVENTORIES = ("file", "http", "none")


class ConfigError(ValueError):
    """Raised with a message that names the file and the field to fix."""


@dataclass(frozen=True)
class ErrorRule:
    cause: str
    pattern: re.Pattern


@dataclass(frozen=True)
class CycleSpec:
    start: re.Pattern
    end: re.Pattern
    error: re.Pattern
    fetched: re.Pattern | None = None
    sent: re.Pattern | None = None


@dataclass
class Connector:
    name: str
    display_name: str
    directory: Path
    poll_interval: int
    stall_after: int
    inventory: dict[str, Any]
    runtime: dict[str, Any]
    cycle: CycleSpec
    sink: dict[str, Any]
    errors: list[ErrorRule]
    exclude: frozenset[str]
    alerts: dict[str, Any]
    hooks: ModuleType | None = None

    def hook(self, name: str) -> Callable | None:
        return getattr(self.hooks, name, None) if self.hooks else None


def _require(section: dict, key: str, where: str) -> Any:
    value = section.get(key)
    if value in (None, "", []):
        raise ConfigError(f"{where}: '{key}' is required")
    return value


def _regex(value: Any, where: str, flags: int = 0) -> re.Pattern:
    try:
        return re.compile(str(value), flags)
    except re.error as exc:
        raise ConfigError(f"{where}: invalid regular expression {value!r}: {exc}") from exc


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    return [str(v) for v in value]


def default_error_rules() -> list[ErrorRule]:
    return [ErrorRule(cause, re.compile(pattern, re.I)) for cause, pattern in DEFAULT_ERROR_RULES]


def load_error_rules(path: Path) -> list[ErrorRule]:
    """errors.yaml: your rules first, then (unless include_defaults: false) the built-in ones."""
    if not path.exists():
        return default_error_rules()
    doc = yaml.safe_load(path.read_text()) or {}
    if isinstance(doc, list):
        doc = {"rules": doc}
    rules = []
    for i, item in enumerate(doc.get("rules") or []):
        where = f"{path} rule #{i + 1}"
        if not isinstance(item, dict):
            raise ConfigError(f"{where}: each rule needs 'cause' and 'match'")
        cause = _require(item, "cause", where)
        if cause not in CAUSES[1:]:
            raise ConfigError(f"{where}: cause must be one of {', '.join(CAUSES[1:])}, got {cause!r}")
        rules.append(ErrorRule(cause, _regex(_require(item, "match", where), where, re.I)))
    if doc.get("include_defaults", True):
        rules.extend(default_error_rules())
    return rules


def _load_hooks(path: Path, name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"feedpulse_hooks_{name.replace('-', '_')}", path)
    if spec is None or spec.loader is None:
        raise ConfigError(f"{path}: cannot be imported")
    module = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(module)
    except Exception as exc:  # noqa: BLE001 - show any import problem with its file name
        raise ConfigError(f"{path}: failed to import: {exc}") from exc
    for hook in HOOK_NAMES:
        if hasattr(module, hook) and not callable(getattr(module, hook)):
            raise ConfigError(f"{path}: '{hook}' must be a function")
    return module


def _match_rule(rule: Any, where: str) -> None:
    if rule is None:
        return
    if not isinstance(rule, dict) or "field" not in rule or not ({"contains", "equals", "present"} & set(rule)):
        raise ConfigError(f"{where}: needs 'field' plus one of contains / equals / present")


def load_connector(directory: str | Path) -> Connector:
    directory = Path(directory)
    path = directory / "connector.yaml"
    if not path.exists():
        raise ConfigError(f"{directory}: connector.yaml not found")
    raw = expand_env(yaml.safe_load(path.read_text()) or {})
    w = str(path)

    name = str(_require(raw, "name", w))
    if not NAME_RE.match(name) or name in RESERVED_NAMES:
        raise ConfigError(f"{w}: name {name!r} must be 2-30 characters of a-z, 0-9 and '-' (and not 'overview')")
    poll = int(raw.get("poll_interval_seconds", 600))
    stall = int(raw.get("stall_after_seconds") or poll * 2.5)

    inv = dict(raw.get("inventory") or {"type": "none"})
    inv.setdefault("type", "file")
    if inv["type"] not in INVENTORIES:
        raise ConfigError(f"{w} inventory.type: one of {', '.join(INVENTORIES)}")
    if inv["type"] == "file":
        _require(inv, "path", f"{w} inventory")
    if inv["type"] == "http":
        _require(inv, "url", f"{w} inventory")
    inv.setdefault("tenant_id", "id")
    inv.setdefault("name", "name")
    inv["refresh_seconds"] = int(inv.get("refresh_seconds", 300))
    _match_rule(inv.get("enabled_when"), f"{w} inventory.enabled_when")
    _match_rule(inv.get("ready_when"), f"{w} inventory.ready_when")

    rt = dict(_require(raw, "runtime", w))
    if rt.get("type") not in RUNTIMES:
        raise ConfigError(f"{w} runtime.type: one of {', '.join(RUNTIMES)}")
    rt["match"] = _regex(_require(rt, "match", f"{w} runtime"), f"{w} runtime.match")
    if "tenant" not in rt["match"].groupindex:
        raise ConfigError(f"{w} runtime.match: needs a named group (?P<tenant>...) that captures the tenant id from the instance name")
    rt["poll_seconds"] = int(rt.get("poll_seconds", 30))
    rt["log_window_seconds"] = int(rt.get("log_window_seconds", 86400))

    cy = raw.get("cycle") or {}
    cw = f"{w} cycle"

    def counter(key: str) -> re.Pattern | None:
        if not cy.get(key):
            return None
        rx = _regex(cy[key], f"{cw}.{key}")
        if "n" not in rx.groupindex:
            raise ConfigError(f"{cw}.{key}: needs a named group (?P<n>\\d+) that captures the count")
        return rx

    cycle = CycleSpec(
        start=_regex(_require(cy, "start", cw), f"{cw}.start"),
        end=_regex(_require(cy, "end", cw), f"{cw}.end"),
        error=_regex(cy.get("error") or DEFAULT_ERROR_LINE, f"{cw}.error"),
        fetched=counter("fetched"),
        sent=counter("sent"),
    )

    sink = dict(_require(raw, "sink", w))
    sw = f"{w} sink"
    if sink.get("type", "kafka") != "kafka":
        raise ConfigError(f"{sw}.type: only 'kafka' is supported today")
    sink["type"] = "kafka"
    sink["bootstrap"] = _as_list(_require(sink, "bootstrap", sw))
    sink["topics"] = _as_list(_require(sink, "topics", sw))
    sink["window_hours"] = float(sink.get("window_hours", 25))
    dims = sink.get("dimensions") or {}
    if not isinstance(dims, dict) or len(dims) > 3:
        raise ConfigError(f"{sw}.dimensions: a mapping of up to 3 'name: path' entries")
    sink["dimensions"] = {str(k): str(v) for k, v in dims.items()}
    flt = sink.get("filter")
    if flt is not None and (not isinstance(flt, dict) or "path" not in flt):
        raise ConfigError(f"{sw}.filter: needs 'path' plus 'equals' or 'in'")

    hooks_path = directory / "hooks.py"
    hooks = _load_hooks(hooks_path, name) if hooks_path.exists() else None
    if not sink.get("tenant_path") and not (hooks and hasattr(hooks, "tenant")):
        raise ConfigError(f"{sw}: set tenant_path (a dotted path, or @key for the message key), or define tenant(record) in hooks.py")

    return Connector(
        name=name,
        display_name=str(raw.get("display_name") or name),
        directory=directory,
        poll_interval=poll,
        stall_after=stall,
        inventory=inv,
        runtime=rt,
        cycle=cycle,
        sink=sink,
        errors=load_error_rules(directory / "errors.yaml"),
        exclude=frozenset(_as_list((raw.get("exclude") or {}).get("tenants"))),
        alerts={"enabled": True, "for": "20m", **(raw.get("alerts") or {})},
        hooks=hooks,
    )


def _pack_dirs(root: Path) -> list[Path]:
    return sorted(
        p for p in root.iterdir()
        if p.is_dir() and not p.name.startswith(("_", ".")) and (p / "connector.yaml").exists()
    )


def load_connectors(root: str | Path, only: str | list[str] | None = None) -> list[Connector]:
    root = Path(root)
    if not root.is_dir():
        raise ConfigError(f"connectors directory not found: {root}")
    wanted = set(_as_list(only)) if only else None
    out: list[Connector] = []
    seen: dict[str, Path] = {}
    for directory in _pack_dirs(root):
        connector = load_connector(directory)
        if connector.name in seen:
            raise ConfigError(f"duplicate connector name {connector.name!r} in {seen[connector.name]} and {directory}")
        seen[connector.name] = directory
        if wanted is None or connector.name in wanted:
            out.append(connector)
    if wanted and (missing := wanted - set(seen)):
        raise ConfigError(f"unknown connector(s): {', '.join(sorted(missing))}")
    return out


def find_connector(root: str | Path, name: str) -> Connector:
    """Load one connector without letting a broken neighbour get in the way."""
    direct = Path(root) / name
    if (direct / "connector.yaml").exists():
        return load_connector(direct)
    return load_connectors(root, only=name)[0]
