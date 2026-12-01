"""Signal 1, EXPECTED: which tenants should have this connector, and are they ready for it."""
from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import yaml

from ..config import Connector
from ..state import ConnectorState
from ..util import get_path


def match_rule(item: dict, rule: dict | None) -> bool:
    """enabled_when / ready_when: {field, contains | equals | present}."""
    if not rule:
        return True
    value = get_path(item, rule["field"])
    if "contains" in rule:
        want = rule["contains"]
        if isinstance(value, (list, tuple, set)):
            return str(want) in {str(v) for v in value}
        if isinstance(value, dict):
            return str(want) in value
        if isinstance(value, str):
            return str(want) in value
        return False
    if "equals" in rule:
        return value is not None and str(value) == str(rule["equals"])
    if "present" in rule:
        return (value not in (None, "", [], {})) == bool(rule["present"])
    return True


def _with_params(url: str, params: dict[str, Any]) -> str:
    parts = urllib.parse.urlsplit(url)
    query = dict(urllib.parse.parse_qsl(parts.query))
    query.update({k: str(v) for k, v in params.items()})
    return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))


class Inventory:
    def __init__(self, connector: Connector, state: ConnectorState):
        self.connector = connector
        self.cfg = connector.inventory
        self.state = state

    def poll_once(self) -> None:
        """On failure the caller logs it and the last good inventory stays in place."""
        if self.cfg["type"] != "none":
            self.state.set_inventory(self.fetch())
        self.state.ok("inventory")

    def fetch(self) -> dict[str, dict[str, Any]]:
        cfg = self.cfg
        if cfg["type"] == "file":
            doc = yaml.safe_load(Path(cfg["path"]).read_text())  # YAML is a superset of JSON
            items = get_path(doc, cfg.get("items_path")) if cfg.get("items_path") else doc
        else:
            items = self._fetch_http()
        if not isinstance(items, list):
            raise ValueError("inventory: expected a list of tenants (check items_path)")
        out: dict[str, dict[str, Any]] = {}
        for item in items:
            if not isinstance(item, dict):
                continue
            tenant = get_path(item, cfg["tenant_id"])
            if tenant in (None, ""):
                continue
            tenant = str(tenant)
            out[tenant] = {
                "name": str(get_path(item, cfg["name"]) or tenant),
                "expected": match_rule(item, cfg.get("enabled_when")),
                "ready": match_rule(item, cfg["ready_when"]) if cfg.get("ready_when") else None,
            }
        return out

    # ---- http --------------------------------------------------------------------------
    def _get_json(self, url: str) -> Any:
        headers = {"Accept": "application/json", **{k: str(v) for k, v in (self.cfg.get("headers") or {}).items()}}
        timeout = int(self.cfg.get("timeout_seconds", 20))
        last: Exception | None = None
        for attempt in range(3):  # inventory APIs are often flaky under bursts: retry with backoff
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as resp:
                    return json.loads(resp.read())
            except Exception as exc:  # noqa: BLE001
                last = exc
                if attempt < 2:
                    time.sleep(2 ** attempt)
        raise RuntimeError(f"inventory request failed after 3 attempts: {last}")

    def _fetch_http(self) -> list:
        cfg = self.cfg
        items_path = cfg.get("items_path")

        def extract(doc: Any) -> Any:
            return get_path(doc, items_path) if items_path else doc

        pagination = cfg.get("pagination")
        if not pagination:
            return extract(self._get_json(cfg["url"]))
        size = int(pagination.get("page_size", 100))
        offset_param = pagination.get("offset_param", "offset")
        limit_param = pagination.get("limit_param", "limit")
        out: list = []
        offset = 0
        for _ in range(1000):
            page = extract(self._get_json(_with_params(cfg["url"], {limit_param: size, offset_param: offset}))) or []
            out.extend(page)
            if len(page) < size:  # page until a short page: never trust a "total" field
                break
            offset += size
        return out
