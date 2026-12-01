"""Signal 2, ALIVE: is each tenant's poller running, and what do its cycles say.

Three runtimes share one loop (Runtime.poll_once): list instances, map each instance name to a
tenant with runtime.match, read new log lines, feed them to that tenant's cycle tracker.
On the first pass each instance's last log_window_seconds are replayed, so the 24h cycle
statistics are correct right after a restart, with no warm-up.
"""
from __future__ import annotations

import http.client
import json
import logging
import os
import socket
import ssl
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from ..config import Connector
from ..loki import Loki, Positions
from ..state import ConnectorState, Instance
from ..util import parse_ts

log = logging.getLogger("feedpulse.runtime")
MAX_LOKI_LINE = 500


def parse_timestamped(text: str) -> list[tuple[float, str]]:
    """Docker (timestamps=1) and Kubernetes (timestamps=true) prefix each line with RFC 3339."""
    out = []
    for raw in text.splitlines():
        if not raw:
            continue
        stamp, _, message = raw.partition(" ")
        try:
            out.append((parse_ts(stamp), message))
        except ValueError:
            continue
    return out


def demux(raw: bytes) -> str:
    """Docker multiplexes stdout/stderr for containers without a TTY: 8-byte header per frame."""
    if len(raw) >= 8 and raw[0] in (0, 1, 2) and raw[1:4] == b"\x00\x00\x00":
        frames, i = [], 0
        while i + 8 <= len(raw):
            size = int.from_bytes(raw[i + 4:i + 8], "big")
            frames.append(raw[i + 8:i + 8 + size])
            i += 8 + size
        raw = b"".join(frames)
    return raw.decode("utf-8", "replace")


class Runtime:
    def __init__(self, connector: Connector, state: ConnectorState, loki: Loki, positions: Positions):
        self.connector = connector
        self.cfg = connector.runtime
        self.state = state
        self.loki = loki
        self.positions = positions
        self.cursors: dict[str, float] = {}

    def list_instances(self) -> list[Instance]:
        raise NotImplementedError

    def read_logs(self, inst: Instance, since: float) -> list[tuple[float, str]]:
        raise NotImplementedError

    def tenant_of(self, name: str) -> str | None:
        m = self.cfg["match"].search(name)
        return m.group("tenant") if m else None

    def poll_once(self) -> dict[str, int]:
        now = time.time()
        instances = [i for i in self.list_instances() if not self.state.excluded(i.tenant)]
        by_tenant: dict[str, list[Instance]] = {}
        for inst in instances:
            by_tenant.setdefault(inst.tenant, []).append(inst)
        self.state.set_instances(by_tenant)

        window = float(self.cfg["log_window_seconds"])
        pending: list = []
        new_positions: dict[str, float] = {}
        lines_read = 0
        for inst in instances:
            if not inst.started:
                continue  # container/pod never started: no logs yet, and asking would error
            last = self.cursors.get(inst.key)
            since = last if last is not None else now - window
            try:
                lines = self.read_logs(inst, since)
            except Exception as exc:  # noqa: BLE001 - one bad instance must not hide the others
                log.warning("%s: reading logs of %s failed: %s", self.connector.name, inst.name, exc)
                continue
            pos_key = f"runtime:{self.connector.name}:{inst.key}"
            pushed = float(self.positions.get(pos_key, 0.0))
            newest = last or 0.0
            for ts, line in lines:
                if last is not None and ts <= last:
                    continue
                lines_read += 1
                self.state.feed_line(inst.tenant, ts, line)
                newest = max(newest, ts)
                # Pod logs go to Loki, minus lines that look like payload dumps.
                if self.loki.enabled and ts > pushed and not line.lstrip().startswith(("{", "[")):
                    labels = {"connector": self.connector.name, "stream": "runtime", "tenant": inst.tenant}
                    pending.append((labels, ts, line[:MAX_LOKI_LINE]))
                    new_positions[pos_key] = max(new_positions.get(pos_key, 0.0), ts)
            self.cursors[inst.key] = newest or since

        if pending and self.loki.push(pending):
            for key, value in new_positions.items():
                self.positions.set(key, value)
            self.positions.save()
        self.state.ok("runtime")
        return {"instances": len(instances), "lines": lines_read}


# ---- Docker ----------------------------------------------------------------------------
class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path: str, timeout: float = 30):
        super().__init__("localhost", timeout=timeout)
        self._socket_path = path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


def _docker_time(value: str | None) -> float | None:
    if not value or value.startswith("0001-"):
        return None
    try:
        return parse_ts(value)
    except ValueError:
        return None


class DockerRuntime(Runtime):
    """Docker Engine API over the unix socket, or over HTTP (e.g. a read-only socket proxy)."""

    def __init__(self, *args: Any):
        super().__init__(*args)
        d = self.cfg.get("docker") or {}
        self.socket_path = d.get("socket", "/var/run/docker.sock")
        self.base_url = (d.get("url") or "").rstrip("/") or None

    def _get(self, path: str) -> bytes:
        if self.base_url:
            with urllib.request.urlopen(self.base_url + path, timeout=30) as resp:
                return resp.read()
        conn = _UnixHTTPConnection(self.socket_path)
        try:
            conn.request("GET", path, headers={"Host": "docker"})
            resp = conn.getresponse()
            body = resp.read()
            if resp.status >= 400:
                raise RuntimeError(f"docker API {path.split('?')[0]} returned HTTP {resp.status}: {body[:200]!r}")
            return body
        finally:
            conn.close()

    def list_instances(self) -> list[Instance]:
        out = []
        for c in json.loads(self._get("/containers/json?all=1")):
            name = (c.get("Names") or ["/"])[0].lstrip("/")
            tenant = self.tenant_of(name)
            if not tenant:
                continue
            info = json.loads(self._get(f"/containers/{c['Id']}/json"))
            st = info.get("State") or {}
            started_at = _docker_time(st.get("StartedAt"))
            out.append(Instance(
                key=c["Id"], name=name, tenant=tenant,
                running=bool(st.get("Running")) and not st.get("Restarting"),
                restarts=int(info.get("RestartCount") or 0),
                started_at=started_at, started=started_at is not None,
            ))
        return out

    def read_logs(self, inst: Instance, since: float) -> list[tuple[float, str]]:
        raw = self._get(f"/containers/{inst.key}/logs?stdout=1&stderr=1&timestamps=1&since={int(since)}")
        return parse_timestamped(demux(raw))


# ---- Kubernetes ------------------------------------------------------------------------
class KubernetesRuntime(Runtime):
    """Needs only: get/list pods and get pods/log in one namespace (see deploy/kubernetes/rbac.yaml)."""

    SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"

    def __init__(self, *args: Any):
        super().__init__(*args)
        k = self.cfg.get("kubernetes") or {}
        self.api = str(k.get("api") or "https://kubernetes.default.svc").rstrip("/")
        ns_file = Path(self.SA_DIR) / "namespace"
        self.namespace = k.get("namespace") or (ns_file.read_text().strip() if ns_file.exists() else "default")
        self.container = k.get("container")
        self.token_file = k.get("token_file") or f"{self.SA_DIR}/token"
        ca_file = k.get("ca_file") or f"{self.SA_DIR}/ca.crt"
        self.ctx = ssl.create_default_context(cafile=ca_file if os.path.exists(ca_file) else None)
        if k.get("insecure_skip_tls_verify"):
            self.ctx.check_hostname = False
            self.ctx.verify_mode = ssl.CERT_NONE

    def _get(self, path: str) -> bytes:
        token = Path(self.token_file).read_text().strip()
        req = urllib.request.Request(self.api + path, headers={"Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(req, timeout=30, context=self.ctx) as resp:
            return resp.read()

    def list_instances(self) -> list[Instance]:
        doc = json.loads(self._get(f"/api/v1/namespaces/{self.namespace}/pods"))
        out = []
        for pod in doc.get("items", []):
            meta, status = pod.get("metadata") or {}, pod.get("status") or {}
            tenant = self.tenant_of(meta.get("name", ""))
            if not tenant:
                continue
            statuses = status.get("containerStatuses") or []
            if self.container:
                statuses = [s for s in statuses if s.get("name") == self.container]
            ready = any(c.get("type") == "Ready" and c.get("status") == "True" for c in status.get("conditions") or [])
            started_at = None
            started = False
            for s in statuses:
                state, last_state = s.get("state") or {}, s.get("lastState") or {}
                if "running" in state or "terminated" in state or "terminated" in last_state:
                    started = True
                if "running" in state and state["running"].get("startedAt"):
                    started_at = parse_ts(state["running"]["startedAt"])
            out.append(Instance(
                key=meta.get("uid") or meta.get("name", ""), name=meta.get("name", ""), tenant=tenant,
                running=status.get("phase") == "Running" and ready,
                restarts=sum(int(s.get("restartCount") or 0) for s in statuses),
                started_at=started_at, started=started,
            ))
        return out

    def read_logs(self, inst: Instance, since: float) -> list[tuple[float, str]]:
        query = {"timestamps": "true", "sinceTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(since))}
        if self.container:
            query["container"] = self.container
        raw = self._get(f"/api/v1/namespaces/{self.namespace}/pods/{inst.name}/log?{urllib.parse.urlencode(query)}")
        return parse_timestamped(raw.decode("utf-8", "replace"))


# ---- systemd ---------------------------------------------------------------------------
class SystemdRuntime(Runtime):
    """Pollers as systemd units on the same host. Runs systemctl and journalctl (read-only)."""

    @staticmethod
    def _run(*args: str) -> str:
        return subprocess.run(args, capture_output=True, text=True, timeout=30, check=True).stdout

    def _unit_names(self) -> set[str]:
        names = set()
        for cmd in (("systemctl", "list-units", "--all", "--plain", "--no-legend", "--no-pager", "--type=service"),
                    ("systemctl", "list-unit-files", "--plain", "--no-legend", "--no-pager", "--type=service")):
            for line in self._run(*cmd).splitlines():
                fields = line.split()
                if fields and fields[0].endswith(".service") and "@." not in fields[0]:
                    names.add(fields[0])
        return names

    def _show(self, unit: str) -> dict[str, str]:
        props = ["-p", "ActiveState", "-p", "NRestarts", "-p", "ActiveEnterTimestamp"]
        try:
            text = self._run("systemctl", "show", unit, *props, "--timestamp=unix")
        except subprocess.CalledProcessError:  # systemd < 248 has no --timestamp
            text = self._run("systemctl", "show", unit, *props)
        return dict(line.split("=", 1) for line in text.splitlines() if "=" in line)

    def list_instances(self) -> list[Instance]:
        out = []
        for unit in sorted(self._unit_names()):
            tenant = self.tenant_of(unit)
            if not tenant:
                continue
            props = self._show(unit)
            entered = props.get("ActiveEnterTimestamp", "")
            started_at = float(entered[1:]) if entered.startswith("@") and entered[1:].replace(".", "", 1).isdigit() else None
            out.append(Instance(
                key=unit, name=unit, tenant=tenant,
                running=props.get("ActiveState") == "active",
                restarts=int(props.get("NRestarts") or 0) if (props.get("NRestarts") or "0").isdigit() else 0,
                started_at=started_at, started=True,
            ))
        return out

    def read_logs(self, inst: Instance, since: float) -> list[tuple[float, str]]:
        out = []
        text = self._run("journalctl", "-u", inst.name, "-o", "json", "--no-pager", "--since", f"@{int(since)}")
        for line in text.splitlines():
            try:
                entry = json.loads(line)
            except ValueError:
                continue
            message = entry.get("MESSAGE")
            if isinstance(message, list):  # journald sends non-UTF-8 messages as byte arrays
                message = bytes(message).decode("utf-8", "replace")
            if message is None or "__REALTIME_TIMESTAMP" not in entry:
                continue
            out.append((int(entry["__REALTIME_TIMESTAMP"]) / 1e6, str(message)))
        return out


RUNTIME_CLASSES = {"docker": DockerRuntime, "kubernetes": KubernetesRuntime, "systemd": SystemdRuntime}


def make_runtime(connector: Connector, state: ConnectorState, loki: Loki, positions: Positions) -> Runtime:
    return RUNTIME_CLASSES[connector.runtime["type"]](connector, state, loki, positions)
