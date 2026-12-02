"""The verdict: one state per tenant, from the three signals.

The checks run in a fixed order and each one assumes the previous ones passed:

    deployment  ->  process  ->  liveness  ->  last cycle  ->  data

That order is what lets feedpulse tell "quiet" from "broken": a tenant only reaches the
data check after its poller has proven it is alive and its last cycle succeeded.
"""
from __future__ import annotations

from typing import Any

from .config import CAUSE_TEXT, CAUSES, OWNER

STATES = ("flowing", "quiet", "not_deployed", "orphan", "failing", "stalled", "down", "starting")
STATE_CODE = {state: i for i, state in enumerate(STATES)}
STATE_LABEL = {
    "flowing": "FLOWING",
    "quiet": "QUIET",
    "not_deployed": "NOT DEPLOYED",
    "orphan": "ORPHAN",
    "failing": "FAILING",
    "stalled": "STALLED",
    "down": "DOWN",
    "starting": "STARTING",
}

# Alert codes. The value carries the cause so the alert identity (connector + tenant) never
# changes while a tenant moves from one bad state to another: one message on fire, one on resolve.
ALERT_OK = 0
ALERT_FAILING_BASE = 10  # 10 + index in CAUSES: 11 permission, 12 token, 13 throttled ...
ALERT_STALLED = 20
ALERT_DOWN = 30


def alert_meaning(code: int) -> str:
    if code == ALERT_DOWN:
        return "poller is not running"
    if code == ALERT_STALLED:
        return "no completed cycle within the stall window"
    if ALERT_FAILING_BASE < code < ALERT_FAILING_BASE + len(CAUSES):
        cause = CAUSES[code - ALERT_FAILING_BASE]
        return f"cycles failing: {CAUSE_TEXT[cause]} ({OWNER[cause]} side)"
    return "healthy"


def decide(row: dict[str, Any], now: float, stall_after: float) -> tuple[str, int, str, str]:
    """Return (state, alert_code, reason, owner) for one tenant row."""
    deployed, expected = row["deployed"], row["expected"]

    if not deployed:
        if expected:
            if row.get("ready") is False:
                return "not_deployed", ALERT_OK, "enabled in the inventory; credentials or consent missing", "customer"
            return "not_deployed", ALERT_OK, "enabled in the inventory and ready; no poller running", "platform"
        if expected is None:
            # Inventory has never loaded: a stream-only tenant can't be told apart from an offboarded one yet.
            return "starting", ALERT_OK, "inventory not loaded yet; can't classify a tenant seen only in the stream", "-"
        return "orphan", ALERT_OK, "data in the stream but no poller and no inventory entry", "platform"

    if expected is False:
        return "orphan", ALERT_OK, "poller running for a tenant that is not enabled in the inventory", "platform"

    if not row["running"]:
        return "down", ALERT_DOWN, "poller is deployed but not running", "platform"

    last_end = row.get("last_cycle_end")
    if last_end is None or now - last_end > stall_after:
        started = row.get("started_at")
        if started is not None and now - started < stall_after:
            return "starting", ALERT_OK, "poller (re)started; first cycle not finished yet", "-"
        return "stalled", ALERT_STALLED, "no completed cycle within the stall window", "platform"

    cause = row.get("last_cycle_cause") or "ok"
    if cause != "ok":
        return "failing", ALERT_FAILING_BASE + CAUSES.index(cause), f"last cycle failed: {CAUSE_TEXT[cause]}", OWNER[cause]

    if row.get("records_24h", 0) > 0:
        return "flowing", ALERT_OK, "cycles succeed and data is landing", "-"
    return "quiet", ALERT_OK, "cycles succeed but the source has no new data (quiet tenant, not a fault)", "-"
