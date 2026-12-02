import pytest

from feedpulse.status import ALERT_DOWN, ALERT_STALLED, alert_meaning, decide

NOW = 10_000.0
STALL = 90


def row(**overrides):
    base = {"deployed": True, "expected": True, "ready": True, "running": True, "started_at": NOW - 3600,
            "last_cycle_end": NOW - 10, "last_cycle_cause": "ok", "records_24h": 5}
    base.update(overrides)
    return base


@pytest.mark.parametrize("overrides,state,code,owner", [
    ({}, "flowing", 0, "-"),
    ({"records_24h": 0}, "quiet", 0, "-"),
    ({"last_cycle_cause": "permission"}, "failing", 11, "customer"),
    ({"last_cycle_cause": "throttled"}, "failing", 13, "vendor"),
    ({"last_cycle_cause": "sink"}, "failing", 14, "platform"),
    ({"last_cycle_end": NOW - 500}, "stalled", ALERT_STALLED, "platform"),
    ({"last_cycle_end": None}, "stalled", ALERT_STALLED, "platform"),
    ({"last_cycle_end": None, "started_at": NOW - 30}, "starting", 0, "-"),
    ({"last_cycle_end": NOW - 500, "started_at": NOW - 30}, "starting", 0, "-"),
    ({"running": False}, "down", ALERT_DOWN, "platform"),
    ({"expected": False}, "orphan", 0, "platform"),
    ({"deployed": False, "running": False}, "not_deployed", 0, "platform"),
    ({"deployed": False, "running": False, "ready": False}, "not_deployed", 0, "customer"),
    ({"deployed": False, "running": False, "expected": False}, "orphan", 0, "platform"),
    # inventory never loaded + tenant seen only in the stream: not an orphan, not an alert
    ({"deployed": False, "running": False, "expected": None, "ready": None, "started_at": None,
      "last_cycle_end": None, "last_cycle_cause": None, "records_24h": 5}, "starting", 0, "-"),
])
def test_decide(overrides, state, code, owner):
    got_state, got_code, reason, got_owner = decide(row(**overrides), NOW, STALL)
    assert (got_state, got_code, got_owner) == (state, code, owner)
    assert reason


def test_down_wins_over_failing_cycles():
    assert decide(row(running=False, last_cycle_cause="permission"), NOW, STALL)[0] == "down"


def test_unknown_inventory_never_makes_an_orphan():
    assert decide(row(expected=None), NOW, STALL)[0] == "flowing"


def test_alert_meaning():
    assert alert_meaning(30) == "poller is not running"
    assert "permission" in alert_meaning(11)
    assert alert_meaning(0) == "healthy"
