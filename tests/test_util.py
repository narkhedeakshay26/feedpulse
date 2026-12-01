import pytest

from feedpulse.util import expand_env, get_path, human_age, parse_ts


def test_get_path_walks_dicts_and_lists():
    doc = {"a": {"b": [{"c": 1}, {"c": 2}]}}
    assert get_path(doc, "a.b.1.c") == 2
    assert get_path(doc, "a.b.9.c") is None
    assert get_path(doc, "a.x") is None
    assert get_path(doc, None) is None


def test_parse_ts_handles_nanoseconds_and_offsets():
    assert parse_ts("2024-01-01T00:00:00.123456789Z") == pytest.approx(1704067200.123456)
    assert parse_ts("2024-01-01T02:00:00+02:00") == 1704067200
    assert parse_ts("2024-01-01T00:00:00Z") == 1704067200


def test_expand_env_with_defaults(monkeypatch):
    monkeypatch.delenv("FP_TEST", raising=False)
    assert expand_env({"a": "${FP_TEST:-fallback}", "b": ["${FP_TEST}"]}) == {"a": "fallback", "b": [""]}
    monkeypatch.setenv("FP_TEST", "set")
    assert expand_env("x-${FP_TEST:-fallback}") == "x-set"


@pytest.mark.parametrize("seconds,text", [(None, "-"), (5, "5s"), (125, "2m"), (7200, "2h"), (3 * 86400, "3d")])
def test_human_age(seconds, text):
    assert human_age(seconds) == text
