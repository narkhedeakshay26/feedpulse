import pytest

from feedpulse.config import ConfigError, load_connector
from feedpulse.cycles import classify

GOOD = """
name: test-conn
runtime: {type: docker, match: '^p-(?P<tenant>.+)$'}
cycle: {start: 'begin', end: 'done'}
sink: {bootstrap: 'k1:9092,k2:9092', topics: t1, tenant_path: meta.tenant}
"""


def write(tmp_path, text, name="test-conn"):
    d = tmp_path / name
    d.mkdir()
    (d / "connector.yaml").write_text(text)
    return d


def test_demo_connectors_load(connectors):
    assert set(connectors) == {"edr-vendor-a", "saas-audit-b"}
    a, b = connectors["edr-vendor-a"], connectors["saas-audit-b"]
    assert a.hooks is None and b.hooks is not None
    assert a.exclude == frozenset({"sandbox"})
    assert a.sink["topics"] == ["detections.edr"]
    assert a.stall_after == 90


def test_vendor_vocabulary_needs_errors_yaml(connectors):
    b = connectors["saas-audit-b"]
    assert classify('level=error msg="QuotaExhausted: daily API budget used"', b.errors) == "throttled"
    assert classify('level=error msg="ConsentMissing: grant removed"', b.errors) == "token"


def test_minimal_connector_gets_defaults(tmp_path):
    c = load_connector(write(tmp_path, GOOD))
    assert c.sink["bootstrap"] == ["k1:9092", "k2:9092"]
    assert c.sink["topics"] == ["t1"]
    assert c.inventory["type"] == "none"
    assert c.stall_after == 1500
    assert c.alerts["for"] == "20m"


@pytest.mark.parametrize("bad,message", [
    (GOOD.replace("(?P<tenant>.+)", "(.+)"), "tenant"),
    (GOOD.replace("tenant_path: meta.tenant", "tenant_path: ''"), "tenant_path"),
    (GOOD.replace("name: test-conn", "name: Bad_Name"), "name"),
    (GOOD.replace("type: docker", "type: nomad"), "runtime.type"),
    (GOOD.replace("start: 'begin'", "start: '('"), "invalid regular expression"),
])
def test_config_errors_name_the_field(tmp_path, bad, message):
    with pytest.raises(ConfigError, match=message):
        load_connector(write(tmp_path, bad))


def test_errors_yaml_rules_run_before_defaults(tmp_path):
    d = write(tmp_path, GOOD)
    (d / "errors.yaml").write_text("rules:\n  - cause: api\n    match: '403'\n")
    c = load_connector(d)
    assert classify("HTTP 403", c.errors) == "api"


def test_errors_yaml_rejects_unknown_cause(tmp_path):
    d = write(tmp_path, GOOD)
    (d / "errors.yaml").write_text("rules:\n  - cause: weird\n    match: x\n")
    with pytest.raises(ConfigError, match="cause must be one of"):
        load_connector(d)
