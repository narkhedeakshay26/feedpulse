"""End to end without any external system: inventory file -> state -> verdict -> metrics."""
import json
import time
from types import SimpleNamespace

from feedpulse.adapters.inventory import Inventory, match_rule
from feedpulse.adapters.runtime import demux, parse_timestamped
from feedpulse.adapters.sink_kafka import KafkaSink
from feedpulse.loki import Loki, Positions
from feedpulse.metrics import Families, render
from feedpulse.state import ConnectorState, Instance


def msg(record, ts=None, offset=0, key=None):
    return SimpleNamespace(value=json.dumps(record).encode(), timestamp=int((ts or time.time()) * 1000),
                           partition=0, offset=offset, key=key)


def test_match_rule():
    item = {"integrations": ["a", "b"], "plan": "gold", "creds": {}}
    assert match_rule(item, {"field": "integrations", "contains": "b"})
    assert not match_rule(item, {"field": "integrations", "contains": "c"})
    assert match_rule(item, {"field": "plan", "equals": "gold"})
    assert match_rule(item, {"field": "creds", "present": False})
    assert match_rule(item, None)


def test_docker_log_demux_and_timestamps():
    line = b"2024-01-01T00:00:00.5Z cycle start\n"
    framed = b"\x01\x00\x00\x00" + len(line).to_bytes(4, "big") + line
    assert parse_timestamped(demux(framed)) == [(1704067200.5, "cycle start")]
    assert demux(line) == line.decode()  # TTY containers are not multiplexed


def test_shared_topic_filter_and_hooks(connectors):
    a = connectors["edr-vendor-a"]
    sink = KafkaSink(a, ConnectorState(a), Loki(None), Positions(None))
    mine = {"alert": {"id": "x1", "severity": "high"}, "meta": {"tenant": "acme", "source": "edr-vendor-a"}}
    other = {"alert": {"id": "x2"}, "meta": {"tenant": "acme", "source": "other-vendor"}}
    excluded = {"alert": {"id": "x3"}, "meta": {"tenant": "sandbox", "source": "edr-vendor-a"}}
    assert sink.handle(msg(mine))[0] == "acme"
    assert sink.handle(msg(other)) is None
    assert sink.handle(msg(excluded)) is None
    assert sink.handle(SimpleNamespace(value=b"not json", timestamp=0, partition=0, offset=1, key=None)) is None

    b = connectors["saas-audit-b"]
    sink_b = KafkaSink(b, ConnectorState(b), Loki(None), Positions(None))
    rec = {"envelope": {"org": {"id": "riverbend"}}, "event": {"app": "drive", "action": "file.share", "actor": "user-01"}, "seq": 7}
    tenant, _, record = sink_b.handle(msg(rec))
    assert tenant == "riverbend"
    assert sink_b.record_id(record) == "riverbend:drive:7"
    line = sink_b.loki_line(msg(rec, offset=42), record)
    assert "user-01" not in line and "app=drive" in line and "offset=42" in line


def test_full_verdict_and_metrics(connectors):
    c = connectors["edr-vendor-a"]
    st = ConnectorState(c)
    Inventory(c, st).poll_once()
    now = time.time()
    st.set_instances({
        "acme": [Instance("1", "poller-edr-a-acme", "acme", running=True, started_at=now - 3600)],
        "globex": [Instance("2", "poller-edr-a-globex", "globex", running=True, started_at=now - 3600)],
        "initech": [Instance("3", "poller-edr-a-initech", "initech", running=True, started_at=now - 3600)],
        "northwind": [Instance("4", "poller-edr-a-northwind", "northwind", running=False, started_at=now - 3600)],
    })
    for tenant, error in (("acme", None), ("globex", None), ("initech", "[ERROR] api returned 403 Forbidden")):
        st.feed_line(tenant, now - 20, "cycle start")
        if error:
            st.feed_line(tenant, now - 19, error)
        st.feed_line(tenant, now - 18, "cycle end")
    st.add_record("acme", now - 30, "alrt-1", {"severity": "high", "product": "email"})
    st.add_record("acme", now - 25, "alrt-1", {"severity": "high", "product": "email"})

    rows = {r["tenant"]: r for r in st.snapshot(now)}
    assert {t: r["state"] for t, r in rows.items()} == {
        "acme": "flowing", "globex": "quiet", "initech": "failing", "northwind": "down",
        "blueharbor": "not_deployed", "pinevalley": "not_deployed",
    }
    assert "sandbox" not in rows
    assert rows["pinevalley"]["owner"] == "customer" and rows["blueharbor"]["owner"] == "platform"
    assert rows["acme"]["records_24h"] == 2 and rows["acme"]["unique_ids_24h"] == 1

    text = render({"edr-vendor-a": st}, now=now)
    assert 'feedpulse_tenant_status{connector="edr-vendor-a",tenant="acme"} 0' in text
    assert 'feedpulse_tenant_alert_code{connector="edr-vendor-a",tenant="initech"} 11' in text
    assert 'feedpulse_tenant_alert_code{connector="edr-vendor-a",tenant="northwind"} 30' in text
    assert 'feedpulse_tenant_alert_code{connector="edr-vendor-a",tenant="blueharbor"}' not in text  # nothing to page on
    assert 'feedpulse_records_24h_by_dim{connector="edr-vendor-a",tenant="acme",dim="severity",value="high"} 2' in text


def test_metric_label_escaping():
    f = Families()
    f.add("m", "help", "gauge", {"x": 'a "b"\\c\nd'}, 1)
    assert 'm{x="a \\"b\\"\\\\c\\nd"} 1' in f.render()
