import json

import yaml

from feedpulse.grafana import render_all


def test_render_writes_valid_provisioning(connectors, tmp_path):
    written = render_all(list(connectors.values()), tmp_path)
    names = {p.name for p in written}
    assert {"overview.json", "edr-vendor-a.json", "saas-audit-b.json", "feedpulse.yaml"} <= names

    uids = set()
    for path in (tmp_path / "dashboards").glob("*.json"):
        dash = json.loads(path.read_text())
        ids = [p["id"] for p in dash["panels"]]
        assert len(ids) == len(set(ids)), f"duplicate panel ids in {path.name}"
        assert len(dash["uid"]) <= 40
        uids.add(dash["uid"])
    assert len(uids) == 3

    alerting = yaml.safe_load((tmp_path / "provisioning" / "alerting" / "feedpulse.yaml").read_text())
    rules = alerting["groups"][0]["rules"]
    assert [r["uid"] for r in rules] == ["fp-tenant-edr-vendor-a", "fp-tenant-saas-audit-b", "fp-monitor-blind"]
    for rule in rules:
        assert rule["noDataState"] == "OK"  # healthy = no series, must not alert
        assert "$" not in json.dumps(rule)  # provisioning would interpolate it as an env var
    assert alerting["policies"][0]["group_by"] == ["alertname", "connector", "tenant"]


def test_slack_receiver_reads_url_from_env(connectors, tmp_path):
    render_all(list(connectors.values()), tmp_path, receiver="slack")
    alerting = yaml.safe_load((tmp_path / "provisioning" / "alerting" / "feedpulse.yaml").read_text())
    receiver = alerting["contactPoints"][0]["receivers"][0]
    assert receiver["type"] == "slack"
    assert receiver["settings"]["url"] == "${SLACK_WEBHOOK_URL}"
