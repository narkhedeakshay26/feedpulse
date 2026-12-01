"""Vendor B's records:

    {"envelope": {"org": {"id": "acme"}, "kind": "audit"},
     "event": {"app": "drive", "action": "file.share", "actor": "...", "time": "..."},
     "seq": 42}

The tenant id is nested inside an envelope and there is no id field, so YAML paths aren't
enough: these hooks extract the tenant, build a stable id, and choose what is safe for Loki.
"""


def tenant(record):
    org = (record.get("envelope") or {}).get("org") or {}
    return str(org["id"]) if org.get("id") else None


def record_id(record):
    event = record.get("event") or {}
    if record.get("seq") is None:
        return None
    return f"{tenant(record)}:{event.get('app')}:{record['seq']}"


def summary(record):
    # Audit events name people. Ship only the app and the action, never the actor.
    event = record.get("event") or {}
    return {"app": event.get("app"), "action": event.get("action"), "seq": record.get("seq")}
