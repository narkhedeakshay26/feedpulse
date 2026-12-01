"""Fake tenant poller for the feedpulse demo.

One container = one tenant of one connector. MODE picks the behaviour feedpulse must detect:

    healthy     records most cycles                      -> FLOWING
    quiet       cycles succeed with 0 records            -> QUIET
    permission  every cycle fails with an access error   -> FAILING (customer side)
    throttled   every cycle fails with a quota error     -> FAILING (vendor side)
    crash       a few good cycles, then the process dies -> DOWN
    noise       records from ANOTHER vendor into a shared topic (feedpulse must ignore them)

PROFILE picks the vendor's style: "a" = bracketed log + flat record, "b" = logfmt + nested record.
"""
import datetime as dt
import json
import os
import random
import sys
import time
import uuid

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

TENANT = os.environ["TENANT"]
TOPIC = os.environ["TOPIC"]
CONNECTOR = os.environ.get("CONNECTOR", "edr-vendor-a")
PROFILE = os.environ.get("PROFILE", "a")
MODE = os.environ.get("MODE", "healthy")
INTERVAL = int(os.environ.get("INTERVAL", "30"))
CRASH_AFTER = int(os.environ.get("CRASH_AFTER", "3"))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092").split(",")

PHRASES = {
    "a": {"start": "cycle start", "end": "cycle end, next in {i}s", "fetched": "fetched {n} alerts", "sent": "sent {n} records to {t}"},
    "b": {"start": "poll begin", "end": "poll done", "fetched": "pulled {n} events", "sent": "published {n}"},
}
ERRORS = {
    ("a", "permission"): "api returned 403 Forbidden: missing scope alerts.read",
    ("a", "throttled"): "api returned 429 Too Many Requests",
    ("b", "permission"): "ConsentMissing: tenant admin removed the integration grant",
    ("b", "throttled"): "QuotaExhausted: daily API budget used, next window in 6h",
}
SEVERITIES, WEIGHTS = ["low", "medium", "high", "critical"], [5, 4, 2, 1]
PRODUCTS = ["endpoint", "email", "identity", "cloud-apps"]
TITLES = ["Suspicious PowerShell command line", "Phishing link clicked", "Impossible travel sign-in",
          "Ransomware behaviour blocked", "Unusual mailbox forwarding rule", "Credential dumping attempt"]
APPS, ACTIONS = ["drive", "login", "admin", "calendar"], ["file.share", "login.success", "role.assign", "event.create"]


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def log(level: str, msg: str) -> None:
    if PROFILE == "a":
        print(f"{now().isoformat(timespec='milliseconds')} [{TENANT}] [{level}] {msg}", flush=True)
    else:
        print(f'ts={now().isoformat(timespec="seconds")} level={level.lower()} tenant={TENANT} msg="{msg}"', flush=True)


def producer() -> KafkaProducer:
    for _ in range(90):
        try:
            return KafkaProducer(bootstrap_servers=BOOTSTRAP, key_serializer=str.encode,
                                 value_serializer=lambda v: json.dumps(v).encode())
        except NoBrokersAvailable:
            time.sleep(2)
    sys.exit("broker never became available")


recent_ids: list[str] = []
seq = 0


def record_a(source: str) -> dict:
    if recent_ids and random.random() < 0.3:  # an update of an alert already sent
        alert_id, status = random.choice(recent_ids), random.choice(["in_progress", "resolved"])
    else:
        alert_id, status = f"alrt-{uuid.uuid4().hex[:12]}", "new"
        recent_ids.append(alert_id)
        del recent_ids[:-50]
    return {"alert": {"id": alert_id, "status": status, "severity": random.choices(SEVERITIES, WEIGHTS)[0],
                      "product": random.choice(PRODUCTS), "title": random.choice(TITLES), "updated": now().isoformat()},
            "meta": {"tenant": TENANT, "source": source, "event_type": "alert"}}


def record_b() -> dict:
    global seq
    seq += 1
    return {"envelope": {"org": {"id": TENANT}, "kind": "audit", "schema": 2},
            "event": {"app": random.choice(APPS), "action": random.choice(ACTIONS),
                      "actor": f"user-{random.randint(1, 40):02d}", "time": now().isoformat()},
            "seq": seq}


def main() -> None:
    kafka = producer()
    phrases = PHRASES[PROFILE]
    source = "other-vendor" if MODE == "noise" else CONNECTOR
    cycle = 0
    while True:
        cycle += 1
        log("INFO", phrases["start"])
        if MODE == "crash" and cycle > CRASH_AFTER:
            log("ERROR", "unhandled exception while loading the cursor: KeyError('last_seen')")
            print("Traceback (most recent call last):\n  File \"/poller.py\", line 1, in <module>\nKeyError: 'last_seen'", flush=True)
            sys.exit(1)
        if MODE in ("permission", "throttled"):
            log("ERROR", ERRORS[(PROFILE, MODE)])
        else:
            n = 0 if MODE == "quiet" else random.choice([0, 1, 2, 3, 5, 8])
            log("INFO", phrases["fetched"].format(n=n))
            for _ in range(n):
                kafka.send(TOPIC, key=TENANT, value=record_b() if PROFILE == "b" else record_a(source))
            kafka.flush()
            log("INFO", phrases["sent"].format(n=n, t=TOPIC))
        log("INFO", phrases["end"].format(i=INTERVAL))
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
