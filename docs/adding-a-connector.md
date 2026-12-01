# Adding a connector, step by step

**Goal:** a new integration (one vendor API, polled per tenant) gets a dashboard, Slack alerts and
a per-tenant verdict, without touching feedpulse's code or the pollers.

**Result:** `connectors/<name>/` with 2–3 files.
**Time:** about an hour the first time, much less once you know your pollers.

Work through the steps in order. Each ends with a **check**. Don't move on until it passes.

---

## Step 0: Collect five facts about the poller (15 min)

Answer these on a real poller before you write anything. Write the answers down; each one maps to one
section of `connector.yaml`.

| # | Question | How to find out | Goes to |
|---|---|---|---|
| 1 | What is the instance name, and where is the tenant id in it? | `docker ps --format '{{.Names}}'` · `kubectl -n <ns> get pods` · `systemctl list-units '<prefix>*'` | `runtime.match` |
| 2 | Which exact log line starts a cycle, and which ends it? | Follow one poller's log through one full cycle: `docker logs -f <name>` · `kubectl logs -f <pod>` · `journalctl -fu <unit>` | `cycle.start` / `cycle.end` |
| 3 | What do its errors look like? | `docker logs --since 168h <name> 2>&1 \| grep -E 'ERROR\|level=error' \| sort \| uniq -c \| sort -rn \| head -30` | `cycle.error`, `errors.yaml` |
| 4 | Where is the tenant id in a record? Is the topic shared? | Read one record: `rpk topic consume <topic> -n 1` or `kcat -C -b <broker> -t <topic> -c 1` | `sink.*` |
| 5 | Where is the list of tenants that should have this integration? | Your customer registry / CMDB / tenant API | `inventory.*` |

**Check:** the tenant id in answers 1, 4 and 5 is **the same string** for the same customer. If one
system says `acme` and another says `Acme-Retail-01`, normalise it in `hooks.py` (step 4) or with
the regex in `runtime.match`.

> Can't answer question 2 because the poller logs nothing per cycle? Add two log lines to the poller
> (`starting cycle` / `cycle finished`). It's the only poller change feedpulse ever needs.

---

## Step 1: Scaffold the pack (1 min)

```bash
make new NAME=acme-edr
# or: python -m feedpulse new acme-edr
```

```
created connectors/acme-edr/
  connector.yaml
  errors.yaml
  hooks.py.example
```

Name rules: 2–30 characters, `a-z 0-9 -`. The name appears in metric labels, dashboard URLs and alerts.

---

## Step 2: Fill in connector.yaml (20 min)

Open `connectors/acme-edr/connector.yaml`. Every key is explained inline. Fill it in top to bottom with
the five facts from step 0.

### 2a. Top

```yaml
name: acme-edr
display_name: "Acme EDR — alerts"
poll_interval_seconds: 300        # copy from the poller's config
```

`stall_after_seconds` defaults to 2.5 × the interval. Lower it only if the poller is very regular.

### 2b. inventory (fact 5)

```yaml
inventory:
  type: http
  url: https://registry.internal.example/api/tenants
  headers: { Authorization: "Bearer ${REGISTRY_TOKEN}" }   # secret from the environment, never inline
  pagination: { limit_param: limit, offset_param: offset, page_size: 100 }
  items_path: data
  tenant_id: tenant_slug
  name: display_name
  enabled_when: { field: products, contains: acme-edr }
  ready_when:   { field: integrations.acme-edr.credential_id, present: true }
```

- `enabled_when` decides which tenants are **expected**.
- `ready_when` is optional. It splits `NOT DEPLOYED` into "ready, platform deploys" and
  "credentials missing, customer acts".
- No registry at all? Use `type: none`. You lose `NOT DEPLOYED` and `ORPHAN`, nothing else.

### 2c. runtime (fact 1)

```yaml
runtime:
  type: kubernetes
  match: '^acme-edr-(?P<tenant>[a-z0-9-]+)-[a-z0-9]{8,10}-[a-z0-9]{5}$'   # Deployment pod names
  kubernetes: { namespace: pollers, container: poller }
```

- The regex must contain `(?P<tenant>…)`.
- Kubernetes Deployment pods end in `-<replicaset hash>-<pod hash>`. Anchor the pattern so the
  hashes aren't captured as part of the tenant.
- Docker: `match: '^acme-edr-(?P<tenant>.+)$'`. systemd: `match: '^acme-edr@(?P<tenant>.+)\.service$'`.

### 2d. cycle (fact 2)

```yaml
cycle:
  start: 'poll: begin'
  end: 'poll: done in \d+ms'
  fetched: 'got (?P<n>\d+) items'               # optional
```

- Patterns are **case-sensitive** regexes, matched anywhere in the line. Prefix with `(?i)` to ignore case.
- `error` defaults to `[ERROR]` / `[CRITICAL]` / `level=error` / a Python traceback. Override it
  only if the poller marks errors differently.

### 2e. sink (fact 4)

```yaml
sink:
  bootstrap: ${KAFKA_BOOTSTRAP}
  topics: [detections.alerts]
  filter: { path: meta.source, equals: acme-edr }   # shared topic → required; dedicated → delete
  tenant_path: meta.tenant                          # or "@key" if the message key is the tenant
  record_id_path: alert.id
  dimensions: { severity: alert.severity }
  summary_fields: { id: alert.id, severity: alert.severity, title: alert.title }
  security: { protocol: SSL, cafile: /etc/feedpulse/kafka/ca.pem, certfile: /etc/feedpulse/kafka/client.pem, keyfile: /etc/feedpulse/kafka/client.key }
```

> **`summary_fields` go to Loki.** Never list user names, e-mail addresses, IPs, message bodies or
> evidence. Ids, severities, categories and titles are fine.

### 2f. optional

```yaml
exclude:
  tenants: [internal-test]      # test tenants never alert
alerts:
  for: 20m
```

**Check:**

```bash
python -m feedpulse render --only acme-edr --out /tmp/fp-check    # loads and validates the pack
```

Any mistake is reported with the file and the field, e.g.
`connectors/acme-edr/connector.yaml runtime.match: needs a named group (?P<tenant>...)`.

---

## Step 3: Teach it the vendor's error words: errors.yaml (10 min)

Take the error list from step 0, question 3. For **each distinct message**, ask one question:
**who has to fix this?**

| Who fixes it | cause |
|---|---|
| The customer has to grant, re-grant or extend access | `permission` (403/401, scope) or `token` (consent, credentials) |
| Nobody; the vendor is limiting or failing | `throttled` (quota, 429) or `api` (5xx, outage) |
| Us | `sink` (Kafka), `inventory` (lookup) or leave as `other` and investigate |

Write the shortest pattern that matches. Order matters: the first match wins.

```yaml
include_defaults: true
rules:
  - cause: throttled
    match: 'QuotaExceeded|API call limit'
  - cause: token
    match: 'client .* not registered for this tenant'
```

**Check every line you collected:**

```bash
python -m feedpulse classify acme-edr '[ERROR] QuotaExceeded: 10000 calls per day'
# cause=throttled  owner=vendor  matched rule 'QuotaExceeded|API call limit'
```

If it says `note: this line does not match cycle.error`, feedpulse wouldn't even see it as an error.
Fix `cycle.error` first.

---

## Step 4: hooks.py, only if YAML isn't enough (0–15 min)

You need it when:

- the tenant id must be computed (nested in a list, needs lower-casing, two fields joined);
- recognising this connector's records needs more than one field;
- there is no single id field and you want unique counts;
- the safe Loki summary needs logic.

```bash
mv connectors/acme-edr/hooks.py.example connectors/acme-edr/hooks.py
```

Keep only the functions you need and delete the rest. Each takes one record (a dict), must be fast,
must not raise, and returns `None` when it can't answer. A defined hook **replaces** the matching YAML setting.

**Check:** `python -m feedpulse render --only acme-edr --out /tmp/fp-check` still passes (the hooks
file is imported during load).

---

## Step 5: Validate against the live systems (5 min)

Run it where feedpulse will run, so it has the same network, credentials and socket access:

```bash
python -m feedpulse validate acme-edr
# demo: make validate NAME=edr-vendor-a
```

```
feedpulse validate acme-edr

  ✓ config     connectors/acme-edr  runtime=kubernetes  inventory=http  topics=detections.alerts  error rules=8  hooks=none
  ✓ inventory  212 tenants listed, 41 enabled for this connector, 39 ready
  ✓ runtime    38 instances match '^acme-edr-…'; 21934 log lines read, 5412 complete cycles found
  ✓ sink       9120 messages in the last 60 min, 377 belong to this connector across 29 tenants

  TENANT …  STATE …  OWNER …  REASON
  …
```

**Read the warnings. Each one points at exactly one setting:**

| Message | Fix |
|---|---|
| `nothing matched: compare runtime.match with the real … names` | `runtime.match` |
| `lines were read but no cycle completed` | `cycle.start` / `cycle.end` |
| `no tenant matches enabled_when` | `inventory.enabled_when` field or value |
| `messages exist but none matched` | `sink.filter` / `sink.tenant_path` |
| Tenants show `ORPHAN` that clearly aren't | The tenant id differs between systems (step 0 check) |
| Everything `FAILING · other` | Add rules to `errors.yaml` (step 3) |

**Check:** the table matches what you know about these tenants. Pick three you know well and confirm
each verdict by hand.

---

## Step 6: Deploy (5 min)

```bash
python -m feedpulse render --out build/grafana     # dashboards + alert rules for all packs
```

- **Demo:** `make reload`
- **Production:** ship the pack to wherever feedpulse runs (image, ConfigMap or `/etc/feedpulse/connectors`),
  restart feedpulse, then copy `build/grafana/dashboards/*` and the alert provisioning into Grafana
  ([operations.md](operations.md#grafana)).

**Check:** the connector shows up on the fleet overview, and its dashboard lists the same tenants as `validate`.

---

## Step 7: Prove the alert path (10 min)

Never trust an alert you haven't seen fire. Pick a tenant and break it on purpose, in a way that's safe:

| Runtime | Break | Restore |
|---|---|---|
| Docker | `docker stop <poller>` | `docker start <poller>` |
| Kubernetes | `kubectl -n <ns> scale deploy/<poller> --replicas=0` | `--replicas=1` |
| systemd | `systemctl stop <unit>` | `systemctl start <unit>` |

Expect, in order:

1. **Dashboard:** the tenant turns `DOWN` within `runtime.poll_seconds` (30 s).
2. **Slack:** one `FIRING` message after `alerts.for` (20 min by default; set `for: 2m` temporarily if you're impatient).
3. **Restore:** one `RESOLVED` message after the next successful cycle.

Silence the tenant in Grafana while you test if others watch the channel (`connector=<name>`, `tenant=<id>`).

---

## Done checklist

- [ ] Tenant ids agree across instance names, records and inventory
- [ ] `validate` shows ✓ on all four lines and the verdicts look right for three known tenants
- [ ] Every collected error line classifies to the cause you'd expect
- [ ] `summary_fields` / `summary()` contain no personal data or payloads
- [ ] Test tenants are in `exclude.tenants`
- [ ] Dashboard visible; alert seen firing **and** resolving once
- [ ] Pack committed to git with a short note on where the facts came from
