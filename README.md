# feedpulse

**Per-tenant data-feed health for multi-tenant connector fleets.**

> The poller says *Running*. Is the customer's data actually arriving?
> If not: is it **us**, **them**, the **vendor**, or is the tenant just **quiet**?

[![ci](https://github.com/narkhedeakshay26/feedpulse/actions/workflows/ci.yml/badge.svg)](https://github.com/narkhedeakshay26/feedpulse/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.10%2B-blue)
![license](https://img.shields.io/badge/license-MIT-green)

feedpulse watches a fleet of per-tenant pollers (one small process per customer per integration:
an EDR alerts API, a SaaS audit-log API, a cloud event feed …) and gives **every tenant one verdict**,
a **reason**, and **who has to act**. It ships the dashboards and the Slack alerts with it.

Adding a new integration means writing a **connector pack**: 2–3 small files. No code changes in
feedpulse, and **no changes to the pollers themselves**.

---

## Contents

- [The problem](#the-problem)
- [How it works: three signals, one verdict](#how-it-works-three-signals-one-verdict)
- [The verdict: states, causes, owners](#the-verdict-states-causes-owners)
- [Quick start: the 5-minute demo](#quick-start-the-5-minute-demo)
- [Add a connector in 2–3 files](#add-a-connector-in-23-files)
- [The poller contract](#the-poller-contract)
- [Connector pack reference](#connector-pack-reference)
- [Alerting design](#alerting-design)
- [Metrics](#metrics)
- [Design decisions and trade-offs](#design-decisions-and-trade-offs)
- [Project layout](#project-layout)
- [CLI](#cli)
- [Roadmap](#roadmap)

---

## The problem

When you integrate with many SaaS/security vendors on behalf of many customers, you end up with
**N tenants × M integrations** small pollers. Each one wakes up every few minutes, calls a vendor API
with that tenant's credentials, and writes what it gets to a stream (Kafka).

Process monitoring answers "is the container up?". That is the wrong question. Every one of these
real failure modes looks **green** to it:

| What actually happens | Process monitor says | What you needed to know |
|---|---|---|
| Customer's admin revoked the app's consent; every cycle gets `403` | ✅ Running | Customer has to re-grant access |
| Process is alive but hung on a socket with no timeout | ✅ Running | Restart it; it's been silent for 6 hours |
| Cycles succeed, 0 records | ✅ Running | Is the tenant just quiet, or is our filter broken? |
| Vendor throttles the tenant all afternoon | ✅ Running | Vendor-side: wait, or ask for more quota |
| Customer bought the integration, nobody deployed the poller | (nothing to monitor) | It was never on |
| Customer left months ago, poller still running | ✅ Running | Offboard it |

feedpulse answers the question you actually have, per tenant, with evidence.

---

## How it works: three signals, one verdict

```mermaid
flowchart LR
    subgraph sources[Read-only sources]
        INV["<b>1. Inventory</b><br/>who SHOULD run<br/>(file / HTTP API)"]
        RT["<b>2. Runtime</b><br/>is the poller alive,<br/>do its cycles succeed<br/>(Docker / Kubernetes / systemd logs)"]
        SINK["<b>3. Stream</b><br/>did records LAND<br/>(Kafka, filtered per connector)"]
    end
    INV --> FP
    RT --> FP
    SINK --> FP
    FP["<b>feedpulse</b><br/>join per tenant<br/>→ state · reason · owner"]
    FP -->|/metrics| PROM[(Prometheus)]
    FP -->|summaries only| LOKI[(Loki)]
    PROM --> G[Grafana dashboards<br/>+ alert rules]
    LOKI --> G
    G -->|one message on fire,<br/>one on resolve| SLACK[Slack / webhook]
```

Each signal alone lies:

- **Runtime alone**: "pod Running" doesn't mean the cycles succeed.
- **Cycles alone**: "cycle OK" doesn't mean anything was delivered.
- **Stream alone**: "no data" doesn't mean broken. The tenant may simply be quiet.

**The join is the product.** feedpulse checks them in a fixed order, and each check assumes the
previous ones passed:

```
deployed?  →  running?  →  completed a cycle recently?  →  last cycle OK?  →  data in 24 h?
   │             │                    │                         │                 │
NOT DEPLOYED    DOWN               STALLED                 FAILING (cause)   FLOWING / QUIET
 / ORPHAN
```

Because a tenant only reaches the data check after its poller has proven it is alive and healthy,
**"0 records with OK cycles" can safely be called QUIET instead of broken.** That single rule removes
most of the false alarms that feed monitoring usually produces.

---

## The verdict: states, causes, owners

| State | Meaning | Owner | Alerts? |
|---|---|---|---|
| `FLOWING` | Cycles succeed and records are landing | – | no |
| `QUIET` | Cycles succeed, no records in 24 h. **A quiet tenant, not a fault** | – | no |
| `STARTING` | Poller (re)started recently and its first cycle hasn't finished, **or** the inventory hasn't loaded yet and the tenant is seen only in the stream | – | no |
| `FAILING` | Last cycle failed. The **cause** says why (below) | depends on cause | **yes** |
| `STALLED` | Poller running but no cycle completed in the stall window (hung) | platform | **yes** |
| `DOWN` | Poller deployed but not running (crashed, exited, not ready) | platform | **yes** |
| `NOT DEPLOYED` | Enabled in the inventory, no poller. Split by `ready_when`: credentials ready → **platform** deploys; missing → **customer** grants consent | platform / customer | no (dashboard) |
| `ORPHAN` | Poller (or data) for a tenant the inventory doesn't enable: offboarded customer? | platform | no (dashboard) |

**Failure causes** come from the first error line of the failed cycle, classified by `errors.yaml`:

| Cause | Typical log text | Owner |
|---|---|---|
| `permission` | `403 Forbidden`, `401`, `access denied`, missing scope | customer |
| `token` | `invalid_client`, token request failed, consent missing | customer |
| `throttled` | `429`, `Too Many Requests`, rate limit, quota | vendor |
| `api` | `5xx`, timeouts, connection reset, unavailable | vendor |
| `sink` | Kafka / producer / broker errors | platform |
| `inventory` | tenant or credential lookup failed | platform |
| `other` | anything unmatched (add a rule) | platform |

---

## Quick start: the 5-minute demo

**You need:** Docker with Compose v2, about 2 GB free RAM, ports 3000, 9090, 9464 and 19092 free.

```bash
git clone https://github.com/narkhedeakshay26/feedpulse.git
cd feedpulse
make demo          # docker compose up -d --build
```

This starts Redpanda (Kafka API), **10 fake pollers** across two vendors, feedpulse, Prometheus,
Loki, Grafana and a small webhook receiver that stands in for Slack.

**1. Open Grafana:** <http://localhost:3000> (anonymous viewer; `admin` / `admin` to edit).
The home page is the **fleet overview**; click a connector to open its dashboard.
States settle in about **3 minutes** (pollers cycle every 30 s, stall window 90 s).

**2. Check the expected result.** Every tenant in the demo exercises one failure mode:

| Connector | Tenant | Poller behaviour | Expected verdict |
|---|---|---|---|
| edr-vendor-a | acme | healthy | `FLOWING` |
| edr-vendor-a | globex | 0 records every cycle | `QUIET` (not an alert) |
| edr-vendor-a | initech | `403 Forbidden` every cycle | `FAILING` · permission · **customer** → alert |
| edr-vendor-a | northwind | 3 good cycles, then crashes | `DOWN` · **platform** → alert |
| edr-vendor-a | blueharbor | in inventory, credentials ready, no poller | `NOT DEPLOYED` · **platform** |
| edr-vendor-a | pinevalley | in inventory, no consent, no poller | `NOT DEPLOYED` · **customer** |
| edr-vendor-a | sandbox | failing test tenant | *excluded: never shown, never alerts* |
| edr-vendor-a | — | another vendor writing to the **same topic** | ignored by the filter |
| saas-audit-b | acme | healthy | `FLOWING` |
| saas-audit-b | northwind | `QuotaExhausted` (vendor-specific wording) | `FAILING` · throttled · **vendor** → alert |
| saas-audit-b | riverbend | 0 records every cycle | `QUIET` |
| saas-audit-b | oldco | running, but not in the inventory | `ORPHAN` |

**3. See it in the terminal:**

```bash
make status
```
```
EDR Vendor A — alerts (edr-vendor-a)   inventory=up  runtime=up  sink=up

  TENANT      NAME                 STATE         OWNER     LAST CYCLE  RESULT      FAILED/24H  RECORDS/24H  LAST RECORD  REASON
  acme        Acme Retail          FLOWING       -         12s         ok          0/9         31           12s          cycles succeed and data is landing
  blueharbor  Blue Harbor Bank     NOT DEPLOYED  platform  -           -           -           0            -            enabled in the inventory and ready; no poller running
  globex      Globex Logistics     QUIET         -         14s         ok          0/9         0            -            cycles succeed but the source has no new data (quiet tenant, not a fault)
  initech     Initech Health       FAILING       customer  9s          permission  9/9         0            -            last cycle failed: permission denied (401/403)
  northwind   Northwind Foods      DOWN          platform  3m          ok          0/3         7            3m           poller is deployed but not running
  pinevalley  Pine Valley Schools  NOT DEPLOYED  customer  -           -           -           0            -            enabled in the inventory; credentials or consent missing
```
*(illustrative: counts and ages vary from run to run)*

**4. Watch the alerts** fire once per tenant, about 2 minutes after a tenant turns bad:

```bash
make alerts
```
```
[FIRING  ] feedpulse edr-vendor-a: tenant unhealthy -> edr-vendor-a / initech: cycles failing: permission denied (401/403) (customer side)
[FIRING  ] feedpulse edr-vendor-a: tenant unhealthy -> edr-vendor-a / northwind: poller is not running
[FIRING  ] feedpulse saas-audit-b: tenant unhealthy -> saas-audit-b / northwind: cycles failing: throttled by the vendor API (vendor side)
```

**5. Prove the resolve path:** bring the crashed poller back and watch the `RESOLVED` message arrive.

```bash
docker start poller-edr-a-northwind     # it crashes again after 3 cycles: you'll see FIRING again later
```

**6. Use real Slack (optional):** copy `.env.example` to `.env`, set `FEEDPULSE_RECEIVER=slack` and
`SLACK_WEBHOOK_URL=…`, then `make reload`.

**Stop everything:** `make down`.

---

## Add a connector in 2–3 files

> Full walkthrough with checks at every step: **[docs/adding-a-connector.md](docs/adding-a-connector.md)**

```bash
make new NAME=acme-edr          # copies connectors/_template → connectors/acme-edr/
```

| File | Required | What you put in it | Typical size |
|---|---|---|---|
| `connector.yaml` | **yes** | Where the tenant list is · where pollers run and how their names map to tenants · the log lines that start/end a cycle · the topic and how to recognise this connector's records | ~30 lines |
| `errors.yaml` | recommended | This vendor's error wording → cause, so the right **owner** is named | 2–10 rules |
| `hooks.py` | only if needed | Python for records YAML paths can't describe (nested tenant id, composite ids, what's safe to log) | 10–30 lines |

Then:

```bash
feedpulse validate acme-edr                          # reads all three live signals and prints the verdict table
feedpulse classify acme-edr "HTTP 429 slow down"     # check an error line gets the right cause
feedpulse render --out build/grafana                 # dashboards + alert rules for every pack
```

The two demo connectors show both ends:

- [`connectors/edr-vendor-a/`](connectors/edr-vendor-a) uses **2 files**. It reads a shared topic, so it
  needs a filter, and the built-in error rules understand its plain HTTP errors.
- [`connectors/saas-audit-b/`](connectors/saas-audit-b) uses **3 files**. It has a different log style,
  vendor-specific error words (`QuotaExhausted`, `ConsentMissing`) and a nested record envelope.

Neither required a change to feedpulse itself.

---

## The poller contract

feedpulse is **black-box**: it never asks you to change a poller. It relies on three things almost
every poller already does. Check them before writing a pack:

1. **Each cycle logs a start line and an end line**, and errors at an error level
   (`[ERROR]`, `level=error`, a traceback …).
2. **Each record carries the tenant id** somewhere: a field, a nested field, or the Kafka message key.
   On a shared topic, something must also identify the source.
3. **Somewhere there is a list of tenants** that should have this integration (a file, an API). It's
   optional, but without it you lose `NOT DEPLOYED` and `ORPHAN`.

If a poller breaks rule 1, the cheapest fix is to add two log lines to it. Everything else is configuration.

---

## Connector pack reference

The annotated template is the reference: **[`connectors/_template/connector.yaml`](connectors/_template/connector.yaml)**.
Every key is explained inline. Summary:

| Section | Key | Meaning |
|---|---|---|
| top | `name`, `display_name` | Id (labels, URLs) and human title |
| | `poll_interval_seconds`, `stall_after_seconds` | Cycle period; no completed cycle for `stall_after` (default 2.5×) = STALLED |
| `inventory` | `type` | `file` · `http` · `none` |
| | `path` / `url`, `headers`, `pagination` | Where the tenant list is. HTTP pages until a **short page** (never trusts a `total` field) and retries 3× |
| | `items_path`, `tenant_id`, `name` | Dotted paths into the document |
| | `enabled_when`, `ready_when` | `{field, contains / equals / present}` |
| `runtime` | `type` | `docker` · `kubernetes` · `systemd` |
| | `match` | Regex on the instance name with a `(?P<tenant>…)` group |
| | `docker` / `kubernetes` / `systemd` | Connection settings (socket or proxy URL; namespace, container, API, token) |
| `cycle` | `start`, `end`, `error` | Regexes on the poller's log lines |
| | `fetched`, `sent` | Optional counters with a `(?P<n>\d+)` group |
| `sink` | `bootstrap`, `topics`, `security` | Kafka connection (SSL / SASL supported) |
| | `filter` | `{path, equals / in}`, for shared topics |
| | `tenant_path` | Dotted path, or `@key` for the message key |
| | `record_id_path`, `dimensions`, `summary_fields` | Unique counting, dashboard breakdowns, Loki line fields |
| optional | `exclude.tenants`, `alerts.for`, `alerts.enabled` | Test tenants; alert delay |

`errors.yaml`: `rules: [{cause, match}]`, tried top to bottom, first match wins, case-insensitive,
then the built-in rules unless `include_defaults: false`.

`hooks.py`: any of `accept(record)`, `tenant(record)`, `record_id(record)`, `summary(record)`.
See [`connectors/_template/hooks.py.example`](connectors/_template/hooks.py.example).

---

## Alerting design

The alert channel is meant to be a place people **trust**, so the rules are built to be quiet:

- **One message when a tenant goes bad, one when it recovers, nothing in between.** Alerts are
  grouped by `connector + tenant` with a 30-day repeat. The **cause is carried in the alert value**,
  not in a label, so a tenant moving from `throttled` to `permission` doesn't open a second alert.
- **`for: 20m` by default** (`2m` in the demo): one bad cycle never pages; about three in a row does.
- **Only deployed pollers alert.** `NOT DEPLOYED` and `ORPHAN` are inventory work, so they stay on the dashboard.
- **NoData = OK.** A healthy fleet returns *no series* for the alert query. NoData set to alerting would
  page on every healthy evaluation.
- **A "monitor is blind" rule.** If feedpulse dies or a reader stops, a healthy-looking silence is a
  lie. This rule fires when a reader is down, hasn't run in 10 minutes, or the exporter is gone.
- **Excluded test tenants** never reach metrics, logs or alerts.

All of it is generated into Grafana provisioning files by `feedpulse render`. Alerts are code, versioned with the
connectors, and can't drift from them.

---

## Metrics

Exposed on `:9464/metrics`. All tenant series carry `connector` and `tenant` labels.

| Metric | Meaning |
|---|---|
| `feedpulse_tenant_status` | State code: 0 flowing · 1 quiet · 2 not_deployed · 3 orphan · 4 failing · 5 stalled · 6 down · 7 starting |
| `feedpulse_tenant_row{name,state,reason,owner,…}` | Always 1; carries the text for dashboard tables |
| `feedpulse_tenant_alert_code` | 0 healthy · 10+cause failing (11 permission … 17 other) · 20 stalled · 30 down |
| `feedpulse_records_1h` / `_24h`, `feedpulse_unique_ids_24h` | Records landed; distinct ids (updates count once) |
| `feedpulse_records_24h_by_dim{dim,value}` | Breakdown by configured dimensions |
| `feedpulse_last_record_timestamp_seconds` | Newest record |
| `feedpulse_runtime_running`, `feedpulse_runtime_restarts` | Process state |
| `feedpulse_cycles_{1h,24h}`, `feedpulse_failed_cycles_{1h,24h}` | Cycle counts |
| `feedpulse_failed_cycles_by_cause_24h{cause}` | Failures by cause |
| `feedpulse_last_cycle_timestamp_seconds`, `feedpulse_last_cycle_status`, `feedpulse_last_ok_cycle_timestamp_seconds` | Last cycle |
| `feedpulse_last_fetched`, `feedpulse_last_sent` | Counters parsed from the log |
| `feedpulse_component_{up,last_run_timestamp_seconds,errors_total}{component}` | feedpulse's own readers |

`GET /status` returns the same verdict as JSON.

---

## Design decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| **Black-box** (logs + stream, no poller changes) | Works on legacy pollers, vendor code, other teams' services | Depends on log wording; `errors.yaml` and `validate` keep that manageable |
| **Read-only everywhere** | A monitor must never change what it watches | — |
| …Kafka with `group_id=None`, assigned partitions, no commits | The real consumers' groups and lag are never touched | Every record on a shared topic is read and filtered |
| …Kubernetes RBAC = list pods + read logs, one namespace | [`deploy/kubernetes/rbac.yaml`](deploy/kubernetes/rbac.yaml) | — |
| **Warm start**: seek the stream by timestamp to *now − 25 h*, replay 24 h of logs | 1 h / 24 h numbers are right immediately after a restart; no warm-up blind spot | A short burst of reading at start |
| **Loki gets summaries only** (`summary_fields` / `summary()`), never payloads | Alert and audit payloads contain user names, IPs and evidence | Less detail in Loki; go to the source for forensics |
| Loki pushes batched at about **1 MB** | Loki rejects gRPC messages over 4 MB by default | — |
| Inventory: retry with backoff, **keep last known** on failure | Inventory APIs fail under bursts; one bad call must not mark everyone ORPHAN | Stale by up to one refresh |
| Unknown inventory never yields `ORPHAN` (a stream-only tenant shows `STARTING` until it loads) | Fail safe: no false offboarding signals | A real orphan shows up one inventory load later |
| One process, three threads per connector | Tiny footprint (tens of MB); runs on any monitoring VM | Not horizontally sharded (yet) |
| Dashboards + alerts **generated** from packs | Adding a connector adds its dashboard and alerts with no hand edits | Grafana changes go through `render` |

**Scaling notes.** Reading a shared topic costs one decode per record. That's fine at thousands of
records a minute. Well beyond that, give each source its own topic (drop the filter), key by tenant,
or have pollers emit a small heartbeat record per cycle and point feedpulse at the heartbeat topic.

---

## Project layout

```
feedpulse/
├── feedpulse/                 the engine: never edited to add a connector
│   ├── config.py              connector pack loader + validation (errors name the file and field)
│   ├── cycles.py              log lines → poll cycles → failure cause
│   ├── status.py              the verdict: state, alert code, reason, owner
│   ├── state.py               per-connector in-memory state, the three-signal join
│   ├── adapters/
│   │   ├── inventory.py       file / HTTP (paginated, retried)
│   │   ├── runtime.py         Docker / Kubernetes / systemd
│   │   └── sink_kafka.py      read-only Kafka reader
│   ├── metrics.py             Prometheus exposition (no client library)
│   ├── loki.py                batched Loki push + positions
│   ├── grafana.py             dashboards + alert provisioning generator
│   ├── exporter.py            threads + /metrics /status /healthz
│   └── cli.py                 run · validate · classify · new · render · status
├── connectors/
│   ├── _template/             annotated starting point (make new NAME=…)
│   ├── edr-vendor-a/          demo: 2-file pack, shared topic
│   └── saas-audit-b/          demo: 3-file pack, custom errors + hooks
├── demo/                      fake pollers, inventory, Prometheus config, alert sink
├── deploy/                    Kubernetes RBAC + Deployment, systemd unit
├── docs/                      adding-a-connector · architecture · operations
├── tests/                     unit + pipeline tests (no external systems needed)
└── docker-compose.yml         the demo stack
```

---

## CLI

```
feedpulse run                         start the exporter for every pack in ./connectors
feedpulse validate <connector>        read all three live signals once and print the verdict table
feedpulse classify <connector> TEXT   which cause (and owner) an error line gets, and which rule matched
feedpulse new <connector>             scaffold a pack from the template
feedpulse render --out DIR            Grafana provisioning: datasources, dashboards, alerts
feedpulse status [--url URL]          verdict table from a running exporter
```

Environment: `FEEDPULSE_CONNECTORS_DIR`, `FEEDPULSE_ONLY`, `FEEDPULSE_LISTEN` (default `0.0.0.0:9464`),
`FEEDPULSE_LOKI_URL`, `FEEDPULSE_STATE_DIR`, plus whatever `${VARS}` your packs reference.

Development:

```bash
pip install -r requirements-dev.txt
make test          # pytest: no Kafka, Docker or Grafana needed
make render        # every pack loads and renders
```

---

## Roadmap

- More sinks: Pub/Sub, SQS, HTTP heartbeat endpoint
- Prometheus-native alert rules output (for Alertmanager users)
- Per-connector notification routing (different Slack channel per team)
- `validate --watch` for live editing of a pack
- Sharding across several feedpulse instances for very large fleets

---

## Docs

- [Adding a connector, step by step](docs/adding-a-connector.md)
- [Architecture](docs/architecture.md)
- [Operations: running it for real](docs/operations.md)

MIT licensed. See [LICENSE](LICENSE).
