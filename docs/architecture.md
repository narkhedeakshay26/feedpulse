# Architecture

## Components

```mermaid
flowchart TB
    subgraph exporter[feedpulse process]
        direction TB
        subgraph per[per connector pack]
            I[Inventory reader<br/>every 5 min]
            R[Runtime reader<br/>every 30 s]
            S[Sink reader<br/>continuous]
        end
        ST[(ConnectorState<br/>inventory · instances ·<br/>cycle trackers · records)]
        V[status.decide<br/>state · alert code · reason · owner]
        H[HTTP :9464<br/>/metrics /status /healthz]
        I --> ST
        R --> ST
        S --> ST
        ST --> V --> H
    end
    R -->|runtime lines| L[(Loki)]
    S -->|summary lines| L
    H --> P[(Prometheus)]
    P --> G[Grafana]
    L --> G
```

| Reader | Source | Writes | Failure behaviour |
|---|---|---|---|
| **Inventory** | file or HTTP API | `inventory[tenant] = {name, expected, ready}` | keeps the last good list; `component_up{inventory}=0` |
| **Runtime** | Docker API · Kubernetes API · systemctl/journalctl | `instances`, feeds log lines into one `CycleTracker` per tenant | one bad instance is skipped and the others continue |
| **Sink** | Kafka (assigned partitions, no group) | `records[tenant] = (ts, id, dims)` | reconnects every 15 s; `component_up{sink}=0` |

All three write into one `ConnectorState` under a lock. Nothing is computed on write. The verdict is
computed on **read** (`snapshot()`), so a scrape always sees one consistent picture.

## Cycle tracking

```
line matches cycle.start  ─► open a cycle (an already-open one closes as failed: "interrupted")
line matches cycle.error  ─► remember the FIRST error of the open cycle
line matches fetched/sent ─► record the counts
line matches cycle.end    ─► close: cause = classify(first error) or "ok"
```

Lines before the first `start` are ignored. feedpulse may join a log mid-cycle, and counting half a
cycle would be wrong. Cycles older than 24 h are pruned.

## The decision order

`status.decide()` is a pure function, which makes it easy to test. The order is the design:

```mermaid
flowchart TD
    A{deployed?} -- no --> A1{expected?}
    A1 -- yes --> ND[NOT DEPLOYED<br/>owner: customer if not ready, else platform]
    A1 -- unknown --> SG0[STARTING<br/>inventory not loaded yet]
    A1 -- no --> OR1[ORPHAN]
    A -- yes --> B{expected = no?}
    B -- yes --> OR2[ORPHAN]
    B -- no --> C{running?}
    C -- no --> DN[DOWN · alert 30]
    C -- yes --> D{cycle completed<br/>within stall window?}
    D -- no --> D1{started within<br/>stall window?}
    D1 -- yes --> SG[STARTING]
    D1 -- no --> SL[STALLED · alert 20]
    D -- yes --> E{last cycle ok?}
    E -- no --> FL[FAILING · alert 10+cause<br/>owner from cause]
    E -- yes --> F{records in 24 h?}
    F -- yes --> FW[FLOWING]
    F -- no --> Q[QUIET]
```

Two fail-safe rules:

- **Unknown inventory** (it has never loaded) → `expected = unknown`, which never produces `ORPHAN`.
  A tenant with a poller is judged on its runtime as usual; a tenant seen only in the stream (no
  poller, so nothing else to go on) is `STARTING` with the reason "inventory not loaded yet" until the
  inventory loads. A registry outage must not look like mass offboarding.
- **A process that just started** gets one stall window of grace (`STARTING`) before `STALLED` can fire.

## Why the alert value carries the cause

Grafana identifies an alert instance by its labels. If the cause were a label, a tenant going from
`throttled` to `permission` would close one alert and open another: two messages for one incident.
With `connector + tenant` as the only identity and the cause in the value (`11`, `13` …), each incident
produces exactly one FIRING and one RESOLVED message, and the text still names the current cause.

## Restart behaviour

| Concern | Mechanism |
|---|---|
| 24 h numbers correct right after a restart | The sink seeks by timestamp to now − `window_hours` (25 h). The runtime replays `log_window_seconds` (24 h) of logs on its first pass |
| No duplicate Loki lines after a restart | `positions.json` in `FEEDPULSE_STATE_DIR`: last Kafka offset per partition, last log timestamp per instance. Saved only after a successful push |
| Loki down | Lines from that pass are dropped. Metrics and alerts are unaffected |

## Threads and cost

One process. Per connector: an inventory loop, a runtime loop and a sink loop, plus the HTTP server.
Memory is dominated by 24 h of `(timestamp, id, dims)` tuples, about 100 bytes per record. A
connector with 50,000 records a day uses about 5 MB.
