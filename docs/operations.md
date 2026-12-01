# Operations: running feedpulse for real

## Where to run it

Run it **next to the pollers**, with read access to their runtime and to the stream. One instance per
environment. Replicas would read the same data and double-report.

| Pollers run on | Run feedpulse as | Access it needs |
|---|---|---|
| Kubernetes | a Deployment in the pollers' namespace ([`deploy/kubernetes/`](../deploy/kubernetes)) | `rbac.yaml`: get/list pods, get pods/log. Nothing else |
| Docker hosts | a container on the host | Docker API **through a read-only socket proxy** (below) |
| VMs with systemd units | a systemd service ([`deploy/systemd/feedpulse.service`](../deploy/systemd/feedpulse.service)) | member of `systemd-journal`; `systemctl` read commands |

Out-of-cluster Kubernetes access works too: set `runtime.kubernetes.api`, `token_file` and `ca_file`
to a read-only service account token.

## Docker: don't hand it the raw socket

The demo mounts `/var/run/docker.sock` and runs as root for simplicity. **Don't do that in production.**
Even mounted `:ro`, the socket grants full control of the host. Put a filtering proxy in front of it
that allows only `GET /containers/...`, and point the pack at it:

```yaml
runtime:
  type: docker
  docker: { url: http://docker-socket-proxy:2375 }
```

Then run feedpulse as its default non-root user (uid 10001).

## Kafka

- **Credentials:** `sink.security` passes SSL/SASL settings to the client. Use a principal that can
  only **read** (describe + read on the topics). feedpulse never joins a consumer group, so it needs no group ACL.
- **Shared topics:** every record is decoded once. Budget about 1 CPU-ms per record. Beyond tens of
  thousands of records a minute, use a dedicated topic or a heartbeat topic (see the README scaling notes).

## Grafana

`feedpulse render --out build/grafana` writes:

```
build/grafana/
├── dashboards/overview.json, <connector>.json
└── provisioning/
    ├── datasources/feedpulse.yaml      Prometheus uid feedpulse-prom, Loki uid feedpulse-loki
    ├── dashboards/feedpulse.yaml       file provider → folder "feedpulse"
    └── alerting/feedpulse.yaml         rules, contact point, notification policy
```

**Into an existing Grafana:**

1. **Datasources:** if you already have Prometheus and Loki, either provision these two (they only add
   datasources) or replace the uids in the JSON with yours.
2. **Dashboards:** copy `dashboards/*.json` to a directory a file provider watches, or import them.
3. **Alerting:** the generated file sets the **whole notification policy tree**, which is right for a
   dedicated Grafana but **replaces your existing routes**. In a shared Grafana, take only the
   `groups` and `contactPoints` parts, and add one route by hand (or via the provisioning API):
   matcher `feedpulse=~"tenant|self"` → contact point `feedpulse`, group by
   `alertname, connector, tenant`, group wait 30s, group interval 5m, repeat 30d. Back up the policy tree first.

**Slack:** `feedpulse render --receiver slack` writes a Slack contact point whose URL is `${SLACK_WEBHOOK_URL}`.
Grafana substitutes it from its own environment at start-up, so the webhook URL is never written to disk.

## Configuration and secrets

- Packs are plain files: keep them in git and review changes like code.
- Secrets (registry tokens, Kafka passwords) are **only** `${ENV}` references in packs. Provide them
  through the environment, a Kubernetes Secret, or `EnvironmentFile=` for systemd.
- Deployed packs and scripts should contain nothing environment-specific beyond `${ENV}` references.

## Health of feedpulse itself

| Check | Healthy |
|---|---|
| `curl -s :9464/healthz` | `ok` |
| `feedpulse_component_up` | 1 for every connector × {inventory, runtime, sink} |
| `time() - feedpulse_component_last_run_timestamp_seconds{component="runtime"}` | < 2 × `poll_seconds` |
| Alert **"feedpulse: monitor is blind"** | not firing. It covers a dead exporter, a stuck reader, and missing metrics |
| Memory | tens of MB; the systemd unit caps it at 256 MB |

## Troubleshooting

| Symptom | Likely cause → fix |
|---|---|
| Every tenant `ORPHAN` | Tenant ids differ between inventory and instance names/records → align `runtime.match`, `tenant_id`, or normalise in `hooks.py` |
| Every tenant `STALLED` | `cycle.end` never matches → `feedpulse validate` says so; compare with a real log line |
| Everything `FAILING · other` | Vendor wording unknown → `feedpulse classify` the lines, add `errors.yaml` rules |
| A tenant `QUIET` you believe is sending | Check `sink.filter` and `tenant_path` on one of its records; `validate` reports "messages exist but none matched" |
| `component_up{sink}=0`, "none of the topics exist yet" | Topic name typo, or the read principal can't describe it |
| `component_up{runtime}=0` on Kubernetes | Token expired/rotated, or RBAC missing `pods/log` → `kubectl auth can-i … --as=<sa>` |
| Alert fired for a test tenant | Add it to `exclude.tenants`; it disappears from metrics on the next scrape |
| Loki `500 ResourceExhausted … larger than max` | A very long line. Lines are cut at 500 chars and batches at ~1 MB; raise Loki's `grpc_server_max_recv_msg_size` if your Loki is configured lower |
