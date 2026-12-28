# uwsgi-shutdown-manager

Closed-loop graceful shutdown manager and PID-1 supervisor for [uWSGI](https://uwsgi-docs.readthedocs.io/) on Kubernetes.

## Why

When Kubernetes terminates a Pod (during HPA scale-down, rolling updates, or node drains), kubelet sends `SIGTERM` concurrently with asynchronous `EndpointSlice` removal across `ingress-nginx`, Cilium / `kube-proxy`, and external load balancers.

uWSGI's `gracefully_kill_them_all` immediately closes the shared listening socket (`uwsgi_shutdown_all_sockets()`) via the first idle worker as soon as `SIGTERM` arrives, dropping any queued or newly routed connections (`HTTP 502` on non-idempotent `POST`s and `ConnectionResetError` on internal ClusterIP traffic).

`uwsgi-shutdown-manager` solves this **without a blind fixed `sleep`** by polling uWSGI's built-in JSON stats server (`http://127.0.0.1:1717`, `tcp://...`, or `unix://...`) until:

- `delta(requests) == 0`
- `busy_workers == 0` (including threaded `cores[].in_request == 0`)
- `listen_queue == 0` (across global and per-socket queues)

for a continuous quiet window (default `3s`), bounded by a hard `max-drain` cap (default `20s`), and only then delivers **one** clean `SIGTERM` to uWSGI.

## Workspace Layout

The main `uwsgi-shutdown-manager` CLI lives at the repository root (`src/`, `tests/`), backed by focused library crates under `crates/` (`#![forbid(unsafe_code)]`, strict `clippy::pedantic` with zero `allow` overrides):

- **`crates/uwsgi-stats-protocol`** — Pure strongly-typed uWSGI JSON stats schema and parser (`serde` + `serde_json` only, zero networking dependencies).
- **`crates/uwsgi-stats-client`** — Async client over HTTP (`reqwest`), raw TCP (`tokio::net::TcpStream`), and Unix sockets (`tokio::net::UnixStream`).
- **`crates/uwsgi-drain`** — Deterministic closed-loop async drain state machine and driver (`tokio::time`).
- **`crates/uwsgi-supervisor`** — Async Unix PID-1 process supervisor (`tokio::process` + `tokio::signal::unix`): intercepts `SIGTERM`/`SIGINT`/`SIGQUIT`, absorbs duplicate termination signals during drain, reaps orphaned grandchildren, and delivers one clean `SIGTERM`.
- **`crates/uwsgi-metrics`** — Opt-in Prometheus / OpenMetrics `/metrics` exporter built on `prometheus-client` and `axum`, reusing `uwsgi-stats-client` and `uwsgi-stats-protocol` directly.

## Usage

### Installing

**From the multi-arch `FROM scratch` OCI image (`linux/amd64` + `linux/arm64`) inside a `Dockerfile`:**

```dockerfile
COPY --from=ghcr.io/vexxhost/uwsgi-shutdown-manager:v0.1.0 \
  /uwsgi-shutdown-manager /usr/local/bin/uwsgi-shutdown-manager
```

**Or download a static musl binary directly from GitHub Releases (`amd64` / `arm64`):**

```bash
curl -fsSL https://github.com/vexxhost/uwsgi-shutdown-manager/releases/download/v0.1.0/uwsgi-shutdown-manager-linux-amd64 \
  -o /usr/local/bin/uwsgi-shutdown-manager
chmod +x /usr/local/bin/uwsgi-shutdown-manager
```

### Mode 1: PID-1 Supervisor (`run`) — No `preStop` Hook Needed

```yaml
spec:
  terminationGracePeriodSeconds: 105
  containers:
    - name: nova-osapi
      command:
        - uwsgi-shutdown-manager
        - run
        - --stats=http://127.0.0.1:1717
        - --quiet=3s
        - --max-drain=20s
        - --metrics-addr=0.0.0.0:9102
        - --
        - uwsgi
        - --ini
        - /etc/nova/nova-api-uwsgi.ini
```

### Prometheus `/metrics` Exporter (Optional)

In `run` mode, pass `--metrics-addr <host:port>` (or set `UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR`) to expose an OpenMetrics / Prometheus `/metrics` endpoint (`application/openmetrics-text; version=1.0.0; charset=utf-8`) for autoscaling (`prometheus-adapter`, KEDA, or HPA). When unset, no listening socket or background task is created.

Each scrape queries the configured uWSGI stats endpoint independently with `--stats-timeout`, so a slow or stalled stats socket never delays `SIGTERM` draining. When a scrape fails, live saturation gauges are omitted so autoscalers never act on stale capacity values, while previously observed monotonic counters remain exported.

| Metric | Type | Description |
| --- | --- | --- |
| `uwsgi_workers_total` | `gauge` | Total reported uWSGI workers |
| `uwsgi_workers_busy` | `gauge` | Workers currently serving a request |
| `uwsgi_workers_idle` | `gauge` | Workers idle and ready to accept requests |
| `uwsgi_worker_utilization_ratio` | `gauge` | `busy / total` worker ratio (`0` to `1`; `0` when 0 workers) |
| `uwsgi_listen_queue` | `gauge` | Maximum current listen queue depth across global and per-socket queues |
| `uwsgi_listen_queue_errors_total` | `counter` | Monotonic total of uWSGI listen queue errors (handles master restarts) |
| `uwsgi_requests_total` | `counter` | Monotonic total of requests served across workers (handles worker respawns) |
| `uwsgi_draining` | `gauge` | `1` while graceful drain is active after `SIGTERM`, `0` otherwise |
| `uwsgi_stats_scrape_success` | `gauge` | `1` if the latest stats scrape succeeded, `0` on error |
| `uwsgi_stats_scrape_errors_total` | `counter` | Total failed scrapes of the uWSGI stats endpoint |

Example PromQL queries for autoscaling active (non-draining) pods:

```promql
# Average worker slot saturation for HPA targeting ~0.70 (70% busy)
avg(uwsgi_worker_utilization_ratio{namespace="openstack", pod=~"nova-api-.*"} and uwsgi_draining == 0)

# Maximum queued connections across active pods (scale out immediately when > 0)
max(uwsgi_listen_queue{namespace="openstack", pod=~"nova-api-.*"} and uwsgi_draining == 0)
```

### Mode 2: Kubernetes `preStop` Hook (`drain`)

```yaml
spec:
  terminationGracePeriodSeconds: 105
  containers:
    - name: nova-osapi
      command: ["uwsgi", "--ini", "/etc/nova/nova-api-uwsgi.ini"]
      lifecycle:
        preStop:
          exec:
            command:
              - uwsgi-shutdown-manager
              - drain
              - --stats=http://127.0.0.1:1717
              - --quiet=3s
              - --max-drain=20s
```

### Environment Variables

All flags can also be configured via environment variables:

- `UWSGI_SHUTDOWN_STATS` (default: `http://127.0.0.1:1717`; also supports `tcp://host:port` and `unix:///path/to.sock`)
- `UWSGI_SHUTDOWN_QUIET` (default: `3s`)
- `UWSGI_SHUTDOWN_MAX_DRAIN` (default: `20s`)
- `UWSGI_SHUTDOWN_POLL_INTERVAL` (default: `250ms`)
- `UWSGI_SHUTDOWN_STATS_TIMEOUT` (default: `1s`)
- `UWSGI_SHUTDOWN_READINESS_DISABLE_FILE` (optional, e.g. `/tmp/healthcheck_disable`)
- `UWSGI_SHUTDOWN_MANAGER_METRICS_ADDR` (optional, `run` mode only; disabled when unset, e.g. `0.0.0.0:9102`)
- `UWSGI_SHUTDOWN_LOG_LEVEL` (default: `info`)

## Development

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --target x86_64-unknown-linux-musl --bin uwsgi-shutdown-manager
```

## License

Apache-2.0
