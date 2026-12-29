# Service Contract

Every component in Steve — Python, Rust, or a wrapped binary — follows this
contract so services can be started, observed, and tested uniformly.

## Layout and entrypoints

- Shared code lives in `shared/`: `shared.events` (schema), `shared.bus`
  (NATS), `shared.service` (runtime), and `shared.adapter` (binary wrapper).
- Each service lives in its own folder under `services/`, e.g.
  `services/example_python/`.
- A Python service runs as a single process: `python -m services.<name>`.
- Non-Python binaries are wrapped by the adapter pattern: a thin process
  starts/restarts the binary and translates its output into bus events.

## Event format and subjects

- All messages use the versioned envelope in `shared.events` and validate
  against the registry in `shared.events.registry.DEFAULT_REGISTRY`.
- Events are published on `<BUS_SUBJECT_PREFIX>.events.<event_type>`.
  Default prefix is `steve`, so `system.heartbeat` goes to
  `steve.events.system.heartbeat`.
- Services subscribe to event-type filters such as `vision.person_entered`,
  `vision.>`, or `>`. Consumers validate on receive.
- Invalid messages are logged and recorded in the dead-letter queue
  (`DLQ_PATH` JSONL if set, otherwise in memory); they must never crash the
  service.

## Configuration

Configuration comes only from environment variables:

| Variable | Meaning | Default |
| --- | --- | --- |
| `SERVICE_NAME` | Required lowercase service id | — |
| `NATS_URL` | NATS server URL | `nats://127.0.0.1:4222` |
| `BUS_SUBJECT_PREFIX` | Subject namespace | `steve` |
| `LOG_LEVEL` | `DEBUG`/`INFO`/`WARNING`/`ERROR`/`CRITICAL` | `INFO` |
| `METRICS_HOST` | Metrics bind address | `127.0.0.1` |
| `METRICS_PORT` | Standalone metrics HTTP port | `9100` |
| `METRICS_PATH_PREFIX` | Optional route prefix, e.g. `/steve` | empty (root) |
| `METRICS_STANDALONE` | Start a dedicated metrics HTTP listener | `true` |
| `LIVE_METRICS_INTERVAL_S` | Live metrics SSE snapshot period | `1` |
| `HEARTBEAT_INTERVAL_S` | Heartbeat period | `5` |
| `SHUTDOWN_TIMEOUT_S` | Graceful shutdown budget | `10` |
| `DLQ_PATH` | Optional JSONL dead-letter file | in memory |

Adapter services also use `ADAPTER_COMMAND` (required), `ADAPTER_EVENT_TYPE`
(required), `ADAPTER_PROVENANCE` (default `observed`),
`ADAPTER_RESTART_BACKOFF_S`, `ADAPTER_MAX_RESTART_BACKOFF_S`, and
`ADAPTER_STOP_TIMEOUT_S`.

## Heartbeat

Each service publishes a `system.heartbeat` event every
`HEARTBEAT_INTERVAL_S`, with `source = SERVICE_NAME`, payload `service =
SERVICE_NAME`, `status = "ok"`, uptime, and provenance `observed`.

## Logs

Logs are structured JSON lines on stdout. Each line includes at least
`ts`, `level`, `service`, and `message`, plus event-specific fields.

## Metrics

Each service exposes live metrics over HTTP in both Prometheus and stack-neutral
formats. Paths are relative to `METRICS_PATH_PREFIX` (empty by default):

- `GET /metrics` — Prometheus exposition format.
- `GET /metrics.json` — JSON snapshot of current metrics. Top-level fields are
  `schema_version` (`1`), `service`, `timestamp`, `timestamp_ns`, and
  `metrics`. `metrics` maps each metric family name to
  `{type, help, samples}`. Gauge and counter samples are
  `{labels, value}`; histogram samples are
  `{labels, count, sum, buckets: [{le, count}]}` where the final bucket uses
  `le: "+Inf"`; summary samples are
  `{labels, count, sum, quantiles: [{quantile, value}]}`.
- `GET /metrics/stream` — Server-Sent Events stream. Each event is
  `event: metrics` with the same JSON snapshot in its `data:` line. The
  current snapshot is sent immediately and then every
  `LIVE_METRICS_INTERVAL_S` seconds.
- `GET /healthz` — liveness check (`ok`).

When `METRICS_STANDALONE=true` (default), the runtime serves these endpoints on
`METRICS_HOST:METRICS_PORT`. A service that already has its own HTTP server or
URL should set `METRICS_STANDALONE=false` and mount `runtime.metrics_endpoints`
on that existing listener instead of taking another port:

- choose a route namespace with `METRICS_PATH_PREFIX` (for example `/steve`)
- use `endpoints.prometheus_path`, `endpoints.snapshot_path`,
  `endpoints.stream_path`, and `endpoints.health_path` as the routes
- render bodies with `endpoints.render_prometheus()`,
  `endpoints.render_snapshot()`, `endpoints.render_health()`, or stream
  `endpoints.stream_chunks(stop_event)`

This keeps metrics on the service's main URL/port and avoids collisions with
routes such as an LLM server's own endpoints.

Any monitoring stack or dashboard can poll `/metrics.json` or subscribe to
`/metrics/stream` without depending on Prometheus or Grafana. The optional
Prometheus/Grafana configuration remains available under
`deploy/monitoring/`.

Standard metrics include `steve_service_up`,
`steve_service_start_time_seconds`, `steve_service_heartbeats_total`,
`steve_service_events_published_total`,
`steve_service_events_received_total`,
`steve_service_events_invalid_total`,
`steve_service_child_restarts_total`, `steve_stage_latency_seconds`, and
`steve_event_e2e_latency_seconds`.

## Latency instrumentation

The runtime records two Prometheus histograms:

- `steve_stage_latency_seconds{service,stage,event_type}` — duration of a
  named stage within a service. Built-in stages are `bus.decode` (message
  validation/decoding), `handler` (subscriber callback), `bus.publish`
  (event encode + publish), and `adapter.parse` (wrapped-binary output
  parsing). Services can add stages using `shared.observability.StageTimer`.
- `steve_event_e2e_latency_seconds{service,event_type}` — time from the
  event envelope's producer timestamp (`ts_ns`) to consumer handler entry.

Every stage emits a structured JSON log entry with `stage`,
`stage_started_at_ns`, `duration_ms`, and `event_type`; event-scoped stages
also carry `event_id` and `correlation_id`, and failures include
`error_type`.

Durations use `time.monotonic_ns()` inside each process, so they are not
affected by wall-clock adjustments. End-to-end and cross-service comparisons
use wall-clock timestamps; synchronize clocks across nodes (for example with
`chrony`) before comparing timestamps from different machines. Services
export the same latency metrics through `/metrics`, `/metrics.json`, and
`/metrics/stream`; optional Prometheus scrape and Grafana dashboard assets
live under `deploy/monitoring/`.

## Shutdown

On `SIGTERM` or `SIGINT`, a service stops accepting new work, stops the
adapter child if present, drains/closes the bus, stops the metrics server,
and exits with code 0 within `SHUTDOWN_TIMEOUT_S`.

## Adapter pattern

The adapter starts the binary as a subprocess and reads one JSON object per
stdout line, validating it against the configured event payload model and
publishing it on the bus. The wrapper owns the heartbeat, metrics, logs,
graceful shutdown, and child restart behavior. For other binary protocols,
subclass `BinaryAdapterService` and override `parse_line()`.

## Conformance check

Run the black-box contract check against any service:

```bash
uv run python scripts/check_service_contract.py \
  --service-name example-python \
  --nats-url nats://127.0.0.1:4222 \
  --probe-subject vision.person_entered \
  -- python -m services.example_python
```

It verifies startup, heartbeat/schema validity, expected events, Prometheus
and JSON/SSE metrics, malformed-input resilience, JSON logs, and clean
SIGTERM shutdown. Pass `--metrics-path-prefix` when the service uses a
non-empty `METRICS_PATH_PREFIX`.
