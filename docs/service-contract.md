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
| `METRICS_PORT` | Metrics HTTP port | `9100` |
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

Each service exposes Prometheus metrics at `GET /metrics` on
`METRICS_HOST:METRICS_PORT` (and `GET /healthz` for liveness). Standard
metrics include `steve_service_up`, `steve_service_start_time_seconds`,
`steve_service_heartbeats_total`, `steve_service_events_published_total`,
`steve_service_events_received_total`, `steve_service_events_invalid_total`,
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
`chrony`) before comparing timestamps from different machines. Importable
Prometheus scrape configuration and Grafana dashboard assets live under
`deploy/monitoring/` for connecting services to an existing monitoring stack.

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

It verifies startup, heartbeat/schema validity, expected events, metrics,
malformed-input resilience, JSON logs, and clean SIGTERM shutdown.
