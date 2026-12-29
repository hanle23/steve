# Steve

Local vision + voice assistant monorepo.

## Layout

```text
shared/events/      # versioned event schema (T-24)
shared/bus/         # minimal NATS client and subject helpers
shared/service/     # service contract runtime: config, logs, metrics, lifecycle
shared/adapter/     # wrapper for non-Python binaries
services/           # one folder per service (examples double as templates)
schemas/            # exported JSON Schema + compatibility baseline
scripts/            # schema tools and service conformance runner
deploy/             # Dockerfile and Docker Compose process management
docs/               # service contract documentation
tests/              # unit and conformance tests
```

## Development

Install dependencies with uv:

```bash
uv sync
```

Run tests and checks:

```bash
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run mypy shared scripts services
uv run python scripts/export_schemas.py --check
uv run python scripts/check_compat.py
```

## Running the example services

Start NATS and the reference services with Docker Compose:

```bash
docker compose -f deploy/compose.yml up --build
```

Stop them with `Ctrl-C` or:

```bash
docker compose -f deploy/compose.yml down
```

The example Python service exposes metrics on port `9101`; the wrapped-binary
example exposes metrics on port `9102`. The raw NATS server is available on
`localhost:4222`.

## Latency and live metrics

Every service records monotonic stage durations and emits them both as
structured JSON logs (`stage`, `stage_started_at_ns`, `duration_ms`,
`event_type`, plus `event_id`/`correlation_id` when available) and as live
metrics:

- `GET /metrics` — Prometheus exposition format.
- `GET /metrics.json` — stack-neutral JSON snapshot of every metric family,
  sample, label set, histogram bucket, and summary quantile.
- `GET /metrics/stream` — Server-Sent Events stream emitting the same JSON
  snapshot immediately and then every `LIVE_METRICS_INTERVAL_S` (default `1`).

Paths are relative to `METRICS_PATH_PREFIX` (empty by default). Services with
their own HTTP server can set `METRICS_STANDALONE=false` and mount
`runtime.metrics_endpoints` under a route prefix on that existing URL instead
of opening a separate metrics port; NATS-only services use
`METRICS_HOST:METRICS_PORT` as their single HTTP endpoint.

Latency metric families:

- `steve_stage_latency_seconds{service,stage,event_type}` — per-stage latency
- `steve_event_e2e_latency_seconds{service,event_type}` — latency from the
  event envelope timestamp to consumer handler entry

Because the JSON and SSE endpoints are independent of Prometheus/Grafana, any
monitoring stack or custom dashboard can poll or subscribe to them. Inspect a
test event with:

```bash
curl -s http://localhost:9101/metrics.json | python3 -m json.tool
curl -N http://localhost:9101/metrics/stream
curl -s http://localhost:9101/metrics | grep -E 'steve_(stage|event_e2e)_latency'
docker compose -f deploy/compose.yml logs example-python | grep '"stage"'
```

If you use Prometheus/Grafana, optional assets live under
[`deploy/monitoring/`](deploy/monitoring/README.md): add the scrape job from
[`prometheus-scrape.yml`](deploy/monitoring/prometheus-scrape.yml) to your
Prometheus `scrape_configs`, import
[`grafana/dashboards/steve-overview.json`](deploy/monitoring/grafana/dashboards/steve-overview.json),
and optionally start `node_exporter` / `nvidia_gpu_exporter` with
`docker compose -f deploy/monitoring/exporters.yml up -d` (`--profile gpu` on
an NVIDIA host).

Stage durations use each process's monotonic clock. Cross-node end-to-end
timestamps compare wall clocks, so keep machines synchronized with `chrony`
before comparing nodes.

## Conformance test

With NATS running, check a service as a black box:

```bash
uv run python scripts/check_service_contract.py \
  --service-name example-python \
  --probe-subject vision.person_entered \
  -- python -m services.example_python

uv run python scripts/check_service_contract.py \
  --service-name example-binary \
  --probe-subject vision.person_entered \
  --expect-event vision.person_entered \
  --env ADAPTER_COMMAND='["python", "-m", "services.example_binary.emitter"]' \
  --env ADAPTER_EVENT_TYPE=vision.person_entered \
  -- python -m services.example_binary
```

See [docs/service-contract.md](docs/service-contract.md) for the full contract.
