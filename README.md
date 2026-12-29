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

## Latency and monitoring

Every service records monotonic stage durations and emits them both as
structured JSON logs (`stage`, `stage_started_at_ns`, `duration_ms`,
`event_type`, plus `event_id`/`correlation_id` when available) and as
Prometheus histograms on `/metrics`:

- `steve_stage_latency_seconds{service,stage,event_type}` — per-stage latency
- `steve_event_e2e_latency_seconds{service,event_type}` — latency from the
  event envelope timestamp to consumer handler entry

Steve does not bundle Prometheus or Grafana; it exposes metrics for your
existing monitoring stack:

- Add the job in [`deploy/monitoring/prometheus-scrape.yml`](deploy/monitoring/prometheus-scrape.yml)
  to your existing Prometheus `scrape_configs` (replace `127.0.0.1` with the
  address Prometheus can reach for the Steve host).
- Import [`deploy/monitoring/grafana/dashboards/steve-overview.json`](deploy/monitoring/grafana/dashboards/steve-overview.json)
  into Grafana and select your Prometheus datasource.
- The dashboard's resource panels use `node_exporter` and `nvidia_gpu_exporter`
  metrics. If your existing stack does not already scrape them, start only the
  optional exporters with `docker compose -f deploy/monitoring/exporters.yml up -d`
  (add `--profile gpu` on an NVIDIA host) and add their ports to Prometheus as
  shown in the scrape snippet.

See [`deploy/monitoring/README.md`](deploy/monitoring/README.md) for the full
import steps and multi-node notes. The example binary emits a
`vision.person_entered` test event every second; inspect its timings locally
with:

```bash
curl -s http://localhost:9101/metrics | grep -E 'steve_(stage|event_e2e)_latency'
docker compose -f deploy/compose.yml logs example-python | grep '"stage"'
```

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
