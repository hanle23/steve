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

Start the optional Prometheus, Grafana, node-exporter, and NVIDIA GPU exporter
stack on top of the services:

```bash
docker compose -f deploy/compose.yml -f deploy/monitoring/compose.yml --profile gpu up --build -d
```

Omit `--profile gpu` on a machine without an NVIDIA GPU. Then open:

- Prometheus: <http://localhost:9090>
- Grafana: <http://localhost:3000> (`admin` / `admin`, or override with
  `GRAFANA_ADMIN_PASSWORD`)

The provisioned **Steve → Steve Pipeline & Nodes** dashboard shows per-stage
and end-to-end latency, CPU and memory per node, and GPU VRAM utilization,
temperature, and usage. The example binary emits a `vision.person_entered`
test event every second; inspect its timings with:

```bash
curl -s http://localhost:9101/metrics | grep -E 'steve_(stage|event_e2e)_latency'
docker compose -f deploy/compose.yml -f deploy/monitoring/compose.yml logs example-python | grep '"stage"'
```

Stage durations use each process's monotonic clock. Cross-node end-to-end
timestamps compare wall clocks, so keep machines synchronized with `chrony`
before comparing nodes. To monitor additional machines, run `node-exporter`
(and `nvidia-gpu-exporter` for GPU hosts) there and add each host as a
Prometheus scrape target.

Stop the monitoring stack with the same compose file combination:

```bash
docker compose -f deploy/compose.yml -f deploy/monitoring/compose.yml down
```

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
