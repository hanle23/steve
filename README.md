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
