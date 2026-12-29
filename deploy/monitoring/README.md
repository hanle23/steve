# Connecting Steve metrics to a monitoring stack

Steve does not bundle Prometheus or Grafana. Each service exposes live metrics
on its HTTP URL (NATS-only services use `METRICS_PORT`; the example compose
services publish them on host ports `9101` and `9102`) and is not tied to a
particular monitoring stack. Services with an existing HTTP server can set
`METRICS_STANDALONE=false` and mount the metrics routes under a path prefix
on that server instead of using a separate port.

## Stack-neutral live metrics

Every service exposes the same metrics under `METRICS_PATH_PREFIX` (empty by
default) through:

- `GET /metrics.json` — JSON snapshot suitable for any polling collector or
  dashboard (`schema_version: 1`, `service`, `timestamp`, `timestamp_ns`, and
  `metrics` keyed by family with `type`, `help`, and `samples`).
- `GET /metrics/stream` — Server-Sent Events stream (`event: metrics`, JSON
  snapshot in `data:`) emitted immediately and then every
  `LIVE_METRICS_INTERVAL_S` seconds (default `1`).
- `GET /metrics` — Prometheus exposition format, for the optional steps below.

```bash
curl -s http://localhost:9101/metrics.json | python3 -m json.tool
curl -N http://localhost:9101/metrics/stream
```

Any HTTP client, Telegraf/Vector-style collector, or custom dashboard can
consume `/metrics.json` or `/metrics/stream`; the rest of this guide is only
needed if your stack is Prometheus/Grafana.

## 1. Add the scrape job to your Prometheus config

Copy the `steve-services` job from [`prometheus-scrape.yml`](prometheus-scrape.yml)
into the `scrape_configs` section of your existing Prometheus configuration and
replace `127.0.0.1` with the address Prometheus can reach for the Steve host.
Reload/restart Prometheus and verify the targets are `UP`.

The job scrapes:

- `example-python` on port `9101`
- `example-binary` on port `9102`

If more services are added, add their host/port targets under the same job.

## 2. Import the Grafana dashboard

Import [`grafana/dashboards/steve-overview.json`](grafana/dashboards/steve-overview.json)
through **Dashboards → New → Import → Upload JSON file** in your existing
Grafana, then choose your Prometheus datasource when prompted (or select it in
the dashboard's **Prometheus** variable).

The dashboard shows:

- per-stage latency p50/p95 (`steve_stage_latency_seconds`)
- end-to-end latency p50/p95 (`steve_event_e2e_latency_seconds`)
- CPU and memory per node (`node_exporter` metrics)
- GPU VRAM, temperature, and utilization (`nvidia_gpu_exporter` metrics)

You can also copy the JSON into your existing Grafana provisioning directory.

## 3. Resource exporters

The resource panels expect standard `node_exporter` and (on GPU hosts)
`nvidia_gpu_exporter` metrics. If your existing stack already scrapes those,
no extra setup is needed. Otherwise start only the exporters with:

```bash
docker compose -f deploy/monitoring/exporters.yml up -d
# On an NVIDIA host, also enable the GPU exporter:
docker compose -f deploy/monitoring/exporters.yml --profile gpu up -d
```

Then add the `127.0.0.1:9100` (node) and/or `127.0.0.1:9835` (GPU) targets to
your existing Prometheus config as shown in `prometheus-scrape.yml`. For
multiple nodes, run the exporters on each machine and add each machine as a
separate target; the dashboard groups by the `instance` label.

## Verify a test event

The example binary emits `vision.person_entered` every second and
`example-python` consumes it:

```bash
curl -s http://localhost:9101/metrics | grep -E 'steve_(stage|event_e2e)_latency'
curl -s http://localhost:9101/metrics.json | python3 -m json.tool
curl -N http://localhost:9101/metrics/stream
docker compose -f deploy/compose.yml logs example-python | grep '"stage"'
```

Stage durations use monotonic clocks within each process. End-to-end latency
compares event envelope wall timestamps across services, so synchronize clocks
on multi-node setups (for example with `chrony`).
