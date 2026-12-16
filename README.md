# URL Shortener & Analytics

A fault-tolerant URL shortener and click analytics service built with **FastAPI**, **PostgreSQL**, **Redis** (cache-aside + Redis Streams), **NGINX** / **NGINX Gateway Fabric**, **Alembic**, **Prometheus**, **Grafana**, and **k6**.

## Architecture

```text
Client / k6 (redirects: 0)
  │
  ▼
NGINX (Compose) or NGINX Gateway Fabric (Kubernetes — 429 rate limit on /shorten only)
  │
  ▼
FastAPI (x 2-6 HPA) ──► Redis (URL cache + click stream)
  │                        │
  │                        ▼
  │                   Click worker (same image)
  │                        │
  └──────► PostgreSQL ◄────┘

Prometheus scrapes API pods + worker ──► Grafana (6-panel dashboard)
```

## Quick Start

**Docker Compose (app only):**
```bash
docker compose up -d --build --wait
```

**Docker Compose (app + Prometheus + Grafana):**
```bash
docker compose --profile monitoring up -d --build --wait
```
* Grafana: `http://localhost:3000` (anonymous viewer enabled; admin login `admin` / `admin`)
* Prometheus: `http://localhost:9090`

See [DEMO.md](DEMO.md) for step-by-step Compose verification commands (creating links, `302` redirects, `/stats/{code}`, rate-limit testing, Redis outage fallback, and killing the worker mid-stream).

**Kubernetes (Kind / Minikube + NGINX Gateway Fabric):**
See [k8s/README.md](k8s/README.md) for deploying the full Kubernetes stack, and apply monitoring with:
```bash
kubectl apply -f k8s/monitoring.yaml
kubectl -n urlshortener port-forward svc/grafana 3000:3000
http://localhost:3000
```

## Observability (Prometheus & Grafana)

The provisioned Grafana dashboard ([monitoring/grafana/dashboards/urlshortener.json](monitoring/grafana/dashboards/urlshortener.json), also embedded in [k8s/monitoring.yaml](k8s/monitoring.yaml)) tracks:
1. **Request Rate (`req/s`)**: `sum by (route) (rate(http_requests_total[1m]))`
2. **p95 Latency**: `histogram_quantile(0.95, sum by (le, route) (rate(http_request_duration_seconds_bucket[1m])))`
3. **Errors & Dropped Clicks**: HTTP `5xx`, HTTP `4xx`, `clicks_dropped_total`, and `worker_batch_errors_total`
4. **Cache Hit Ratio**: `sum(rate(cache_requests_total{result=~"hit|negative_hit"}[1m])) / clamp_min(sum(rate(cache_requests_total[1m])), 1e-9)`
5. **Redis Stream Lag**: `max(worker_stream_lag)` (pending + unread consumer-group lag)
6. **Click Pipeline Throughput**: `clicks_recorded_total` (`XADD`) vs `worker_events_processed_total` (PostgreSQL commits) and `worker_events_reclaimed_total` (`XAUTOCLAIM`)

> Once you open `http://localhost:3000`, open the **URL Shortener & Analytics** dashboard during or right after a k6 run and save a screenshot to `docs/grafana-dashboard.png` if you want it embedded here.

## Load Testing & Measured Results (`CACHE_ENABLED` On vs. Off)

The k6 script in [loadtest/k6-redirects.js](loadtest/k6-redirects.js) forces `maxRedirects: 0` / `redirects: 0` so k6 measures our redirect service (`302 Found`) rather than following the destination URL.

Run a benchmark (uses local `k6` if installed, or `grafana/k6` via Docker):
```bash
VUS=30 DURATION=30s ./scripts/run-k6.sh
```

Toggle `CACHE_ENABLED` in Kubernetes to compare cache-on vs. cache-off behavior:
```bash
kubectl -n urlshortener patch configmap urlshortener-config --type merge -p '{"data":{"CACHE_ENABLED":"false"}}'
kubectl -n urlshortener rollout restart deployment/urlshortener-api
kubectl -n urlshortener rollout status deployment/urlshortener-api
VUS=30 DURATION=30s ./scripts/run-k6.sh
```

### Results (Kind single-node cluster, MacBook Pro `Intel Core i5-8259U @ 2.30GHz`, 8 logical CPUs, 3.82 GiB Docker VM, 30 VUs × 30s)

| Scenario | `CACHE_ENABLED` | Total Redirects | Throughput | Median (`p50`) | `p90` Latency | `p95` Latency | Error Rate | Cache Hit Ratio |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Cache On (2 → 6 HPA pods) | `true` | `12,166` | `399.01 req/s` | `78.44 ms` | `97.11 ms` | `105.70 ms` | `0.00%` | `100%` |
| Cache Off (6 HPA pods) | `false` | `12,874` | `424.70 req/s` | `48.23 ms` | `134.62 ms` | `204.70 ms` | `0.00%` | `0%` (bypassed) |

**What breaks first under load (and why):**
* **API CPU saturates first (`cpu: 356%/50%` on HPA)**, triggering HPA scale-out from `2` to `6` pods within one scrape/sync cycle while keeping error rate at `0.00%`.
* **With `CACHE_ENABLED=false`**, every redirect hits PostgreSQL (`postgres-0`) instead of Redis, nearly **doubling `p95` tail latency** (`105.70 ms` → `204.70 ms`) even when running at full `6`-pod API capacity.
* **Click ingestion stays decoupled:** Redis Streams buffered bursts up to `9`–`46` lag messages during load spikes and drained back to `0` without slowing down HTTP `302` responses or dropping clicks.

## Key Design Decisions & Trade-offs

- **`302` redirects (not `301`)**: Prevents browsers from caching redirects permanently so every click reaches the service and gets counted.
- **Random base62 codes with collision retry**: Avoids sequential enumeration while retrying on `UniqueViolation`.
- **Bounded cache TTL + expiry check**: Caches `url:{code}` with `TTL = min(24h, time until expiry)`, caches unknown codes for `60s`, and re-checks `expires_at` on cache reads so expired links return `404` even if cached.
- **Idempotent click pipeline**: Redirects push click metadata (no raw IP addresses) via `XADD` and never write to PostgreSQL synchronously. The worker reads via a Redis consumer group, inserts into `click_events` (`ON CONFLICT (event_id) DO NOTHING`) and updates `click_hourly` in one atomic transaction, sends `XACK` only after commit, and uses `XAUTOCLAIM` to recover unacknowledged messages from crashed workers.
- **Redis failure & AOF durability trade-off**: If Redis is unreachable, redirects fall back to PostgreSQL (with a `0.2s` Redis timeout) while dropped clicks are counted in `clicks_dropped_total`. Redis runs with AOF (`appendfsync everysec`) on a persistent volume, meaning a hard Redis crash can still lose up to ~1 second of buffered clicks.
- **Separate probes**: `/livez` checks process liveness only; `/readyz` checks PostgreSQL only so a Redis outage does not fail readiness. `startupProbe` protects cold Python pod starts under CPU load.

## API Endpoints

- `POST /shorten` — Validate `http`/`https` URL and bounded TTL (`ttl_seconds`), return short code.
- `GET /{code}` — `302` redirect via cache-aside + Postgres fallback + `XADD` click event.
- `GET /stats/{code}` — Total clicks, last 24h clicks, and top referrers.
- `GET /livez` / `GET /readyz` / `GET /metrics` — Liveness, Postgres readiness, and Prometheus metrics.

## CI/CD & Container Security

The GitHub Actions workflow in [.github/workflows/ci.yml](.github/workflows/ci.yml) runs on every pull request and push to `main`:
1. **Integration tests**: Runs `alembic upgrade head` and `pytest -v` against PostgreSQL 16 and Redis 7 service containers.
2. **Container build & Trivy scan**: Builds the multi-stage non-root image (`USER 10001:10001`, test tools excluded via `requirements-dev.txt`) and scans it with Trivy (`CRITICAL,HIGH`, `ignore-unfixed: true`, `exit-code: 1`).
3. **Publish**: On `main`, pushes `:sha-<short>` and `:latest` tags to `ghcr.io` using `GITHUB_TOKEN` with minimal `permissions`. All workflow actions are pinned to full commit SHAs.
