# URL Shortener & Analytics

A fault-tolerant URL shortener and click analytics service built with **FastAPI**, **PostgreSQL**, **Redis** (cache-aside + Redis Streams), **NGINX**, **Alembic**, and **Prometheus**.

## Architecture

```text
Client
  │
  ▼
NGINX (Compose) or NGINX Gateway Fabric (Kubernetes — rate limit 429 on /shorten only)
  │
  ▼
FastAPI (x 2-6 HPA) ──► Redis (URL cache + click stream)
  │                        │
  │                        ▼
  │                   Click worker (same image)
  │                        │
  └──────► PostgreSQL ◄────┘
```

## Quick Start

**Docker Compose:**
```bash
docker compose up -d --build --wait
```

See [DEMO.md](DEMO.md) for step-by-step Compose verification commands (creating links, `302` redirects, `/stats/{code}`, rate-limit testing, Redis outage fallback, and killing the worker mid-stream).

**Kubernetes (Kind / Minikube + NGINX Gateway Fabric):**
See [k8s/README.md](k8s/README.md) for deploying the full Kubernetes stack (Gateway API `Gateway` + separate `HTTPRoute`s + `/shorten` `RateLimitPolicy`, `StatefulSet` Postgres, `PVC` Redis, Alembic migration `Job`, cleanup `CronJob`, `maxUnavailable: 0` + `preStop` rolling updates, and `2–6` pod CPU HPA).

## Key Design Decisions & Trade-offs

- **`302` redirects (not `301`)**: Prevents browsers from caching redirects permanently so every click reaches the service and gets counted.
- **Random base62 codes with collision retry**: Avoids sequential enumeration while retrying on `UniqueViolation`.
- **Bounded cache TTL + expiry check**: Caches `url:{code}` with `TTL = min(24h, time until expiry)`, caches unknown codes for `60s`, and re-checks `expires_at` on cache reads so expired links return `404` even if cached.
- **Idempotent click pipeline**: Redirects push click metadata (no raw IP addresses) via `XADD` and never write to PostgreSQL synchronously. The worker reads via a Redis consumer group, inserts into `click_events` (`ON CONFLICT (event_id) DO NOTHING`) and updates `click_hourly` in one atomic transaction, sends `XACK` only after commit, and uses `XAUTOCLAIM` to recover unacknowledged messages from crashed workers.
- **Redis failure & AOF durability trade-off**: If Redis is unreachable, redirects fall back to PostgreSQL (with a `0.2s` Redis timeout) while dropped clicks are counted in `clicks_dropped_total`. Redis runs with AOF (`appendfsync everysec`) on a persistent volume, meaning a hard Redis crash can still lose up to ~1 second of buffered clicks.
- **Separate probes**: `/livez` checks process liveness only; `/readyz` checks PostgreSQL only so a Redis outage does not fail readiness.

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


docker start urlshortener-control-plane
kubectl -n urlshortener get pods