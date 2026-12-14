# URL Shortener & Analytics — Demo & Verification Guide

A runnable walkthrough for demonstrating the Phase 1 & Phase 2 system: FastAPI API, NGINX reverse proxy (with `/shorten` rate limiting), Redis cache-aside + Redis Streams, PostgreSQL persistence, and resilient click worker.

---

## 1. Start the Application

**Usage:** Build and start all containers (`postgres`, `redis`, one-off `migrate`, `api`, `worker`, `nginx`) and wait until healthchecks pass.

```bash
cd /Users/nitin/Documents/URLShorten

docker compose up -d --build --wait
# Expected: postgres-1, redis-1, api-1, and nginx-1 reach "Healthy"; worker-1 starts; migrate-1 exits 0.

docker compose ps -a
# Expected:
#   urlshorten-postgres-1   Up (healthy)
#   urlshorten-redis-1      Up (healthy)
#   urlshorten-api-1        Up (healthy)
#   urlshorten-nginx-1      Up (healthy)
#   urlshorten-worker-1     Up
#   urlshorten-migrate-1    Exited (0)
```

Verify liveness and readiness probes:

```bash
curl -s http://localhost/livez
# Expected: {"status":"alive"}

curl -s http://localhost/readyz
# Expected: {"status":"ready"}
```

---

## 2. Generate a Short Code

**Usage:** Create a shortened URL with a 1-hour (`3600`s) TTL. Only `http` and `https` URLs are accepted.

```bash
curl -s -X POST http://localhost/shorten \
  -H "Content-Type: application/json" \
  -d '{"url":"https://github.com/Kushal-796/URLShorten","ttl_seconds":3600}'
# Expected (HTTP 201):
#   {"code":"<CODE>","short_url":"http://localhost/<CODE>","original_url":"https://github.com/Kushal-796/URLShorten","created_at":"...","expires_at":"..."}
```

*(Replace `<CODE>` in the commands below with the `"code"` value returned above.)*

---

## 3. Test Redirects, Caching & Analytics

**Usage:** Verify `302 Found` redirect (browsers do not permanently cache `302`, unlike `301`), send referrer metadata, and confirm the Redis Streams worker writes to PostgreSQL.

```bash
# Omit -L so curl prints the 302 redirect response instead of following it.
curl -i http://localhost/<CODE>
# Expected:
#   HTTP/1.1 302 Found
#   location: https://github.com/Kushal-796/URLShorten

# Send a click with a Referer and User-Agent header (no raw IP address is stored).
curl -i -e "https://linkedin.com" -A "DemoBrowser/1.0" http://localhost/<CODE>
# Expected: HTTP/1.1 302 Found

# Query aggregated stats (total_clicks, last_24h_clicks, top_referrers).
curl -s http://localhost/stats/<CODE>
# Expected (HTTP 200):
#   {"code":"<CODE>","original_url":"https://github.com/Kushal-796/URLShorten",...,"total_clicks":2,"last_24h_clicks":2,"top_referrers":[{"referrer":"https://linkedin.com","clicks":1}]}
```

*(You can also open `http://localhost/<CODE>` in a browser to demonstrate a live redirect.)*

---

## 4. Verify Cache Expiry & Rate Limiting

### A. Expired Link Returns `404` Even After Caching
**Usage:** Confirm Redis cache TTL is bounded by the link's remaining lifetime (`min(24h, time until expiry)`) and expiry is enforced on cache reads.

```bash
curl -s -X POST http://localhost/shorten \
  -H "Content-Type: application/json" \
  -d '{"url":"https://example.com/ephemeral","ttl_seconds":2}'
# Expected (HTTP 201): returns a short-lived <SHORT_CODE>.

curl -i http://localhost/<SHORT_CODE>
# Expected (<2s): HTTP/1.1 302 Found (populates Redis cache key url:<SHORT_CODE>).

sleep 3

curl -i http://localhost/<SHORT_CODE>
# Expected (>2s): HTTP/1.1 404 Not Found ({"detail":"Short URL not found"}).
```

### B. NGINX Rate Limit Returns `429` on `/shorten` Only
**Usage:** Burst `POST /shorten` to trigger NGINX `limit_req` (`10r/s`, `burst=10`), then burst `GET /<CODE>` to confirm redirects are not throttled.

```bash
for i in $(seq 1 20); do
  curl -s -o /dev/null -w "%{http_code} " -X POST http://localhost/shorten \
    -H "Content-Type: application/json" \
    -d '{"url":"https://example.com"}'
done; echo
# Expected: mix of 201 and 429 (never 503).

for i in $(seq 1 20); do
  curl -s -o /dev/null -w "%{http_code} " http://localhost/<CODE>
done; echo
# Expected: all 302 (redirects are not rate-limited).
```

---

## 5. Stop Redis & Check Failure Behavior

**Usage:** Prove that when Redis goes down, redirects fall back to PostgreSQL with a `0.2s` Redis timeout, `/readyz` stays `200`, and dropped clicks are counted in Prometheus `/metrics`.

```bash
# 1. Stop Compose's Redis container.
docker compose stop redis
# Expected: urlshorten-redis-1 stops.

# 2. Redirects still succeed via PostgreSQL fallback.
curl -i http://localhost/<CODE>
# Expected: HTTP/1.1 302 Found

# 3. Readiness probe checks PostgreSQL only, so the API remains ready.
curl -s http://localhost/readyz
# Expected: {"status":"ready"}

# 4. Prometheus metrics record clicks dropped while Redis was down.
curl -s http://localhost/metrics | grep clicks_dropped_total
# Expected: clicks_dropped_total{reason="redis_error"} 1.0 (increments per fallback redirect).

# 5. Bring Redis back up.
docker compose start redis
# Expected: urlshorten-redis-1 restarts and becomes healthy.
```

---

## 6. Kill Worker Mid-Load & Verify Zero Lost Clicks

**Usage:** Send a burst of redirects while killing the worker with `SIGKILL`, then restart it to verify `XAUTOCLAIM` + idempotent `event_id` deduplication yields zero lost or double-counted clicks.

```bash
# 1. Create a fresh short URL for this test.
curl -s -X POST http://localhost/shorten \
  -H "Content-Type: application/json" \
  -d '{"url":"https://example.com/kill-test","ttl_seconds":3600}'
# Expected (HTTP 201): returns <KILL_CODE>.

# 2. Terminal 1 — Send 10,000 redirects through NGINX:
.venv/bin/python -c "
import concurrent.futures, httpx
with httpx.Client(base_url='http://localhost', follow_redirects=False) as c:
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        codes = list(ex.map(lambda _: c.get('/<KILL_CODE>').status_code, range(10000)))
assert all(s == 302 for s in codes), set(codes)
print('Sent', len(codes), 'redirects')
"
# Expected: Sent 10000 redirects

# 3. Terminal 2 (while the 10,000 requests are still running) — Kill and restart the worker:
docker compose kill -s SIGKILL worker
sleep 2
docker compose start worker
# Expected: worker-1 restarts and reclaims any un-ACKed Redis Stream entries via XAUTOCLAIM.

# 4. Wait a few seconds for the stream to drain, then check total clicks:
curl -s http://localhost/stats/<KILL_CODE>
# Expected: "total_clicks":10000,"last_24h_clicks":10000
```

---

## 7. Automated Suite & Teardown

**Usage:** Run the full pytest integration suite (requires `urlshort-pg` on `5432` and `urlshort-redis` on `6379`) or stop the Compose stack after a demo.

```bash
# Run automated Phase 1 + Phase 2 tests (15 tests):
docker start urlshort-pg urlshort-redis
.venv/bin/pytest -v
# Expected: 15 passed

# Stop the Docker Compose stack (keeps Postgres & Redis volumes):
docker compose down
# Expected: all urlshorten-* containers and networks removed cleanly.
```
