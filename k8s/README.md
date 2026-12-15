# Phase 4: Kubernetes Deployment (Kind / Minikube + NGINX Gateway Fabric)

Kubernetes manifests for running the URL Shortener & Analytics stack on **Kind** or **Minikube** with **NGINX Gateway Fabric** (Gateway API), **StatefulSet** persistence for PostgreSQL, **PVC** persistence for Redis, **HPA** autoscaling (2–6 replicas at 50% CPU), **Alembic migration Job**, and a **daily cleanup CronJob**.

## Manifest Overview

| File | Purpose |
| --- | --- |
| [namespace.yaml](namespace.yaml) | `urlshortener` namespace |
| [configmap.yaml](configmap.yaml) | Non-secret runtime config and connection pool budget |
| [secret.example.yaml](secret.example.yaml) | Template for `k8s/secret.yaml` (gitignored; never commit real secrets) |
| [postgres.yaml](postgres.yaml) | Headless `Service` + `StatefulSet` (`postgres-0`) with `5Gi` `volumeClaimTemplates` |
| [redis.yaml](redis.yaml) | `1Gi` PVC + Redis `Deployment` with AOF (`appendfsync everysec`) + `Service` |
| [migration-job.yaml](migration-job.yaml) | `Job` running `alembic upgrade head` after waiting for `postgres:5432` |
| [api-deployment.yaml](api-deployment.yaml) | API `Deployment` (omits `replicas`, `maxUnavailable: 0`, `preStop: sleep 5`, `/livez`, `/readyz`) + `Service` |
| [api-hpa.yaml](api-hpa.yaml) | `HorizontalPodAutoscaler` (`minReplicas: 2`, `maxReplicas: 6`, `50%` CPU) |
| [worker-deployment.yaml](worker-deployment.yaml) | Click worker `Deployment` (`python -m app.worker`) + `:9100` metrics `Service` |
| [cleanup-cronjob.yaml](cleanup-cronjob.yaml) | Daily (`0 2 * * *`) `CronJob` running `python -m app.cleanup` |
| [gateway.yaml](gateway.yaml) | One `Gateway` (`nginx`), separate `HTTPRoute`s (`/shorten` vs `/`), and `RateLimitPolicy` (`429`) on `/shorten` |
| [kind-config.yaml](kind-config.yaml) | Kind cluster config mapping host ports `80`/`443` |

## Connection Pool Budget

In [configmap.yaml](configmap.yaml), API pods use `DB_POOL_MAX_SIZE=10`, the worker overrides `DB_POOL_MAX_SIZE=5`, and migration/cleanup jobs use `DB_POOL_MAX_SIZE=2`. At maximum HPA scale (`6` API pods):

`6 * 10 + 1 * 5 + 2 = 67` max connections — safely below PostgreSQL's default `max_connections = 100`.

## Quick Deploy

### 1. Create Cluster & Install Gateway API + NGINX Gateway Fabric

**Kind:**
```bash
kind create cluster --config k8s/kind-config.yaml
```

**Minikube:**
```bash
minikube start --cpus=4 --memory=4096
minikube addons enable metrics-server
```

Install Gateway API standard CRDs and NGINX Gateway Fabric:
```bash
kubectl kustomize "https://github.com/nginx/nginx-gateway-fabric/config/crd/gateway-api/standard" | kubectl apply -f -

# On Minikube (LoadBalancer + minikube tunnel):
helm install ngf oci://ghcr.io/nginx/charts/nginx-gateway-fabric \
  --create-namespace \
  --namespace nginx-gateway

# On Kind (NodePort pinned to 30080 to match kind-config.yaml extraPortMappings):
helm install ngf oci://ghcr.io/nginx/charts/nginx-gateway-fabric \
  --create-namespace \
  --namespace nginx-gateway \
  --set nginx.service.type=NodePort \
  --set "nginx.service.nodePorts[0].listenerPort=80" \
  --set "nginx.service.nodePorts[0].port=30080"
```

For HPA on Kind, install `metrics-server` (patched for self-signed kubelet certs in Kind):
```bash
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
kubectl -n kube-system patch deployment metrics-server \
  --type=json -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
```

### 2. Build & Load Image (Local Dev)

```bash
docker build -t ghcr.io/kushal-796/urlshorten:latest .
# Kind:
kind load docker-image ghcr.io/kushal-796/urlshorten:latest --name urlshortener
# Or Minikube:
# minikube image load ghcr.io/kushal-796/urlshorten:latest
```

### 3. Configure Secret & Apply Manifests

```bash
cp k8s/secret.example.yaml k8s/secret.yaml
# Edit k8s/secret.yaml with your chosen POSTGRES_PASSWORD / DATABASE_URL if needed

kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/secret.yaml
kubectl apply -f k8s/postgres.yaml
kubectl apply -f k8s/redis.yaml

kubectl -n urlshortener rollout status statefulset/postgres
kubectl -n urlshortener rollout status deployment/redis

kubectl apply -f k8s/migration-job.yaml
kubectl -n urlshortener wait --for=condition=complete job/alembic-migrate --timeout=120s

kubectl apply -f k8s/api-deployment.yaml
kubectl apply -f k8s/api-hpa.yaml
kubectl apply -f k8s/worker-deployment.yaml
kubectl apply -f k8s/cleanup-cronjob.yaml
kubectl apply -f k8s/gateway.yaml
```
