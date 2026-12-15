"""Phase 4 validation tests for Kubernetes manifests and configuration invariants."""

import shutil
import subprocess
from pathlib import Path

import yaml

K8S_DIR = Path(__file__).resolve().parent.parent / "k8s"
ROOT_DIR = Path(__file__).resolve().parent.parent


def _load_docs(filename: str) -> list[dict]:
    path = K8S_DIR / filename
    assert path.exists(), f"Missing manifest: {path}"
    with path.open("r", encoding="utf-8") as fh:
        return [doc for doc in yaml.safe_load_all(fh) if doc is not None]


def _by_kind(docs: list[dict], kind: str) -> list[dict]:
    return [doc for doc in docs if doc.get("kind") == kind]


def test_secret_example_only_and_real_secret_gitignored() -> None:
    example = _load_docs("secret.example.yaml")[0]
    assert example["kind"] == "Secret"
    assert "data" not in example
    assert "stringData" in example

    gitignore = (ROOT_DIR / ".gitignore").read_text(encoding="utf-8")
    assert "k8s/secret.yaml" in gitignore

    if shutil.which("git") and (ROOT_DIR / ".git").exists():
        tracked = subprocess.check_output(
            ["git", "ls-files", "k8s/secret.yaml"],
            cwd=ROOT_DIR,
            text=True,
        ).strip()
        assert tracked == ""


def test_api_deployment_hpa_and_rollout_invariants() -> None:
    api_docs = _load_docs("api-deployment.yaml")
    deployments = _by_kind(api_docs, "Deployment")
    assert len(deployments) == 1
    dep = deployments[0]
    spec = dep["spec"]

    # Omit replicas so HPA owns scaling.
    assert "replicas" not in spec
    assert spec["strategy"]["type"] == "RollingUpdate"
    assert spec["strategy"]["rollingUpdate"]["maxUnavailable"] == 0

    pod_spec = spec["template"]["spec"]
    assert pod_spec["securityContext"]["runAsNonRoot"] is True
    assert pod_spec["securityContext"]["runAsUser"] == 10001

    container = pod_spec["containers"][0]
    assert container["livenessProbe"]["httpGet"]["path"] == "/livez"
    assert container["readinessProbe"]["httpGet"]["path"] == "/readyz"
    assert container["lifecycle"]["preStop"]["exec"]["command"]
    assert "cpu" in container["resources"]["requests"]

    hpa_docs = _load_docs("api-hpa.yaml")
    assert len(hpa_docs) == 1
    hpa = hpa_docs[0]
    assert hpa["kind"] == "HorizontalPodAutoscaler"
    assert hpa["spec"]["minReplicas"] == 2
    assert hpa["spec"]["maxReplicas"] == 6
    cpu_metric = hpa["spec"]["metrics"][0]["resource"]
    assert cpu_metric["name"] == "cpu"
    assert cpu_metric["target"]["averageUtilization"] == 50


def test_db_connection_budget_below_postgres_limit() -> None:
    cfg = _load_docs("configmap.yaml")[0]["data"]
    hpa = _load_docs("api-hpa.yaml")[0]
    worker_dep = _by_kind(_load_docs("worker-deployment.yaml"), "Deployment")[0]
    cleanup_cj = _load_docs("cleanup-cronjob.yaml")[0]

    api_max_pods = hpa["spec"]["maxReplicas"]
    api_pool_max = int(cfg["DB_POOL_MAX_SIZE"])

    worker_env = {
        e["name"]: e["value"]
        for e in worker_dep["spec"]["template"]["spec"]["containers"][0].get("env", [])
        if "value" in e
    }
    worker_replicas = worker_dep["spec"]["replicas"]
    worker_pool_max = int(worker_env.get("DB_POOL_MAX_SIZE", api_pool_max))

    cleanup_env = {
        e["name"]: e["value"]
        for e in cleanup_cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0].get("env", [])
        if "value" in e
    }
    cleanup_pool_max = int(cleanup_env.get("DB_POOL_MAX_SIZE", api_pool_max))

    worst_case = api_max_pods * api_pool_max + worker_replicas * worker_pool_max + cleanup_pool_max
    assert worst_case < 100


def test_stateful_storage_and_jobs() -> None:
    pg_docs = _load_docs("postgres.yaml")
    sts = _by_kind(pg_docs, "StatefulSet")[0]
    assert sts["spec"]["volumeClaimTemplates"][0]["metadata"]["name"] == "postgres-data"

    redis_docs = _load_docs("redis.yaml")
    assert len(_by_kind(redis_docs, "PersistentVolumeClaim")) == 1
    redis_dep = _by_kind(redis_docs, "Deployment")[0]
    redis_args = redis_dep["spec"]["template"]["spec"]["containers"][0]["args"]
    assert "--appendonly" in redis_args

    mig_job = _load_docs("migration-job.yaml")[0]
    assert mig_job["kind"] == "Job"
    assert mig_job["spec"]["template"]["spec"]["containers"][0]["command"] == [
        "alembic",
        "upgrade",
        "head",
    ]

    cleanup_cj = _load_docs("cleanup-cronjob.yaml")[0]
    assert cleanup_cj["kind"] == "CronJob"
    assert cleanup_cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["command"] == [
        "python",
        "-m",
        "app.cleanup",
    ]


def test_gateway_api_routes_and_shorten_rate_limit() -> None:
    gw_docs = _load_docs("gateway.yaml")
    gateways = _by_kind(gw_docs, "Gateway")
    routes = _by_kind(gw_docs, "HTTPRoute")
    policies = _by_kind(gw_docs, "RateLimitPolicy")

    assert len(gateways) == 1
    assert gateways[0]["spec"]["gatewayClassName"] == "nginx"
    assert len(routes) == 2

    route_names = {r["metadata"]["name"] for r in routes}
    assert route_names == {"urlshortener-shorten", "urlshortener-public"}

    assert len(policies) == 1
    policy = policies[0]
    assert policy["spec"]["targetRefs"] == [
        {
            "group": "gateway.networking.k8s.io",
            "kind": "HTTPRoute",
            "name": "urlshortener-shorten",
        }
    ]
    assert policy["spec"]["rateLimit"]["rejectCode"] == 429
