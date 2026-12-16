"""Phase 5 validation tests for Prometheus, Grafana dashboard, and k6 load test configs."""

import json
from pathlib import Path

import yaml

ROOT_DIR = Path(__file__).resolve().parent.parent
MONITORING_DIR = ROOT_DIR / "monitoring"


def test_grafana_dashboard_has_required_panels_and_matches_k8s_configmap() -> None:
    dashboard_path = MONITORING_DIR / "grafana" / "dashboards" / "urlshortener.json"
    assert dashboard_path.exists()
    dashboard = json.loads(dashboard_path.read_text(encoding="utf-8"))

    titles = [panel["title"] for panel in dashboard["panels"]]
    exprs = " ".join(
        target["expr"]
        for panel in dashboard["panels"]
        for target in panel.get("targets", [])
    )

    assert len(titles) >= 5
    assert "http_requests_total" in exprs
    assert "histogram_quantile(0.95" in exprs
    assert "clicks_dropped_total" in exprs
    assert "cache_requests_total" in exprs
    assert "worker_stream_lag" in exprs

    k8s_docs = [
        doc
        for doc in yaml.safe_load_all((ROOT_DIR / "k8s" / "monitoring.yaml").read_text(encoding="utf-8"))
        if doc is not None
    ]
    cm = next(
        doc
        for doc in k8s_docs
        if doc.get("kind") == "ConfigMap" and doc["metadata"]["name"] == "grafana-dashboards"
    )
    k8s_dashboard = json.loads(cm["data"]["urlshortener.json"])
    assert k8s_dashboard == dashboard


def test_k8s_monitoring_and_api_startup_probe() -> None:
    k8s_docs = [
        doc
        for doc in yaml.safe_load_all((ROOT_DIR / "k8s" / "monitoring.yaml").read_text(encoding="utf-8"))
        if doc is not None
    ]
    kinds = {doc.get("kind") for doc in k8s_docs}
    assert {"ServiceAccount", "Role", "RoleBinding", "ConfigMap", "Deployment", "Service"}.issubset(kinds)

    prom_cm = next(
        doc
        for doc in k8s_docs
        if doc.get("kind") == "ConfigMap" and doc["metadata"]["name"] == "prometheus-config"
    )
    assert "kubernetes_sd_configs" in prom_cm["data"]["prometheus.yml"]

    api_docs = [
        doc
        for doc in yaml.safe_load_all((ROOT_DIR / "k8s" / "api-deployment.yaml").read_text(encoding="utf-8"))
        if doc is not None
    ]
    api_dep = next(doc for doc in api_docs if doc.get("kind") == "Deployment")
    container = api_dep["spec"]["template"]["spec"]["containers"][0]
    assert container["startupProbe"]["httpGet"]["path"] == "/livez"


def test_k6_script_disables_redirect_following() -> None:
    k6_script = (ROOT_DIR / "loadtest" / "k6-redirects.js").read_text(encoding="utf-8")
    assert "maxRedirects: 0" in k6_script
    assert "redirects: 0" in k6_script
    assert "status === 302" in k6_script
