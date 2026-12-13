"""Check Grafana dashboard structure, metric names and provisioning references."""

import json
from pathlib import Path
import re

import pytest

from benchmark.metrics import SQLiteCollector


INFRA = Path(__file__).resolve().parents[1] / "infra"
GRAFANA = INFRA / "grafana"
UID = "paytanja-benchmark-prometheus"
JOB = "paytanja-latency-monitor"


@pytest.fixture
def dashboard():
    return json.loads((GRAFANA / "benchmark" / "latency-comparison.json").read_text(encoding="utf-8"))


def test_dashboard_uses_provisioned_datasource_and_real_metrics(dashboard, monitor_db, monitor_config):
    assert dashboard["uid"] == "paytanja-latency-comparison"
    assert dashboard["title"] == "PayTanja \u2014 Spark vs Flink Latency Benchmark"
    datasource = {"type": "prometheus", "uid": UID}
    path, _ = monitor_db
    families = list(SQLiteCollector(path, monitor_config["run_id"]).collect())
    names = {sample.name for family in families for sample in family.samples}
    # The real collector declares the max gauge even before it has samples.
    names.update(family.name for family in families if family.type == "gauge")
    names.add("up")

    panels = [panel for panel in dashboard["panels"] if panel.get("targets")]
    assert panels
    assert len({panel["title"] for panel in panels}) == len(panels)
    for panel in panels:
        assert panel["datasource"] == datasource
        for query in panel["targets"]:
            assert query["datasource"] == datasource
            assert f'job="{JOB}"' in query["expr"]
            references = set(re.findall(r"\b([a-zA-Z_][a-zA-Z_0-9]*)\s*\{", query["expr"]))
            assert references and references <= names, (panel["title"], references - names)


@pytest.mark.parametrize(("title", "metric_names", "fragments", "rolling"), [
    ("P50 estimate", ("latency_seconds_bucket", "latency_seconds_count"), ("histogram_quantile(0.50", "> 0"), False),
    ("P95 estimate", ("latency_seconds_bucket", "latency_seconds_count"), ("histogram_quantile(0.95", "> 0"), False),
    ("Mean", ("latency_seconds_sum", "latency_seconds_count"), (" / ", "> 0"), False),
    ("Exact maximum", ("latency_max_seconds",), ("max by (engine)",), False),
    ("Above 5 s", ("over_five_seconds_total", "valid_measurements_total"), ("100 *", " / ", "> 0"), False),
    ("Rolling P50 estimate", ("latency_seconds_bucket", "latency_seconds_count"), ("histogram_quantile(0.50", "> 0"), True),
    ("Rolling P95 estimate", ("latency_seconds_bucket", "latency_seconds_count"), ("histogram_quantile(0.95", "> 0"), True),
    ("Rolling mean", ("latency_seconds_sum", "latency_seconds_count"), (" / ", "> 0"), True),
    ("Valid alert throughput", ("valid_measurements_total",), (), True),
    ("Valid measurements", ("valid_measurements_total",), (), False),
    ("Attributed invalid messages", ("invalid_messages_total",), (), False),
    ("Logical duplicates", ("duplicates_total",), (), False),
    ("Kafka replays", ("kafka_replays_total",), (), False),
    ("Measurements above 5 s", ("over_five_seconds_total",), (), False),
    ("Messages received", ("messages_received_total",), (), False),
    ("Logical alerts", ("logical_alerts_total",), (), False),
    ("SQLite collector", ("collector_up",), (), False),
    ("Measure data", ("valid_measurements_total",), ("> bool 0",), False),
    ("Collection errors", ("collection_errors_total",), (), False),
])
def test_dashboard_queries_have_expected_scope_and_guards(dashboard, title, metric_names, fragments, rolling):
    panel, = [panel for panel in dashboard["panels"] if panel["title"] == title]
    query, = panel["targets"]
    assert all("paytanja_benchmark_" + name in query["expr"] for name in metric_names)
    assert all(fragment in query["expr"] for fragment in fragments)
    assert query["range"] is rolling and query["instant"] is not rolling
    assert ("rate(" in query["expr"]) is rolling
    assert ("[$__rate_interval]" in query["expr"]) is rolling


def test_dashboard_has_health_exclusions_and_separate_sections(dashboard):
    panels = {panel["title"]: panel for panel in dashboard["panels"]}
    assert panels["Campaign scope"]["type"] == "text"
    assert panels["Scrape and data availability"]["type"] == "row"
    for prefix, scope in (
        ("Campaign latency", "measure phase"), ("Rolling window", "measure phase"),
        ("Measurement quality", "campaign totals"),
    ):
        section, = [panel for title, panel in panels.items() if title.startswith(prefix) and title.endswith(scope)]
        assert section["type"] == "row"
    target, = panels["Prometheus target"]["targets"]
    assert target["expr"] == f'up{{job="{JOB}"}}'
    exclusions = [target["expr"] for target in panels["Excluded messages"]["targets"]]
    assert set(exclusions) == {
        f'paytanja_benchmark_unattributed_invalid_messages_total{{job="{JOB}"}}',
        f'paytanja_benchmark_other_run_messages_total{{job="{JOB}"}}',
    }


def test_prometheus_target_and_datasource_agree_on_scrape_settings():
    config = (INFRA / "prometheus" / "prometheus.yaml").read_text(encoding="utf-8")
    provisioning = (GRAFANA / "benchmark" / "prometheus.yaml").read_text(encoding="utf-8")
    assert re.findall(r"(?m)^\s+- job_name:\s+(\S+)$", config) == [JOB]
    interval, = re.findall(r"(?m)^\s+scrape_interval:\s+(\d+)s$", config)
    timeout, = re.findall(r"(?m)^\s+scrape_timeout:\s+(\d+)s$", config)
    assert (int(interval), int(timeout)) == (5, 3)
    assert re.search(r"(?m)^\s+metrics_path: /metrics$", config)
    assert re.search(r"(?m)^\s+- latency-monitor:8000$", config)
    for setting in ("type: prometheus", "url: http://prometheus:9090", "isDefault: false",
                    f"uid: {UID}", f"timeInterval: {interval}s"):
        assert setting in provisioning


def test_business_dashboard_keeps_the_kafka_datasource_and_provider():
    business = json.loads((GRAFANA / "dashboards" / "fraud-alerts.json").read_text(encoding="utf-8"))
    assert business["uid"] == "paytanja-fraud-alerts"
    datasources = [panel["datasource"] for panel in business["panels"] if panel.get("targets")]
    assert datasources and all(source["uid"] == "paytanja-kafka" for source in datasources)
    kafka = (GRAFANA / "provisioning" / "datasources" / "kafka.yaml").read_text(encoding="utf-8")
    provider = (GRAFANA / "provisioning" / "dashboards" / "provider.yaml").read_text(encoding="utf-8")
    assert "uid: paytanja-kafka" in kafka and "isDefault: true" in kafka
    assert "path: /var/lib/grafana/dashboards" in provider
    assert UID not in kafka and UID not in provider
