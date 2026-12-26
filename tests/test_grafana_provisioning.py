"""The dashboard and the datasource are provisioned from two separate files, so
nothing but a test keeps the uid they agree on from drifting. Grafana resolves a
panel's `datasource.uid` literally: an unknown uid (including an unresolved
`${DS_*}` import placeholder) makes every panel fail with "Data source not found".
"""
import json
from pathlib import Path

import yaml

DASHBOARD_DIR = Path("grafana/dashboards")
DATASOURCE_DIR = Path("grafana/provisioning/datasources")


def _provisioned_uids() -> set[str]:
    uids = set()
    for path in DATASOURCE_DIR.glob("*.yml"):
        config = yaml.safe_load(path.read_text())
        deleted = {entry["name"] for entry in config.get("deleteDatasources", [])}
        for datasource in config["datasources"]:
            assert "uid" in datasource, f"{path} declares no uid, so Grafana generates one"
            # Pinning a uid onto a datasource Grafana already stores without one
            # makes it exit at boot with "data source not found"; the delete
            # entry is what lets an existing instance take the new uid.
            assert datasource["name"] in deleted, f"{path} pins a uid but never deletes {datasource['name']}"
            uids.add(datasource["uid"])
    return uids


def _referenced_uids(node) -> set[str]:
    if isinstance(node, dict):
        found = set()
        datasource = node.get("datasource")
        if isinstance(datasource, dict) and "uid" in datasource:
            found.add(datasource["uid"])
        for value in node.values():
            found |= _referenced_uids(value)
        return found
    if isinstance(node, list):
        return set().union(*(_referenced_uids(item) for item in node), set())
    return set()


def test_every_dashboard_datasource_uid_is_provisioned():
    provisioned = _provisioned_uids()
    assert provisioned

    dashboards = list(DASHBOARD_DIR.glob("*.json"))
    assert dashboards
    for path in dashboards:
        referenced = _referenced_uids(json.loads(path.read_text()))
        assert referenced, f"{path} references no datasource"
        assert referenced <= provisioned, f"{path} references unprovisioned datasources: {referenced - provisioned}"


def test_grafana_timescale_database():
    services = yaml.safe_load(Path("docker-compose.yml").read_text())["services"]
    assert services["grafana"]["image"] == "grafana/grafana:13.4.1"
    config = yaml.safe_load((DATASOURCE_DIR / "timescale.yml").read_text())
    datasource, = config["datasources"]
    assert datasource["jsonData"]["database"] == "balise"


def test_mean_hz_uses_sample_intervals_for_every_stream():
    dashboard = json.loads((DASHBOARD_DIR / "balise-overview.json").read_text())
    panel = next(panel for panel in dashboard["panels"] if "Mean Hz" in panel["title"])
    queries = panel["targets"][0]["rawSql"].split("UNION ALL")
    assert len(queries) == 5
    for query in queries:
        assert "(count(*) - 1) / NULLIF(max(t) - min(t), 0)" in query
