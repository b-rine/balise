from pathlib import Path

import yaml


def test_only_api_can_override_loopback_port_binding():
    services = yaml.safe_load(Path("docker-compose.yml").read_text())["services"]
    ports = {name: service["ports"] for name, service in services.items() if "ports" in service}
    assert ports == {
        "db": ["127.0.0.1:5432:5432"],
        "app": ["${APP_BIND:-127.0.0.1}:8000:8000"],
        "grafana": ["127.0.0.1:${GRAFANA_PORT:-3000}:3000"],
    }


def test_docker_compose_defines_db_and_app_services():
    content = Path("docker-compose.yml").read_text()
    assert "\n  db:\n" in content
    assert "\n  app:\n" in content
    assert "build: ." in content


def test_dockerfile_runs_migrations_before_starting_uvicorn():
    content = Path("Dockerfile").read_text()
    migrate_index = content.index("alembic upgrade head")
    uvicorn_index = content.index("uvicorn")
    assert migrate_index < uvicorn_index


def test_docker_compose_passes_every_secret_deploy_md_tells_you_to_set():
    """DEPLOY.md writes these into .env; compose's explicit `environment` map is
    the only thing that reaches the container, so anything missing here silently
    falls back to the published dev default."""
    content = Path("docker-compose.yml").read_text()
    for setting in ("API_KEY", "SESSION_SECRET", "SESSION_HTTPS_ONLY", "GRAFANA_DB_PASSWORD"):
        assert f"{setting}: ${{{setting}:-" in content, f"{setting} is not passed through to the app container"


def test_docker_compose_defines_blob_configuration_and_volumes():
    content = Path("docker-compose.yml").read_text()
    for setting in (
        "BLOB_BACKEND",
        "BLOB_SPOOL_ROOT",
        "BLOB_LOCAL_ROOT",
        "BLOB_S3_ENDPOINT_URL",
        "BLOB_S3_BUCKET",
        "BLOB_S3_REGION",
        "BLOB_S3_ACCESS_KEY_ID",
        "BLOB_S3_SECRET_ACCESS_KEY",
        "MAX_BLOB_BYTES",
    ):
        assert setting in content
    assert "BLOB_LOCAL_ROOT: /var/lib/balise/blobs\n" in content
    assert "BLOB_SPOOL_ROOT: /var/lib/balise/blobs/.spool\n" in content
    assert "balise_blob_data:/var/lib/balise/blobs\n" in content
    assert "balise_blob_spool" not in content
