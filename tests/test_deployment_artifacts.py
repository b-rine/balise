from pathlib import Path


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
    assert "balise_blob_spool:/var/lib/balise/spool" in content
    assert "\n  balise_blob_spool:\n" in content
    assert "balise_blob_data:/var/lib/balise/blobs" in content
