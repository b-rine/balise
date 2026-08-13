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
