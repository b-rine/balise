from pathlib import Path

from app.config import Settings


def test_example_env_loads_local_blob_settings(monkeypatch):
    for name in ("BLOB_BACKEND", "BLOB_SPOOL_ROOT", "BLOB_LOCAL_ROOT"):
        monkeypatch.delenv(name, raising=False)

    settings = Settings(_env_file=".env.example")
    assert settings.blob_backend == "local"
    assert settings.blob_spool_root == Path(".data/spool")
    assert settings.blob_local_root == Path(".data/blobs")
