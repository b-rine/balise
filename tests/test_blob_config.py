import os
import subprocess
import sys

import pytest
from starlette.testclient import TestClient

from app.config import settings
from app.main import app


def test_incomplete_s3_config_raises_during_lifespan(monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "blob_backend", "s3")
    monkeypatch.setattr(settings, "blob_spool_root", tmp_path / "spool")
    monkeypatch.setattr(settings, "blob_s3_endpoint_url", None)
    monkeypatch.setattr(settings, "blob_s3_bucket", None)
    monkeypatch.setattr(settings, "blob_s3_region", None)
    monkeypatch.setattr(settings, "blob_s3_access_key_id", None)
    monkeypatch.setattr(settings, "blob_s3_secret_access_key", None)

    with pytest.raises(RuntimeError, match="missing required S3 blob settings"):
        with TestClient(app):
            pass


def test_module_import_with_incomplete_s3_config_does_not_raise():
    env = os.environ.copy()
    env.update({"BLOB_BACKEND": "s3"})
    for name in (
        "BLOB_SPOOL_ROOT",
        "BLOB_S3_ENDPOINT_URL",
        "BLOB_S3_BUCKET",
        "BLOB_S3_REGION",
        "BLOB_S3_ACCESS_KEY_ID",
        "BLOB_S3_SECRET_ACCESS_KEY",
    ):
        env.pop(name, None)

    result = subprocess.run(
        [sys.executable, "-c", "import app.main"],
        cwd=os.getcwd(),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
