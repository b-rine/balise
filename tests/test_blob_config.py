import os
import subprocess
import sys
import time

import pytest
from starlette.testclient import TestClient

from app.config import settings
from app.main import app


def _select_local_backend(monkeypatch, spool_root, local_root):
    monkeypatch.setattr(settings, "blob_backend", "local")
    monkeypatch.setattr(settings, "blob_spool_root", spool_root)
    monkeypatch.setattr(settings, "blob_local_root", local_root)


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


def test_missing_spool_root_raises_during_lifespan_on_either_backend(monkeypatch, tmp_path):
    """D7: every upload spools, so an s3 deployment with perfect credentials and
    no spool root cannot accept a byte."""
    monkeypatch.setattr(settings, "blob_backend", "s3")
    monkeypatch.setattr(settings, "blob_spool_root", None)
    for name in (
        "blob_s3_endpoint_url",
        "blob_s3_bucket",
        "blob_s3_region",
        "blob_s3_access_key_id",
        "blob_s3_secret_access_key",
    ):
        monkeypatch.setattr(settings, name, "set")

    with pytest.raises(RuntimeError, match="blob_spool_root is required"):
        with TestClient(app):
            pass

    # conftest's autouse blob fixture inspects settings.blob_spool_root on teardown.
    monkeypatch.setattr(settings, "blob_spool_root", tmp_path / "spool")


def test_unsupported_backend_raises_during_lifespan(monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "blob_backend", "gcs")
    monkeypatch.setattr(settings, "blob_spool_root", tmp_path / "spool")

    with pytest.raises(RuntimeError, match="blob_backend must be"):
        with TestClient(app):
            pass


def test_lifespan_creates_the_spool_and_local_roots_when_absent(monkeypatch, tmp_path):
    spool_root = tmp_path / "nested" / "spool"
    local_root = tmp_path / "nested" / "blobs"
    _select_local_backend(monkeypatch, spool_root, local_root)

    with TestClient(app):
        pass

    assert spool_root.is_dir()
    assert local_root.is_dir()


def test_local_backend_rejects_a_spool_root_on_another_filesystem(monkeypatch, tmp_path):
    """os.replace() publishes local blobs and fails with EXDEV across mounts, so
    the same-filesystem check is what turns that into a startup error."""
    spool_root = tmp_path / "spool"
    local_root = tmp_path / "blobs"
    _select_local_backend(monkeypatch, spool_root, local_root)

    real_stat = os.stat

    class _OtherDevice:
        st_dev = -1

    def fake_stat(path, *args, **kwargs):
        if str(path) == str(local_root):
            return _OtherDevice()
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr("app.main.os.stat", fake_stat)

    with pytest.raises(RuntimeError, match="same filesystem"):
        with TestClient(app):
            pass


def test_lifespan_sweeps_only_stale_spool_files(monkeypatch, tmp_path):
    """D7: the sweep is prefix-and-age scoped so pointing the spool root at a
    shared directory cannot delete somebody else's files."""
    spool_root = tmp_path / "sweep-spool"
    spool_root.mkdir()
    _select_local_backend(monkeypatch, spool_root, tmp_path / "blobs")

    stale = spool_root / "spool-stale"
    fresh = spool_root / "spool-fresh"
    unrelated = spool_root / "important.txt"
    stale_unrelated = spool_root / "important-and-old.txt"
    for path in (stale, fresh, unrelated, stale_unrelated):
        path.write_bytes(b"x")
    old = time.time() - (60 * 60 + 60)
    for path in (stale, stale_unrelated):
        os.utime(path, (old, old))

    with TestClient(app):
        pass

    assert not stale.exists()
    assert fresh.exists()
    assert unrelated.exists()
    assert stale_unrelated.exists()

    # conftest's autouse blob fixture asserts no spool-* file outlives the test.
    fresh.unlink()
