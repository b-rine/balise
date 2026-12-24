from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    database_url: str = "postgresql+asyncpg://balise:balise@localhost:5432/balise"
    api_key: str = "balise-dev-key"
    session_secret: str = "balise-dev-session-secret"
    session_https_only: bool = False
    blob_backend: str = "s3"
    blob_spool_root: Path | None = None
    blob_local_root: Path | None = None
    blob_s3_endpoint_url: str | None = None
    blob_s3_bucket: str | None = None
    blob_s3_region: str | None = None
    blob_s3_access_key_id: str | None = None
    blob_s3_secret_access_key: str | None = None
    max_blob_bytes: int = 32 * 1024 * 1024


settings = Settings()
