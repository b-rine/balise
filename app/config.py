from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")
    database_url: str = "postgresql+asyncpg://balise:balise@localhost:5432/balise"
    api_key: str = "balise-dev-key"
    session_secret: str = "balise-dev-session-secret"
    session_https_only: bool = False


settings = Settings()
