from functools import lru_cache

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_env: str = "development"
    log_level: str = "INFO"
    port: int = 8000

    database_url: str = "postgresql://tomato:tomato@localhost:5432/tomato_live"
    redis_url: str = "redis://localhost:6379/0"

    jwt_secret: str = "dev-insecure-jwt-secret-change-in-production-32chars"
    jwt_algorithm: str = "HS256"
    jwt_expiry_hours: int = 24

    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    payment_webhook_tolerance_seconds: int = 300

    enable_eval_hooks: bool = True
    enable_worker: bool = True

    offer_timeout_seconds: int = 30
    rider_offline_seconds: int = 60
    dispatch_radii_km: list[float] = [2.0, 5.0, 10.0, 20.0]
    batch_max_detour_km: float = 2.5
    max_pending_offers_per_rider: int = 3

    outbox_poll_interval_seconds: float = 0.25
    sweep_interval_seconds: float = 1.0
    location_flush_interval_seconds: float = 15.0
    prune_geo_interval_seconds: float = 30.0
    dispatch_concurrency: int = 16
    dispatch_stream_maxlen: int = 2000

    rate_limit_enabled: bool = True
    sse_heartbeat_seconds: float = 15.0

    # Optional admin seed key for /api/auth/admin/token if needed
    default_restaurant_prep_seconds: int = 420
    default_rider_speed_kmh: float = 25.0
    city_road_factor: float = 1.3

    # Groq AI support (M7)
    groq_api_key: str | None = None
    groq_model: str = "llama-3.3-70b-versatile"
    groq_timeout_seconds: float = 20.0

    @field_validator("database_url", mode="before")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        # Render / Heroku sometimes supply postgres:// which asyncpg rejects.
        if isinstance(value, str) and value.startswith("postgres://"):
            return "postgresql://" + value[len("postgres://") :]
        return value

    @field_validator("payment_webhook_secret")
    @classmethod
    def non_empty_webhook_secret(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("PAYMENT_WEBHOOK_SECRET must not be empty")
        return value.strip()


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
