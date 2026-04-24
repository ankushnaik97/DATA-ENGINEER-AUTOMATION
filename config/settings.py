"""Data Engineering Automation Platform - Configuration"""

from __future__ import annotations

import os
from pathlib import Path
from pydantic_settings import BaseSettings
from pydantic import Field


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    # Application
    app_name: str = "DataAutomation"
    app_env: str = "development"
    debug: bool = False
    secret_key: str = "change-me-to-a-random-secret-key-in-production"
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    allowed_origins: str = ""  # comma-separated, empty = same-origin only in prod

    # Auth
    access_token_expire_minutes: int = 480
    allow_registration: bool = True

    # Database
    database_url: str = "sqlite+aiosqlite:///./data_automation.db"

    # Rate Limiting
    rate_limit_per_minute: int = 120

    # File Upload
    max_upload_size_mb: int = 500

    # Redis
    redis_url: str = "redis://localhost:6379/0"

    # Storage
    storage_path: str = "./storage"
    upload_path: str = "./storage/uploads"
    pipeline_logs_path: str = "./storage/logs"

    # Monitoring
    enable_metrics: bool = True
    metrics_port: int = 9090

    # Email
    smtp_host: str = ""
    smtp_port: int = 587
    smtp_user: str = ""
    smtp_password: str = ""
    alert_email_from: str = ""
    alert_email_to: str = ""

    # Slack
    slack_webhook_url: str = ""

    # AWS
    aws_access_key_id: str = ""
    aws_secret_access_key: str = ""
    aws_region: str = "us-east-1"
    s3_bucket: str = ""

    # External Databases
    postgres_url: str = ""
    mysql_url: str = ""
    mongo_url: str = ""

    @property
    def is_production(self) -> bool:
        return self.app_env == "production"

    @property
    def cors_origins(self) -> list[str]:
        if self.allowed_origins:
            return [o.strip() for o in self.allowed_origins.split(",") if o.strip()]
        if self.is_production:
            return []  # No CORS in prod unless configured
        return ["*"]  # Allow all in dev

    def validate_for_production(self):
        if self.is_production and self.secret_key == "change-me-to-a-random-secret-key-in-production":
            raise ValueError(
                "FATAL: SECRET_KEY must be changed in production! "
                "Set SECRET_KEY env variable to a random 32+ character string."
            )

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"

    @property
    def base_dir(self) -> Path:
        return Path(__file__).resolve().parent.parent

    def ensure_directories(self):
        """Create required directories."""
        for path_str in [self.storage_path, self.upload_path, self.pipeline_logs_path]:
            Path(path_str).mkdir(parents=True, exist_ok=True)


settings = Settings()
settings.ensure_directories()
