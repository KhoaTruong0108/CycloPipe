from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class PipelineConfig(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="PIPELINE_",
        extra="ignore",
    )

    infrastructure_max_retries: int = Field(default=3, ge=0)
    infrastructure_retry_base_seconds: float = Field(default=0.1, ge=0.0)
    infrastructure_retry_max_seconds: float = Field(default=1.0, ge=0.0)
    memory_queue_maxsize: int = Field(default=0, ge=0)
    wait_poll_interval_seconds: float = Field(default=0.05, gt=0.0)