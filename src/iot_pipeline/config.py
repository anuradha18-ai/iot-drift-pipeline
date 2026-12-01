"""Runtime settings, overridable through IOT_* environment variables."""
from __future__ import annotations

import os
from dataclasses import dataclass, fields
from pathlib import Path

_CASTS = {
    "schema_dir": Path,
    "device_registry_csv": Path,
    "batch_size": int,
    "batch_timeout_s": float,
    "max_future_skew_s": int,
    "dq_failure_rate_threshold": float,
    "dq_window_batches": int,
    "dq_min_volume": int,
    "alert_cooldown_s": int,
    "metrics_port": int,
    "sink_retry_attempts": int,
}


@dataclass(frozen=True)
class Settings:
    # --- source ---
    bootstrap_servers: str = "localhost:9092"
    topic: str = "iot.telemetry"
    group_id: str = "iot-ingest"
    # --- schema + reference data ---
    schema_dir: Path = Path("schemas")
    device_registry_csv: Path = Path("data/devices.csv")
    # --- sink ---
    warehouse_path: str = "warehouse.duckdb"
    sink_retry_attempts: int = 3
    # --- micro-batching ---
    batch_size: int = 500
    batch_timeout_s: float = 5.0
    # --- data quality ---
    max_future_skew_s: int = 300
    dq_failure_rate_threshold: float = 0.05
    dq_window_batches: int = 10
    dq_min_volume: int = 50
    # --- alerting / observability ---
    alert_cooldown_s: int = 900
    alert_webhook_url: str | None = None
    metrics_port: int = 8000
    log_level: str = "INFO"

    @classmethod
    def from_env(cls, prefix: str = "IOT_") -> "Settings":
        overrides = {}
        for f in fields(cls):
            raw = os.getenv(prefix + f.name.upper())
            if raw is not None:
                overrides[f.name] = _CASTS.get(f.name, str)(raw)
        return cls(**overrides)
