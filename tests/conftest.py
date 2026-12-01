import json
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from iot_pipeline.config import Settings  # noqa: E402
from iot_pipeline.models import RawMessage  # noqa: E402
from iot_pipeline.monitoring import Alert, AlertManager, QualityMonitor  # noqa: E402
from iot_pipeline.pipeline import IngestionPipeline  # noqa: E402
from iot_pipeline.schema_registry import SchemaRegistry  # noqa: E402
from iot_pipeline.sinks import WarehouseSink  # noqa: E402
from iot_pipeline.sources import FileSource  # noqa: E402
from iot_pipeline.transform import DeviceDirectory, Transformer  # noqa: E402

NOW = datetime(2026, 12, 1, 12, 0, 0)
EPOCH_S = 1_796_126_400   # == 2026-12-01T12:00:00 UTC (equal to NOW)


class RecordingChannel:
    def __init__(self):
        self.alerts: list[Alert] = []

    def send(self, alert: Alert) -> None:
        self.alerts.append(alert)


@pytest.fixture
def schema_dir(tmp_path):
    """A private, writable copy of the schemas so tests can hot-reload safely."""
    dest = tmp_path / "schemas"
    shutil.copytree(ROOT / "schemas", dest)
    return dest


@pytest.fixture
def registry(schema_dir):
    return SchemaRegistry(schema_dir)


@pytest.fixture
def transformer(registry):
    return Transformer(registry, DeviceDirectory(ROOT / "data" / "devices.csv"), clock=lambda: NOW)


def raw(payload, headers=None, offset=0) -> RawMessage:
    value = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    return RawMessage("t", 0, offset, value, headers=headers or {})


@pytest.fixture
def make_pipeline(tmp_path, registry):
    def _make(lines: list[bytes], **settings):
        path = tmp_path / "in.jsonl"
        path.write_bytes(b"\n".join(lines) + b"\n")
        cfg = Settings(batch_size=settings.pop("batch_size", 100), **settings)
        channel = RecordingChannel()
        alerts = AlertManager([channel], cooldown_s=900)
        sink = WarehouseSink(str(tmp_path / "wh.duckdb"), registry)
        pipe = IngestionPipeline(
            FileSource(path),
            Transformer(registry, DeviceDirectory(ROOT / "data" / "devices.csv"), clock=lambda: NOW),
            sink, registry, alerts,
            QualityMonitor(alerts, cfg.dq_failure_rate_threshold, cfg.dq_window_batches, cfg.dq_min_volume),
            cfg, sleep=lambda _s: None)
        return pipe, sink, channel
    return _make
