"""Metrics (Prometheus) and alerting (log + optional webhook) for drift and data quality."""
from __future__ import annotations

import json
import logging
import time
import urllib.request
from collections import deque
from dataclasses import dataclass
from typing import Callable, Protocol

from prometheus_client import Counter, Gauge, Histogram, start_http_server

log = logging.getLogger(__name__)

# ---- Prometheus metrics ------------------------------------------------------------------
MESSAGES_IN = Counter("iot_messages_consumed_total", "Messages read from the queue")
RECORDS_WRITTEN = Counter("iot_records_written_total", "Rows inserted into the warehouse")
DUPLICATES = Counter("iot_duplicates_total", "Records dropped as duplicates")
REJECTED = Counter("iot_rejected_total", "Messages sent to the dead-letter table", ["reason"])
WARNINGS = Counter("iot_dq_warnings_total", "Non-fatal data-quality issues", ["code"])
DRIFT = Counter("iot_schema_drift_total", "Messages exhibiting schema drift", ["schema_version"])
BATCH_SECONDS = Histogram("iot_batch_duration_seconds", "End-to-end micro-batch latency")
BATCH_REJECT_RATE = Gauge("iot_batch_reject_ratio", "Rejected / consumed in the last batch")


def start_metrics_server(port: int) -> None:
    start_http_server(port)
    log.info("prometheus metrics on :%d/metrics", port)


# ---- Alerting ----------------------------------------------------------------------------
@dataclass(frozen=True)
class Alert:
    severity: str   # INFO | WARNING | CRITICAL
    title: str
    body: str
    key: str        # alerts sharing a key are throttled together


class AlertChannel(Protocol):
    def send(self, alert: Alert) -> None: ...


class LogChannel:
    _LEVELS = {"INFO": logging.INFO, "WARNING": logging.WARNING, "CRITICAL": logging.CRITICAL}

    def send(self, alert: Alert) -> None:
        log.log(self._LEVELS.get(alert.severity, logging.WARNING), "ALERT [%s] %s - %s",
                alert.severity, alert.title, alert.body)


class WebhookChannel:
    """Slack-compatible incoming webhook ({'text': ...}). Delivery failures never raise."""

    def __init__(self, url: str, timeout_s: float = 3.0):
        self._url, self._timeout = url, timeout_s

    def send(self, alert: Alert) -> None:
        payload = json.dumps({"text": f"[{alert.severity}] {alert.title}\n{alert.body}"}).encode()
        req = urllib.request.Request(self._url, payload, {"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=self._timeout).close()  # noqa: S310
        except Exception as exc:  # noqa: BLE001
            log.warning("alert webhook failed: %s", exc)


class AlertManager:
    """Fan-out with per-key cooldown so a drifting fleet produces one alert, not millions."""

    def __init__(self, channels: list[AlertChannel], cooldown_s: float = 900,
                 clock: Callable[[], float] = time.monotonic):
        self._channels, self._cooldown, self._clock = channels, cooldown_s, clock
        self._last_sent: dict[str, float] = {}

    def send(self, alert: Alert) -> bool:
        now = self._clock()
        last = self._last_sent.get(alert.key)
        if last is not None and now - last < self._cooldown and alert.severity != "CRITICAL":
            return False
        self._last_sent[alert.key] = now
        for ch in self._channels:
            ch.send(alert)
        return True


class QualityMonitor:
    """Sliding window over recent batches; alerts when the rejection rate is abnormal."""

    def __init__(self, alerts: AlertManager, threshold: float, window_batches: int, min_volume: int):
        self._alerts, self._threshold, self._min_volume = alerts, threshold, min_volume
        self._window: deque[tuple[int, int]] = deque(maxlen=window_batches)

    def observe(self, consumed: int, rejected: int, top_reason: str | None = None) -> float:
        self._window.append((consumed, rejected))
        total = sum(c for c, _ in self._window)
        bad = sum(r for _, r in self._window)
        rate = bad / total if total else 0.0
        if total >= self._min_volume and rate > self._threshold:
            self._alerts.send(Alert(
                "CRITICAL", "Data-quality failure rate above threshold",
                f"{bad}/{total} messages rejected ({rate:.1%} > {self._threshold:.0%}) "
                f"over last {len(self._window)} batches; top reason: {top_reason or 'n/a'}",
                key="dq-failure-rate"))
        return rate
