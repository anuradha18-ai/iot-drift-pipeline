"""Micro-batch orchestration: poll -> transform -> load -> commit offsets -> observe."""
from __future__ import annotations

import logging
import threading
import time
from collections import Counter
from dataclasses import dataclass
from typing import Callable

from . import monitoring as mon
from .config import Settings
from .models import DriftReport, RawMessage, Rejection
from .monitoring import Alert, AlertManager, QualityMonitor
from .schema_registry import SchemaRegistry
from .sinks import WarehouseSink
from .sources import Source
from .transform import Transformer

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class BatchStats:
    consumed: int
    written: int
    duplicates: int
    rejected: int
    drifted: int


class IngestionPipeline:
    def __init__(self, source: Source, transformer: Transformer, sink: WarehouseSink,
                 registry: SchemaRegistry, alerts: AlertManager, quality: QualityMonitor,
                 settings: Settings, sleep: Callable[[float], None] = time.sleep):
        self._source, self._transformer, self._sink = source, transformer, sink
        self._registry, self._alerts, self._quality = registry, alerts, quality
        self._settings, self._sleep = settings, sleep

    # -- main loop -----------------------------------------------------------------------
    def run(self, stop: threading.Event, stop_when_idle: bool = False) -> None:
        log.info("pipeline started (batch_size=%d, timeout=%.1fs)",
                 self._settings.batch_size, self._settings.batch_timeout_s)
        try:
            while not stop.is_set():
                messages = self._source.poll_batch(self._settings.batch_size, self._settings.batch_timeout_s)
                if messages:
                    self.process_batch(messages)
                elif stop_when_idle:
                    break
        finally:
            self._source.close()
            self._sink.close()
            log.info("pipeline stopped cleanly")

    # -- one micro-batch -----------------------------------------------------------------
    def process_batch(self, messages: list[RawMessage]) -> BatchStats:
        with mon.BATCH_SECONDS.time():
            self._refresh_schemas()

            records: dict[tuple, dict] = {}
            rejections: list[Rejection] = []
            drift: dict[str, list] = {}           # signature -> [report, count]
            warnings: Counter[str] = Counter()

            for msg in messages:
                outcome = self._transformer.transform(msg)
                warnings.update(w.split(":")[0] for w in outcome.warnings)
                if outcome.drift is not None and outcome.drift.has_drift:
                    entry = drift.setdefault(outcome.drift.signature, [outcome.drift, 0])
                    entry[1] += 1
                if outcome.rejection is not None:
                    rejections.append(outcome.rejection)
                else:
                    rec = outcome.record
                    records[(rec["device_id"], rec["event_time"])] = rec   # last write wins in-batch

            in_batch_dupes = len(messages) - len(rejections) - len(records)
            drift_rows = [(report, n) for report, n in drift.values()]
            result = self._write_with_retry(list(records.values()), rejections, drift_rows)

            # Offsets are committed only after the warehouse transaction succeeded (at-least-once;
            # the primary key makes replays idempotent, so the net effect is exactly-once).
            self._source.commit()

        stats = BatchStats(len(messages), result.inserted, result.duplicates + in_batch_dupes,
                           len(rejections), sum(n for _, n in drift_rows))
        self._observe(stats, rejections, drift_rows, warnings)
        return stats

    # -- helpers -------------------------------------------------------------------------
    def _refresh_schemas(self) -> None:
        result = self._registry.refresh()
        if result.error:
            self._alerts.send(Alert("WARNING", "Schema change rejected - previous schema kept",
                                    result.error, key=f"schema-reload:{result.error}"))
        if result.changed:
            added = self._sink.ensure_schema()
            self._alerts.send(Alert(
                "INFO", "Schema registry hot-reloaded",
                f"versions={sorted(self._registry.versions)}; new warehouse columns={added or 'none'}",
                key="schema-reload-ok"))

    def _write_with_retry(self, records, rejections, drift_rows):
        attempts = self._settings.sink_retry_attempts
        for attempt in range(1, attempts + 1):
            try:
                return self._sink.write_batch(records, rejections, drift_rows)
            except Exception as exc:  # noqa: BLE001
                if attempt == attempts:
                    self._alerts.send(Alert("CRITICAL", "Warehouse write failed - offsets NOT committed",
                                            repr(exc), key="sink-failure"))
                    raise
                delay = min(2 ** attempt, 30)
                log.warning("sink write failed (attempt %d/%d): %s; retrying in %ss", attempt, attempts, exc, delay)
                self._sleep(delay)

    def _observe(self, stats: BatchStats, rejections: list[Rejection],
                 drift_rows: list[tuple[DriftReport, int]], warnings: Counter) -> None:
        mon.MESSAGES_IN.inc(stats.consumed)
        mon.RECORDS_WRITTEN.inc(stats.written)
        mon.DUPLICATES.inc(stats.duplicates)
        reasons = Counter(r.reason for r in rejections)
        for reason, n in reasons.items():
            mon.REJECTED.labels(reason).inc(n)
        for code, n in warnings.items():
            mon.WARNINGS.labels(code).inc(n)
        for report, n in drift_rows:
            mon.DRIFT.labels(report.schema_version).inc(n)
            self._alerts.send(Alert(
                "WARNING", f"Schema drift detected on {report.schema_version}",
                f"{n} msgs in batch | declared={report.declared_version} inferred={report.inferred} | "
                f"new fields={list(report.added_fields)} | missing fields={list(report.missing_fields)}",
                key=f"drift:{report.signature}"))

        top = reasons.most_common(1)[0][0] if reasons else None
        mon.BATCH_REJECT_RATE.set(stats.rejected / stats.consumed)
        self._quality.observe(stats.consumed, stats.rejected, top)
        log.info("batch: consumed=%d written=%d dupes=%d rejected=%d drifted=%d warnings=%s",
                 stats.consumed, stats.written, stats.duplicates, stats.rejected, stats.drifted,
                 dict(warnings) or "-")
