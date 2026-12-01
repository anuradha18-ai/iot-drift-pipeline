"""DuckDB warehouse sink: idempotent micro-batch loads + automatic warehouse schema evolution."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import duckdb
import pyarrow as pa

from .casting import utcnow
from .models import DriftReport, Rejection
from .schema_registry import SchemaRegistry

log = logging.getLogger(__name__)

_SQL_TYPES = {"string": "VARCHAR", "float": "DOUBLE", "int": "BIGINT",
              "timestamp": "TIMESTAMP", "date": "DATE"}
_ARROW_TYPES = {"string": pa.string(), "float": pa.float64(), "int": pa.int64(),
                "timestamp": pa.timestamp("us"), "date": pa.date32()}

# Columns the pipeline adds on top of the canonical contract (enrichment + lineage).
DERIVED_COLUMNS = {
    "temperature_f": "float", "event_date": "date", "site": "string", "region": "string",
    "device_model": "string", "firmware_version": "string", "schema_version": "string",
    "extras": "string", "ingested_at": "timestamp", "source_topic": "string",
    "source_partition": "int", "source_offset": "int",
}


@dataclass(frozen=True)
class WriteResult:
    inserted: int
    duplicates: int


class WarehouseSink:
    def __init__(self, path: str, registry: SchemaRegistry):
        self._conn = duckdb.connect(path)
        self._registry = registry
        self.ensure_schema()

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        return self._conn

    def _scalar(self, sql: str) -> Any:
        """Run a single-value query and fully drain the result (DuckDB connections are stateful)."""
        return self._conn.execute(sql).fetchall()[0][0]

    def _telemetry_columns(self) -> dict[str, str]:
        cols = {n: f.type for n, f in self._registry.canonical.items()}
        return {**cols, **DERIVED_COLUMNS}

    def ensure_schema(self) -> list[str]:
        """Create tables if needed and ADD COLUMN for new canonical fields. Returns added columns."""
        columns = self._telemetry_columns()
        ddl = ", ".join(f"{n} {_SQL_TYPES[t]}" for n, t in columns.items())
        self._conn.execute(
            f"CREATE TABLE IF NOT EXISTS telemetry ({ddl}, PRIMARY KEY (device_id, event_time))")
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS dead_letter (
                rejected_at TIMESTAMP, reason VARCHAR, detail VARCHAR, source_topic VARCHAR,
                source_partition INTEGER, source_offset BIGINT, payload VARCHAR)""")
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS schema_drift_log (
                detected_at TIMESTAMP, schema_version VARCHAR, inferred BOOLEAN,
                added_fields VARCHAR, missing_fields VARCHAR, message_count BIGINT)""")

        existing = {r[1] for r in self._conn.execute("PRAGMA table_info('telemetry')").fetchall()}
        added = [n for n in columns if n not in existing]
        for name in added:
            self._conn.execute(f"ALTER TABLE telemetry ADD COLUMN {name} {_SQL_TYPES[columns[name]]}")
            log.warning("warehouse schema evolved: added column telemetry.%s (%s)", name, columns[name])
        return added

    def write_batch(self, records: list[dict[str, Any]], rejections: list[Rejection],
                    drift: list[tuple[DriftReport, int]]) -> WriteResult:
        """One atomic transaction: telemetry + dead letters + drift log. Safe to retry."""
        now = utcnow()
        self._conn.begin()
        try:
            inserted = self._insert_records(records)
            if rejections:
                self._conn.executemany(
                    "INSERT INTO dead_letter VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [(now, r.reason, r.detail[:1000], r.message.topic, r.message.partition,
                      r.message.offset, r.message.value.decode("utf-8", "replace")[:10_000])
                     for r in rejections])
            if drift:
                self._conn.executemany(
                    "INSERT INTO schema_drift_log VALUES (?, ?, ?, ?, ?, ?)",
                    [(now, d.schema_version, d.inferred, ",".join(d.added_fields),
                      ",".join(d.missing_fields), n) for d, n in drift])
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        return WriteResult(inserted, len(records) - inserted)

    def _insert_records(self, records: list[dict[str, Any]]) -> int:
        if not records:
            return 0
        columns = self._telemetry_columns()
        schema = pa.schema([(n, _ARROW_TYPES[t]) for n, t in columns.items()])
        batch = pa.Table.from_pylist(records, schema=schema)   # absent keys become NULL
        before = self._scalar("SELECT count(*) FROM telemetry")
        self._conn.register("staging_batch", batch)
        try:
            cols = ", ".join(columns)
            # PK (device_id, event_time) + DO NOTHING => replays after a crash cannot duplicate rows.
            self._conn.execute(
                f"INSERT INTO telemetry ({cols}) SELECT {cols} FROM staging_batch ON CONFLICT DO NOTHING")
        finally:
            self._conn.unregister("staging_batch")
        return self._scalar("SELECT count(*) FROM telemetry") - before

    def close(self) -> None:
        self._conn.close()
