"""Raw bytes -> canonical, enriched record (or a categorised rejection)."""
from __future__ import annotations

import csv
import json
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable

from .casting import CASTERS, UNIT_CONVERTERS, CastError, to_timestamp, utcnow
from .models import DriftReport, RawMessage, Rejection, TransformOutcome
from .schema_registry import CanonicalField, FieldMapping, SchemaRegistry, SourceSchema

log = logging.getLogger(__name__)

# Keys every firmware may send that are not telemetry and therefore never count as drift.
ENVELOPE_KEYS = frozenset({"schema_version", "firmware_version", "fw"})


def flatten(obj: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    """{'a': {'b': 1}} -> {'a.b': 1}. Lists and scalars are leaves."""
    out: dict[str, Any] = {}
    for key, value in obj.items():
        path = f"{prefix}{key}"
        if isinstance(value, dict) and value:
            out.update(flatten(value, f"{path}."))
        else:
            out[path] = value
    return out


class DeviceDirectory:
    """Static device reference data used for enrichment (site / region / model)."""

    def __init__(self, csv_path: Path | str):
        with open(csv_path, newline="") as fh:
            self._rows = {r["device_id"]: r for r in csv.DictReader(fh)}

    def lookup(self, device_id: str) -> dict[str, str] | None:
        return self._rows.get(device_id)


class Transformer:
    def __init__(
        self,
        registry: SchemaRegistry,
        devices: DeviceDirectory,
        max_future_skew_s: int = 300,
        clock: Callable[[], datetime] = utcnow,
    ):
        self._registry = registry
        self._devices = devices
        self._max_skew = timedelta(seconds=max_future_skew_s)
        self._clock = clock

    # -- entry point: never raises, so one poison message cannot stall the stream ----------
    def transform(self, msg: RawMessage) -> TransformOutcome:
        try:
            return self._transform(msg)
        except Exception as exc:  # noqa: BLE001 - deliberate safety net
            log.exception("unexpected transform failure at %s[%d]@%d", msg.topic, msg.partition, msg.offset)
            return TransformOutcome(rejection=Rejection("TRANSFORM_ERROR", repr(exc), msg))

    def _transform(self, msg: RawMessage) -> TransformOutcome:
        reject = lambda reason, detail, drift=None, warnings=None: TransformOutcome(  # noqa: E731
            rejection=Rejection(reason, detail, msg), drift=drift, warnings=warnings or [])

        try:
            payload = json.loads(msg.value)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return reject("INVALID_JSON", str(exc))
        if not isinstance(payload, dict):
            return reject("NOT_AN_OBJECT", f"top-level JSON is {type(payload).__name__}")

        flat = flatten(payload)
        declared = msg.headers.get("schema_version") or payload.get("schema_version")
        schema, inferred = self._resolve_schema(declared, flat)
        if schema is None:
            return reject("UNMAPPABLE_SCHEMA", f"no registered version fits keys {sorted(flat)}")

        drift = self._detect_drift(schema, flat, inferred, declared)
        warnings: list[str] = []
        record: dict[str, Any] = {}

        for name, spec in self._registry.canonical.items():
            mapping = schema.mappings.get(name)
            value, error = self._extract(spec, mapping, flat) if mapping else (None, None)
            if error:
                warnings.append(f"{error}:{name}")
                value = None
            if value is not None and not self._in_range(spec, value):
                warnings.append(f"OUT_OF_RANGE:{name}")
                value = None
            if value is None and spec.required:
                return reject("MISSING_REQUIRED", f"{name} ({error or 'absent'})", drift, warnings)
            record[name] = value

        now = self._clock()
        if record["event_time"] > now + self._max_skew:
            return reject("FUTURE_TIMESTAMP", f"{record['event_time']} is ahead of {now}", drift, warnings)

        self._enrich(record, schema, payload, msg, now, flat, warnings)
        return TransformOutcome(record=record, drift=drift if drift.has_drift else None, warnings=warnings)

    # -- stages ----------------------------------------------------------------------------
    def _resolve_schema(self, declared: str | None, flat: dict[str, Any]) -> tuple[SourceSchema | None, bool]:
        schema = self._registry.get(declared)
        if schema is not None:
            return schema, False
        # Undeclared (v1 firmware) or unknown (new firmware, registry not yet updated): infer.
        return self._registry.infer(flat.keys() - ENVELOPE_KEYS), True

    def _detect_drift(self, schema: SourceSchema, flat: dict[str, Any], inferred: bool,
                      declared: str | None) -> DriftReport:
        expected = schema.expected_paths
        added = tuple(sorted(k for k in flat if k not in expected and k not in ENVELOPE_KEYS))
        missing = tuple(sorted(
            n for n, m in schema.mappings.items() if flat.get(m.path) is None
        ))
        # v1 firmware never sends schema_version, so "inferred, nothing else wrong" is normal.
        benign_inference = inferred and declared is None and not added and not missing
        return DriftReport(schema.version, inferred and not benign_inference, added, missing, declared)

    @staticmethod
    def _extract(spec: CanonicalField, mapping: FieldMapping, flat: dict[str, Any]) -> tuple[Any, str | None]:
        raw = flat.get(mapping.path)
        if raw is None:
            return None, None
        try:
            if spec.type == "timestamp":
                value = to_timestamp(raw, mapping.format)
            else:
                value = CASTERS[spec.type](raw)
            if mapping.unit_path and spec.name in UNIT_CONVERTERS:
                unit = flat.get(mapping.unit_path) or mapping.default_unit or "C"
                value = UNIT_CONVERTERS[spec.name](value, unit)
            return value, None
        except CastError:
            return None, "CAST_FAILED"

    @staticmethod
    def _in_range(spec: CanonicalField, value: Any) -> bool:
        if spec.type in ("string", "timestamp"):
            return True
        return (spec.min is None or value >= spec.min) and (spec.max is None or value <= spec.max)

    def _enrich(self, record: dict[str, Any], schema: SourceSchema, payload: dict[str, Any],
                msg: RawMessage, now: datetime, flat: dict[str, Any], warnings: list[str]) -> None:
        expected = schema.expected_paths
        extras = {k: v for k, v in flat.items() if k not in expected and k not in ENVELOPE_KEYS}

        temp_c = record.get("temperature_c")
        device = self._devices.lookup(record["device_id"])
        if device is None:
            warnings.append("UNKNOWN_DEVICE")

        record.update(
            temperature_f=None if temp_c is None else round(temp_c * 9 / 5 + 32, 2),
            event_date=record["event_time"].date(),
            site=device["site"] if device else None,
            region=device["region"] if device else None,
            device_model=device["model"] if device else None,
            firmware_version=str(payload.get("firmware_version") or payload.get("fw") or "") or None,
            schema_version=schema.version,
            extras=json.dumps(extras, sort_keys=True, default=str) if extras else None,
            ingested_at=now,
            source_topic=msg.topic,
            source_partition=msg.partition,
            source_offset=msg.offset,
        )
