"""File-based schema registry with versioned source mappings and a canonical contract.

Two layers keep drift contained:

* ``canonical.json``  - the stable contract the warehouse sees. Evolves under BACKWARD
  compatibility: fields may be added (optional only); never removed or retyped.
* ``sources/<ver>.json`` - one declarative mapping per firmware payload version, describing
  where each canonical field lives in that version's JSON.

New firmware = drop a new mapping file. The registry hot-reloads it - no restart, no deploy.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

log = logging.getLogger(__name__)

VALID_TYPES = {"string", "float", "int", "timestamp"}


class SchemaError(Exception):
    """Raised when a schema file is invalid or breaks compatibility."""


@dataclass(frozen=True)
class CanonicalField:
    name: str
    type: str
    required: bool = False
    min: float | None = None
    max: float | None = None


@dataclass(frozen=True)
class FieldMapping:
    canonical: str
    path: str                       # dotted path into the (nested) source payload
    format: str = "auto"            # timestamp parsing hint
    unit_path: str | None = None    # payload key holding the unit of measure
    default_unit: str | None = None

    @property
    def source_paths(self) -> tuple[str, ...]:
        return (self.path,) + ((self.unit_path,) if self.unit_path else ())


@dataclass(frozen=True)
class SourceSchema:
    version: str
    mappings: dict[str, FieldMapping]
    description: str = ""

    @property
    def expected_paths(self) -> frozenset[str]:
        return frozenset(p for m in self.mappings.values() for p in m.source_paths)


@dataclass(frozen=True)
class RefreshResult:
    changed: bool = False
    error: str | None = None


@dataclass
class _State:
    canonical: dict[str, CanonicalField] = field(default_factory=dict)
    versions: dict[str, SourceSchema] = field(default_factory=dict)


def _load_canonical(path: Path) -> dict[str, CanonicalField]:
    spec = json.loads(path.read_text())
    out = {}
    for name, f in spec["fields"].items():
        if f["type"] not in VALID_TYPES:
            raise SchemaError(f"canonical field {name!r}: unsupported type {f['type']!r}")
        out[name] = CanonicalField(name, f["type"], f.get("required", False), f.get("min"), f.get("max"))
    return out


def _load_source(path: Path, canonical: dict[str, CanonicalField]) -> SourceSchema:
    spec = json.loads(path.read_text())
    mappings = {}
    for name, m in spec["mappings"].items():
        if name not in canonical:
            raise SchemaError(f"{path.name}: maps unknown canonical field {name!r}")
        mappings[name] = FieldMapping(
            name, m["path"], m.get("format", "auto"), m.get("unit_path"), m.get("default_unit")
        )
    missing = [n for n, f in canonical.items() if f.required and n not in mappings]
    if missing:
        raise SchemaError(f"{path.name}: required canonical fields not mapped: {missing}")
    return SourceSchema(spec["version"], mappings, spec.get("description", ""))


def assert_backward_compatible(old: dict[str, CanonicalField], new: dict[str, CanonicalField]) -> None:
    """BACKWARD mode: consumers of the old contract must keep working on the new one."""
    for name, o in old.items():
        n = new.get(name)
        if n is None:
            raise SchemaError(f"breaking change: canonical field {name!r} was removed")
        if n.type != o.type:
            raise SchemaError(f"breaking change: {name!r} type {o.type} -> {n.type}")
    for name, n in new.items():
        if name not in old and n.required:
            raise SchemaError(f"breaking change: new field {name!r} must be optional")


class SchemaRegistry:
    def __init__(self, schema_dir: Path | str):
        self._dir = Path(schema_dir)
        self._state = _State()
        self._fingerprint: tuple = ()
        self._load(initial=True)

    # -- public API ----------------------------------------------------------------------
    @property
    def canonical(self) -> dict[str, CanonicalField]:
        return self._state.canonical

    @property
    def versions(self) -> dict[str, SourceSchema]:
        return self._state.versions

    def get(self, version: str | None) -> SourceSchema | None:
        return self._state.versions.get(version) if version else None

    def refresh(self) -> RefreshResult:
        """Cheap per-batch check (stat calls only); reloads atomically if anything changed."""
        fp = self._scan()
        if fp == self._fingerprint:
            return RefreshResult()
        try:
            self._load(initial=False)
        except (SchemaError, KeyError, json.JSONDecodeError) as exc:
            self._fingerprint = fp   # do not retry the same broken files every batch
            log.error("schema reload rejected, keeping previous registry: %s", exc)
            return RefreshResult(changed=False, error=str(exc))
        return RefreshResult(changed=True)

    def infer(self, flat_keys: Iterable[str]) -> SourceSchema | None:
        """Best-effort version guess by key overlap (Jaccard). Only versions whose required
        fields are all present are eligible, so a wrong guess cannot silently drop identity."""
        keys = set(flat_keys)
        best: tuple[float, SourceSchema] | None = None
        for schema in self._state.versions.values():
            required_ok = all(
                schema.mappings[n].path in keys
                for n, f in self._state.canonical.items() if f.required
            )
            if not required_ok:
                continue
            expected = schema.expected_paths
            score = len(keys & expected) / len(keys | expected)
            # ties go to the lexicographically newest version
            if best is None or (score, schema.version) > (best[0], best[1].version):
                best = (score, schema)
        return best[1] if best else None

    # -- internals -----------------------------------------------------------------------
    def _scan(self) -> tuple:
        files = [self._dir / "canonical.json", *sorted((self._dir / "sources").glob("*.json"))]
        return tuple((f.name, f.stat().st_mtime_ns, f.stat().st_size) for f in files if f.exists())

    def _load(self, initial: bool) -> None:
        fp = self._scan()
        canonical = _load_canonical(self._dir / "canonical.json")
        if not initial:
            assert_backward_compatible(self._state.canonical, canonical)
        versions: dict[str, SourceSchema] = {}
        for path in sorted((self._dir / "sources").glob("*.json")):
            schema = _load_source(path, canonical)
            versions[schema.version] = schema
        if not versions:
            raise SchemaError(f"no source schemas found in {self._dir / 'sources'}")
        self._state = _State(canonical, versions)
        self._fingerprint = fp
        log.info("schema registry loaded: versions=%s canonical_fields=%d", sorted(versions), len(canonical))
