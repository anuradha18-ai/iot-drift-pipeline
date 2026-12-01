"""Plain data containers shared across pipeline stages."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RawMessage:
    """A message as read from the queue, independent of the broker client."""

    topic: str
    partition: int
    offset: int
    value: bytes
    key: str | None = None
    headers: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class DriftReport:
    """How one payload deviates from the schema version it was parsed with."""

    schema_version: str
    inferred: bool                      # True when the version was guessed, not declared
    added_fields: tuple[str, ...] = ()  # unexpected keys (preserved in `extras`)
    missing_fields: tuple[str, ...] = ()  # canonical fields the version should supply but did not
    declared_version: str | None = None

    @property
    def has_drift(self) -> bool:
        return bool(self.added_fields or self.missing_fields or self.inferred)

    @property
    def signature(self) -> str:
        """Stable identity used to de-duplicate alerts for the same kind of drift."""
        return "|".join([
            self.schema_version,
            "inferred" if self.inferred else "declared",
            "+" + ",".join(self.added_fields),
            "-" + ",".join(self.missing_fields),
        ])


@dataclass(frozen=True)
class Rejection:
    reason: str   # stable machine-readable code, e.g. MISSING_REQUIRED
    detail: str
    message: RawMessage


@dataclass
class TransformOutcome:
    record: dict[str, Any] | None = None
    rejection: Rejection | None = None
    drift: DriftReport | None = None
    warnings: list[str] = field(default_factory=list)
