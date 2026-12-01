"""Pure, side-effect-free type casting helpers. Every failure raises CastError."""
from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

_MIN_EPOCH = 946_684_800      # 2000-01-01
_MAX_EPOCH = 4_102_444_800    # 2100-01-01


def utcnow() -> datetime:
    """Naive UTC 'now' (datetime.utcnow() is deprecated); the warehouse stores naive UTC."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class CastError(ValueError):
    """Raised when a value cannot be represented in the canonical type."""


def to_str(value: Any) -> str:
    if isinstance(value, (dict, list)) or value is None:
        raise CastError(f"cannot cast {type(value).__name__} to string")
    text = str(value).strip()
    if not text:
        raise CastError("empty string")
    return text


def to_float(value: Any) -> float:
    if isinstance(value, bool):
        raise CastError("boolean is not numeric")
    if isinstance(value, str):
        value = value.strip().rstrip("%").strip()
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise CastError(f"not a number: {value!r}") from exc
    if not math.isfinite(result):
        raise CastError(f"non-finite number: {value!r}")
    return result


def to_int(value: Any) -> int:
    number = to_float(value)
    if number != int(number):
        raise CastError(f"not an integer: {value!r}")
    return int(number)


def to_timestamp(value: Any, fmt: str = "auto") -> datetime:
    """Parse into a naive UTC datetime (warehouse convention: all times are UTC)."""
    if isinstance(value, bool) or value is None:
        raise CastError(f"not a timestamp: {value!r}")

    numeric: float | None = None
    if isinstance(value, (int, float)):
        numeric = float(value)
    elif isinstance(value, str):
        try:
            numeric = float(value)
        except ValueError:
            numeric = None

    try:
        if numeric is not None:
            if fmt == "iso8601":
                raise CastError(f"expected ISO-8601, got number {value!r}")
            seconds = numeric / 1000 if fmt == "epoch_ms" or (fmt == "auto" and numeric > 1e11) else numeric
            if not _MIN_EPOCH <= seconds <= _MAX_EPOCH:
                raise CastError(f"epoch out of supported range: {value!r}")
            parsed = datetime.fromtimestamp(seconds, tz=timezone.utc)
        elif isinstance(value, str):
            parsed = datetime.fromisoformat(value.strip())
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
        else:
            raise CastError(f"not a timestamp: {value!r}")
    except (ValueError, OverflowError, OSError) as exc:
        if isinstance(exc, CastError):
            raise
        raise CastError(f"unparseable timestamp: {value!r}") from exc

    return parsed.astimezone(timezone.utc).replace(tzinfo=None)


_TEMPERATURE_UNITS = {
    "c": lambda v: v, "celsius": lambda v: v,
    "f": lambda v: (v - 32.0) * 5.0 / 9.0, "fahrenheit": lambda v: (v - 32.0) * 5.0 / 9.0,
    "k": lambda v: v - 273.15, "kelvin": lambda v: v - 273.15,
}


def temperature_to_celsius(value: float, unit: str) -> float:
    key = str(unit).strip().lstrip("°").lower()
    try:
        return _TEMPERATURE_UNITS[key](value)
    except KeyError:
        raise CastError(f"unknown temperature unit: {unit!r}") from None


CASTERS = {"string": to_str, "float": to_float, "int": to_int}
UNIT_CONVERTERS = {"temperature_c": temperature_to_celsius}
