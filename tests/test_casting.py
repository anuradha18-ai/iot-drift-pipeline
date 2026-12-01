import pytest

from iot_pipeline.casting import CastError, temperature_to_celsius, to_float, to_int, to_timestamp


@pytest.mark.parametrize("raw,expected", [("45.2%", 45.2), (" 7 ", 7.0), (3, 3.0)])
def test_to_float_accepts(raw, expected):
    assert to_float(raw) == expected


@pytest.mark.parametrize("raw", ["n/a", True, float("nan"), "inf", None, {}])
def test_to_float_rejects(raw):
    with pytest.raises(CastError):
        to_float(raw)


def test_to_int_rejects_fractions():
    assert to_int("-70") == -70
    with pytest.raises(CastError):
        to_int(1.5)


@pytest.mark.parametrize("value,fmt", [
    (1_796_126_400, "epoch_s"), (1_796_126_400_000, "epoch_ms"),
    (1_796_126_400_000, "auto"), ("2026-12-01T12:00:00Z", "iso8601"),
    ("2026-12-01T13:30:00+01:30", "iso8601"),
])
def test_timestamp_formats_converge_to_same_instant(value, fmt):
    assert to_timestamp(value, fmt).isoformat() == "2026-12-01T12:00:00"


@pytest.mark.parametrize("value,fmt", [(12, "epoch_s"), ("garbage", "auto"), (True, "auto"), (1796126400, "iso8601")])
def test_timestamp_rejects(value, fmt):
    with pytest.raises(CastError):
        to_timestamp(value, fmt)


def test_temperature_units():
    assert temperature_to_celsius(212, "F") == pytest.approx(100)
    assert temperature_to_celsius(300, "K") == pytest.approx(26.85)
    with pytest.raises(CastError):
        temperature_to_celsius(1, "rankine")
