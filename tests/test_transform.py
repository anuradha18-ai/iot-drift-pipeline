import pytest

from conftest import EPOCH_S, raw

V1 = {"device_id": "dev-001", "ts": EPOCH_S, "temp": 20.0, "hum": 50}
V2 = {"schema_version": "v2", "deviceId": "dev-001", "timestamp": "2026-12-01T12:00:00Z",
      "temperature_c": 20.0, "humidity": 50, "battery": {"pct": 80}, "location": {"lat": 1.5, "lon": 2.5},
      "firmware_version": "2.0.1"}
V3 = {"schema_version": "v3", "device_id": "dev-001", "timestamp": EPOCH_S * 1000, "temperature": 68.0,
      "temp_unit": "F", "humidity": "50%", "battery_pct": 80, "signal": {"rssi": -70},
      "location": {"lat": 1.5, "lon": 2.5}, "fw": "3.1.0"}


@pytest.mark.parametrize("payload,version", [(V1, "v1"), (V2, "v2"), (V3, "v3")])
def test_every_version_normalises_to_same_canonical_values(transformer, payload, version):
    out = transformer.transform(raw(payload))
    rec = out.record
    assert out.rejection is None and out.drift is None       # clean payloads are not drift
    assert rec["schema_version"] == version
    assert rec["device_id"] == "dev-001"
    assert rec["temperature_c"] == pytest.approx(20.0)
    assert rec["temperature_f"] == pytest.approx(68.0)
    assert rec["humidity_pct"] == 50.0
    assert rec["event_time"].isoformat() == "2026-12-01T12:00:00"
    assert rec["region"] == "us-east" or rec["region"]       # enriched from registry


def test_new_field_is_preserved_and_flagged(transformer):
    out = transformer.transform(raw({**V2, "pressure_hpa": 1013.2}))
    assert out.drift.added_fields == ("pressure_hpa",)
    assert out.record["extras"] == '{"pressure_hpa": 1013.2}'
    assert out.record["temperature_c"] == 20.0               # existing data unaffected


def test_missing_optional_field_is_flagged(transformer):
    v3 = {k: v for k, v in V3.items() if k != "humidity"}
    out = transformer.transform(raw(v3))
    assert out.drift.missing_fields == ("humidity_pct",)
    assert out.record["humidity_pct"] is None


def test_unregistered_version_label_falls_back_to_inference(transformer):
    out = transformer.transform(raw({**V3, "schema_version": "v9"}))
    assert out.record["schema_version"] == "v3"
    assert out.drift.inferred and out.drift.declared_version == "v9"


def test_version_can_come_from_kafka_header(transformer):
    no_label = {k: v for k, v in V2.items() if k != "schema_version"}
    out = transformer.transform(raw(no_label, headers={"schema_version": "v2"}))
    assert out.record["schema_version"] == "v2" and out.drift is None


def test_v1_without_label_is_inferred_but_not_drift(transformer):
    out = transformer.transform(raw(V1))
    assert out.record["schema_version"] == "v1" and out.drift is None


@pytest.mark.parametrize("payload,reason", [
    (b"{not json", "INVALID_JSON"),
    (b"[1,2]", "NOT_AN_OBJECT"),
    ({"foo": "bar"}, "UNMAPPABLE_SCHEMA"),
    ({**V3, "device_id": None}, "MISSING_REQUIRED"),
    ({**V3, "timestamp": "garbage"}, "MISSING_REQUIRED"),
    ({**V3, "timestamp": (EPOCH_S + 5 * 86400) * 1000}, "FUTURE_TIMESTAMP"),
])
def test_rejections(transformer, payload, reason):
    out = transformer.transform(raw(payload))
    assert out.record is None and out.rejection.reason == reason


def test_bad_optional_values_are_nulled_not_rejected(transformer):
    out = transformer.transform(raw({**V3, "humidity": "n/a", "battery_pct": 400}))
    assert out.rejection is None
    assert out.record["humidity_pct"] is None and out.record["battery_pct"] is None
    assert {"CAST_FAILED:humidity_pct", "OUT_OF_RANGE:battery_pct"} <= set(out.warnings)


def test_unknown_device_is_a_warning(transformer):
    out = transformer.transform(raw({**V3, "device_id": "dev-999"}))
    assert "UNKNOWN_DEVICE" in out.warnings and out.record["region"] is None
