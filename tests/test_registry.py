import json

import pytest

from iot_pipeline.schema_registry import SchemaError, SchemaRegistry, assert_backward_compatible


def write(path, obj):
    path.write_text(json.dumps(obj))


V4 = {"version": "v4", "mappings": {
    "device_id": {"path": "id"}, "event_time": {"path": "t", "format": "epoch_s"},
    "co2_ppm": {"path": "air.co2"}}}


def add_co2_to_contract(schema_dir):
    spec = json.loads((schema_dir / "canonical.json").read_text())
    spec["fields"]["co2_ppm"] = {"type": "int", "min": 0, "max": 10000}
    write(schema_dir / "canonical.json", spec)


def test_loads_all_versions(registry):
    assert sorted(registry.versions) == ["v1", "v2", "v3"]


def test_hot_reload_adds_version_and_field(registry, schema_dir):
    assert registry.refresh().changed is False
    add_co2_to_contract(schema_dir)
    write(schema_dir / "sources" / "v4.json", V4)
    result = registry.refresh()
    assert result.changed and "v4" in registry.versions and "co2_ppm" in registry.canonical


@pytest.mark.parametrize("mutate", [
    lambda spec: spec["fields"].pop("humidity_pct"),                              # removal
    lambda spec: spec["fields"]["rssi_dbm"].update(type="string"),                 # retype
    lambda spec: spec["fields"].update(new_req={"type": "int", "required": True}),  # new required
])
def test_breaking_contract_change_is_rejected_and_old_registry_kept(registry, schema_dir, mutate):
    spec = json.loads((schema_dir / "canonical.json").read_text())
    mutate(spec)
    write(schema_dir / "canonical.json", spec)
    result = registry.refresh()
    assert not result.changed and "breaking change" in result.error
    assert "humidity_pct" in registry.canonical             # still serving the old contract
    assert registry.refresh().error is None                  # same broken file is not re-reported


def test_source_schema_missing_required_mapping_is_rejected(registry, schema_dir):
    write(schema_dir / "sources" / "v4.json", {"version": "v4", "mappings": {"device_id": {"path": "id"}}})
    result = registry.refresh()
    assert "required canonical fields not mapped" in result.error
    assert "v4" not in registry.versions


def test_assert_backward_compatible_allows_optional_additions(registry):
    new = dict(registry.canonical)
    from iot_pipeline.schema_registry import CanonicalField
    new["co2_ppm"] = CanonicalField("co2_ppm", "int")
    assert_backward_compatible(registry.canonical, new)
    with pytest.raises(SchemaError):
        assert_backward_compatible(new, registry.canonical)
