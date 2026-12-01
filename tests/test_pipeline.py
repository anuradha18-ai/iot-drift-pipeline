import json

from conftest import EPOCH_S
from iot_pipeline.monitoring import Alert, AlertManager, QualityMonitor
from test_registry import V4, add_co2_to_contract, write

GOOD_V3 = {"schema_version": "v3", "device_id": "dev-001", "timestamp": EPOCH_S * 1000,
           "temperature": 68.0, "temp_unit": "F", "humidity": "50%", "battery_pct": 80,
           "signal": {"rssi": -70}, "location": {"lat": 1, "lon": 2}}


def line(payload=GOOD_V3, **override):
    return json.dumps({**payload, **override}).encode()


def test_pipeline_writes_expected_rows(make_pipeline, tmp_path):
    lines = [
        line(timestamp=(EPOCH_S + 1) * 1000),
        line(timestamp=(EPOCH_S + 2) * 1000, pressure_hpa=1000),
        line(timestamp=(EPOCH_S + 2) * 1000, pressure_hpa=1000),
        b"{broken",
    ]
    pipe, sink, channel = make_pipeline(lines)
    batch = pipe._source.poll_batch(100, 1)
    stats = pipe.process_batch(batch)

    assert (stats.consumed, stats.written, stats.duplicates, stats.rejected) == (4, 2, 1, 1)
    q = lambda s: sink.connection.execute(s).fetchall()
    assert q("select count(*) from telemetry")[0][0] == 2
    assert q("select reason from dead_letter") == [("INVALID_JSON",)]
    assert q("select added_fields, message_count from schema_drift_log") == [("pressure_hpa", 2)]
    assert [a.title for a in channel.alerts] == ["Schema drift detected on v3"]
    assert q("select temperature_c from telemetry order by event_time limit 1")[0][0] == 20.0


def test_replayed_batch_is_idempotent(make_pipeline):
    pipe, sink, _ = make_pipeline([line()])
    batch = pipe._source.poll_batch(10, 1)
    first, second = pipe.process_batch(batch), pipe.process_batch(batch)   # simulates crash + redelivery
    assert (first.written, second.written, second.duplicates) == (1, 0, 1)
    assert sink.connection.execute("select count(*) from telemetry").fetchall()[0][0] == 1


def test_new_schema_version_hot_reload_evolves_warehouse_without_restart(make_pipeline, schema_dir):
    pipe, sink, channel = make_pipeline([line(), json.dumps({"id": "dev-002", "t": EPOCH_S, "air": {"co2": 650},
                                                               "schema_version": "v4"}).encode()])
    first = pipe._source.poll_batch(1, 1)
    pipe.process_batch(first)                                             # before the rollout

    add_co2_to_contract(schema_dir)                                       # ops deploys new schema files
    write(schema_dir / "sources" / "v4.json", V4)

    stats = pipe.process_batch(pipe._source.poll_batch(1, 1))             # same running process
    assert stats.written == 1 and stats.rejected == 0
    cols = {r[1] for r in sink.connection.execute("pragma table_info('telemetry')").fetchall()}
    assert "co2_ppm" in cols
    assert sink.connection.execute("select co2_ppm from telemetry where schema_version='v4'").fetchall() == [(650,)]
    assert "Schema registry hot-reloaded" in [a.title for a in channel.alerts]


def test_sink_failure_retries_then_raises_without_committing(make_pipeline):
    import pytest
    pipe, sink, channel = make_pipeline([line()], sink_retry_attempts=3)
    commits = []
    pipe._source.commit = lambda: commits.append(1)
    calls = []

    def boom(*a, **k):
        calls.append(1)
        raise RuntimeError("warehouse down")
    sink.write_batch = boom
    with pytest.raises(RuntimeError):
        pipe.process_batch(pipe._source.poll_batch(10, 1))
    assert len(calls) == 3 and commits == []
    assert channel.alerts[-1].severity == "CRITICAL"


def test_alert_cooldown_throttles_but_critical_bypasses():
    sent = []
    class Ch:
        def send(self, a): sent.append(a)
    t = [0.0]
    mgr = AlertManager([Ch()], cooldown_s=100, clock=lambda: t[0])
    a = Alert("WARNING", "x", "", key="k")
    assert mgr.send(a) and not mgr.send(a)
    t[0] = 101
    assert mgr.send(a)
    assert mgr.send(Alert("CRITICAL", "y", "", key="k")) and mgr.send(Alert("CRITICAL", "y", "", key="k"))


def test_quality_monitor_alerts_only_above_threshold_and_min_volume():
    sent = []
    class Ch:
        def send(self, a): sent.append(a)
    mon = QualityMonitor(AlertManager([Ch()], 0), threshold=0.05, window_batches=3, min_volume=100)
    mon.observe(50, 40, "INVALID_JSON")      # bad rate but under min volume -> silent
    assert sent == []
    mon.observe(100, 2)                      # 42/150 = 28% -> alert (volume now >= 100)
    assert len(sent) == 1 and sent[0].severity == "CRITICAL"
    assert "42/150" in sent[0].body
