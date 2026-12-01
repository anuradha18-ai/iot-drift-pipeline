"""Generate IoT telemetry that mimics a fleet mid-firmware-rollout.

    python scripts/generate_events.py --count 5000 --out events.jsonl            # file replay
    python scripts/generate_events.py --count 5000 --kafka localhost:9092        # publish to Kafka
    python scripts/generate_events.py --count 2000 --out drift.jsonl --drift     # inject schema drift
"""
from __future__ import annotations

import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

DEVICES = [f"dev-{i:03d}" for i in range(1, 21)] + ["dev-999"]   # dev-999 is not in the registry


def make_event(rng: random.Random, now: datetime, drift: bool) -> tuple[bytes, str | None]:
    """Returns (payload bytes, schema_version header or None)."""
    device = rng.choice(DEVICES)
    ts = now - timedelta(seconds=rng.randint(0, 3600))
    temp_c = round(rng.gauss(22, 5), 2)
    hum = round(rng.uniform(25, 80), 1)
    lat, lon = round(rng.uniform(-60, 60), 4), round(rng.uniform(-120, 120), 4)

    version = rng.choices(["v1", "v2", "v3"], weights=[35, 35, 30])[0]
    if version == "v1":
        p = {"device_id": device, "ts": int(ts.timestamp()), "temp": temp_c, "hum": hum}
    elif version == "v2":
        p = {"schema_version": "v2", "deviceId": device, "timestamp": ts.isoformat().replace("+00:00", "Z"),
             "temperature_c": temp_c, "humidity": hum, "battery": {"pct": rng.randint(5, 100)},
             "location": {"lat": lat, "lon": lon}, "firmware_version": "2.0.1"}
    else:
        use_f = rng.random() < 0.5
        p = {"schema_version": "v3", "device_id": device, "timestamp": int(ts.timestamp() * 1000),
             "temperature": round(temp_c * 9 / 5 + 32, 2) if use_f else temp_c,
             "temp_unit": "F" if use_f else "C", "humidity": f"{hum}%",
             "battery_pct": rng.randint(5, 100), "signal": {"rssi": -rng.randint(40, 110)},
             "location": {"lat": lat, "lon": lon}, "fw": "3.1.0"}

    if drift:   # firmware 2.1 / 3.2 style changes the registry has never seen
        roll = rng.random()
        if version == "v2" and roll < 0.25:
            p["pressure_hpa"] = round(rng.uniform(980, 1040), 1)
            p["firmware_version"] = "2.1.0"
        elif version == "v3" and roll < 0.15:
            p.pop("humidity")                                   # sensor removed
        elif version == "v3" and roll < 0.30:
            p["schema_version"] = "v9"                          # unregistered version label
            p["air_quality"] = {"co2_ppm": rng.randint(400, 900)}

    # ---- classic data-quality defects -------------------------------------------------
    roll = rng.random()
    if roll < 0.02:
        return json.dumps(p).encode()[:25], p.get("schema_version")   # truncated JSON
    if roll < 0.04:
        p["humidity" if "humidity" in p else "hum"] = "n/a"           # un-castable optional
    elif roll < 0.05:
        for k in ("temp", "temperature_c", "temperature"):
            if k in p:
                p[k] = 999                                            # sensor glitch
    elif roll < 0.06:
        p.pop("device_id", None); p.pop("deviceId", None)             # missing identity
    elif roll < 0.07:
        future = int((now + timedelta(days=2)).timestamp())
        for k, v in (("ts", future), ("timestamp", future * 1000 if version == "v3" else
                     (now + timedelta(days=2)).isoformat())):
            if k in p:
                p[k] = v
    return json.dumps(p).encode(), p.get("schema_version")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=1000)
    ap.add_argument("--out", help="write JSONL file")
    ap.add_argument("--kafka", help="bootstrap servers, e.g. localhost:9092")
    ap.add_argument("--topic", default="iot.telemetry")
    ap.add_argument("--drift", action="store_true", help="inject unseen fields/versions")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--dupes", type=float, default=0.03, help="fraction of exact duplicate events")
    args = ap.parse_args()
    if not args.out and not args.kafka:
        ap.error("choose --out and/or --kafka")

    rng = random.Random(args.seed)
    now = datetime.now(timezone.utc)
    events, last = [], None
    for _ in range(args.count):
        if last is not None and rng.random() < args.dupes:
            events.append(last)                     # at-least-once delivery duplicate
            continue
        last = make_event(rng, now, args.drift)
        events.append(last)

    if args.out:
        with open(args.out, "wb") as fh:
            fh.writelines(payload + b"\n" for payload, _ in events)
        print(f"wrote {len(events)} events to {args.out}")

    if args.kafka:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": args.kafka, "linger.ms": 50})
        for payload, version in events:
            headers = [("schema_version", version.encode())] if version else None
            producer.produce(args.topic, payload, headers=headers)
            producer.poll(0)
            time.sleep(0.001)
        producer.flush()
        print(f"published {len(events)} events to {args.kafka}/{args.topic}")


if __name__ == "__main__":
    main()
