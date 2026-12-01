**Author:** <Anuradha Wagh / roll no 54>  
**Course / Assignment:** Real-Time Ingestion Pipeline with Schema Drift Handling

# Real-Time IoT Ingestion Pipeline with Schema-Drift Handling

Kafka -> validate / normalise / enrich -> DuckDB warehouse, with versioned schemas that hot-reload
(no downtime), a dead-letter table, Prometheus metrics and throttled alerts.

```
 Kafka topic ──► KafkaSource ──► Transformer ──► micro-batch ──► WarehouseSink (DuckDB)
 (or JSONL)        │              │  1 parse JSON                  ├─ telemetry        (clean rows, PK-idempotent)
                   │              │  2 resolve schema version      ├─ dead_letter      (rejected payloads + reason)
                   │              │  3 detect drift                └─ schema_drift_log (what changed, how often)
                   │              │  4 map/cast/convert/range-check
                   │              │  5 enrich (device registry)    commit offsets ONLY after the DB commit
                   ▼              ▼
            SchemaRegistry (schemas/*.json, hot reload) ──► AlertManager + Prometheus (:8000/metrics)
```

> Submission extras: `docs/PROJECT_REPORT.md` (design + requirement mapping), `docs/sample_run_output.txt` (captured test and run results), `sample_data/sample_events.jsonl` (ready-made input).

**Windows shortcut:** activate the venv, install requirements, then just run `run_demo.bat` (runs the pipeline on the sample data and prints results via `check.py`).

## Quick start (no Kafka needed)
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/generate_events.py --count 3000 --out events.jsonl --drift   # or use sample_data/sample_events.jsonl
PYTHONPATH=src python -m iot_pipeline.main --source file --input events.jsonl --no-metrics   # Windows CMD: set PYTHONPATH=src first
python -m pytest -q
```

## With Kafka
```bash
docker compose up -d
pip install -r requirements.txt
python scripts/generate_events.py --count 5000 --kafka localhost:9092 --drift
PYTHONPATH=src python -m iot_pipeline.main --source kafka       # metrics at http://localhost:8000/metrics
```
All settings are `IOT_*` env vars (see `src/iot_pipeline/config.py`), e.g.
`IOT_BATCH_SIZE=1000 IOT_ALERT_WEBHOOK_URL=https://hooks.slack.com/... IOT_WAREHOUSE_PATH=prod.duckdb`.

## Schema strategy
| Layer | File | Rule |
|---|---|---|
| Canonical contract | `schemas/canonical.json` | **BACKWARD compatible**: fields may be added (optional) but never removed, retyped, or made newly required. Violations are rejected at reload; the old contract keeps serving. |
| Source mapping per firmware | `schemas/sources/vN.json` | Declarative: canonical field <- JSON path, timestamp format, unit field. Every required canonical field must be mapped. |

Version resolution: Kafka header `schema_version` -> payload `schema_version` -> **inference** by key overlap
(Jaccard; only versions whose required fields are present are eligible).

| Drift type | Behaviour |
|---|---|
| New unexpected field | Row loads; field kept in `extras` (JSON); alert + `schema_drift_log` |
| Expected field missing | Row loads with NULL; alert + drift log |
| Unknown version label | Falls back to inference; flagged `inferred` |
| Nothing fits / identity lost | Dead-letter (`UNMAPPABLE_SCHEMA` / `MISSING_REQUIRED`) |

### Rolling out a new firmware version with zero downtime
1. Add optional field(s) to `canonical.json` (e.g. `"co2_ppm": {"type":"int","min":0,"max":10000}`).
2. Drop `schemas/sources/v4.json` mapping the payload to canonical fields.
3. The running pipeline notices on the next batch, validates, `ALTER TABLE ... ADD COLUMN`s the warehouse and
   emits an INFO alert. Messages that were previously in `extras` start populating the real column.
Bad schema files are rejected with a WARNING alert and the previous schema stays active.

## Data quality
* **Reject -> `dead_letter`**: invalid JSON, non-object, missing/invalid `device_id` or timestamp, timestamp > 5 min in the future, unmappable schema, unexpected exceptions.
* **Null + warn (row kept)**: un-castable or out-of-range optional values (`CAST_FAILED`, `OUT_OF_RANGE`), unknown device.
* **Dedup**: in-batch (last wins) and cross-batch via primary key `(device_id, event_time)` + `ON CONFLICT DO NOTHING`.
* **Alerts**: per-signature drift alerts (15 min cooldown), rolling reject-rate > 5 % (CRITICAL), sink failure (CRITICAL), schema reload ok/rejected.

## Fault tolerance
* Offsets are committed **after** the warehouse transaction -> at-least-once; PK makes replays idempotent.
* Sink writes retry with exponential backoff; on final failure CRITICAL alert, no commit, process exits and resumes from last committed offset.
* `SIGINT/SIGTERM` finish the current batch and shut down cleanly.
* A poison message can never crash the loop (`Transformer.transform` never raises).

## Useful queries
```sql
SELECT schema_version, count(*), avg(temperature_c) FROM telemetry GROUP BY 1;
SELECT reason, count(*) FROM dead_letter GROUP BY 1 ORDER BY 2 DESC;
SELECT * FROM schema_drift_log ORDER BY detected_at DESC;
SELECT device_id, extras FROM telemetry WHERE extras IS NOT NULL LIMIT 10;
```

## Production notes / extensions
Swap DuckDB for Snowflake/BigQuery/Delta (implement the same `write_batch` contract); publish dead letters to a
Kafka DLQ topic; replace the file registry with Confluent Schema Registry; run several instances in one consumer
group for scale (PK keeps writes idempotent). DuckDB is single-writer, so run one instance per database file locally.
