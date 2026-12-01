# Project Report - Real-Time Ingestion Pipeline with Schema Drift Handling

## 1. Problem
IoT firmware updates change telemetry payloads (renamed fields, new units, new sensors, different timestamp
formats). A fixed-schema consumer breaks or silently loads wrong data. This pipeline ingests mixed-version
JSON from Kafka and delivers one consistent, analytics-ready table without downtime.

## 2. Requirement coverage
| Requirement | Where it is implemented |
|---|---|
| Streaming consumer (Kafka) | `src/iot_pipeline/sources.py` - `KafkaSource`: manual offset commits, micro-batch polling. `FileSource` replays JSONL for local runs. |
| Schema management for drift (versioning + compatibility) | `schema_registry.py` + `schemas/`. Versioned source mappings; canonical contract under BACKWARD compatibility; version inference; hot reload. |
| Field normalisation, type casting, enrichment | `transform.py`, `casting.py`: renames, ISO/epoch(s/ms) timestamps -> UTC, "45.2%" -> 45.2, F/K -> C, range checks, device registry enrichment, derived `temperature_f`, lineage columns. |
| Micro-batch warehouse sink | `sinks.py` - DuckDB, Arrow-based bulk insert, one transaction per batch, idempotent via primary key, automatic `ALTER TABLE ADD COLUMN` on schema evolution. |
| Monitoring and alerting | `monitoring.py` - Prometheus metrics; drift, DQ-rate, sink-failure and schema-reload alerts with cooldown; log + webhook channels. |

## 3. Design decisions
1. **Two-layer schema model.** Per-firmware mappings change often; the canonical contract changes rarely and
   only compatibly. Downstream users see only the contract.
2. **Tolerate, record, alert** rather than fail. Unknown fields are kept in `extras`; missing optional fields
   become NULL; every deviation is logged in `schema_drift_log` and alerted once per signature.
3. **Reject only what is unusable** (no identity, no valid timestamp, unparseable, future-dated). Rejected
   messages go to `dead_letter` with the raw payload for replay, never silently dropped.
4. **Commit offsets after the database commit.** At-least-once delivery + primary key = effectively exactly-once.
5. **Transformer never raises**, so a poison message cannot stall the stream.
6. **Hot reload with validation.** A bad schema file is rejected and the previous schema stays active.

## 4. Data-quality rules
Reject: invalid JSON, non-object, missing device_id / timestamp, future timestamp (>5 min), unmappable schema.
Null + warn: un-castable or out-of-range optional values, unknown device. Dedup: in-batch and cross-batch (PK).

## 5. Results (see `docs/sample_run_output.txt`)
Replaying `sample_data/sample_events.jsonl` (500 events with injected drift and defects): all three firmware
versions load into one table with matching value ranges; new field `pressure_hpa`, removed humidity sensor and
unregistered version `v9` were detected and logged; malformed, future-dated and unmappable messages landed in
`dead_letter`; 49 automated tests pass.

## 6. Limitations and future work
DuckDB is single-writer (production: Snowflake/BigQuery/Delta behind the same `write_batch` contract);
dead letters go to a table, not yet a Kafka DLQ topic; schema registry is file-based (could use Confluent
Schema Registry); the Kafka path was verified for configuration but not run against a live broker in the
development sandbox.
