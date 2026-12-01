@echo off
REM Run the full demo: pipeline on the sample data, then print the results.
REM Prerequisite: virtual environment is active and requirements are installed.
set PYTHONPATH=src
if exist warehouse.duckdb del warehouse.duckdb
python -m iot_pipeline.main --source file --input sample_data\sample_events.jsonl --no-metrics
python check.py
