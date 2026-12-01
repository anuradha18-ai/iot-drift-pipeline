"""CLI entrypoint:  python -m iot_pipeline.main --source kafka|file [--input events.jsonl]"""
from __future__ import annotations

import argparse
import logging
import signal
import threading
from pathlib import Path

from .config import Settings
from .monitoring import AlertManager, LogChannel, QualityMonitor, WebhookChannel, start_metrics_server
from .pipeline import IngestionPipeline
from .schema_registry import SchemaRegistry
from .sinks import WarehouseSink
from .sources import FileSource, KafkaSource
from .transform import DeviceDirectory, Transformer


def build_pipeline(settings: Settings, args: argparse.Namespace) -> IngestionPipeline:
    registry = SchemaRegistry(settings.schema_dir)
    transformer = Transformer(registry, DeviceDirectory(settings.device_registry_csv),
                              settings.max_future_skew_s)
    sink = WarehouseSink(settings.warehouse_path, registry)

    channels = [LogChannel()]
    if settings.alert_webhook_url:
        channels.append(WebhookChannel(settings.alert_webhook_url))
    alerts = AlertManager(channels, settings.alert_cooldown_s)
    quality = QualityMonitor(alerts, settings.dq_failure_rate_threshold,
                             settings.dq_window_batches, settings.dq_min_volume)

    source = (FileSource(args.input) if args.source == "file"
              else KafkaSource(settings.bootstrap_servers, settings.topic, settings.group_id))
    return IngestionPipeline(source, transformer, sink, registry, alerts, quality, settings)


def main() -> None:
    parser = argparse.ArgumentParser(description="IoT streaming ingestion with schema-drift handling")
    parser.add_argument("--source", choices=["kafka", "file"], default="kafka")
    parser.add_argument("--input", help="JSONL file to replay (required for --source file)")
    parser.add_argument("--no-metrics", action="store_true", help="do not start the Prometheus endpoint")
    args = parser.parse_args()
    if args.source == "file":
        if not args.input:
            parser.error("--input is required with --source file")
        if not Path(args.input).is_file():
            parser.error(f"input file not found: {args.input}  "
                         "(generate one with: python scripts/generate_events.py --count 3000 --out events.jsonl --drift)")

    settings = Settings.from_env()
    logging.basicConfig(level=settings.log_level, format="%(asctime)s %(levelname)-8s %(name)s: %(message)s")
    if not args.no_metrics:
        start_metrics_server(settings.metrics_port)

    pipeline = build_pipeline(settings, args)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())     # finish the current batch, then exit
    pipeline.run(stop, stop_when_idle=args.source == "file")


if __name__ == "__main__":
    main()
