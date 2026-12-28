import argparse
import logging
import math
import os
import signal
import threading
import time

from datetime import datetime
from pathlib import Path

from prometheus_client import (
    CollectorRegistry,
    Gauge,
    Counter,
    generate_latest,
    start_http_server
)

from psycopg.rows import dict_row

from database import get_connection
from extract import extract
from url import API_URL

from monitoring.kafka_metrics import collect_kafka

from monitoring.airflow_metrics import (
    collect_airflow,
    DAG_ID
)

from monitoring.database_audit import (
    collect_database_audit,
    QUALITY_FIELDS,
    STORAGE_FIELDS
)

from pipeline_logging import (
    configure_logging,
    log_event
)


logger = logging.getLogger(
    "market_pipeline.monitoring"
)

SOURCE = "coinbase"
PRODUCT = "BTC-USD"

DB_POLL_INTERVAL = 30
SOURCE_POLL_INTERVAL = 60
KAFKA_POLL_INTERVAL = 30
AIRFLOW_POLL_INTERVAL = 60
AUDIT_POLL_INTERVAL = 300

COMPONENTS = [
    "postgres",
    "coinbase",
    "kafka",
    "airflow",
    "database_audit"
]

METRICS_HOST = os.getenv(
    "METRICS_HOST", "127.0.0.1"
)

METRICS_PORT = int(
    os.getenv("METRICS_PORT", "9108")
)

QUERY_PATH = (
    Path(__file__).resolve().parent
    / "queries"
    / "pipeline_health.sql"
)


DB_FIELDS = {
    "watermark_trade_id": (
        "watermark", False
    ),
    "checkpoint_updated_timestamp_seconds": (
        "checkpoint_updated_at", True
    ),
    "checkpoint_trade_timestamp_seconds": (
        "checkpoint_trade_time", True
    ),
    "silver_latest_trade_id": (
        "latest_saved_trade_id", False
    ),
    "silver_latest_trade_timestamp_seconds": (
        "latest_saved_trade_time", True
    ),
    "saved_ahead_of_checkpoint_id_span": (
        "saved_ahead_of_checkpoint_id_span", False
    ),
    "checkpoint_trade_missing": (
        "checkpoint_trade_missing", False
    ),
    "gold_latest_minute_timestamp_seconds": (
        "gold_latest_minute", True
    ),
    "gold_latest_silver_load_timestamp_seconds": (
        "gold_latest_silver_load", True
    )
}


SOURCE_FIELDS = [
    "source_latest_trade_id",
    "source_latest_trade_timestamp_seconds"
]


KAFKA_FIELDS = {
    "consumer_lag": "Consumer group lag in offsets",
    "committed_offset": "Committed consumer offset",
    "earliest_offset": "Earliest available broker offset",
    "latest_offset": "Latest observed broker offset",
    "offset_valid": "Whether the committed offset is valid",
    "retention_risk": "Whether offset recovery is affected by retention"
}


AIRFLOW_FIELDS = {
    "scheduler_healthy": "Whether the Airflow scheduler is healthy",
    "dag_processor_healthy": "Whether the Airflow DAG processor is healthy",
    "dag_paused": "Whether the monitored DAG is paused",
    "last_completed_success": "Whether the latest completed DAG run succeeded",
    "last_success_timestamp_seconds": "Unix timestamp of the last successful DAG run completion",
    "last_run_duration_seconds": "Duration of the latest completed DAG run",
    "schedule_delay_seconds": "Start delay of the latest completed scheduled DAG run",
    "failed_runs_24h": "Currently failed DAG runs due within the last 24 hours"
}


class MarketMetrics:

    def __init__(self):

        self.registry = CollectorRegistry()

        self.gauges = {}
        self.kafka_gauges = {}
        self.kafka_labels = set()
        self.airflow_gauges = {}

        for name in [*DB_FIELDS, *SOURCE_FIELDS]:

            metric = Gauge(
                f"market_{name}",
                name.replace("_", " "),
                labelnames=["source", "product_id"],
                registry=self.registry
            )

            labeled_metric = metric.labels(
                SOURCE, PRODUCT
            )

            labeled_metric.set(math.nan)

            self.gauges[name] = labeled_metric

        for name, description in QUALITY_FIELDS.items():

            metric = Gauge(
                f"market_{name}",
                description,
                labelnames=["source", "product_id"],
                registry=self.registry
            )

            labeled_metric = metric.labels(
                SOURCE, PRODUCT
            )

            labeled_metric.set(math.nan)

            self.gauges[name] = labeled_metric

        for name, description in STORAGE_FIELDS.items():

            metric = Gauge(
                f"market_{name}",
                description,
                registry=self.registry
            )

            metric.set(math.nan)

            self.gauges[name] = metric

        for name, description in KAFKA_FIELDS.items():

            self.kafka_gauges[name] = Gauge(
                f"market_kafka_{name}",
                description,
                labelnames=[
                    "consumer_group",
                    "topic",
                    "partition"
                ],
                registry=self.registry
            )

        for name, description in AIRFLOW_FIELDS.items():

            metric = Gauge(
                f"market_airflow_{name}",
                description,
                labelnames=["dag_id"],
                registry=self.registry
            )

            labeled_metric = metric.labels(DAG_ID)

            labeled_metric.set(math.nan)

            self.airflow_gauges[name] = labeled_metric

        self.collection_success = Gauge(
            "market_monitor_collection_success",
            "Whether the last collection attempt succeeded",
            labelnames=["component"],
            registry=self.registry
        )

        self.last_success = Gauge(
            "market_monitor_last_success_timestamp_seconds",
            "Unix timestamp of the last successful collection",
            labelnames=["component"],
            registry=self.registry
        )

        self.collection_failures = Counter(
            "market_monitor_collection_failures_total",
            "Failed collection attempts",
            labelnames=["component"],
            registry=self.registry
        )

        for component in COMPONENTS:

            self.collection_success.labels(
                component
            ).set(0)

            self.last_success.labels(
                component
            ).set(math.nan)

            self.collection_failures.labels(
                component
            )

    def record_kafka_samples(self, samples):

        if not samples:

            raise RuntimeError(
                "No Kafka partition samples collected"
            )

        prepared = {}

        for sample in samples:

            labels = (
                sample["consumer_group"],
                sample["topic"],
                str(sample["partition"])
            )

            if labels in prepared:

                raise RuntimeError(
                    "Duplicate Kafka metric labels"
                )

            values = {
                "consumer_lag": sample["lag"],
                "committed_offset": sample["committed_offset"],
                "earliest_offset": sample["earliest_offset"],
                "latest_offset": sample["latest_offset"],
                "offset_valid": int(
                    sample["state"] == "valid"
                ),
                "retention_risk": sample["retention_risk"]
            }

            prepared[labels] = {
                name: math.nan if value is None else float(value)
                for name, value in values.items()
            }

        current_labels = set(prepared)

        for labels, values in prepared.items():

            for name, value in values.items():

                self.kafka_gauges[name].labels(
                    *labels
                ).set(value)

        for labels in self.kafka_labels - current_labels:

            for metric in self.kafka_gauges.values():

                metric.remove(*labels)

        self.kafka_labels = current_labels

    def record_airflow_samples(self, values):

        if set(values) != set(AIRFLOW_FIELDS):

            raise ValueError(
                "Unexpected Airflow metric fields"
            )

        prepared = {
            name: math.nan if value is None else float(value)
            for name, value in values.items()
        }

        for name, value in prepared.items():

            self.airflow_gauges[name].set(value)

    def record_audit_samples(self, values):

        expected_fields = (
            set(QUALITY_FIELDS)
            | set(STORAGE_FIELDS)
        )

        if set(values) != expected_fields:

            raise ValueError(
                "Unexpected database audit metric fields"
            )

        prepared = {
            name: float(value)
            for name, value in values.items()
        }

        for name, value in prepared.items():

            self.gauges[name].set(value)

    def record_success(self, component, values):

        if component == "kafka":

            self.record_kafka_samples(values)

        elif component == "airflow":

            self.record_airflow_samples(values)

        elif component == "database_audit":

            self.record_audit_samples(values)

        else:

            for name, value in values.items():

                self.gauges[name].set(value)

        self.last_success.labels(
            component
        ).set(time.time())

        self.collection_success.labels(
            component
        ).set(1)

    def record_failure(self, component):

        self.collection_success.labels(
            component
        ).set(0)

        self.collection_failures.labels(
            component
        ).inc()


def timestamp_seconds(value):

    if value is None:

        return math.nan

    if value.tzinfo is None or value.utcoffset() is None:

        raise ValueError(
            "Timestamp must include timezone"
        )

    return value.timestamp()


def collect_database():

    query = QUERY_PATH.read_text(
        encoding="utf-8"
    )

    with get_connection() as conn:

        with conn.cursor(row_factory=dict_row) as cursor:

            cursor.execute(
                "SET TRANSACTION READ ONLY"
            )

            cursor.execute(
                "SET LOCAL statement_timeout = '5s'"
            )

            cursor.execute(query)

            row = cursor.fetchone()

    if row is None:

        raise RuntimeError(
            "Pipeline state not found"
        )

    values = {}

    for metric, (column, is_timestamp) in DB_FIELDS.items():

        value = row[column]

        if is_timestamp:

            values[metric] = timestamp_seconds(value)

        else:

            values[metric] = (
                math.nan if value is None else float(value)
            )

    return values


def collect_source():

    items, _ = extract(
        API_URL, 1, None
    )

    if not isinstance(items, list) or len(items) != 1:

        raise RuntimeError(
            "Invalid source response"
        )

    item = items[0]

    trade_id = item.get("trade_id")

    if type(trade_id) is not int or trade_id <= 0:

        raise ValueError(
            "Invalid source trade ID"
        )

    trade_time = datetime.fromisoformat(
        item["time"]
    )

    return {
        "source_latest_trade_id": trade_id,

        "source_latest_trade_timestamp_seconds":
            timestamp_seconds(trade_time)
    }


def run_collection(metrics, component, collector):

    try:

        values = collector()

        metrics.record_success(
            component, values
        )

        return True

    except Exception as exc:

        metrics.record_failure(component)

        log_event(
            logger,
            "collection_failed",
            level=logging.ERROR,
            component=component,
            error_type=type(exc).__name__
        )

        return False


def polling_loop(
    metrics,
    component,
    collector,
    interval,
    stop_event
):

    while not stop_event.is_set():

        run_collection(
            metrics, component, collector
        )

        stop_event.wait(interval)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--once",
        action="store_true"
    )

    args = parser.parse_args()

    configure_logging()

    metrics = MarketMetrics()

    collectors = [
        (
            "postgres",
            collect_database,
            DB_POLL_INTERVAL
        ),
        (
            "coinbase",
            collect_source,
            SOURCE_POLL_INTERVAL
        ),
        (
            "kafka",
            collect_kafka,
            KAFKA_POLL_INTERVAL
        ),
        (
            "airflow",
            collect_airflow,
            AIRFLOW_POLL_INTERVAL
        ),
        (
            "database_audit",
            collect_database_audit,
            AUDIT_POLL_INTERVAL
        )
    ]

    if args.once:

        results = []

        for component, collector, _ in collectors:

            results.append(
                run_collection(
                    metrics,
                    component,
                    collector
                )
            )

        print(
            generate_latest(
                metrics.registry
            ).decode("utf-8")
        )

        if not all(results):

            raise SystemExit(1)

        return

    stop_event = threading.Event()

    def handle_shutdown(signum, frame):

        stop_event.set()

    signal.signal(
        signal.SIGINT, handle_shutdown
    )

    signal.signal(
        signal.SIGTERM, handle_shutdown
    )

    server, _ = start_http_server(
        METRICS_PORT,
        addr=METRICS_HOST,
        registry=metrics.registry
    )

    for component, collector, interval in collectors:

        worker = threading.Thread(
            target=polling_loop,
            args=(
                metrics,
                component,
                collector,
                interval,
                stop_event
            ),
            daemon=True
        )

        worker.start()

    log_event(
        logger,
        "metrics_exporter_started",
        host=METRICS_HOST,
        port=METRICS_PORT
    )

    try:

        stop_event.wait()

    finally:

        stop_event.set()

        server.shutdown()
        server.server_close()

        log_event(
            logger,
            "metrics_exporter_stopped"
        )


if __name__ == "__main__":

    main()