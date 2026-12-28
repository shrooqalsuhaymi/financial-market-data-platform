import json

from copy import deepcopy
from pathlib import Path

from dashboard_base import (
    dashboard as base_dashboard,
    COLLECTION_HEALTH,
    guarded,
    stat,
    time_series,
    target,
    value_mapping
)


def component_ok(component, max_age):

    return (
        f'(market_monitor_collection_success'
        f'{{component="{component}"}} == 1) '
        'and on(job, instance) '
        '(time() - market_monitor_last_success_timestamp_seconds'
        f'{{component="{component}"}} < {max_age})'
    )


def component_health(component, max_age):

    return (
        f'(market_monitor_collection_success'
        f'{{component="{component}"}} * '
        '((time() - market_monitor_last_success_timestamp_seconds'
        f'{{component="{component}"}}) < bool {max_age}))'
    )


KAFKA_OK = component_ok("kafka", 120)
AIRFLOW_OK = component_ok("airflow", 180)
AUDIT_OK = component_ok("database_audit", 660)


def kafka_group_metric(metric, aggregation):

    expression = guarded(
        metric,
        KAFKA_OK
    )

    grouped = (
        f"{aggregation} by (consumer_group) "
        f"({expression})"
    )

    return (
        f'label_replace({grouped}, '
        '"consumer_group", "$1", '
        '"consumer_group", "coinbase-(.*)-v1")'
    )


KAFKA_LAG = kafka_group_metric(
    "market_kafka_consumer_lag",
    "sum"
)

KAFKA_OFFSET_HEALTH = kafka_group_metric(
    "market_kafka_offset_valid",
    "min"
)

KAFKA_RETENTION_RISK = kafka_group_metric(
    "market_kafka_retention_risk",
    "max"
)


AIRFLOW_SCHEDULER_HEALTH = guarded(
    "market_airflow_scheduler_healthy",
    AIRFLOW_OK
)

AIRFLOW_PROCESSOR_HEALTH = guarded(
    "market_airflow_dag_processor_healthy",
    AIRFLOW_OK
)

AIRFLOW_DAG_PAUSED = guarded(
    "market_airflow_dag_paused",
    AIRFLOW_OK
)

AIRFLOW_LAST_RUN_SUCCESS = guarded(
    "market_airflow_last_completed_success",
    AIRFLOW_OK
)

AIRFLOW_SUCCESS_AGE = guarded(
    "(time() - market_airflow_last_success_timestamp_seconds) / 60",
    AIRFLOW_OK
)

AIRFLOW_RUN_DURATION = guarded(
    "market_airflow_last_run_duration_seconds",
    AIRFLOW_OK
)

AIRFLOW_SCHEDULE_DELAY = guarded(
    "market_airflow_schedule_delay_seconds",
    AIRFLOW_OK
)

AIRFLOW_FAILED_RUNS = guarded(
    "market_airflow_failed_runs_24h",
    AIRFLOW_OK
)


QUALITY_EXPECTED_IDS = guarded(
    "market_quality_recent_expected_ids",
    AUDIT_OK
)

QUALITY_MISSING_IDS = guarded(
    "market_quality_recent_missing_ids",
    AUDIT_OK
)

QUALITY_QUARANTINE_TOTAL = guarded(
    "market_quality_quarantined_records",
    AUDIT_OK
)

QUALITY_QUARANTINE_24H = guarded(
    "market_quality_quarantined_records_24h",
    AUDIT_OK
)


STORAGE_DATABASE = guarded(
    "market_storage_database_bytes",
    AUDIT_OK
)

STORAGE_SILVER = guarded(
    "market_storage_silver_trades_bytes",
    AUDIT_OK
)

STORAGE_GOLD = guarded(
    "market_storage_gold_fact_bytes",
    AUDIT_OK
)

STORAGE_STREAMING = guarded(
    "market_storage_streaming_events_bytes",
    AUDIT_OK
)


def create_dashboard():

    dashboard = deepcopy(base_dashboard)

    dashboard["version"] = 4

    panels = dashboard["panels"]

    title_updates = {
        1: "Scrape Targets",
        2: "Collectors",
        5: "Watermark Lag",
        6: "Source Age",
        7: "Checkpoint",
        8: "Uncheckpointed IDs"
    }

    for panel in panels:

        panel_id = panel["id"]

        if panel_id in title_updates:

            panel["title"] = title_updates[panel_id]

    collector_panel = next(
        panel for panel in panels
        if panel["id"] == 2
    )

    audit_health = (
        'label_replace('
        f'{component_health("database_audit", 660)}, '
        '"component", "audit", '
        '"component", "database_audit")'
    )

    collection_health = (
        f"({COLLECTION_HEALTH}) or "
        f"{component_health('kafka', 120)} or "
        f"{component_health('airflow', 180)} or "
        f"{audit_health}"
    )

    collector_panel["targets"] = [
        target(
            collection_health,
            "{{component}}",
            "A",
            instant=True
        )
    ]

    collector_panel["fieldConfig"]["defaults"]["mappings"] = (
        value_mapping(
            "FAILED",
            "OK",
            "red",
            "green"
        )
    )

    kafka_panels = [

        stat(
            13,
            "Kafka Consumer Lag",
            KAFKA_LAG,
            0, 26,
            "Total lag per consumer group across partitions.",
            legend="{{consumer_group}}"
        ),

        stat(
            14,
            "Kafka Offset Health",
            KAFKA_OFFSET_HEALTH,
            8, 26,
            "Valid when all group partition offsets are valid.",
            legend="{{consumer_group}}",
            steps=[
                ("red", None),
                ("green", 1)
            ],
            mappings=value_mapping(
                "INVALID", "VALID",
                "red", "green"
            )
        ),

        stat(
            15,
            "Kafka Retention Risk",
            KAFKA_RETENTION_RISK,
            16, 26,
            "Retention-related checkpoint recovery risk.",
            legend="{{consumer_group}}",
            steps=[
                ("green", None),
                ("red", 1)
            ],
            mappings=value_mapping(
                "CLEAR", "RISK",
                "green", "red"
            )
        ),

        time_series(
            16,
            "Kafka Consumer Lag Over Time",
            [
                (
                    KAFKA_LAG,
                    "{{consumer_group}}"
                )
            ],
            0, 31,
            "Historical consumer lag for live and archive consumers."
        )
    ]

    for panel in kafka_panels[:3]:

        panel["gridPos"]["w"] = 8

    kafka_panels[3]["gridPos"]["w"] = 24

    panels.extend(kafka_panels)

    airflow_panels = [

        stat(
            17,
            "Airflow Scheduler",
            AIRFLOW_SCHEDULER_HEALTH,
            0, 39,
            "Health of the Airflow scheduler.",
            steps=[
                ("red", None),
                ("green", 1)
            ],
            mappings=value_mapping(
                "UNHEALTHY", "HEALTHY",
                "red", "green"
            )
        ),

        stat(
            18,
            "DAG Processor",
            AIRFLOW_PROCESSOR_HEALTH,
            6, 39,
            "Health of the Airflow DAG processor.",
            steps=[
                ("red", None),
                ("green", 1)
            ],
            mappings=value_mapping(
                "UNHEALTHY", "HEALTHY",
                "red", "green"
            )
        ),

        stat(
            19,
            "DAG Status",
            AIRFLOW_DAG_PAUSED,
            12, 39,
            "Whether the financial market DAG is paused.",
            steps=[
                ("green", None),
                ("yellow", 1)
            ],
            mappings=value_mapping(
                "ACTIVE", "PAUSED",
                "green", "yellow"
            )
        ),

        stat(
            20,
            "Last Completed Run",
            AIRFLOW_LAST_RUN_SUCCESS,
            18, 39,
            "Result of the latest completed DAG run.",
            steps=[
                ("red", None),
                ("green", 1)
            ],
            mappings=value_mapping(
                "FAILED", "SUCCESS",
                "red", "green"
            )
        ),

        stat(
            21,
            "Last Success Age",
            AIRFLOW_SUCCESS_AGE,
            0, 44,
            "Minutes since the last successful DAG run completed.",
            unit="suffix: min",
            decimals=2,
            steps=[
                ("green", None),
                ("yellow", 10),
                ("red", 15)
            ]
        ),

        stat(
            22,
            "Run Duration",
            AIRFLOW_RUN_DURATION,
            6, 44,
            "Duration of the most recent completed DAG run.",
            unit="s",
            decimals=2,
            steps=[
                ("green", None),
                ("yellow", 120),
                ("red", 240)
            ]
        ),

        stat(
            23,
            "Schedule Delay",
            AIRFLOW_SCHEDULE_DELAY,
            12, 44,
            "Difference between scheduled run time and actual start.",
            unit="s",
            decimals=2,
            steps=[
                ("green", None),
                ("yellow", 60),
                ("red", 180)
            ]
        ),

        stat(
            24,
            "Failed Runs (24h)",
            AIRFLOW_FAILED_RUNS,
            18, 44,
            "Currently failed DAG runs due within the last 24 hours.",
            steps=[
                ("green", None),
                ("yellow", 1),
                ("red", 3)
            ]
        ),

        time_series(
            25,
            "Airflow Execution Over Time",
            [
                (
                    AIRFLOW_RUN_DURATION,
                    "Run Duration"
                ),
                (
                    AIRFLOW_SCHEDULE_DELAY,
                    "Schedule Delay"
                )
            ],
            0, 49,
            "History of completed run duration and scheduling delay.",
            unit="s",
            decimals=2
        )
    ]

    airflow_panels[-1]["gridPos"]["w"] = 24

    panels.extend(airflow_panels)

    audit_panels = [

        stat(
            26,
            "Checked Trade IDs",
            QUALITY_EXPECTED_IDS,
            0, 57,
            "Number of numeric trade IDs in the recent completed range."
        ),

        stat(
            27,
            "Missing Trade IDs",
            QUALITY_MISSING_IDS,
            6, 57,
            "Missing IDs within the latest 10,000 completed IDs.",
            steps=[
                ("green", None),
                ("red", 1)
            ]
        ),

        stat(
            28,
            "Quarantine Total",
            QUALITY_QUARANTINE_TOTAL,
            12, 57,
            "Current total quarantined records for the monitored product."
        ),

        stat(
            29,
            "Quarantine (24h)",
            QUALITY_QUARANTINE_24H,
            18, 57,
            "Records quarantined during the last 24 hours.",
            steps=[
                ("green", None),
                ("yellow", 1)
            ]
        ),

        stat(
            30,
            "Database Size",
            STORAGE_DATABASE,
            0, 62,
            "Total market PostgreSQL database size.",
            unit="bytes",
            decimals=2
        ),

        stat(
            31,
            "Silver Trades Size",
            STORAGE_SILVER,
            6, 62,
            "Silver trades table size including indexes.",
            unit="bytes",
            decimals=2
        ),

        stat(
            32,
            "Gold Fact Size",
            STORAGE_GOLD,
            12, 62,
            "Gold fact table size including indexes.",
            unit="bytes",
            decimals=2
        ),

        stat(
            33,
            "Streaming Events Size",
            STORAGE_STREAMING,
            18, 62,
            "PostgreSQL streaming events table size including indexes.",
            unit="bytes",
            decimals=2
        ),

        time_series(
            34,
            "Data Quality Over Time",
            [
                (
                    QUALITY_MISSING_IDS,
                    "Missing IDs"
                ),
                (
                    QUALITY_QUARANTINE_24H,
                    "Quarantine (24h)"
                ),
                (
                    QUALITY_QUARANTINE_TOTAL,
                    "Quarantine total"
                )
            ],
            0, 67,
            "Historical results of the periodic database quality checks."
        ),

        time_series(
            35,
            "Storage Growth Over Time",
            [
                (
                    STORAGE_DATABASE,
                    "Database"
                ),
                (
                    STORAGE_SILVER,
                    "Silver"
                ),
                (
                    STORAGE_GOLD,
                    "Gold"
                ),
                (
                    STORAGE_STREAMING,
                    "Streaming"
                )
            ],
            12, 67,
            "PostgreSQL storage growth. Table sizes are included in the database total.",
            unit="bytes",
            decimals=2
        )
    ]

    panels.extend(audit_panels)

    return dashboard


def main():

    dashboard = create_dashboard()

    output_directory = (
        Path(__file__).resolve().parent
        / "dashboards"
    )

    output_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    output_file = (
        output_directory
        / "market_pipeline.json"
    )

    output_file.write_text(
        json.dumps(
            dashboard,
            indent=2
        ),
        encoding="utf-8"
    )

    print(f"Dashboard generated: {output_file}")

    print(
        f"Total panels: {len(dashboard['panels'])}"
    )


if __name__ == "__main__":

    main()