import json

from pathlib import Path


DATA_SOURCE = {
    "type": "prometheus",
    "uid": "prometheus"
}


POSTGRES_OK = (
    '(market_monitor_collection_success{component="postgres"} == 1) '
    'and on(job, instance) '
    '(time() - market_monitor_last_success_timestamp_seconds'
    '{component="postgres"} < 120)'
)

SOURCE_OK = (
    '(market_monitor_collection_success{component="coinbase"} == 1) '
    'and on(job, instance) '
    '(time() - market_monitor_last_success_timestamp_seconds'
    '{component="coinbase"} < 180)'
)


def guarded(expression, *conditions):

    query = f"({expression})"

    for condition in conditions:

        query += (
            f" and on(job, instance) ({condition})"
        )

    return query


SILVER_AGE = guarded(
    "(time() - market_silver_latest_trade_timestamp_seconds) / 60",
    POSTGRES_OK
)

GOLD_AGE = guarded(
    "(time() - market_gold_latest_minute_timestamp_seconds) / 60",
    POSTGRES_OK
)

SOURCE_AGE = guarded(
    "(time() - market_source_latest_trade_timestamp_seconds) / 60",
    SOURCE_OK
)

BACKLOG = guarded(
    "clamp_min(market_source_latest_trade_id - market_watermark_trade_id, 0)",
    POSTGRES_OK,
    SOURCE_OK
)

CHECKPOINT_MISSING = guarded(
    "market_checkpoint_trade_missing",
    POSTGRES_OK
)

CHECKPOINT_SPAN = guarded(
    "market_saved_ahead_of_checkpoint_id_span",
    POSTGRES_OK
)

COLLECTION_HEALTH = (
    '(market_monitor_collection_success{component="postgres"} * '
    '((time() - market_monitor_last_success_timestamp_seconds'
    '{component="postgres"}) < bool 120)) '
    'or '
    '(market_monitor_collection_success{component="coinbase"} * '
    '((time() - market_monitor_last_success_timestamp_seconds'
    '{component="coinbase"}) < bool 180))'
)


def target(expression, legend, ref_id, instant=False):

    return {
        "datasource": DATA_SOURCE,
        "editorMode": "code",
        "expr": expression,
        "legendFormat": legend,
        "refId": ref_id,
        "instant": instant,
        "range": not instant
    }


def thresholds(steps):

    return {
        "mode": "absolute",
        "steps": [
            {
                "color": color,
                "value": value
            }
            for color, value in steps
        ]
    }


def value_mapping(zero, one, zero_color, one_color):

    return [
        {
            "type": "value",
            "options": {
                "0": {
                    "text": zero,
                    "color": zero_color
                },
                "1": {
                    "text": one,
                    "color": one_color
                }
            }
        }
    ]


def stat(
    panel_id,
    title,
    expression,
    x,
    y,
    description,
    unit="none",
    decimals=0,
    legend="",
    steps=None,
    mappings=None
):

    return {
        "id": panel_id,
        "type": "stat",
        "title": title,
        "description": description,
        "datasource": DATA_SOURCE,

        "gridPos": {
            "x": x,
            "y": y,
            "w": 6,
            "h": 5
        },

        "targets": [
            target(
                expression,
                legend,
                "A",
                instant=True
            )
        ],

        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "decimals": decimals,
                "noValue": "N/A",
                "color": {
                    "mode": "thresholds"
                },
                "thresholds": thresholds(
                    steps or [("blue", None)]
                ),
                "mappings": mappings or []
            },
            "overrides": []
        },

        "options": {
            "reduceOptions": {
                "calcs": ["lastNotNull"],
                "fields": "",
                "values": False
            },

            "colorMode": "value",
            "graphMode": "none",

            "textMode": (
                "value_and_name" if legend else "value"
            ),

            "justifyMode": "auto"
        }
    }


def time_series(
    panel_id,
    title,
    expressions,
    x,
    y,
    description,
    unit="none",
    decimals=0
):

    return {
        "id": panel_id,
        "type": "timeseries",
        "title": title,
        "description": description,
        "datasource": DATA_SOURCE,

        "gridPos": {
            "x": x,
            "y": y,
            "w": 12,
            "h": 8
        },

        "targets": [
            target(
                expression,
                legend,
                chr(65 + number)
            )

            for number, (expression, legend)
            in enumerate(expressions)
        ],

        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "decimals": decimals,

                "color": {
                    "mode": "palette-classic"
                },

                "custom": {
                    "drawStyle": "line",
                    "lineWidth": 2,
                    "fillOpacity": 10,
                    "showPoints": "never",
                    "spanNulls": False
                }
            },

            "overrides": []
        },

        "options": {
            "legend": {
                "showLegend": True,
                "displayMode": "list",
                "placement": "bottom"
            },

            "tooltip": {
                "mode": "multi"
            }
        }
    }


AGE_THRESHOLDS = [
    ("green", None),
    ("yellow", 10),
    ("red", 15)
]


BACKLOG_THRESHOLDS = [
    ("green", None),
    ("yellow", 10000),
    ("red", 30000)
]


panels = [

    stat(
        1,
        "Monitoring Targets",
        'up{job=~"market-exporter|prometheus"}',
        0, 0,
        "Prometheus scrape availability.",
        legend="{{job}}",
        steps=[("red", None), ("green", 1)],
        mappings=value_mapping(
            "DOWN", "UP", "red", "green"
        )
    ),

    stat(
        2,
        "Collector Health",
        COLLECTION_HEALTH,
        6, 0,
        "Collection success and recent sample availability.",
        legend="{{component}}",
        steps=[("red", None), ("green", 1)],
        mappings=value_mapping(
            "FAILED / STALE", "HEALTHY", "red", "green"
        )
    ),

    stat(
        3,
        "Silver Freshness",
        SILVER_AGE,
        12, 0,
        "Age of the latest saved trade.",
        unit="suffix: min",
        decimals=2,
        steps=AGE_THRESHOLDS
    ),

    stat(
        4,
        "Gold Freshness",
        GOLD_AGE,
        18, 0,
        "Age of the latest aggregated UTC market minute.",
        unit="suffix: min",
        decimals=2,
        steps=AGE_THRESHOLDS
    ),

    stat(
        5,
        "Watermark Backlog",
        BACKLOG,
        0, 5,
        "Approximate trade ID lag from independently sampled data.",
        steps=BACKLOG_THRESHOLDS
    ),

    stat(
        6,
        "Source Trade Age",
        SOURCE_AGE,
        6, 5,
        "Age of the latest trade reported by Coinbase.",
        unit="suffix: min",
        decimals=2
    ),

    stat(
        7,
        "Checkpoint Integrity",
        CHECKPOINT_MISSING,
        12, 5,
        "Whether the watermark trade exists in Silver.",
        steps=[("green", None), ("red", 1)],
        mappings=value_mapping(
            "VALID", "MISSING", "green", "red"
        )
    ),

    stat(
        8,
        "Saved Ahead of Watermark",
        CHECKPOINT_SPAN,
        18, 5,
        "Trade ID span beyond the checkpoint. "
        "May temporarily increase during ingestion."
    ),

    time_series(
        9,
        "Data Freshness Over Time",
        [
            (SOURCE_AGE, "Coinbase"),
            (SILVER_AGE, "Silver"),
            (GOLD_AGE, "Gold")
        ],
        0, 10,
        "Source and analytical data freshness history.",
        unit="suffix: min",
        decimals=2
    ),

    time_series(
        10,
        "Watermark Backlog Over Time",
        [
            (BACKLOG, "Trade ID lag")
        ],
        12, 10,
        "Historical approximate source-to-watermark ID lag."
    ),

    time_series(
        11,
        "Collection Failures",
        [
            (
                "market_monitor_collection_failures_total",
                "{{component}}"
            )
        ],
        0, 18,
        "Cumulative failures since exporter startup. "
        "Counters reset when the exporter restarts."
    ),

    time_series(
        12,
        "Collector Sample Age",
        [
            (
                "time() - market_monitor_last_success_timestamp_seconds",
                "{{component}}"
            )
        ],
        12, 18,
        "Seconds elapsed since each successful collection.",
        unit="s"
    )
]


dashboard = {
    "id": None,
    "uid": "financial-market-ops",
    "title": "Financial Market Pipeline - Operations",
    "tags": [
        "financial-market",
        "data-engineering",
        "monitoring"
    ],
    "timezone": "browser",
    "editable": False,
    "schemaVersion": 41,
    "version": 1,

    "refresh": "30s",

    "time": {
        "from": "now-30m",
        "to": "now"
    },

    "panels": panels
}


def main():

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
    print(f"Total panels: {len(panels)}")


if __name__ == "__main__":

    main()