# Financial Market Data Platform

## Overview

This is my first hands-on data engineering project. My goal is to build a reliable platform to collect, store, process, monitor, and analyze financial market data using both scheduled and real-time pipelines.

The project currently supports batch extraction, incremental processing, historical backfill, workflow orchestration, real-time streaming, operational monitoring, and alerting.

## Data Sources

The platform uses Coinbase Exchange as its data source, currently focusing on BTC-USD trades.

- REST API: Incremental extraction, historical backfill, and analytical data completeness.
- WebSocket API: Continuous reception of live market events.

## Architecture

I chose an ELT approach with separate batch and streaming paths.

```mermaid
flowchart TD
    REST[Coinbase REST API] --> Airflow[Apache Airflow]
    Airflow --> Extract[Python Incremental Extraction]
    Extract --> Bronze[SeaweedFS Bronze]
    Bronze --> Staging[PostgreSQL Staging]
    Staging --> Silver[Validated Silver]
    Silver --> Gold[dbt Gold Models]

    WS[Coinbase WebSocket] --> Producer[Async Kafka Producer]
    Producer --> Kafka[Apache Kafka]
    Kafka --> Live[Live Consumer]
    Kafka --> Archive[Archive Consumer]
    Live --> Stream[PostgreSQL Streaming]
    Archive --> Raw[SeaweedFS Streaming Archive]

    Stream --> Reconciliation[Gap Reconciliation]
    Silver --> Reconciliation

    REST -.-> Exporter[Monitoring Exporter]
    Silver -.-> Exporter
    Gold -.-> Exporter
    Kafka -.-> Exporter
    Airflow -.-> Exporter

    Prometheus[Prometheus] -->|Scrapes metrics| Exporter
    Prometheus --> Grafana[Grafana]
    Prometheus --> Alerts[Operational Alerts]
```

### Data Layers

| Layer | Purpose |
|---|---|
| Bronze | Original REST data stored in SeaweedFS. |
| Staging | Raw REST records loaded into PostgreSQL as JSONB. |
| Silver | Validated and deduplicated trade data. |
| Gold | Aggregated financial data for analysis. |
| Control | Watermarks and incremental pipeline state. |
| Streaming | Live market events, trade views, and gap reconciliation. |
| Streaming Archive | Raw Kafka events stored in SeaweedFS. |
| Monitoring | Operational metrics, dashboards, and alert rules. |

The REST pipeline is the authoritative source for analytical data. Streaming data is maintained separately as provisional live data.

## Current Implementation

| File | Purpose |
|---|---|
| extract.py | Batch, incremental, and historical extraction. |
| storage.py | Raw storage and ingestion metadata. |
| database.py | PostgreSQL connections. |
| loader.py | Staging data loading. |
| products.py | Product information synchronization. |
| transform.py | Data validation and batch processing. |
| state.py | Pipeline watermark management. |
| backfill.py | Historical trade range recovery. |
| main.py | REST pipeline execution. |
| pipeline_logging.py | Structured JSON logs and execution context. |
| orchestration/dags/financial_market_pipeline.py | Scheduled workflow orchestration. |
| orchestration/generate_secrets.py | Airflow configuration secret generation. |
| streaming/producer.py | WebSocket reception and asynchronous Kafka publishing. |
| streaming/consumer.py | Real-time event storage in PostgreSQL. |
| streaming/archive_consumer.py | Independent Kafka archival consumer. |
| streaming/archive_storage.py | Conditional archive writes and replay protection. |
| streaming/kafka_offsets.py | Offset validation and manual commits. |
| streaming/probe_websocket.py | WebSocket connectivity testing. |
| streaming/compare_sources.py | REST and WebSocket data comparison. |
| monitoring/exporter.py | Prometheus metrics exporter. |
| monitoring/kafka_metrics.py | Kafka offset, lag, and retention monitoring. |
| monitoring/airflow_metrics.py | Airflow health and DAG execution monitoring. |
| monitoring/database_audit.py | Periodic data quality and database size checks. |
| monitoring/setup_database_user.py | Monitoring database account configuration. |
| monitoring/setup_audit_permissions.py | Limited quarantine read permissions. |
| monitoring/setup_airflow_monitor.py | Airflow viewer account authentication setup. |
| monitoring/generate_secrets.py | Grafana secret generation. |
| monitoring/grafana/build_dashboard.py | Grafana dashboard generation. |
| monitoring/prometheus/rules/market_alerts.yml | Operational alert rules. |

## Infrastructure

The infrastructure runs locally using Docker Compose.

- PostgreSQL 17.4
- SeaweedFS
- Apache Airflow 3.4.1
- Apache Kafka 4.4.0 in KRaft mode
- Python 3.12 streaming and monitoring containers
- Prometheus
- Grafana

Airflow has a separate PostgreSQL metadata database.

The Compose configuration is divided into:

- `compose.yaml`
- `compose.airflow.yaml`
- `compose.streaming.yaml`
- `compose.monitoring.yaml`

Docker volumes preserve data across container recreation.

SeaweedFS, the streaming and monitoring Python base images, Prometheus, and Grafana use pinned image digests.

The streaming services share one Docker image but run as independent containers using a non-root user. The monitoring exporter also runs as a non-root user with a read-only container filesystem.

## REST Data Storage

Raw REST data is stored in JSON format and organized by product and ingestion date in UTC.

Example:

```text
BTC-USD/year=2026/month=12/day=21/trades_053716548743.json
```

Each ingestion batch has an identifier that connects processed records to their source file and supports replay.

## Incremental Processing

I use trade ID as the watermark and store pipeline state in PostgreSQL.

The pipeline:

1. Reads the saved watermark.
2. Checks the latest available trade.
3. Selects an extraction window.
4. Divides extracted records into batches of up to 3,000 trades.
5. Processes the oldest batch first.
6. Updates the watermark after each successful batch.

If processing fails, the pipeline stops without advancing past the failed batch.

### Bounded Catch-up

During orchestration setup, I identified a backlog of more than 330,000 trade IDs.

Instead of increasing the pagination limit indefinitely, I implemented bounded catch-up using historical trade ranges.

The pipeline processes up to 30,000 new trades per run and continues from the saved watermark during subsequent runs.

Unexpected gaps in the expected trade ID sequence cause extraction to stop.

### Historical Backfill

Historical backfill retrieves missing trade ranges without changing the incremental watermark.

This supports recovery of gaps caused by earlier extraction limits and recalculation of historical analytical metrics.

## Data Quality

The REST pipeline checks:

- Data types.
- Missing and invalid values.
- Duplicate records.
- Conflicting records.
- Primary and foreign key constraints.

Invalid and conflicting records are stored in a quarantine table.

Data quality monitoring also checks the latest 10,000 completed numeric trade IDs and reports quarantined records.

The monitoring check is intentionally bounded to avoid repeatedly scanning the entire Silver table.

## Data Modeling

The Gold layer uses a star schema implemented with dbt.

Models:

- `dim_product`
- `dim_date`
- `dim_time`
- `fact_market_minute`

Each fact record represents one product within one minute in UTC.

Metrics include:

- Trade count
- Trading volume
- Quote volume
- Open, high, low, and close prices
- Volume-weighted average price (VWAP)

The incremental fact model uses load timestamps to identify affected minutes and recalculates those minutes when new or historical trades arrive.

dbt tests validate model grain, financial metric calculations, and reconciliation between Silver and Gold.

## Workflow Orchestration

Apache Airflow uses LocalExecutor in the local environment.

The DAG contains two tasks:

```text
ingest_incremental
        |
        v
    build_gold
```

The DAG runs every five minutes and allows only one active run at a time.

The first task extracts, stores, and processes new trades. The second builds dbt models and runs data tests after successful ingestion.

Task retries and execution timeouts provide failure recovery.

## Real-Time Streaming

### Kafka Producer

The producer receives Coinbase WebSocket messages from the `matches` and `heartbeat` channels.

Supported event types:

- `match`
- `last_match`
- `heartbeat`

Each published message contains a versioned envelope with the product ID, source, event type, reception timestamp, and original payload.

The asynchronous producer uses:

- Idempotent publishing.
- Broker acknowledgments.
- Buffered publishing and delivery futures.
- A maximum of 100 pending messages.
- Delivery reconciliation.
- Automatic reconnection with exponential backoff and jitter.
- Graceful shutdown.

### Kafka Configuration

| Setting | Value |
|---|---|
| Topic | `coinbase.market.events` |
| Partitions | 1 |
| Replication factor | 1 |
| Time-based retention | 72 hours |
| Size-based retention | 1 GiB per partition |
| Message key | Product ID |
| Architecture | KRaft |

A Docker initialization service creates the topic if it does not already exist.

Kafka is deployed as a single local broker. Retention is segment-based, so the configured limits are not precise instantaneous deletion thresholds.

### Streaming Consumers

Two independent consumer groups process the same Kafka topic.

| Consumer | Destination |
|---|---|
| `coinbase-live-postgres-v1` | PostgreSQL |
| `coinbase-archive-seaweedfs-v1` | SeaweedFS |

Both consumers use manual offset commits after successful storage.

The offset management logic checks the saved offset against Kafka's available offset range. The consumer stops rather than silently skipping expired history.

### Live Storage

The `streaming.market_events` table stores market events with their original payload and Kafka metadata.

The primary key is:

```text
(topic, partition_id, kafka_offset)
```

This prevents duplicate storage when messages are replayed within the same topic lifecycle.

The `streaming.v_live_trades` view provides typed, deduplicated trade data with arrival delay and conflict indicators.

Heartbeat messages and initial trade snapshots are excluded from live trade counts.

### Streaming Archive

SeaweedFS stores Kafka event envelopes and metadata in fixed offset blocks of up to 1,000 offset positions.

Example:

```text
streaming/market-events/v1/
  topic=coinbase.market.events/
    partition=0/
      offset_start=00000000000000000000.json
      offset_start=00000000000000001000.json
```

The archive uses conditional object writes based on ETags to protect existing records from unintended overwrites.

Existing records are checked during replay, new records are added to their corresponding blocks, and conflicting records are rejected.

Partial archive blocks can be safely updated. This reduces the number of small objects but introduces additional reads and writes while a block is being filled.

### REST and WebSocket Reconciliation

I compared 50 trades from both source interfaces.

The price, size, and side values matched, but some timestamps differed by one microsecond.

I chose to keep both source paths separate rather than treating those timestamp differences as identical records.

The views:

- `streaming.v_trade_gaps`
- `streaming.v_gap_reconciliation`

identify numeric trade ID gaps and check their coverage in Silver.

During a simulated WebSocket disconnection, 11 trade IDs were missing from live match messages. All 11 trades were verified through REST and were subsequently present in Silver.

This demonstrates how the REST pipeline complements the streaming pipeline when some live messages are not received.

## Reliability and Error Handling

### REST Retry Strategy

I implemented bounded retries for transient REST API failures.

The retry mechanism includes:

- Up to three request attempts.
- Connection and request timeouts.
- Exponential backoff with jitter.
- Retry handling for HTTP 429, 500, 502, 503, and 504.
- Support for Retry-After headers within the configured wait limit.
- Immediate failure for non-retryable errors.

The extraction cursor is preserved during retries.

Retry behavior is also covered by unit tests.

### Structured Logging

I replaced operational print statements in the REST pipeline with structured JSON logs.

Logs include:

- Execution run ID.
- Pipeline mode.
- Source and product.
- Extraction window.
- Batch processing information.
- Record reconciliation.
- Watermark updates.
- Failure events.
- Execution duration.

This makes pipeline behavior easier to inspect through Airflow task logs.

## Operational Monitoring

I implemented a custom Prometheus exporter rather than introducing a separate monitoring service for each component.

The exporter collects metrics independently from five components.

| Component | Collection Interval | Metrics |
|---|---:|---|
| PostgreSQL | 30 seconds | Watermark, checkpoint integrity, Silver and Gold freshness |
| Coinbase | 60 seconds | Latest source trade ID and timestamp |
| Kafka | 30 seconds | Consumer lag, committed offsets, offset validity, retention risk |
| Airflow | 60 seconds | Scheduler health, DAG status, completed runs, failures, duration, schedule delay |
| Database audit | 300 seconds | Recent trade completeness, quarantine counts, database and table sizes |

Prometheus scrapes the exporter every 30 seconds.

Metrics retain their last successful values when a collection fails. Separate collection health and sample timestamps identify unsuccessful or stale samples.

Grafana operational queries use these indicators to avoid presenting stale metrics as current.

### Monitoring Access

The monitoring exporter uses a dedicated PostgreSQL account named `market_monitor`.

This account has read-only access to the tables required for monitoring.

Quarantine access is limited to the source ID, product ID, and rejection timestamp columns. The monitoring account cannot read the raw quarantined payload.

Airflow monitoring uses a separate viewer account and the public REST API with JWT authentication.

The exporter does not use the Airflow administrator account or directly query the Airflow metadata database.

### Grafana Dashboard

The operational dashboard is generated from Python and provisioned automatically in Grafana.

It includes 35 panels covering:

- Scrape targets and collector health.
- Source, Silver, and Gold freshness.
- Watermark backlog and checkpoint integrity.
- Collection failures and sample age.
- Kafka consumer lag and retention risk.
- Airflow health and DAG execution.
- Data quality and quarantine activity.
- PostgreSQL storage growth.

The dashboard refreshes every 30 seconds.

### Storage Monitoring

The exporter monitors the size of:

- The market PostgreSQL database.
- The Silver trades table.
- The Gold fact table.
- The PostgreSQL streaming events table.

Table sizes include indexes where applicable.

The database total includes its tables and indexes, so these measurements should not be added together.

Prometheus uses a configured retention period of seven days and a size target of 512 MB.

PostgreSQL and SeaweedFS growth are not automatically managed or deleted. Host disk availability and Docker resource usage can be reviewed manually.

## Operational Alerts

I implemented 14 Prometheus alert rules and one recording rule.

Alert conditions include:

| Alert | Condition |
|---|---|
| Exporter unavailable | Prometheus cannot scrape the exporter. |
| Collector not ready | Collection failed or samples became stale. |
| Collector missing | An expected collector health metric is absent. |
| Checkpoint missing | The watermark trade does not exist in Silver. |
| Market data stale | Silver or Gold data is older than 15 minutes while the source remains active. |
| Watermark backlog | The trade ID difference exceeds 30,000. |
| Airflow unhealthy | The scheduler or DAG processor is unhealthy. |
| Airflow DAG paused | The market DAG remains paused. |
| Airflow run failed | The latest completed run failed. |
| No recent Airflow success | The active DAG has not completed successfully within the expected window. |
| Kafka offset risk | A consumer offset is invalid or at retention-related risk. |
| Kafka lag high | Consumer group lag exceeds the configured threshold. |
| Data quality gap | Missing IDs are detected in the recent completed range. |
| Quarantine records detected | Records were quarantined during the last 24 hours. |

Alert rules use persistence periods to reduce alerts caused by temporary fluctuations.

Thresholds are initial operational values selected for the local project and its five-minute schedule.

Alerts are evaluated by Prometheus and displayed in its Alerts interface.

External notifications through email, messaging services, or Alertmanager are not configured yet.

## Testing and Validation

### REST and Orchestration

| Test | Result |
|---|---|
| Connection failure and recovery | Passed |
| Raw data integrity and persistence | Passed |
| Database constraints | Passed |
| Data validation and deduplication | Passed |
| Quarantine verification | Passed |
| Watermark state management | 5 checks passed |
| Incremental extraction | 8 unit tests passed |
| Incremental pipeline | 6 unit tests passed |
| Backfill extraction | 5 unit tests passed |
| Extraction window selection | 6 unit tests passed |
| Historical gap recovery | Passed |
| Late-arriving data | Passed |
| Checkpoint failure recovery | Passed |
| dbt data tests | 15/15 passed in previous validation |
| Manual and scheduled Airflow execution | Passed |
| Airflow retry and recovery | Passed |
| Silver and Gold reconciliation | Passed |

### Streaming

| Test | Result |
|---|---|
| WebSocket connection | Passed |
| Kafka publishing and delivery reconciliation | Passed |
| PostgreSQL consumer integration | Passed |
| Consumer replay and deduplication | Passed |
| Failure after database commit | Passed |
| Conditional SeaweedFS writes | Passed |
| Archive storage tests | 2/2 passed |
| Offset management tests | 7/7 passed |
| Archive replay and failure recovery | Passed |
| WebSocket reconnection | Passed |
| REST gap reconciliation | Passed |
| Docker graceful shutdown | Passed |
| Consumer restart and catch-up | Passed |
| PostgreSQL and archive reconciliation | Passed |

### Reliability and Monitoring

| Test | Result |
|---|---|
| REST retry handling | 14/14 passed |
| Structured logging | 8/8 passed |
| Kafka monitoring | 7/7 passed |
| Monitoring exporter | 7/7 passed |
| Airflow monitoring | 13/13 passed |
| Database audit | 9/9 passed |
| Monitoring database permissions | Passed |
| Restricted quarantine access | Passed |
| Airflow viewer authentication | Passed |
| Prometheus configuration validation | Passed |
| Prometheus alert rule validation | Passed |
| Promtool alert scenarios | 6/6 passed |
| Exporter outage detection and recovery | Passed |
| Final selected regression suite | 90/90 passed |

The final regression suite includes selected unit tests across extraction, pipeline logic, streaming offsets, reliability, and monitoring.

It does not represent full production-scale integration or performance testing.

## Results

### Batch Pipeline

- Processed 52,092 new trades in approximately 60.12 seconds.
- Recovered 83,650 historical trades from four identified gaps.
- Recovered from a simulated checkpoint failure without inserting the same 3,000 trades again.
- Recalculated historical minute-level metrics after late-arriving data.
- Processed 30,000 trades in approximately 35.52 seconds using bounded catch-up.
- Successfully tested scheduled Airflow execution and task retry behavior.
- Reached 412,377 stored trades with no missing numeric trade IDs in a previously tested range.
- Verified matching Silver and Gold trade counts.

### Streaming Performance

| Metric | Observed Result |
|---|---:|
| Events verified across PostgreSQL and SeaweedFS | 20,464 |
| Archive blocks | 21 |
| Missing Kafka offsets in the tested range | 0 |
| Duplicate Kafka offsets in the tested range | 0 |
| Events delivered during continuous Docker test | 18,428 |
| Unique live trades in that test | 17,522 |
| Conflicting live trades in that test | 0 |
| Median arrival delay (P50) | 563.93 ms |
| 95th percentile arrival delay (P95) | 757.56 ms |
| REST and streaming trades reconciled | 19,308 |
| Price, size, or side conflicts in that reconciliation | 0 |

During a consumer shutdown test, Kafka accumulated a lag of 1,352 messages. After restarting the consumer, the observed lag decreased to 7 while the producer continued publishing.

Both consumers eventually reached zero lag after the producer stopped and pending messages were processed.

A previous local resource snapshot showed approximately 2.21 GiB of total container memory usage, with approximately 102.6 MiB used by the three streaming workers.

Arrival delay is based on source event timestamps and reception timestamps and may be affected by clock synchronization. It is not an end-to-end dashboard latency measurement.

### Monitoring and Recovery

| Metric | Observed Result |
|---|---:|
| Monitored components | 5 |
| Grafana panels | 35 |
| Prometheus alert rules | 14 |
| Recording rules | 1 |
| Recent completed trade IDs checked | 10,000 |
| Missing IDs in that audit | 0 |
| Quarantined records in that audit | 0 |
| Final regression tests | 90/90 |
| Observed Airflow run duration | 26.06 seconds |
| Observed scheduling delay | 1.26 seconds |

During monitoring validation, I observed a REST backlog of 70,172 trade IDs while Airflow was still completing its scheduled runs successfully.

After another scheduled run, the backlog decreased to 42,622 trade IDs.

The freshness and backlog alert conditions entered a pending state during the catch-up period. After subsequent scheduled runs recovered the backlog, all alert rules returned to the inactive state.

I also temporarily stopped the monitoring exporter to test outage detection.

Prometheus detected the outage and raised the `MarketExporterUnavailable` alert. After restarting the exporter, the alert cleared and all five collectors reported successful collection.

The REST processing pipeline continued independently during the monitoring outage.

### Resource Usage

A local resource snapshot after adding the monitoring stack showed:

| Component | Memory Usage |
|---|---:|
| Monitoring exporter | 35.85 MiB |
| Prometheus | 46.27 MiB |
| Grafana | 260.20 MiB |
| Total monitoring memory | 342.32 MiB |
| Total running container memory | Approximately 2.73 GiB |

The streaming producer was intentionally stopped during this snapshot, while both streaming consumers remained running.

Docker reported approximately 9.19 GB of image storage, 2.03 GB of local volume storage, and 4.44 GB of build cache.

These results are individual observations from the local development environment, not production capacity benchmarks.

## Current Limitations

- Kafka, PostgreSQL, and SeaweedFS are deployed locally without production-level high availability.
- Kafka has one broker and one partition.
- WebSocket reconnection cannot reconstruct missed original WebSocket messages.
- REST coverage is verified within processed ranges, not the complete historical market.
- REST extraction relies on expected continuous numeric trade IDs.
- Large REST backlogs may require multiple scheduled runs.
- Streaming uses at-least-once processing with idempotent storage, not an end-to-end exactly-once guarantee.
- Kafka topic recreation or offset reuse requires an explicit migration procedure.
- Streaming offset recovery stops when required Kafka history is unavailable.
- Streaming message quarantine still needs implementation.
- Monitoring quality checks cover a bounded recent range, rather than the complete trade history.
- Zero consumer lag does not prove that the WebSocket producer is currently active.
- PostgreSQL storage size monitoring does not measure host disk availability or SeaweedFS storage growth.
- Kafka and Prometheus retention limits are not precise instantaneous storage limits.
- PostgreSQL and SeaweedFS retention and lifecycle management need further work.
- Alerts are evaluated locally; external notification delivery is not configured.
- Alert thresholds require further validation with longer operational observation.
- The monitoring stack itself is not highly available.
- Concurrent manual REST pipeline execution outside Airflow has not been tested.
- Gold incremental processing assumes sequential loading and transformation.
- Authentication, network security, backup procedures, and deployment require additional hardening.
- Performance has not been tested at production scale.

## How to Run

### Initial Setup

Install the Python dependencies in a virtual environment:

```powershell
python -m pip install -r requirements.txt
```

For local streaming development and testing:

```powershell
python -m pip install -r requirements-streaming.txt
```

For local monitoring development and testing:

```powershell
python -m pip install -r requirements-monitoring.txt
```

Create a `.env` file using `.env.example` and set the required credentials.

Never commit the `.env` file.

Start the base infrastructure:

```powershell
docker compose up -d
```

Initialize the database schemas, tables, and views:

```powershell
Get-ChildItem -Path 'sql/0[1-6]_*.sql','sql/08_*.sql','sql/09_*.sql','sql/10_*.sql','sql/11_*.sql' |
    Sort-Object Name | ForEach-Object {
        Get-Content $_.FullName | docker compose exec -T postgres psql -U market_user -d financial_market -v ON_ERROR_STOP=1
        if ($LASTEXITCODE -ne 0) {
            throw "Database initialization failed"
        }
    }
```

`sql/07_process_batch.sql` is a processing query used by the transformation code rather than a standalone initialization script.

Ensure the configured raw storage bucket exists before ingestion.

For a new database, run an initial batch:

```powershell
python main.py --mode batch
```

Initialize the watermark:

```powershell
docker compose exec -T postgres psql -U market_user -d financial_market -v ON_ERROR_STOP=1 -c "INSERT INTO control.pipeline_state (source_id, product_id, baseline_trade_id, last_completed_trade_id) SELECT b.source_id, t.product_id, MAX(t.trade_id), MAX(t.trade_id) FROM silver.trades t JOIN silver.ingestion_batches b ON t.batch_id = b.batch_id WHERE b.source_id = 'coinbase' AND t.product_id = 'BTC-USD' GROUP BY b.source_id, t.product_id ON CONFLICT (source_id, product_id) DO NOTHING;"
```

This establishes the initial processing boundary and does not guarantee historical completeness.

### Manual REST Execution

```powershell
python main.py --mode incremental
```

Create a separate dbt environment:

```powershell
python -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
```

Build the analytical models and run data tests:

```powershell
.\.venv-dbt\Scripts\python.exe -m dotenv -f .env run -- .\.venv-dbt\Scripts\dbt.exe build --project-dir analytics --profiles-dir analytics
```

### Automated Execution with Airflow

Complete the initial setup before starting Airflow.

Generate missing Airflow configuration secrets:

```powershell
python orchestration/generate_secrets.py
```

Build and start Airflow:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml build airflow-scheduler
```

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml up -d
```

Open the Airflow interface:

```text
http://localhost:8080
```

Retrieve the local admin password privately if required:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml exec -T airflow-api-server python -c "import json; print(json.load(open('/opt/airflow/config/passwords.json'))['admin'])"
```

Do not share or commit generated passwords.

Enable `financial_market_pipeline` to start scheduled execution.

Do not run the REST pipeline or dbt manually while scheduled execution is active.

### Continuous Streaming

Complete the database initialization before starting streaming services.

Build the shared streaming image:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml build stream-producer
```

Start Kafka and initialize the topic:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml up -d kafka-topic-init
```

Start both consumers:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml up -d --no-build stream-live-consumer stream-archive-consumer
```

Start the producer:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml up -d --no-build stream-producer
```

Inspect streaming logs:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml logs --tail 30 stream-producer stream-live-consumer stream-archive-consumer
```

Check consumer lag:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group coinbase-live-postgres-v1 --group coinbase-archive-seaweedfs-v1
```

### Stop Streaming Safely

Stop the producer first:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml stop stream-producer
```

Wait for both consumer groups to reach zero lag, then stop the consumers:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml stop stream-live-consumer stream-archive-consumer
```

This allows the REST and Airflow pipeline to continue running independently.

### Monitoring Setup

Complete database initialization, build the Gold models, and start Airflow and Kafka before configuring monitoring.

The monitoring account requires access to the initialized PostgreSQL tables.

Configure the dedicated database account:

```powershell
python -m monitoring.setup_database_user
```

Configure limited quarantine permissions:

```powershell
python -m monitoring.setup_audit_permissions
```

Generate the Grafana password:

```powershell
python -m monitoring.generate_secrets
```

Configure Airflow monitoring credentials:

```powershell
python -m monitoring.setup_airflow_monitor
```

These setup scripts handle monitoring credentials locally using the `.env` file.

Generate the Grafana dashboard:

```powershell
python monitoring/grafana/build_dashboard.py
```

Build the monitoring exporter:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml -f compose.monitoring.yaml build monitoring-exporter
```

Start the monitoring services:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml -f compose.monitoring.yaml up -d --no-deps monitoring-exporter prometheus grafana
```

The following interfaces are available locally:

| Service | URL |
|---|---|
| Exporter metrics | http://localhost:9108/metrics |
| Prometheus | http://localhost:9090 |
| Prometheus alerts | http://localhost:9090/alerts |
| Grafana | http://localhost:3000 |

Log in to Grafana with the `admin` account and the locally configured `GRAFANA_ADMIN_PASSWORD`.

The provisioned dashboard is located under the Financial Market folder.

Kafka offset monitoring expects the configured consumer groups to have established committed offsets. Newly initialized groups may report invalid or unknown offsets until their first successful processing and commit.

The streaming producer is optional during routine REST pipeline development.

### Verify Monitoring Metrics

```powershell
curl.exe -fsS http://127.0.0.1:9108/metrics | Select-String "^market_monitor_collection_success"
```

Each collector reports `1.0` after successful collection.

### Alert Validation

Validate Prometheus configuration and alert rules:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml -f compose.monitoring.yaml run --rm --no-deps --entrypoint /bin/promtool prometheus check config /etc/prometheus/prometheus.yml
```

Run alert rule tests:

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml -f compose.streaming.yaml -f compose.monitoring.yaml run --rm --no-deps --entrypoint /bin/promtool prometheus test rules /etc/prometheus/tests/market_alerts_test.yml
```

These tests use synthetic metric samples and do not modify stored trade data.

### Regression Tests

Run the selected regression suite:

```powershell
$testFiles = @(
    "test_backfill_extraction.py",
    "test_extraction_window.py",
    "test_incremental_extraction.py",
    "test_incremental_pipeline.py",
    "test_extract_retry.py",
    "test_pipeline_logging.py",
    "test_streaming_offsets.py",
    "test_kafka_monitoring.py",
    "test_monitoring_exporter.py",
    "test_airflow_monitoring.py",
    "test_database_audit.py"
)

foreach ($test in $testFiles) {
    python -m unittest discover -s tests -p $test -q

    if ($LASTEXITCODE -ne 0) {
        throw "Test failed: $test"
    }
}
```

Run the archive storage tests separately:

```powershell
python -m unittest discover -s tests -p "test_archive_storage.py" -v
```

To verify PostgreSQL and archive reconciliation, stop the producer and wait for zero consumer lag.

Use the current Kafka log-end offset as the exclusive end offset. For the completed test:

```powershell
python -m tests.verify_streaming_reconciliation --end-offset 20464
```

This verification assumes a continuous offset range beginning at zero, with all corresponding PostgreSQL records and archive blocks still available.

## Technologies

- Python
- REST API
- WebSocket
- Apache Kafka
- PostgreSQL
- SQL
- SeaweedFS
- Docker Compose
- dbt
- Apache Airflow
- Prometheus
- Grafana
- Git and GitHub

## Next Steps

- Testing, security, and deployment.
- Financial data analytics.
- Power BI dashboard development.
- Final documentation and portfolio preparation.

## Project Status

- [x] Data extraction and raw data storage
- [x] Data modeling and transformation
- [x] Incremental pipeline
- [x] Orchestration
- [x] Real-time streaming
- [x] Reliability and monitoring
- [ ] Testing, security, and deployment
- [ ] Financial data analytics
- [ ] Power BI
- [ ] Final documentation

The project is still in progress.