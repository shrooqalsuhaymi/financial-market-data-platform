# Architecture Decisions

This document explains the main technical decisions I made while building the financial market data platform.

## 1. Data Sources

I used the Coinbase REST API for historical trade ingestion and WebSocket for real-time market events.

REST data is the main source for financial analytics, while WebSocket data is used for streaming and gap monitoring.

## 2. Medallion Architecture

I organized the data into three layers:

- Bronze: Raw JSON files stored in SeaweedFS.
- Silver: Validated and deduplicated trades stored in PostgreSQL.
- Gold: Analytical models built with dbt.

This separation makes it easier to trace data, investigate errors, and rebuild analytical models.

## 3. Incremental Ingestion

I used trade IDs and persistent pipeline state to track ingestion progress.

The pipeline processes trades in batches instead of downloading the entire history on every run.

This reduces unnecessary API requests and repeated processing.

## 4. Workflow Orchestration

I used Apache Airflow to schedule ingestion, transformations, and data quality checks.

The main pipeline runs every five minutes.

Retries and pipeline state help the workflow recover from failures without restarting the entire ingestion process.

## 5. Event Streaming

I used Apache Kafka to separate real-time data collection from downstream processing.

Independent consumers store events in PostgreSQL and archive them in object storage.

Offsets are committed after successful storage. The pipeline uses an at-least-once delivery approach with mechanisms to prevent duplicate storage.

## 6. Data Warehouse

I used PostgreSQL for both validated data and analytical models.

The Gold layer follows a star schema with date, time, and product dimensions.

Minute-level facts support hourly and daily market analytics.

PostgreSQL keeps the infrastructure manageable for the current project size without introducing a separate analytical database.

## 7. Data Transformations

I used dbt to manage SQL transformations, model dependencies, and data quality tests.

Minute-level market facts are processed incrementally, while hourly and daily analytics are exposed through views.

This keeps transformations organized and avoids rebuilding all historical data unnecessarily.

## 8. Monitoring

I used Prometheus and Grafana to monitor pipeline health, streaming activity, and data quality.

Monitoring helps identify processing failures, delays, and missing data.

The current monitoring setup is designed for a local environment.

## 9. Security

I used Trivy to scan container images and implemented a security regression gate in CI.

Known vulnerabilities are documented, and new or changed high and critical findings require review.

The remaining security findings must be addressed before production deployment.

## 10. Business Intelligence

I used Power BI to build an interactive financial analytics report based on the Gold layer.

The report uses a dedicated database reader account and an imported semantic model.

I kept the Power BI project in a separate repository to distinguish data engineering from business intelligence.

## Current Limitations

I built this project to run locally. Before deploying it to production, I would need to improve security and test how it handles larger workloads.