# ShopStream – Snowflake Medallion Data Pipeline

## Project Overview

An end-to-end data engineering project that builds an automated ELT pipeline using AWS S3, Snowflake, Snowpipe, Streams, Tasks, and Apache Airflow.

The pipeline ingests customer and order data, processes it through Bronze, Silver, and Gold layers, and performs data quality validation.

## Architecture

```text
Sample Data
    |
    v
AWS S3 (Landing)
    |
    v
Snowpipe (Auto Ingest)
    |
    v
Bronze Layer
    |
    v
Snowflake Streams
    |
    v
Silver Layer
    |
    v
Gold Layer
    |
    v
Analytics & Reporting

Apache Airflow orchestrates the pipeline.
```

## Technologies Used

- AWS S3
- AWS IAM
- Snowflake
- Snowpipe
- Snowflake Streams and Tasks
- SQL
- Apache Airflow 3
- Docker
- Python

## Medallion Architecture

**Bronze Layer**
- Stores raw customer and order data.
- Supports CSV and JSON ingestion.
- Uses Snowpipe for automated ingestion.

**Silver Layer**
- Cleans and transforms raw data.
- Validates customer and order records.
- Stores rejected records in a data quality table.
- Processes order items.

**Gold Layer**
- Builds customer dimensions and order facts.
- Generates daily sales metrics.
- Provides a customer lifetime value view.

## Airflow Orchestration

An Apache Airflow DAG automates:

1. Sample data generation.
2. Uploading files to AWS S3.
3. Waiting for Snowflake ingestion.
4. Executing the Snowflake task graph.
5. Checking task execution.
6. Performing data quality checks.
7. Reporting final row counts.

## Data Quality Checks

- Customer email validation.
- Missing customer reference checks.
- Duplicate order-line validation.
- Negative amount validation.
- Silver and Gold reconciliation.

## Security

- AWS IAM roles and policies.
- Snowflake storage integration.
- Snowflake key-pair authentication.
- Airflow connections for AWS and Snowflake.

## Project Outcome

Successfully implemented and tested an end-to-end automated data pipeline integrating AWS S3, Snowflake, and Apache Airflow using the Bronze, Silver, and Gold medallion architecture.

