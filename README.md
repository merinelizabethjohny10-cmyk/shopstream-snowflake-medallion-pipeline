# ShopStream – End-to-End Snowflake Medallion Data Pipeline

## Project Overview

ShopStream is an end-to-end data engineering project that implements an ELT pipeline using **AWS S3, Snowflake, Apache Airflow, Docker, and dbt**.

The project ingests customer and order data, processes it through a Bronze, Silver, and Gold medallion architecture, and performs data quality validation and analytics transformations.

Apache Airflow orchestrates the complete workflow, while dbt manages analytical transformations, snapshots, and testing.

## Architecture

```text
           Sample Customer & Order Data
                       |
                       v
                AWS S3 Landing
                       |
                       v
             Snowpipe Auto Ingestion
                       |
                       v
                 BRONZE Layer
                 (Raw Data)
                       |
                       v
             Snowflake Streams
                       |
                       v
                 SILVER Layer
             (Cleaned & Validated)
                       |
                       v
                  GOLD Layer
             (Analytics & Reporting)
                       |
                       v
                Business Insights

       Apache Airflow – Orchestration
       dbt – Analytics Transformation
```

## Technologies Used

| Technology | Purpose |
|---|---|
| AWS S3 | Data landing and storage |
| AWS IAM | Access management |
| Snowflake | Cloud data warehouse |
| Snowpipe | Automated data ingestion |
| Snowflake Streams & Tasks | Incremental data processing |
| Apache Airflow 3 | Workflow orchestration |
| dbt Core | Data transformation and testing |
| Docker & Docker Compose | Containerized environment |
| Python | Data generation and automation |
| SQL | Data transformation and validation |
| Git & GitHub | Version control |

## Medallion Architecture

### 1. Bronze Layer
- Stores raw customer and order data.
- Supports CSV and JSON formats.
- Uses Snowflake stages and file formats.
- Configured with Snowpipe for automatic ingestion.

### 2. Silver Layer
- Cleans and transforms raw data.
- Validates customer and order records.
- Identifies invalid and orphan records.
- Stores rejected records for data quality analysis.
- Processes order items.

### 3. Gold Layer
- Creates customer dimensions and order facts.
- Generates daily sales metrics.
- Provides customer revenue and lifetime value analytics.
- Supports reporting and business analysis.

## dbt Transformation Pipeline

The dbt project includes staging, intermediate, and mart models.

**Staging models**
- stg_customers
- stg_orders
- stg_order_items
- stg_delivered_orders

**Intermediate models**
- int_customer_orders
- int_customer_summary
- int_orphan_orders
- int_product_categories
- int_valid_orders

**Mart models**
- customer_revenue
- fct_orders_incremental

Additional dbt features:
- Product category seed data.
- Customer history tracking using snapshots (SCD Type 2).
- Generic and singular data quality tests.
- dbt documentation and lineage generation.

## Apache Airflow Orchestration

The `shopstream_medallion` DAG orchestrates the workflow through 10 tasks:

1. `generate_and_upload` – Generate sample data and upload to S3.
2. `wait_for_bronze` – Check whether customer and order files are available in Bronze.
3. `run_task_graph` – Execute the Snowflake task graph.
4. `check_graph_succeeded` – Validate Snowflake task execution.
5. `dbt_seed` – Load seed data.
6. `dbt_run` – Execute dbt transformation models.
7. `dbt_snapshot` – Capture historical customer changes.
8. `dbt_test` – Execute dbt data quality tests.
9. `check_gold_quality` – Validate Gold layer data quality.
10. `report_counts` – Report final record counts.

**Execution environment:** Apache Airflow 3 running with Docker Compose.

## dbt Execution Results

The following results were verified during project testing:

| Operation | Passed | Errors |
|---|---:|---:|
| dbt seed | 1 | 0 |
| dbt run | 11 | 0 |
| dbt snapshot | 1 | 0 |
| dbt test | 14 | 0 |

All four commands completed successfully.

Note: Example models and relationship tests were excluded from this successful test run. Known orphan-order records are identified separately as part of the data quality analysis.

## Data Quality Checks

- Customer email validation.
- Missing customer reference identification.
- Duplicate order-line validation.
- Negative amount validation.
- Invalid and orphan order identification.
- Silver and Gold data reconciliation.
- dbt model tests and snapshots.

## Security

- AWS IAM roles and policies.
- Snowflake storage integration.
- Snowflake key-pair authentication.
- Airflow connections for AWS and Snowflake.
- Credentials and private configuration files excluded from Git.

## Running the Project

1. Clone the repository.
2. Configure AWS and Snowflake credentials securely.
3. Configure the Airflow connections.
4. Configure the dbt Snowflake profile.
5. Start the Airflow environment using Docker Compose.
6. Open the Airflow UI.
7. Trigger the `shopstream_medallion` DAG.
8. Monitor the workflow and review the execution results.

## Current Implementation Note

Snowpipe auto-ingestion is configured using an S3 event notification and a Snowflake-managed SQS notification channel. However, automatic ingestion did not complete successfully during the latest end-to-end test. The Bronze files were manually loaded into Snowflake, after which the Airflow sensor and all downstream tasks completed successfully.

Resolving this notification-delivery issue is a remaining improvement.

## Project Outcome

Successfully developed and tested an integrated data engineering pipeline combining AWS S3, Snowflake, Apache Airflow, Docker, and dbt.

The project demonstrates:
- End-to-end ELT pipeline development.
- Medallion data architecture.
- Incremental data processing.
- Workflow orchestration.
- Analytical data modelling.
- SCD Type 2 historical tracking.
- Data quality testing.
- Cloud data warehouse integration.

**Author:** Merin Elizabeth Jony

**GitHub Repository:**  
https://github.com/merinelizabethjohny10-cmyk/shopstream-snowflake-medallion-pipeline

## dbt Lineage Graph

The lineage graph below illustrates the data flow from Snowflake Silver sources through staging and intermediate models to the final analytics marts.

![ShopStream dbt Lineage](images/dbt-lineage.png)

## dbt Test Results

The dbt data quality tests validate the transformed data models.

![ShopStream dbt Test Results](images/dbt-test-results.png)

**Execution summary:** 14 tests passed, 0 warnings and 0 errors. Example models and relationship tests were excluded from this run.
