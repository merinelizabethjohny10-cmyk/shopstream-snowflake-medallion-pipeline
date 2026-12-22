"""
RoleRaise | ShopStream medallion pipeline (Airflow 3)

Simulate source drop -> wait for Snowpipe (Bronze) -> run Snowflake task graph
-> confirm graph succeeded -> Gold quality gate -> report row counts
"""

from __future__ import annotations

import csv
import io
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator,
    SQLExecuteQueryOperator,
)
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


BUCKET = "roleraise-shopstream-merin"
SNOWFLAKE_CONN = "snowflake_shopstream"
AWS_CONN = "aws_shopstream"

PRODUCTS = [
    ("P01", "Wireless Mouse", "Electronics", 799.00),
    ("P02", "USB-C Cable", "Electronics", 299.00),
    ("P03", "Running Shoes", "Footwear", 2499.00),
    ("P04", "Water Bottle", "Home", 349.00),
    ("P05", "Notebook Pack", "Stationery", 120.00),
    ("P06", "Desk Lamp", "Home", 1299.00),
]

CITIES = [
    ("Bengaluru", "KA"),
    ("Pune", "MH"),
    ("Chennai", "TN"),
    ("Delhi", "DL"),
    ("Hyderabad", "TS"),
    ("Kolkata", "WB"),
]

FIRST_NAMES = [
    "Aarav", "Diya", "Kabir", "Meera",
    "Rohan", "Ananya", "Ishaan", "Saanvi",
]

LAST_NAMES = [
    "Sharma", "Patel", "Singh", "Iyer",
    "Verma", "Reddy", "Das", "Nair",
]


@dag(
    dag_id="shopstream_medallion",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["roleraise", "snowflake", "medallion"],
)
def shopstream_medallion():

    @task
    def generate_and_upload() -> dict:
        """Generate customer CSV and orders JSONL files and upload to S3."""

        rng = random.Random()
        now = datetime.now(timezone.utc).replace(microsecond=0, tzinfo=None)

        tag = f"{now:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
        day = f"{now:%Y/%m/%d}"

        # Generate customer records
        buf = io.StringIO()
        writer = csv.writer(buf)

        writer.writerow([
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            "state",
            "signup_date",
            "updated_at",
        ])

        for n in rng.sample(range(2001, 2051), 8):
            first = rng.choice(FIRST_NAMES)
            last = rng.choice(LAST_NAMES)
            city, state = rng.choice(CITIES)

            writer.writerow([
                f"C{n}",
                first.lower(),
                last.lower(),
                f"{first}.{last}{n}@example.com",
                city.lower(),
                state.lower(),
                "2026-06-01",
                now.isoformat(sep=" "),
            ])

        # One deliberately invalid email for the data-quality check
        writer.writerow([
            "C9999",
            "bad",
            "row",
            "not-an-email",
            "pune",
            "mh",
            "2026-06-01",
            now.isoformat(sep=" "),
        ])

        # Generate order records
        lines = []

        for _ in range(20):
            items = [
                {
                    "product_id": pid,
                    "product_name": name,
                    "category": category,
                    "quantity": rng.randint(1, 3),
                    "unit_price": price,
                }
                for pid, name, category, price
                in rng.sample(PRODUCTS, rng.randint(1, 3))
            ]

            lines.append(json.dumps({
                "order_id": f"O-{uuid.uuid4().hex[:10].upper()}",
                "customer_id": f"C{rng.randint(2001, 2050)}",
                "order_ts": (
                    now - timedelta(minutes=rng.randint(0, 600))
                ).isoformat(),
                "status": rng.choice([
                    "PLACED",
                    "PLACED",
                    "SHIPPED",
                    "DELIVERED",
                    "CANCELLED",
                ]),
                "payment_method": rng.choice(["UPI", "CARD", "COD"]),
                "currency": "INR",
                "updated_at": now.isoformat(),
                "items": items,
            }))

        # One order with no items for the DQ reject check
        lines.append(json.dumps({
            "order_id": f"O-BAD-{tag}",
            "customer_id": "C2001",
            "order_ts": now.isoformat(),
            "status": "PLACED",
            "updated_at": now.isoformat(),
            "items": [],
        }))

        customers_key = (
            f"landing/customers/{day}/customers_{tag}.csv"
        )
        orders_key = (
            f"landing/orders/{day}/orders_{tag}.json"
        )

        s3 = S3Hook(aws_conn_id=AWS_CONN)

        s3.load_string(
            buf.getvalue(),
            key=customers_key,
            bucket_name=BUCKET,
            replace=True,
        )

        s3.load_string(
            "\n".join(lines) + "\n",
            key=orders_key,
            bucket_name=BUCKET,
            replace=True,
        )

        return {
            "customers_file": customers_key.rsplit("/", 1)[-1],
            "orders_file": orders_key.rsplit("/", 1)[-1],
        }

    files = generate_and_upload()

    # Wait until Snowpipe loads both files into Bronze
    wait_for_bronze = SqlSensor(
        task_id="wait_for_bronze",
        conn_id=SNOWFLAKE_CONN,
        sql="""
            SELECT IFF(COUNT(DISTINCT _source_file) = 2, 1, 0)
            FROM (
                SELECT _source_file
                FROM SHOPSTREAM_DB.BRONZE.CUSTOMERS_RAW
                WHERE ENDSWITH(
                    _source_file,
                    '{{ ti.xcom_pull(task_ids="generate_and_upload")["customers_file"] }}'
                )

                UNION ALL

                SELECT _source_file
                FROM SHOPSTREAM_DB.BRONZE.ORDERS_RAW
                WHERE ENDSWITH(
                    _source_file,
                    '{{ ti.xcom_pull(task_ids="generate_and_upload")["orders_file"] }}'
                )
            )
        """,
        poke_interval=30,
        timeout=15 * 60,
        mode="reschedule",
    )

    # Execute the Snowflake task graph
    run_task_graph = SQLExecuteQueryOperator(
        task_id="run_task_graph",
        conn_id=SNOWFLAKE_CONN,
        sql="EXECUTE TASK SHOPSTREAM_DB.GOLD.T00_ROOT AWAIT",
    )

    # Confirm that the task graph succeeded
    check_graph_succeeded = SQLCheckOperator(
        task_id="check_graph_succeeded",
        conn_id=SNOWFLAKE_CONN,
        sql="""

       SELECT COUNT(*) > 0
       FROM TABLE(
       SHOPSTREAM_DB.INFORMATION_SCHEMA.TASK_HISTORY(
       SCHEDULED_TIME_RANGE_START => DATEADD('hour', -24, CURRENT_TIMESTAMP()),
       RESULT_LIMIT => 1000
      )
    )
    WHERE NAME = 'T00_ROOT'
    AND STATE = 'SUCCEEDED' 
       """,
    )

    # dbt execution tasks
    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command="dbt seed --project-dir /opt/airflow/shopstream_dbt",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "dbt run --project-dir /opt/airflow/shopstream_dbt "
            "--exclude path:models/example"
        ),
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command="dbt snapshot --project-dir /opt/airflow/shopstream_dbt",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "dbt test --project-dir /opt/airflow/shopstream_dbt "
            "--exclude path:models/example "
            "--exclude test_name:relationships"
        ),
    )
    # Gold quality checks
    check_gold_quality = SQLCheckOperator(
        task_id="check_gold_quality",
        conn_id=SNOWFLAKE_CONN,
        sql="""
            SELECT
                (SELECT COUNT(*)
                 FROM SHOPSTREAM_DB.GOLD.DAILY_SALES) > 0
                    AS has_kpis,

                (SELECT COUNT(*)
                 FROM (
                    SELECT order_id, line_no
                    FROM SHOPSTREAM_DB.GOLD.FACT_ORDER_LINE
                    GROUP BY 1, 2
                    HAVING COUNT(*) > 1
                 )) = 0
                    AS no_duplicate_lines,

                (SELECT COUNT(*)
                 FROM SHOPSTREAM_DB.GOLD.FACT_ORDER_LINE
                 WHERE line_amount < 0) = 0
                    AS no_negative_amounts,

                (SELECT COUNT(*)
                 FROM SHOPSTREAM_DB.SILVER.ORDER_ITEMS)
                =
                (SELECT COUNT(*)
                 FROM SHOPSTREAM_DB.GOLD.FACT_ORDER_LINE)
                    AS silver_gold_reconciled
        """,
    )

    @task
    def report_counts() -> None:
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)

        rows = hook.get_records("""
            SELECT 'bronze.customers_raw', COUNT(*)
            FROM SHOPSTREAM_DB.BRONZE.CUSTOMERS_RAW

            UNION ALL

            SELECT 'bronze.orders_raw', COUNT(*)
            FROM SHOPSTREAM_DB.BRONZE.ORDERS_RAW

            UNION ALL

            SELECT 'silver.customers', COUNT(*)
            FROM SHOPSTREAM_DB.SILVER.CUSTOMERS

            UNION ALL

            SELECT 'silver.orders', COUNT(*)
            FROM SHOPSTREAM_DB.SILVER.ORDERS

            UNION ALL

            SELECT 'silver.dq_rejects', COUNT(*)
            FROM SHOPSTREAM_DB.SILVER.DQ_REJECTS

            UNION ALL

            SELECT 'gold.fact_order_line', COUNT(*)
            FROM SHOPSTREAM_DB.GOLD.FACT_ORDER_LINE

            UNION ALL

            SELECT 'gold.daily_sales', COUNT(*)
            FROM SHOPSTREAM_DB.GOLD.DAILY_SALES
        """)

        for table_name, row_count in rows:
            print(f"{table_name:<24}{row_count:>10,}")

    (
        files
        >> wait_for_bronze
        >> run_task_graph
        >> check_graph_succeeded
        >> dbt_seed
        >> dbt_run
        >> dbt_snapshot
        >> dbt_test
        >> check_gold_quality
        >> report_counts()
    )


shopstream_medallion()
