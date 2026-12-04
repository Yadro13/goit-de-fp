from datetime import datetime, timezone

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Param


with DAG(
    dag_id="olympic_batch_lake",
    description="Build the Olympic Bronze, Silver, and Gold Parquet tables.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"weight_ranges": Param("midpoint", type="string", enum=["midpoint", "null"])},
    tags=["goit", "spark"],
) as dag:
    # Етап 4. Airflow послідовно запускає три окремі Spark jobs.
    landing_to_bronze, bronze_to_silver, silver_to_gold = [
        SparkSubmitOperator(
            task_id=stage,
            application=f"/opt/airflow/jobs/{stage}.py",
            conn_id="spark_default",
            name=stage,
            driver_memory="2g",
            env_vars={"BATCH_WEIGHT_RANGES": "{{ params.weight_ranges }}"},
            conf={"spark.sql.shuffle.partitions": "4", "spark.ui.enabled": "false"},
        )
        for stage in ("landing_to_bronze", "bronze_to_silver", "silver_to_gold")
    ]
    landing_to_bronze >> bronze_to_silver >> silver_to_gold
