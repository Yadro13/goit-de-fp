import os
from pathlib import Path

from pyspark.sql import SparkSession


TABLES = ("athlete_bio", "athlete_event_results")
WEIGHT_RANGES = os.environ.get("BATCH_WEIGHT_RANGES", "midpoint")
LAKE = Path(os.environ["BATCH_LAKE_ROOT"]) / {
    "midpoint": Path(),
    "null": Path("comparison/without_ranges"),
}[WEIGHT_RANGES]


def start_spark(name):
    spark = (
        SparkSession.builder.appName(name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def write_parquet(frame, layer, table):
    path = str(LAKE / layer / table)
    frame.write.mode("overwrite").parquet(path)
    saved = frame.sparkSession.read.parquet(path)
    print(f"{layer.upper()} {table}: {saved.count()} rows", flush=True)
    return saved


def show_events(frame, layer):
    print(f"--- {layer.upper()} athlete_event_results | df.show() ---", flush=True)
    frame.orderBy("athlete_id", "result_id", "edition_id").show(5, truncate=12)
