from pyspark.sql import functions as F

from common import LAKE, start_spark, write_parquet


GROUP_COLUMNS = ("sport", "medal", "sex", "country_noc")


def main():
    spark = start_spark("Olympics-Silver-to-Gold")
    try:
        # Етап 3. Країну беру з біографії й об'єдную обидві Silver-таблиці за athlete_id.
        bio = spark.read.parquet(str(LAKE / "silver" / "athlete_bio")).select(
            "athlete_id", "sex", "country_noc", "height", "weight"
        )
        events = spark.read.parquet(str(LAKE / "silver" / "athlete_event_results")).select(
            "athlete_id", "sport", "medal"
        )
        stats = (
            events.join(bio, "athlete_id")
            .withColumn("medal", F.coalesce(F.col("medal"), F.lit("No medal")))
            .groupBy(*GROUP_COLUMNS)
            .agg(F.avg("height").alias("avg_height"), F.avg("weight").alias("avg_weight"))
            .withColumn("timestamp", F.current_timestamp())
        )
        saved = write_parquet(stats, "gold", "avg_stats")
        print("--- GOLD avg_stats | df.show() ---", flush=True)
        saved.orderBy(*GROUP_COLUMNS).show(5, truncate=24)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
