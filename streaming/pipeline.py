import argparse
import os

from pyspark.sql import SparkSession, functions as F, types as T


SOURCE_TOPIC = "athlete_event_results"
OUTPUT_TOPIC = "athlete_medal_stats"
OUTPUT_TABLE = "streaming_avg_stats"
GROUP_FIELDS = ("sport", "medal", "sex", "country_noc")
EVENT_SCHEMA = T.StructType(
    [
        T.StructField("edition", T.StringType()),
        T.StructField("edition_id", T.LongType()),
        T.StructField("country_noc", T.StringType()),
        T.StructField("sport", T.StringType()),
        T.StructField("event", T.StringType()),
        T.StructField("result_id", T.LongType()),
        T.StructField("athlete", T.StringType()),
        T.StructField("athlete_id", T.LongType()),
        T.StructField("pos", T.StringType()),
        T.StructField("medal", T.StringType()),
        T.StructField("isTeamSport", T.StringType()),
    ]
)


def jdbc_options():
    return {
        "url": os.environ["MYSQL_URL"],
        "user": os.environ["MYSQL_USER"],
        "password": os.environ["MYSQL_PASSWORD"],
        "driver": "com.mysql.cj.jdbc.Driver",
    }


def read_mysql(spark, table):
    return spark.read.format("jdbc").options(**jdbc_options()).option("dbtable", table).load()


def write_kafka(rows, topic):
    (
        rows.write.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        .option("topic", topic)
        .save()
    )


def publish_events(spark):
    # Етап 3. Зчитую результати з MySQL і публікую кожен рядок у Kafka як JSON.
    rows = read_mysql(spark, "athlete_event_results")
    messages = rows.select(
        F.col("athlete_id").cast("string").alias("key"),
        F.to_json(F.struct(*rows.columns), {"ignoreNullFields": "false"}).alias("value"),
    )
    write_kafka(messages, SOURCE_TOPIC)
    print(f"Published MySQL events to Kafka topic {SOURCE_TOPIC}", flush=True)


def read_bio(spark):
    # Етап 1. Зчитую біографії атлетів із MySQL через JDBC.
    bio = read_mysql(spark, "athlete_bio")
    # Етап 2. Залишаю рядки, де зріст і вага мають скінченні числові значення.
    return bio.select(
        "athlete_id",
        "sex",
        "country_noc",
        F.regexp_replace("height", r"(?U)^\s+|\s+$", "").try_cast("double").alias("height"),
        F.regexp_replace("weight", r"(?U)^\s+|\s+$", "").try_cast("double").alias("weight"),
    ).where(
        (F.abs(F.col("height")) < float("inf"))
        & (F.abs(F.col("weight")) < float("inf"))
    )


def read_events(spark, max_offsets):
    # Етап 3. Читаю Kafka як потік і розкладаю JSON на окремі колонки.
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        .option("subscribe", SOURCE_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .load()
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
    )


def fan_out(batch_df, batch_id):
    rows = batch_df.withColumn("batch_id", F.lit(batch_id).cast("long"))
    # Етап 6а. Публікую змінені агрегати у вихідний Kafka-топік.
    write_kafka(
        rows.select(
            F.to_json(F.struct(*GROUP_FIELDS)).alias("key"),
            F.to_json(F.struct(*rows.columns)).alias("value"),
        ),
        OUTPUT_TOPIC,
    )
    # Етап 6б. Записую ті самі агрегати в окрему таблицю MySQL.
    (
        rows.write.format("jdbc").options(**jdbc_options())
        .option("dbtable", OUTPUT_TABLE)
        .mode("append")
        .save()
    )
    print(f"Batch {batch_id}: Kafka {OUTPUT_TOPIC}, MySQL {OUTPUT_TABLE}", flush=True)


def stream_stats(spark, max_offsets, available_now):
    bio = read_bio(spark)
    events = read_events(spark, max_offsets)

    # Етап 4. З'єдную потік зі статичним довідником за athlete_id.
    # Для country_noc беру код із біографії атлета.
    enriched = events.select("athlete_id", "sport", "medal").join(bio, "athlete_id", "inner")

    # Етап 5. Рахую накопичувальні середні за чотирма полями та додаю час розрахунку.
    stats = (
        enriched.withColumn("medal", F.coalesce(F.col("medal"), F.lit("No medal")))
        .groupBy(*GROUP_FIELDS)
        .agg(
            F.avg("height").alias("avg_height"),
            F.avg("weight").alias("avg_weight"),
            F.count("*").alias("event_count"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )

    writer = (
        stats.writeStream.outputMode("update")
        .option("checkpointLocation", os.environ["SPARK_CHECKPOINT"])
        .foreachBatch(fan_out)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="5 seconds")

    query = writer.start()
    query.awaitTermination()
    for progress in query.recentProgress:
        print(
            f"Spark batch {progress['batchId']}: "
            f"{progress['numInputRows']} input rows",
            flush=True,
        )


def main():
    parser = argparse.ArgumentParser(description="Olympic results from MySQL through Kafka and Spark")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("publish", help="Publish the source MySQL rows to Kafka once")
    run = commands.add_parser("run", help="Read Kafka and maintain grouped averages")
    run.add_argument("--max-offsets", type=int, default=50_000)
    run.add_argument("--available-now", action="store_true", help="Process the current backlog and stop")
    args = parser.parse_args()
    if args.command == "run" and args.max_offsets <= 0:
        parser.error("--max-offsets must be positive")

    spark = SparkSession.builder.appName(f"OlympicStreaming-{args.command}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.command == "publish":
            publish_events(spark)
        else:
            stream_stats(spark, args.max_offsets, args.available_now)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
