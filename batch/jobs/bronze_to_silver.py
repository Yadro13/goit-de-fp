import re

from pyspark.sql import functions as F, types as T

from common import LAKE, TABLES, WEIGHT_RANGES, show_events, start_spark, write_parquet


TEXT_CLEANER = re.compile(r"""[^a-zA-Z0-9,."']""")
NUMBER = r"[0-9]+(?:[.][0-9]+)?"
WEIGHT_RANGE = rf"(?U)^({NUMBER})\s*[-–—]\s*({NUMBER})$"


def clean_text(text):
    if text is not None:
        return TEXT_CLEANER.sub("", text)
    return None


def trim_whitespace(column):
    return F.regexp_replace(column, r"(?U)^\s+|\s+$", "")


def as_number(column):
    value = column.try_cast("double")
    return F.when(F.abs(value) < float("inf"), value)


def parse_measurements(bio):
    # Парсю виміри до очищення тексту, щоб "58-60" стало 59, а не 5860.
    weight = trim_whitespace("weight")
    weight_number = as_number(weight)
    if WEIGHT_RANGES == "midpoint":
        low = F.regexp_extract(weight, WEIGHT_RANGE, 1).try_cast("double")
        high = F.regexp_extract(weight, WEIGHT_RANGE, 2).try_cast("double")
        weight_number = F.when(low.isNotNull() & high.isNotNull(), (low + high) / 2).otherwise(weight_number)
    return (
        bio.withColumn("height", as_number(trim_whitespace("height")))
        .withColumn("weight", weight_number)
    )


def main():
    spark = start_spark("Olympics-Bronze-to-Silver")
    clean = F.udf(clean_text, T.StringType())
    try:
        for table in TABLES:
            frame = spark.read.parquet(str(LAKE / "bronze" / table))
            if table == "athlete_bio":
                frame = parse_measurements(frame)

            # Етап 2. Застосовую UDF курсу до всіх текстових колонок і видаляю дублікати.
            frame = frame.select(
                *(
                    clean(F.col(field.name)).alias(field.name)
                    if isinstance(field.dataType, T.StringType)
                    else F.col(field.name)
                    for field in frame.schema.fields
                )
            ).dropDuplicates()
            saved = write_parquet(frame, "silver", table)
            if table == "athlete_event_results":
                show_events(saved, "silver")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
