import json
import math
from statistics import median

from pyspark.sql import functions as F

from common import LAKE, start_spark
from silver_to_gold import GROUP_COLUMNS


def group_key(row):
    return tuple(row[column] for column in GROUP_COLUMNS)


def read_groups(spark, root):
    rows = spark.read.parquet(str(root / "gold" / "avg_stats")).collect()
    groups = {group_key(row): row for row in rows}
    if len(groups) != len(rows):
        raise ValueError(f"Duplicate Gold group keys under {root}")
    return groups


def equal_measurement(left, right):
    if left is None or right is None:
        return left is right
    return math.isclose(left, right, rel_tol=0, abs_tol=1e-9)


def compare(spark):
    control = LAKE / "comparison" / "without_ranges"
    midpoint = read_groups(spark, LAKE)
    without = read_groups(spark, control)
    if midpoint.keys() != without.keys():
        raise ValueError("Different Gold groups across the two runs")

    mid_bio = spark.read.parquet(str(LAKE / "silver" / "athlete_bio")).select(
        "athlete_id", "sex", "country_noc", F.col("weight").alias("weight_midpoint")
    )
    control_bio = spark.read.parquet(str(control / "silver" / "athlete_bio")).select(
        "athlete_id", F.col("weight").alias("weight_without_range")
    )
    bio = mid_bio.join(control_bio, "athlete_id")
    bio_counts = bio.agg(F.count("weight_midpoint"), F.count("weight_without_range")).first()
    events = spark.read.parquet(str(LAKE / "silver" / "athlete_event_results")).select(
        "athlete_id", "sport", F.coalesce("medal", F.lit("No medal")).alias("medal")
    )
    sample_counts = {
        group_key(row): row
        for row in events.join(bio, "athlete_id").groupBy(*GROUP_COLUMNS).agg(
            F.count("weight_midpoint").alias("midpoint_n"),
            F.count("weight_without_range").alias("without_range_n"),
        ).collect()
    }
    if sample_counts.keys() != midpoint.keys():
        raise ValueError("Silver exposure counts do not match the Gold groups")

    changes = []
    for key, mid in midpoint.items():
        base = without[key]
        if not equal_measurement(mid.avg_height, base.avg_height):
            raise ValueError(f"Average height changed for {key}")
        if base.avg_weight is not None and not equal_measurement(mid.avg_weight, base.avg_weight):
            counts = sample_counts[key]
            changes.append({
                "group": dict(zip(GROUP_COLUMNS, key)),
                "without_kg": base.avg_weight,
                "midpoint_kg": mid.avg_weight,
                "delta_kg": mid.avg_weight - base.avg_weight,
                "without_n": counts.without_range_n,
                "midpoint_n": counts.midpoint_n,
            })
    changes.sort(key=lambda row: (-abs(row["delta_kg"]), str(row["group"])))
    midpoint_n = sum(row.midpoint_n for row in sample_counts.values())
    without_n = sum(row.without_range_n for row in sample_counts.values())
    return {
        "gold_groups": len(midpoint),
        "athletes_with_weight_midpoint": bio_counts[0],
        "athletes_with_weight_without_range": bio_counts[1],
        "events_with_weight_midpoint": midpoint_n,
        "events_with_weight_without_range": without_n,
        "groups_with_weight_midpoint": sum(row.avg_weight is not None for row in midpoint.values()),
        "groups_with_weight_without_range": sum(row.avg_weight is not None for row in without.values()),
        "groups_with_changed_weight": len(changes),
        "groups_with_higher_weight": sum(row["delta_kg"] > 0 for row in changes),
        "groups_with_lower_weight": sum(row["delta_kg"] < 0 for row in changes),
        "changed_groups_at_least_1kg": sum(abs(row["delta_kg"]) >= 1 - 1e-9 for row in changes),
        "median_abs_change_kg": median(abs(row["delta_kg"]) for row in changes) if changes else 0,
        "largest_changes": changes[:3],
    }


def main():
    spark = start_spark("Olympics-Compare-Weight-Ranges")
    try:
        print(f"WEIGHT_COMPARISON={json.dumps(compare(spark), ensure_ascii=False)}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
