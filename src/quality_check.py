"""Final gate: fail the run if a data rule is broken, before anything is uploaded."""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-date", required=True)
    batch = f"batch_date={parser.parse_args().batch_date}"

    spark = SparkSession.builder.appName("towersense-quality").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    sessions = spark.read.parquet(f"data/silver/sessions/{batch}")
    towers = spark.read.parquet(f"data/silver/towers/{batch}")
    complaints = spark.read.parquet(f"data/silver/complaints/{batch}")
    tagged = spark.read.schema("complaint_id string, category string").parquet(
        f"data/gold/complaints_tagged/{batch}")

    rows = sessions.count()
    checks = {
        "sessions not empty": rows > 0,
        "session_id unique": sessions.select("session_id").distinct().count() == rows,
        "no negative durations": sessions.filter("duration_seconds < 0").count() == 0,
        "all towers known": sessions.join(towers, "tower_id", "left_anti").count() == 0,
        "every complaint tagged": (
            tagged.filter(F.col("category").isNotNull()).count() == complaints.count()),
    }
    for name, passed in checks.items():
        print(f"{'PASS' if passed else 'FAIL'}: {name}")
    spark.stop()
    if not all(checks.values()):
        raise SystemExit("DATA QUALITY FAILED")


if __name__ == "__main__":
    main()