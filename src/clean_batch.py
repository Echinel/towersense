"""Clean one TowerSense batch: raw CSV -> silver Parquet plus quarantine."""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Explicit schemas: Spark must not guess our data types
SCHEMAS = {
    "towers": "tower_id string, province string, city string, suburb string, "
              "technology string",
    "subscribers": "subscriber_id string, province string, plan_type string, "
                   "signup_date date",
    "sessions": "session_id string, subscriber_id string, tower_id string, "
                "start_time timestamp, duration_seconds int, data_mb double, "
                "signal_dbm int, dropped int",
    "complaints": "complaint_id string, subscriber_id string, "
                  "created_at timestamp, complaint_text string",
}


def read_raw(spark, batch_date, table):
    path = f"data/raw/batch_date={batch_date}/{table}.csv"
    df = spark.read.csv(path, header=True, schema=SCHEMAS[table],
                        enforceSchema=False, mode="FAILFAST")
    # Audit columns: where each row came from and when we processed it
    return (df.withColumn("source_file", F.lit(path))
              .withColumn("processed_at", F.current_timestamp()))


def write(df, layer, table, batch_date):
    # Overwrite only this batch's folder, so reruns never add duplicates
    df.write.mode("overwrite").parquet(f"data/{layer}/{table}/batch_date={batch_date}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-date", required=True)
    batch_date = parser.parse_args().batch_date

    spark = SparkSession.builder.appName("towersense-clean").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    keys = {"towers": "tower_id", "subscribers": "subscriber_id",
            "complaints": "complaint_id"}
    for table, key in keys.items():
        df = read_raw(spark, batch_date, table).dropDuplicates([key])
        write(df, "silver", table, batch_date)

    raw = read_raw(spark, batch_date, "sessions")
    unique = raw.dropDuplicates(["session_id"])

    towers = read_raw(spark, batch_date, "towers").select(
        "tower_id", F.lit(True).alias("known_tower"))
    checked = (
        unique.join(F.broadcast(towers), "tower_id", "left")
        .withColumn(
            "reject_reason",
            F.when(F.col("duration_seconds") < 0, "negative_duration")
             .when(F.col("known_tower").isNull(), "unknown_tower"))
        .drop("known_tower")
    )

    good = (checked.filter(F.col("reject_reason").isNull())
            .drop("reject_reason")
            .withColumn("signal_missing", F.col("signal_dbm").isNull()))
    bad = checked.filter(F.col("reject_reason").isNotNull())

    write(good, "silver", "sessions", batch_date)
    write(bad, "quarantine", "sessions", batch_date)

    # Data-quality check: every input row must be accounted for
    raw_count = raw.count()
    unique_count = unique.count()
    good_count = spark.read.parquet(
        f"data/silver/sessions/batch_date={batch_date}").count()
    bad_df = spark.read.parquet(
        f"data/quarantine/sessions/batch_date={batch_date}")
    bad_count = bad_df.count()

    print(f"raw rows:        {raw_count:,}")
    print(f"duplicates:      {raw_count - unique_count:,}")
    print(f"quarantined:     {bad_count:,}")
    print(f"clean rows:      {good_count:,}")
    bad_df.groupBy("reject_reason").count().show()

    if good_count == 0 or good_count + bad_count != unique_count:
        raise SystemExit("DATA QUALITY FAILED: row counts do not reconcile")
    print("DATA QUALITY PASSED")
    spark.stop()


if __name__ == "__main__":
    main()