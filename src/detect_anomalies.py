"""Flag unusual towers with Spark MLlib and count the complaints linked to them."""
import argparse

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

FEATURES = ["drop_rate", "avg_signal_dbm"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-date", required=True)
    batch = f"batch_date={parser.parse_args().batch_date}"

    spark = SparkSession.builder.appName("towersense-anomalies").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    sessions = spark.read.parquet(f"data/silver/sessions/{batch}")

    # One row per tower
    towers = sessions.groupBy("tower_id").agg(
        F.count("*").alias("sessions"),
        F.avg("dropped").alias("drop_rate"),
        F.avg("signal_dbm").alias("avg_signal_dbm"),
    ).cache()

    # Scale first so signal (tens of dBm) does not outweigh drop rate (0 to 1)
    model = Pipeline(stages=[
        VectorAssembler(inputCols=FEATURES, outputCol="raw_features"),
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True),
        KMeans(k=2, seed=42),
    ]).fit(towers)
    clustered = model.transform(towers).select(
        "tower_id", "sessions", *FEATURES, "prediction")

    # A cluster is anomalous only if it is small AND drops more calls than usual
    total = towers.count()
    usual = sessions.agg(F.avg("dropped")).first()[0]
    groups = clustered.groupBy("prediction").agg(
        F.count("*").alias("n"), F.avg("drop_rate").alias("rate")).collect()
    odd = [g["prediction"] for g in groups
           if g["n"] < 0.1 * total and g["rate"] > 2 * usual]

    # Link a complaint to towers that customer used in the 3 hours before it
    complaints = spark.read.parquet(f"data/silver/complaints/{batch}")
    tags = spark.read.schema("complaint_id string, category string").parquet(
        f"data/gold/complaints_tagged/{batch}")
    network = tags.filter(F.col("category").isin(
        "dropped_calls", "slow_data", "no_signal"))
    linked = (
        complaints.join(network, "complaint_id")
        .join(sessions.select("subscriber_id", "tower_id", "start_time"),
              "subscriber_id")
        .filter(F.col("start_time").between(
            F.col("created_at") - F.expr("INTERVAL 3 HOURS"), F.col("created_at")))
        .groupBy("tower_id")
        .agg(F.countDistinct("complaint_id").alias("linked_complaints"))
    )

    health = (clustered.join(linked, "tower_id", "left")
              .fillna(0, ["linked_complaints"])
              .withColumn("is_anomaly", F.col("prediction").isin(odd))
              .drop("prediction")
              .withColumn("processed_at", F.current_timestamp()))
    health.coalesce(1).write.mode("overwrite").parquet(
        f"data/gold/tower_health/{batch}")

    alerts = health.filter("is_anomaly").drop("processed_at")
    alerts.coalesce(1).write.mode("overwrite").csv(
        f"data/gold/alerts/{batch}", header=True)
    print(f"ALERTS: {alerts.count()} anomalous towers of {total}")
    alerts.orderBy(F.desc("linked_complaints")).show(20)
    health.groupBy("is_anomaly").agg(F.avg("linked_complaints")).show()
    spark.stop()


if __name__ == "__main__":
    main()