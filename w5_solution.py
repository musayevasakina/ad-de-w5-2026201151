# w5_solution.py — Həftə 5: PySpark, skew və data lake (ID: 2026201151)
import os
import shutil
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

STUDENT_ID = "2026201151"
APP_NAME = f"w5_{STUDENT_ID}"
TRIPS_DIR = f"trips_{STUDENT_ID}"
ZONES_CSV = f"zones_{STUDENT_ID}.csv"
LAKE_DIR = f"data_lake_{STUDENT_ID}"


def main():
    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .master("local[*]")
        .config("spark.driver.memory", "6g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setJobDescription("addim 1 - hazirliq")

    trips = spark.read.parquet(TRIPS_DIR)
    zones = spark.read.option("header", "true").option("inferSchema", "true").csv(ZONES_CSV)

    total_rows = trips.count()
    print(f"Rows: {total_rows}, Partitions: {trips.rdd.getNumPartitions()}")

    trips_clean = (
        trips
        .filter(F.col("fare") > 0)
        .withColumn("payment", F.lower(F.trim(F.col("payment"))))
        .withColumn("trip_date", F.to_date("pickup_ts"))
    )

    joined = trips_clean.join(F.broadcast(zones), trips_clean.pickup_zone == zones.zone_id, "left")
    agg = joined.groupBy("district", "trip_date").agg(
        F.count("*").alias("trip_count"),
        F.round(F.sum("fare"), 2).alias("total_revenue"),
        F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
    )
    agg.explain("formatted")

    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    t0 = time.perf_counter()
    top_zones = trips_clean.groupBy("pickup_zone").count().orderBy(F.desc("count")).limit(5).collect()
    print(f"Skew groupBy: {time.perf_counter() - t0:.3f}s, top={top_zones[0]}")

    salted = trips_clean.withColumn("salt", (F.rand(seed=42) * 8).cast("int"))
    step1 = salted.groupBy("pickup_zone", "salt").agg(F.sum("fare").alias("p_fare"), F.count("*").alias("p_cnt"))
    step1.groupBy("pickup_zone").agg(F.sum("p_cnt").alias("cnt"), F.round(F.sum("p_fare"), 2).alias("fare")).count()

    if os.path.exists(LAKE_DIR):
        shutil.rmtree(LAKE_DIR)
    agg.write.mode("overwrite").partitionBy("trip_date").parquet(LAKE_DIR)

    input("ENTER basmazdan evvel Spark UI seklini cek...")
    spark.stop()


if __name__ == "__main__":
    main()
