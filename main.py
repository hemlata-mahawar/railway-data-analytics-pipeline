from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# =========================
# Initialize Spark
# =========================
spark = SparkSession.builder.appName("RailwayAnalysis").getOrCreate()

# =========================
# GCS Paths
# =========================
input_path = "gs://ibd-oppe01/sample.csv"
output_path = "gs://ibd-oppe01/output"

# =========================
# Load Dataset
# =========================
df = spark.read.option("header", True).option("inferSchema", True).csv(input_path)

# =========================
# Normalize Column Names
# =========================
df = df.toDF(*[c.strip().lower().replace(" ", "_") for c in df.columns])

# =========================
# Data Cleaning
# =========================
df = df.dropna(subset=["station_name", "arrival_time", "departure_time", "train_no"])

# Remove dummy rows
df = df.filter(
    (col("arrival_time") != "00:00:00") &
    (col("departure_time") != "00:00:00")
)

# =========================
# Convert Time Columns
# =========================
df = df.withColumn("arrival_ts", to_timestamp("arrival_time", "HH:mm:ss")) \
       .withColumn("departure_ts", to_timestamp("departure_time", "HH:mm:ss"))

# Remove malformed timestamps
df = df.filter(col("arrival_ts").isNotNull() & col("departure_ts").isNotNull())

# =========================
# Handle Midnight Crossing
# =========================
df = df.withColumn(
    "departure_ts",
    when(col("departure_ts") < col("arrival_ts"),
         col("departure_ts") + expr("INTERVAL 1 DAY"))
    .otherwise(col("departure_ts"))
)

# =========================
# Stop Duration (minutes)
# =========================
df = df.withColumn(
    "stop_duration",
    (unix_timestamp("departure_ts") - unix_timestamp("arrival_ts")) / 60
)

# Remove negative durations (bad data)
df = df.filter(col("stop_duration") >= 0)

# =========================
# SECTION A - Station Statistics
# =========================
station_stats = df.groupBy("station_name").agg(
    min("stop_duration").alias("min_stop"),
    max("stop_duration").alias("max_stop"),
    avg("stop_duration").alias("avg_stop"),
    expr("percentile_approx(stop_duration, 0.9)").alias("p90_stop"),
    count("*").alias("total_trains")
)

# Top 5 stations
top5_stations = station_stats.orderBy(desc("total_trains")).limit(5)

# =========================
# SECTION B - Station Load
# =========================
station_load = df.groupBy("station_name").agg(
    sum("stop_duration").alias("total_stop_duration"),
    avg("stop_duration").alias("avg_stop_duration"),
    max("stop_duration").alias("max_stop_duration")
)

# Outlier stations
outlier_stations = station_load.filter(
    col("max_stop_duration") > 3 * col("avg_stop_duration")
)

# =========================
# SECTION B - Sliding Window
# =========================
# Get one top station safely
top_station_name = top5_stations.select("station_name").first()[0]

top_station_df = df.filter(col("station_name") == top_station_name)

windowed = top_station_df.groupBy(
    window("arrival_ts", "2 hours", "1 minute")
).agg(count("*").alias("train_count"))

max_window = windowed.orderBy(desc("train_count")).limit(1)

max_window_flat = max_window.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("train_count")
)

# =========================
# FINAL OUTPUT (IMPORTANT)
# =========================
# This is the file Cloud Function will use
final_output = station_stats.coalesce(1)

final_output.write.mode("overwrite").option("header", True).csv(
    f"{output_path}/station_summary"
)

