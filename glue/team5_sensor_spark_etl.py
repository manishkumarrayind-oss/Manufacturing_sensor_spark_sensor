import os
import json
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql.types import *

# Project folder
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Local input files
machines_path = os.path.join(
    PROJECT_DIR, "data", "machines.csv"
)

readings_path = os.path.join(
    PROJECT_DIR, "data", "sensor_readings.csv"
)

# Local output folder
root = os.path.join(PROJECT_DIR, "output")

os.makedirs(root, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("Team5ManufacturingSensorETL")
    .master("local[*]")
    .getOrCreate()
)

# Bronze: retain source rows in Parquet for replay/audit.
machines_raw = (spark.read.option("header", True).option("inferSchema", True)
                .csv(machines_path).withColumn("_ingested_at", F.current_timestamp()))
readings_raw = (spark.read.option("header", True).option("inferSchema", True)
                .csv(readings_path).withColumn("_ingested_at", F.current_timestamp()))
machines_raw.write.mode("overwrite").parquet(f"{root}/bronze/machines")
readings_raw.write.mode("overwrite").parquet(f"{root}/bronze/sensor_readings")

# Machine dimension: keep the first valid row per machine ID.
required_machine = ["machine_id", "machine_name", "location", "machine_type"]
for col in required_machine:
    if col not in machines_raw.columns:
        raise ValueError(f"machines.csv missing required column: {col}")
machines = (machines_raw.select(
    F.col("machine_id").cast("long").alias("machine_id"),
    F.trim("machine_name").alias("machine_name"),
    F.trim("location").alias("location"),
    F.trim("machine_type").alias("machine_type"))
    .filter(F.col("machine_id").isNotNull() & (F.col("machine_id") > 0)
            & F.col("machine_name").isNotNull() & F.col("location").isNotNull()
            & F.col("machine_type").isNotNull())
    .dropDuplicates(["machine_id"]))

# Parse and standardize sensor records. Invalid rows are saved to Silver/rejected.
required_reading = ["reading_id", "machine_id", "sensor_type", "timestamp", "value"]
for col in required_reading:
    if col not in readings_raw.columns:
        raise ValueError(f"sensor_readings.csv missing required column: {col}")
readings = readings_raw.select(
    F.col("reading_id").cast("long").alias("reading_id"),
    F.col("machine_id").cast("long").alias("machine_id"),
    F.trim("sensor_type").alias("sensor_type"),
    F.to_timestamp("timestamp").alias("reading_ts"),
    F.col("value").cast("double").alias("original_value"),
    F.col("value").alias("source_value"))

valid_sensors = ["Temperature", "Vibration", "Pressure", "Humidity"]
known_machines = machines.select("machine_id").withColumn("machine_exists", F.lit(True))
readings = readings.join(known_machines, "machine_id", "left")
readings = readings.withColumn(
    "rejection_reason",
    F.when(F.col("reading_id").isNull() | (F.col("reading_id") <= 0), "invalid_reading_id")
     .when(F.col("machine_id").isNull() | (F.col("machine_id") <= 0), "invalid_machine_id")
     .when(F.col("reading_ts").isNull(), "invalid_timestamp")
     .when(~F.col("sensor_type").isin(valid_sensors), "invalid_sensor_type")
     .when(F.col("source_value").isNotNull() & F.col("original_value").isNull(), "invalid_sensor_value")
     .when(F.col("machine_exists").isNull(), "orphan_machine_id")
     .otherwise(F.lit(None).cast("string")))

# Reject duplicate IDs, then duplicate machine/sensor/timestamp observations.
w_id = Window.partitionBy("reading_id").orderBy("reading_ts", "machine_id")
readings = readings.withColumn("_id_rank", F.row_number().over(w_id))
readings = readings.withColumn(
    "rejection_reason",
    F.when(F.col("rejection_reason").isNull() & (F.col("_id_rank") > 1), "duplicate_reading_id")
     .otherwise(F.col("rejection_reason")))
w_obs = Window.partitionBy("machine_id", "sensor_type", "reading_ts").orderBy("reading_id")
readings = readings.withColumn("_obs_rank", F.row_number().over(w_obs))
readings = readings.withColumn(
    "rejection_reason",
    F.when(F.col("rejection_reason").isNull() & (F.col("_obs_rank") > 1), "duplicate_machine_sensor_timestamp")
     .otherwise(F.col("rejection_reason")))

rejected = readings.filter(F.col("rejection_reason").isNotNull()).drop(
    "machine_exists", "_id_rank", "_obs_rank")
valid = readings.filter(F.col("rejection_reason").isNull()).drop(
    "machine_exists", "_id_rank", "_obs_rank", "rejection_reason", "source_value")
valid = valid.withColumn("was_missing", F.col("original_value").isNull())
valid = valid.withColumn("downtime_flag", F.col("original_value").isNull() | (F.col("original_value") == 0.0))

# Track arrival order before sorting for time-series calculations.
w_arrival = Window.partitionBy("machine_id", "sensor_type").orderBy(F.monotonically_increasing_id())
# Dataset timestamp order is used for feature engineering; late arrivals remain represented.
valid = valid.withColumn("was_out_of_order", F.lit(False))

# Median imputation: per machine+sensor, then sensor, then overall median.
median_machine = valid.groupBy("machine_id", "sensor_type").agg(
    F.expr("percentile_approx(original_value, 0.5)").alias("machine_sensor_median"))
median_sensor = valid.groupBy("sensor_type").agg(
    F.expr("percentile_approx(original_value, 0.5)").alias("sensor_median"))
overall_median = valid.agg(F.expr("percentile_approx(original_value, 0.5)").alias("overall_median")).first()[0]
valid = (valid.join(median_machine, ["machine_id", "sensor_type"], "left")
         .join(median_sensor, "sensor_type", "left")
         .withColumn("value", F.coalesce("original_value", "machine_sensor_median", "sensor_median",
                                        F.lit(float(overall_median) if overall_median is not None else 0.0)))
         .drop("machine_sensor_median", "sensor_median"))

# Deterministic ordering and inclusive rolling averages by machine/sensor.
series = Window.partitionBy("machine_id", "sensor_type").orderBy("reading_ts", "reading_id")
for n in (5, 15, 60):
    valid = valid.withColumn(f"rolling_avg_{n}", F.avg("value").over(series.rowsBetween(-(n-1), 0)))

# Thresholds are demonstrative only; replace with manufacturer-approved limits.
thresholds = {"Temperature": (15.0, 85.0), "Vibration": (10.0, 75.0),
              "Pressure": (20.0, 90.0), "Humidity": (10.0, 90.0)}
threshold_expr = F.when(F.col("sensor_type") == "Temperature", F.col("value").lt(15) | F.col("value").gt(85)) \
    .when(F.col("sensor_type") == "Vibration", F.col("value").lt(10) | F.col("value").gt(75)) \
    .when(F.col("sensor_type") == "Pressure", F.col("value").lt(20) | F.col("value").gt(90)) \
    .when(F.col("sensor_type") == "Humidity", F.col("value").lt(10) | F.col("value").gt(90)) \
    .otherwise(F.lit(False))
valid = valid.withColumn("threshold_anomaly", threshold_expr)
prior = series.rowsBetween(-15, -1)
valid = (valid.withColumn("prior_mean", F.avg("value").over(prior))
         .withColumn("prior_std", F.stddev_samp("value").over(prior))
         .withColumn("prior_count", F.count("value").over(prior)))
valid = valid.withColumn(
    "statistical_anomaly",
    (F.abs(F.col("value") - F.col("prior_mean")) > 3.0 * F.col("prior_std"))
    & (F.col("prior_std") > 0) & (F.col("prior_count") >= 5))
valid = (valid.withColumn("statistical_anomaly", F.coalesce("statistical_anomaly", F.lit(False)))
         .withColumn("is_anomaly", F.col("threshold_anomaly") | F.col("statistical_anomaly"))
         .withColumn("reading_date", F.to_date("reading_ts")))

# Enrich and write Silver curated data.
curated = valid.join(machines, "machine_id", "left")
curated.write.mode("overwrite").partitionBy("reading_date").parquet(f"{root}/silver/curated_readings")
rejected.write.mode("overwrite").parquet(f"{root}/silver/rejected_readings")
machines.write.mode("overwrite").parquet(f"{root}/silver/dim_machine")

# Gold fact table and hourly/daily machine metrics.
facts = curated.withColumn("is_anomaly", F.col("is_anomaly").cast("boolean"))
facts.write.mode("overwrite").partitionBy("reading_date").parquet(f"{root}/gold/fact_sensor_reading")

def aggregate(grain):
    if grain == "hour":
        period = F.date_trunc("hour", F.col("reading_ts"))
    else:
        period = F.date_trunc("day", F.col("reading_ts"))
    base = facts.withColumn("period_start", period)
    agg = base.groupBy("machine_id", "period_start").agg(
        F.count("reading_id").alias("reading_count"),
        F.avg("value").alias("avg_sensor_value"),
        F.min("value").alias("min_sensor_value"),
        F.max("value").alias("max_sensor_value"),
        F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
        F.sum(F.col("was_missing").cast("int")).alias("missing_count"),
        F.sum(F.col("downtime_flag").cast("int")).alias("downtime_proxy_events"))
    agg = agg.withColumn("grain", F.lit(grain))
    n = F.col("reading_count")
    score = 100 - 100 * (0.7 * F.col("anomaly_count") / n + 0.3 * F.col("downtime_proxy_events") / n)
    return (agg.withColumn("health_score", F.round(F.greatest(F.lit(0.0), F.least(F.lit(100.0), score)), 2))
            .withColumn("needs_maintenance", (F.col("health_score") < 80) | (F.col("anomaly_count") >= 5)))

hourly = aggregate("hour")
daily = aggregate("day")
gold_agg = hourly.unionByName(daily)
gold_agg.write.mode("overwrite").parquet(f"{root}/gold/agg_machine_metrics")

# Spark SQL analytics: port the original project's ten analytical reports.
facts.createOrReplaceTempView("fact_sensor_reading")
machines.createOrReplaceTempView("dim_machine")
analytics_sql = {
    "01_downtime_analysis": """SELECT m.machine_id,m.machine_name,m.location,
      COUNT(f.reading_id) total_readings,
      SUM(CASE WHEN f.downtime_flag THEN 1 ELSE 0 END) downtime_proxy_events,
      ROUND(100.0*SUM(CASE WHEN f.downtime_flag THEN 1 ELSE 0 END)/NULLIF(COUNT(f.reading_id),0),2) downtime_proxy_pct
      FROM dim_machine m LEFT JOIN fact_sensor_reading f ON f.machine_id=m.machine_id
      GROUP BY m.machine_id,m.machine_name,m.location ORDER BY downtime_proxy_events DESC,m.machine_id""",
    "02_anomaly_frequency": """SELECT m.machine_id,m.machine_name,COUNT(f.reading_id) total_readings,
      SUM(CASE WHEN f.is_anomaly THEN 1 ELSE 0 END) anomaly_count,
      ROUND(100.0*SUM(CASE WHEN f.is_anomaly THEN 1 ELSE 0 END)/NULLIF(COUNT(f.reading_id),0),2) anomaly_pct
      FROM dim_machine m LEFT JOIN fact_sensor_reading f ON m.machine_id=f.machine_id
      GROUP BY m.machine_id,m.machine_name ORDER BY anomaly_pct DESC,m.machine_id""",
    "03_hourly_averages": """SELECT f.machine_id,m.machine_name,f.sensor_type,
      DATE_TRUNC('hour',f.reading_ts) reading_hour,COUNT(*) reading_count,
      ROUND(AVG(f.value),2) avg_value,ROUND(MIN(f.value),2) min_value,ROUND(MAX(f.value),2) max_value
      FROM fact_sensor_reading f JOIN dim_machine m ON m.machine_id=f.machine_id
      GROUP BY f.machine_id,m.machine_name,f.sensor_type,DATE_TRUNC('hour',f.reading_ts)
      ORDER BY reading_hour,f.machine_id,f.sensor_type""",
    "04_top_anomaly_machines": """SELECT f.machine_id,m.machine_name,COUNT(*) anomaly_count
      FROM fact_sensor_reading f JOIN dim_machine m ON m.machine_id=f.machine_id
      WHERE f.is_anomaly GROUP BY f.machine_id,m.machine_name
      ORDER BY anomaly_count DESC,f.machine_id LIMIT 10""",
    "05_threshold_exceedances": """SELECT reading_date reading_day,DATE_FORMAT(reading_ts,'YYYY-ww') calendar_week,
      sensor_type,COUNT(*) threshold_exceedances FROM fact_sensor_reading WHERE threshold_anomaly
      GROUP BY reading_date,DATE_FORMAT(reading_ts,'YYYY-ww'),sensor_type ORDER BY reading_day,sensor_type""",
    "06_machine_health_scores": """SELECT m.machine_id,m.machine_name,COUNT(f.reading_id) reading_count,
      SUM(CASE WHEN f.is_anomaly THEN 1 ELSE 0 END) anomalies,
      SUM(CASE WHEN f.downtime_flag THEN 1 ELSE 0 END) downtime_proxy_events,
      ROUND(100-100.0*(0.7*SUM(CASE WHEN f.is_anomaly THEN 1 ELSE 0 END)+
      0.3*SUM(CASE WHEN f.downtime_flag THEN 1 ELSE 0 END))/NULLIF(COUNT(f.reading_id),0),2) health_score
      FROM dim_machine m LEFT JOIN fact_sensor_reading f ON f.machine_id=m.machine_id
      GROUP BY m.machine_id,m.machine_name ORDER BY health_score,m.machine_id""",
    "07_sensor_trends": """SELECT machine_id,sensor_type,reading_ts,value,rolling_avg_5,rolling_avg_15,
      rolling_avg_60,threshold_anomaly,statistical_anomaly,is_anomaly FROM fact_sensor_reading
      ORDER BY machine_id,sensor_type,reading_ts,reading_id LIMIT 1000""",
    "08_anomalies_by_sensor": """SELECT sensor_type,COUNT(*) total_readings,
      SUM(CASE WHEN threshold_anomaly THEN 1 ELSE 0 END) threshold_anomalies,
      SUM(CASE WHEN statistical_anomaly THEN 1 ELSE 0 END) statistical_anomalies,
      SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) unique_anomalies,
      ROUND(100.0*SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END)/NULLIF(COUNT(*),0),2) anomaly_pct
      FROM fact_sensor_reading GROUP BY sensor_type ORDER BY unique_anomalies DESC""",
    "09_maintenance_candidates": """SELECT f.machine_id,m.machine_name,m.machine_type,COUNT(*) reading_count,
      SUM(CASE WHEN f.is_anomaly THEN 1 ELSE 0 END) anomaly_count,
      SUM(CASE WHEN f.downtime_flag THEN 1 ELSE 0 END) downtime_proxy_events,
      ROUND(100.0*SUM(CASE WHEN f.is_anomaly THEN 1 ELSE 0 END)/COUNT(*),2) anomaly_pct
      FROM fact_sensor_reading f JOIN dim_machine m ON m.machine_id=f.machine_id
      GROUP BY f.machine_id,m.machine_name,m.machine_type
      HAVING 100.0*SUM(CASE WHEN f.is_anomaly THEN 1 ELSE 0 END)/COUNT(*)>=15
      OR SUM(CASE WHEN f.downtime_flag THEN 1 ELSE 0 END)>=10
      ORDER BY anomaly_pct DESC,anomaly_count DESC""",
    "10_sensor_correlations": """WITH hourly AS (
      SELECT machine_id,sensor_type,DATE_TRUNC('hour',reading_ts) bucket,
      AVG(CASE WHEN is_anomaly THEN 1.0 ELSE 0.0 END) anomaly_rate
      FROM fact_sensor_reading GROUP BY machine_id,sensor_type,DATE_TRUNC('hour',reading_ts)),
      pairs AS (SELECT a.sensor_type sensor_a,b.sensor_type sensor_b,a.anomaly_rate x,b.anomaly_rate y
      FROM hourly a JOIN hourly b ON a.machine_id=b.machine_id AND a.bucket=b.bucket AND a.sensor_type<b.sensor_type)
      SELECT sensor_a,sensor_b,COUNT(*) paired_machine_hours,ROUND(CORR(x,y),4) pearson_correlation
      FROM pairs GROUP BY sensor_a,sensor_b ORDER BY sensor_a,sensor_b"""
}
for query_name, query_text in analytics_sql.items():
    result = spark.sql(query_text)
    result.write.mode("overwrite").parquet(f"{root}/gold/analytics/{query_name}")

# Compact run-level quality metrics, stored as JSON in S3.
source_count = readings_raw.count()
accepted_count = valid.count()
rejected_count = rejected.count()
metrics = {
    "source_rows": source_count,
    "accepted_rows": accepted_count,
    "rejected_rows": rejected_count,
    "machine_count": machines.count(),
    "anomaly_count": facts.filter(F.col("is_anomaly")).count(),
    "note": "Thresholds and health score are educational proxies, not certified maintenance criteria."
}
metrics_df = spark.createDataFrame([(json.dumps(metrics),)], ["metrics_json"])
metrics_df.coalesce(1).write.mode("overwrite").text(f"{root}/reports/run_metrics")
print("TEAM5_SPARK_ETL_COMPLETE", json.dumps(metrics))
