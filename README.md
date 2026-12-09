# Team 5 Manufacturing Sensor ETL — PySpark + AWS Glue + S3

This is a Spark-based conversion of the uploaded Team 5 manufacturing sensor ETL project. The ETL uses **PySpark DataFrames and Spark SQL functions**; it does not use pandas, NumPy, SQLAlchemy, Docker, or a locally installed Java runtime.

AWS Glue supplies Spark and Java in its managed runtime. This is a cloud project, so an AWS account, S3 bucket, and Glue permissions are required. AWS services can incur charges; check pricing and stop/disable resources when finished.

## Project layout

```text
Team5_Manufacturing_Sensor_Spark/
├── data/
│   ├── machines.csv
│   └── sensor_readings.csv
├── glue/
│   └── team5_sensor_spark_etl.py
└── README.md
```

## Data layers

- **Bronze:** original machine and sensor CSV rows saved as Parquet in S3.
- **Silver:** cleaned and validated readings, rejected records, machine dimension, imputed values, rolling features, anomaly flags.
- **Gold:** enriched fact readings and hourly/daily machine metrics with a heuristic health score.
- **Gold analytics:** the original ten reports are ported to Spark SQL and written as Parquet datasets.
- **Reports:** run-level counts written to S3.

The threshold ranges are the same demonstration ranges from the source project, not manufacturer-certified operating limits. The downtime indicator and health score are proxies, not proof of actual machine failure.

## AWS Glue setup — no local Docker or Java

### 1. Create an S3 bucket

In the AWS Console, open **S3 → Create bucket**. Use a globally unique bucket name, for example `yourname-team5-sensor-data`. Keep Block Public Access enabled.

### 2. Upload input CSVs

Create the folder/prefix `team5/input/` in the bucket and upload:

- `data/machines.csv`
- `data/sensor_readings.csv`

The final object paths should be:

```text
s3://YOUR_BUCKET/team5/input/machines.csv
s3://YOUR_BUCKET/team5/input/sensor_readings.csv
```

### 3. Create an AWS Glue IAM role

In **IAM**, create or use a role for Glue (trusted service: Glue). Give it the AWS Glue service-role policy and narrowly scoped read/write access to your bucket/prefix. Do not put AWS access keys in the Python file or upload them to GitHub.

### 4. Create the Glue job

1. Open **AWS Glue → ETL jobs → Script editor** (or the equivalent Glue Studio script option in your console).
2. Create a new Spark job and select a Glue version that supports the Spark runtime shown by the console.
3. Set the IAM role created above.
4. Copy the full contents of `glue/team5_sensor_spark_etl.py` into the script editor.
5. Save the job as `team5-manufacturing-sensor-pyspark`.

Glue provides the `spark` session and `getResolvedOptions` utility to the job script.

### 5. Add job parameters

In the job's **Job details → Advanced properties / Job parameters**, add these arguments (the console may label the key as `--S3_BUCKET`):

| Key | Example value |
|---|---|
| `--S3_BUCKET` | `yourname-team5-sensor-data` (bucket name only, no `s3://`) |
| `--INPUT_PREFIX` | `team5/input` |
| `--OUTPUT_PREFIX` | `team5/output` |

Use a small Glue worker configuration for the sample data. Run the job and review the Glue logs for `TEAM5_SPARK_ETL_COMPLETE`.

### 6. Verify output in S3

After a successful run, check these folders:

```text
s3://YOUR_BUCKET/team5/output/bronze/machines/
s3://YOUR_BUCKET/team5/output/bronze/sensor_readings/
s3://YOUR_BUCKET/team5/output/silver/curated_readings/
s3://YOUR_BUCKET/team5/output/silver/rejected_readings/
s3://YOUR_BUCKET/team5/output/silver/dim_machine/
s3://YOUR_BUCKET/team5/output/gold/fact_sensor_reading/
s3://YOUR_BUCKET/team5/output/gold/agg_machine_metrics/
s3://YOUR_BUCKET/team5/output/gold/analytics/01_downtime_analysis/
... (10 Spark SQL report folders)
s3://YOUR_BUCKET/team5/output/reports/run_metrics/
```

These are Parquet datasets (except the run metrics text output). Spark writes a folder with one or more part files, not a single named `.parquet` file.

## What the Spark job does

1. Reads both CSVs from S3 using Spark.
2. Saves the raw inputs to Bronze Parquet.
3. Cleans machine metadata and removes duplicate machine IDs.
4. Validates reading IDs, machine IDs, timestamps, sensor types, values, and orphan machines.
5. Rejects duplicate reading IDs and duplicate machine/sensor/timestamp observations.
6. Imputes missing sensor values using machine+sensor median, sensor median, then overall median.
7. Calculates inclusive rolling averages over 5, 15, and 60 observations.
8. Flags threshold and prior-observation 3-sigma anomalies.
9. Joins machine details and writes Silver and Gold datasets.
10. Produces hourly and daily metrics and a heuristic maintenance indicator.

## Notes / limitations

- This is a batch ETL job, not a continuously running streaming job.
- Spark uses distributed processing; all calculations are expressed with Spark DataFrame functions and windows.
- `was_out_of_order` is currently set to false in this cloud version; if your lecturer requires arrival-order tracking, we should add a source sequence/ingestion timestamp and compute that separately.
- The job overwrites its configured output prefixes each run to keep the sample capstone deterministic. For production incremental ingestion, use run-specific staging paths and Delta/Iceberg/Hudi or an explicit merge strategy with a stable key.
- The ten original analytical reports are included as Spark SQL queries and exported under `gold/analytics/`. The original Streamlit dashboard is not yet connected to S3; it can be added using Athena or a supported Parquet/S3 connector as a separate step.
