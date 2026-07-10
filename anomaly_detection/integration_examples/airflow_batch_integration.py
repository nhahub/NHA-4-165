"""
================================================================================
AIRFLOW BATCH PIPELINE INTEGRATION (Person 4)
================================================================================

This file shows EXACTLY how Person 4 should integrate anomaly detection
into their Airflow DAG for historical batch data processing.

WHAT THIS DOES:
    - Downloads NOAA GSOD weather data from S3
    - Processes CSVs with Pandas to compute monthly averages
    - Loads results into batch_stats table
    - Calls our anomaly detection module to check for historical anomalies
    - Saves any detected anomalies to the anomaly_alerts table

WHY BATCH ANOMALY DETECTION IS DIFFERENT FROM STREAM:
    1. TIME SCALE: Stream detects anomalies in seconds/minutes (sudden events).
       Batch detects anomalies in months/years (climate trends, sensor drift).
    2. DATA SOURCE: Stream uses real-time sensor readings.
       Batch uses historical weather station data (NOAA GSOD).
    3. FREQUENCY: Stream runs continuously. Batch runs on a schedule (daily/weekly).
    4. PURPOSE: Stream alerts for immediate danger. Batch identifies long-term trends
       like "July 2024 was 5°C hotter than the 10-year average."
================================================================================
"""

import logging
import os
import sqlite3
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import boto3
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator

# IMPORT OUR ANOMALY DETECTION MODULE
# Person 4 needs to add this import at the top of their DAG file
from anomaly import (
    detect_anomaly,
    compute_batch_historical_stats,
    save_anomaly_result,
    HistoricalStats,
)

# Airflow DAG default arguments
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# Configuration
DB_PATH = "/data/air_quality.db"
S3_BUCKET = "noaa-gsod-pds"
STATIONS = ["744860-94741", "725030-14732"]  # Example station IDs
YEARS = [2025]  # Which years to process

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_batch_tables(db_path: str) -> None:
    """Create tables needed for batch processing and anomaly detection."""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    # batch_stats table (Person 4's main output table)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS batch_stats (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            month TEXT NOT NULL,
            station_id TEXT NOT NULL,
            parameter TEXT NOT NULL,
            avg_value REAL NOT NULL,
            min_value REAL,
            max_value REAL,
            sample_count INTEGER,
            year INTEGER,
            UNIQUE(month, station_id, parameter)
        )
    """)

    # anomaly_alerts table (shared with stream consumer)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS anomaly_alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            parameter TEXT NOT NULL,
            value REAL NOT NULL,
            historical_mean REAL,
            historical_std REAL,
            z_score REAL NOT NULL,
            severity TEXT NOT NULL,
            is_anomaly INTEGER NOT NULL,
            source TEXT DEFAULT 'batch',
            month TEXT,
            station_id TEXT
        )
    """)

    conn.commit()
    conn.close()


# =============================================================================
# TASK 1: DOWNLOAD - Get NOAA GSOD data from S3
# =============================================================================

def download_noaa_data(**context):
    """
    Download NOAA GSOD CSV files from the public S3 bucket.

    NOAA GSOD (Global Surface Summary of the Day) contains daily weather
    summaries from stations worldwide. Each file has:
        - TEMP: Mean temperature (°F)
        - MAX: Maximum temperature
        - MIN: Minimum temperature
        - PRCP: Precipitation
        - WDSP: Wind speed
        - And more...

    We download files for our target stations and years.
    """
    execution_date = context["ds"]  # Airflow execution date (YYYY-MM-DD)
    logger.info("Downloading NOAA data for execution date: %s", execution_date)

    s3 = boto3.client("s3", region_name="us-east-1")
    downloaded_files = []

    with tempfile.TemporaryDirectory() as tmpdir:
        for station in STATIONS:
            for year in YEARS:
                s3_key = f"{year}/{station}-{year}.op.gz"
                local_path = os.path.join(tmpdir, f"{station}-{year}.csv.gz")

                try:
                    logger.info("Downloading s3://%s/%s", S3_BUCKET, s3_key)
                    s3.download_file(S3_BUCKET, s3_key, local_path)
                    downloaded_files.append({
                        "station": station,
                        "year": year,
                        "path": local_path,
                    })
                except Exception as e:
                    logger.error("Failed to download %s: %s", s3_key, e)

        # Pass file list to next task via XCom
        context["ti"].xcom_push(key="downloaded_files", value=downloaded_files)
        logger.info("Downloaded %d files", len(downloaded_files))

        return downloaded_files


# =============================================================================
# TASK 2: PROCESS - Compute monthly averages with Pandas
# =============================================================================

def process_monthly_averages(**context):
    """
    Process downloaded CSVs to compute monthly averages.

    WHAT THIS DOES:
    1. Read each downloaded CSV into a Pandas DataFrame
    2. Parse dates and extract month
    3. Group by month and station
    4. Compute mean, min, max for temperature
    5. Return list of monthly aggregates

    WHY PANDAS?
    - Handles large CSVs efficiently
    - Built-in grouping and aggregation
    - Easy date parsing and manipulation
    """
    ti = context["ti"]
    downloaded_files = ti.xcom_pull(task_ids="download_data", key="downloaded_files")

    if not downloaded_files:
        logger.warning("No files to process")
        return []

    monthly_records = []

    for file_info in downloaded_files:
        file_path = file_info["path"]
        station = file_info["station"]

        try:
            # Read CSV - NOAA GSOD has specific column layout
            df = pd.read_csv(
                file_path,
                compression="gzip",
                delim_whitespace=True,
                na_values=["9999.9", "99.99", "999.9"],  # NOAA missing value codes
            )

            logger.info(
                "Loaded %d rows for station %s",
                len(df), station
            )

            # Parse dates (YYYYMMDD format in NOAA data)
            df["DATE"] = pd.to_datetime(df["YEARMODA"], format="%Y%m%d")
            df["month"] = df["DATE"].dt.to_period("M").astype(str)

            # Group by month and compute statistics
            # We focus on TEMP (mean temperature) as the primary parameter
            monthly = df.groupby("month").agg({
                "TEMP": ["mean", "min", "max", "count"],
            }).reset_index()

            # Flatten column names
            monthly.columns = ["month", "avg_temp", "min_temp", "max_temp", "sample_count"]

            # Convert to list of dicts for easy handling
            for _, row in monthly.iterrows():
                monthly_records.append({
                    "month": str(row["month"]),
                    "station_id": station,
                    "parameter": "TEMP",
                    "avg_value": round(row["avg_temp"], 2),
                    "min_value": round(row["min_temp"], 2),
                    "max_value": round(row["max_temp"], 2),
                    "sample_count": int(row["sample_count"]),
                    "year": int(str(row["month"])[:4]),
                })

        except Exception as e:
            logger.error("Error processing %s: %s", file_path, e)

    # Push to XCom for next task
    ti.xcom_push(key="monthly_records", value=monthly_records)
    logger.info("Processed %d monthly records", len(monthly_records))

    return monthly_records


# =============================================================================
# TASK 3: LOAD - Save to database WITH ANOMALY DETECTION
# =============================================================================

def load_with_anomaly_detection(**context):
    """
    Load monthly averages into batch_stats and run anomaly detection.

    THIS IS WHERE YOUR ANOMALY DETECTION GETS INTEGRATED!

    For each monthly record:
    1. Save to batch_stats table
    2. Compute historical stats from past 12 months of batch data
    3. Run Z-score anomaly detection
    4. If anomaly detected, save to anomaly_alerts table
    5. Log the result

    WHY DETECT ANOMALIES IN BATCH DATA?
    - Identifies climate trends (e.g., "hottest July on record")
    - Catches sensor calibration drift over time
    - Validates that new data is consistent with historical patterns
    - Provides context for stream anomalies ("is this spike part of a trend?")
    """
    ti = context["ti"]
    monthly_records = ti.xcom_pull(task_ids="process_data", key="monthly_records")

    if not monthly_records:
        logger.warning("No records to load")
        return

    # Ensure tables exist
    create_batch_tables(DB_PATH)

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    anomalies_detected = 0
    records_processed = 0

    for record in monthly_records:
        try:
            # Step 1: Save to batch_stats
            cursor.execute("""
                INSERT OR REPLACE INTO batch_stats
                (month, station_id, parameter, avg_value, min_value, max_value, sample_count, year)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                record["month"],
                record["station_id"],
                record["parameter"],
                record["avg_value"],
                record["min_value"],
                record["max_value"],
                record["sample_count"],
                record["year"],
            ))
            records_processed += 1

            # Step 2: ANOMALY DETECTION
            # Compute historical stats from the last 12 months of batch data
            try:
                historical_stats = compute_batch_historical_stats(
                    db_path=DB_PATH,
                    parameter=record["parameter"],
                    table="batch_stats",
                    months_of_history=12
                )
            except ValueError:
                # Not enough historical data yet - this is expected for early runs
                logger.info(
                    "Insufficient history for %s, skipping anomaly check",
                    record["parameter"]
                )
                continue

            # Step 3: Check if this month is anomalous
            month_date = datetime.strptime(record["month"], "%Y-%m")

            result = detect_anomaly(
                value=record["avg_value"],
                historical_stats=historical_stats,
                timestamp=month_date,
                threshold=2.0
            )

            # Step 4: If anomaly, save alert
            if result.is_anomaly:
                logger.warning(
                    "🚨 BATCH ANOMALY: %s %s=%.2f°F (Z-score=%.2f, %s) for station %s",
                    record["month"],
                    record["parameter"],
                    record["avg_value"],
                    result.z_score,
                    result.severity,
                    record["station_id"]
                )

                # Save to anomaly_alerts with batch-specific fields
                cursor.execute("""
                    INSERT INTO anomaly_alerts
                    (timestamp, parameter, value, historical_mean, historical_std,
                     z_score, severity, is_anomaly, source, month, station_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    month_date.isoformat(),
                    result.parameter,
                    result.value,
                    result.historical_mean,
                    result.historical_std,
                    result.z_score,
                    result.severity,
                    1,
                    "batch",
                    record["month"],
                    record["station_id"],
                ))

                anomalies_detected += 1
            else:
                logger.info(
                    "✅ Normal: %s %s=%.2f°F (Z-score=%.2f)",
                    record["month"],
                    record["parameter"],
                    record["avg_value"],
                    result.z_score
                )

        except Exception as e:
            logger.error("Error processing record %s: %s", record, e)
            # Continue with next record - don't fail the entire batch

    conn.commit()
    conn.close()

    logger.info(
        "Batch load complete: %d records processed, %d anomalies detected",
        records_processed, anomalies_detected
    )

    # Push summary to XCom for notification tasks
    ti.xcom_push(key="summary", value={
        "records_processed": records_processed,
        "anomalies_detected": anomalies_detected,
    })


# =============================================================================
# DAG DEFINITION - Wire everything together
# =============================================================================

with DAG(
    dag_id="noaa_batch_with_anomaly_detection",
    default_args=default_args,
    description="Download NOAA GSOD data, process monthly averages, detect anomalies",
    schedule_interval="@daily",  # Run once per day
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["batch", "noaa", "anomaly-detection"],
) as dag:

    # Task 1: Download data from S3
    download_task = PythonOperator(
        task_id="download_data",
        python_callable=download_noaa_data,
        provide_context=True,
    )

    # Task 2: Process with Pandas
    process_task = PythonOperator(
        task_id="process_data",
        python_callable=process_monthly_averages,
        provide_context=True,
    )

    # Task 3: Load to DB with anomaly detection
    # THIS IS WHERE YOUR ANOMALY MODULE GETS USED!
    load_task = PythonOperator(
        task_id="load_with_anomaly_detection",
        python_callable=load_with_anomaly_detection,
        provide_context=True,
    )

    # Define task dependencies: download -> process -> load
    download_task >> process_task >> load_task


# =============================================================================
# SUMMARY FOR PERSON 4
# =============================================================================
"""
WHAT PERSON 4 NEEDS TO DO TO INTEGRATE YOUR ANOMALY MODULE:

1. COPY anomaly.py into their DAG folder (e.g., dags/anomaly.py)

2. ADD THIS IMPORT at the top of their DAG file:
   from anomaly import (
       detect_anomaly,
       compute_batch_historical_stats,
       save_anomaly_result,
       HistoricalStats,
   )

3. CALL compute_batch_historical_stats() before checking each record
   - This gets the historical mean/std for comparison
   - Use months_of_history=12 for seasonal comparison

4. CALL detect_anomaly() for each monthly average
   - Pass the avg_value as 'value'
   - Pass the HistoricalStats from step 3
   - Pass the month date as timestamp

5. IF anomaly detected (result.is_anomaly is True):
   - Log a warning with the details
   - Insert into anomaly_alerts table with source='batch'
   - Include month and station_id for the dashboard

THAT'S IT! Your module handles all the math, database queries, and result formatting.
"""
