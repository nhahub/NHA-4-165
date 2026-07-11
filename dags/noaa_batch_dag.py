from datetime import datetime, timedelta
from pathlib import Path
import sqlite3

import numpy as np
import pandas as pd
import requests

from airflow import DAG
# pyrefly: ignore [missing-import]
from airflow.operators.python import PythonOperator

# Anomaly detection module (Person 5)
from anomaly import (
    detect_anomaly,
    HistoricalStats,
)


# ---------------------------------
# Configuration
# ---------------------------------

YEAR = 2024

# Paris Orly Airport:
# USAF = 071460, WBAN = 99999
STATION_ID = "07146099999"
STATION_NAME = "PARIS ORLY AIRPORT"

DATA_DIR = Path("/opt/airflow/data")
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
DB_DIR = DATA_DIR / "db"

RAW_FILE = RAW_DIR / f"{STATION_ID}_{YEAR}.csv"
PROCESSED_FILE = PROCESSED_DIR / f"{STATION_ID}_{YEAR}_monthly.csv"
DATABASE_FILE = DB_DIR / "environmental.db"

NOAA_URL = (
    f"https://noaa-gsod-pds.s3.amazonaws.com/"
    f"{YEAR}/{STATION_ID}.csv"
)

DATA_LAKE_BUCKET = "air-quality-lake"
DATA_LAKE_ENDPOINT = "http://minio:9000"
DATA_LAKE_ACCESS_KEY = "minioadmin"
DATA_LAKE_SECRET_KEY = "minioadmin"


def upload_to_data_lake(local_path: Path, object_key: str) -> None:
    """Upload one local artifact to the MinIO data lake."""

    if not local_path.exists():
        raise FileNotFoundError(f"Cannot upload missing file: {local_path}")

    import boto3
    from botocore.client import Config

    client = boto3.client(
        "s3",
        endpoint_url=DATA_LAKE_ENDPOINT,
        aws_access_key_id=DATA_LAKE_ACCESS_KEY,
        aws_secret_access_key=DATA_LAKE_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    client.upload_file(str(local_path), DATA_LAKE_BUCKET, object_key)
    print(f"Uploaded to data lake: s3://{DATA_LAKE_BUCKET}/{object_key}")


# ---------------------------------
# Task 1: Download
# ---------------------------------

def download_noaa_data() -> None:
    """Download one year of NOAA GSOD data."""

    RAW_DIR.mkdir(parents=True, exist_ok=True)

    print(f"Downloading NOAA data from: {NOAA_URL}")

    response = requests.get(NOAA_URL, timeout=60)
    response.raise_for_status()

    if not response.content:
        raise ValueError("NOAA returned an empty file.")

    RAW_FILE.write_bytes(response.content)
    upload_to_data_lake(
        RAW_FILE,
        f"raw/noaa/year={YEAR}/station={STATION_ID}/{RAW_FILE.name}",
    )

    print(f"Raw file saved to: {RAW_FILE}")
    print(f"Downloaded size: {RAW_FILE.stat().st_size} bytes")


# ---------------------------------
# Task 2: Process
# ---------------------------------

def process_noaa_data() -> None:
    """Clean NOAA data and calculate monthly statistics."""

    if not RAW_FILE.exists():
        raise FileNotFoundError(
            f"Raw NOAA file was not found: {RAW_FILE}"
        )

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(
        RAW_FILE,
        dtype={"STATION": str},
    )

    required_columns = [
        "STATION",
        "DATE",
        "TEMP",
        "DEWP",
        "WDSP",
        "PRCP",
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    df["DATE"] = pd.to_datetime(
        df["DATE"],
        errors="coerce",
    )

    numeric_columns = ["TEMP", "DEWP", "WDSP", "PRCP"]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce",
        )

    # Replace NOAA missing-value codes
    df.loc[df["TEMP"] >= 9999, "TEMP"] = pd.NA
    df.loc[df["DEWP"] >= 9999, "DEWP"] = pd.NA
    df.loc[df["WDSP"] >= 999, "WDSP"] = pd.NA
    df.loc[df["PRCP"] >= 99, "PRCP"] = pd.NA

    # Convert measurements into metric units
    df["temperature_c"] = (df["TEMP"] - 32) * 5 / 9
    df["dewpoint_c"] = (df["DEWP"] - 32) * 5 / 9

    # Wind speed: knots to metres per second
    df["wind_speed_ms"] = df["WDSP"] * 0.514444

    # Precipitation: inches to millimetres
    df["precipitation_mm"] = df["PRCP"] * 25.4

    df = df.dropna(subset=["DATE"])

    if df.empty:
        raise ValueError(
            "No valid dated observations were found."
        )

    df["year_month"] = df["DATE"].dt.to_period("M").astype(str)

    monthly_stats = (
        df.groupby(
            ["STATION", "year_month"],
            as_index=False,
        )
        .agg(
            avg_temperature_c=("temperature_c", "mean"),
            avg_dewpoint_c=("dewpoint_c", "mean"),
            avg_wind_speed_ms=("wind_speed_ms", "mean"),
            total_precipitation_mm=(
                "precipitation_mm",
                lambda values: values.sum(min_count=1),
            ),
            observation_days=("DATE", "count"),
        )
    )

    monthly_stats.insert(
        1,
        "station_name",
        STATION_NAME,
    )

    measurement_columns = [
        "avg_temperature_c",
        "avg_dewpoint_c",
        "avg_wind_speed_ms",
        "total_precipitation_mm",
    ]

    monthly_stats[measurement_columns] = (
        monthly_stats[measurement_columns].round(2)
    )

    monthly_stats.to_csv(
        PROCESSED_FILE,
        index=False,
    )
    upload_to_data_lake(
        PROCESSED_FILE,
        (
            f"processed/noaa/monthly_stats/year={YEAR}/"
            f"station={STATION_ID}/{PROCESSED_FILE.name}"
        ),
    )

    print(f"Processed file saved to: {PROCESSED_FILE}")
    print(monthly_stats.to_string(index=False))


# ---------------------------------
# Task 3: Load
# ---------------------------------

def load_to_sqlite() -> None:
    """Load monthly statistics into SQLite."""

    if not PROCESSED_FILE.exists():
        raise FileNotFoundError(
            f"Processed file was not found: {PROCESSED_FILE}"
        )

    DB_DIR.mkdir(parents=True, exist_ok=True)

    monthly_stats = pd.read_csv(
        PROCESSED_FILE,
        dtype={"STATION": str},
    )

    connection = sqlite3.connect(DATABASE_FILE)

    try:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS batch_stats (
                station_id TEXT NOT NULL,
                station_name TEXT,
                year_month TEXT NOT NULL,
                avg_temperature_c REAL,
                avg_dewpoint_c REAL,
                avg_wind_speed_ms REAL,
                total_precipitation_mm REAL,
                observation_days INTEGER,
                loaded_at TEXT NOT NULL,
                PRIMARY KEY (station_id, year_month)
            )
            """
        )

        rows = []

        for _, row in monthly_stats.iterrows():

            def clean_value(value):
                return None if pd.isna(value) else value

            rows.append(
                (
                    clean_value(row["STATION"]),
                    clean_value(row["station_name"]),
                    clean_value(row["year_month"]),
                    clean_value(row["avg_temperature_c"]),
                    clean_value(row["avg_dewpoint_c"]),
                    clean_value(row["avg_wind_speed_ms"]),
                    clean_value(row["total_precipitation_mm"]),
                    clean_value(row["observation_days"]),
                    datetime.utcnow().isoformat(),
                )
            )

        connection.executemany(
            """
            INSERT OR REPLACE INTO batch_stats (
                station_id,
                station_name,
                year_month,
                avg_temperature_c,
                avg_dewpoint_c,
                avg_wind_speed_ms,
                total_precipitation_mm,
                observation_days,
                loaded_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )

        connection.commit()

        result = connection.execute(
            """
            SELECT *
            FROM batch_stats
            ORDER BY year_month
            """
        ).fetchall()

        print(f"Loaded {len(rows)} rows into batch_stats.")
        print(f"Database saved to: {DATABASE_FILE}")
        upload_to_data_lake(
            DATABASE_FILE,
            f"curated/sqlite/environmental_{datetime.utcnow().date()}.db",
        )

        for database_row in result:
            print(database_row)

    finally:
        connection.close()


# ---------------------------------
# Task 4: Anomaly Detection
# ---------------------------------

# Parameters to check and their corresponding batch_stats columns
ANOMALY_PARAMETERS = {
    "avg_temperature_c": "Temperature (°C)",
    "avg_dewpoint_c": "Dewpoint (°C)",
    "avg_wind_speed_ms": "Wind Speed (m/s)",
    "total_precipitation_mm": "Precipitation (mm)",
}

ANOMALY_THRESHOLD = 2.0  # Flag readings > 2 standard deviations from the mean


def detect_batch_anomalies() -> None:
    """Run Z-score anomaly detection on newly loaded monthly statistics.

    For each parameter (temperature, dewpoint, wind speed, precipitation),
    this task:
      1. Queries ALL historical values from batch_stats
      2. Computes the mean and standard deviation
      3. Checks each month's value against those stats
      4. Saves any detected anomalies to the anomaly_alerts table
    """

    if not DATABASE_FILE.exists():
        raise FileNotFoundError(
            f"Database was not found: {DATABASE_FILE}"
        )

    connection = sqlite3.connect(DATABASE_FILE)

    try:
        # ----- Create anomaly_alerts table if not exists -----
        connection.execute(
            """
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
                station_id TEXT,
                year_month TEXT
            )
            """
        )
        connection.commit()

        # ----- Load current batch data -----
        batch_df = pd.read_sql_query(
            "SELECT * FROM batch_stats ORDER BY year_month",
            connection,
        )

        if batch_df.empty:
            print("No data in batch_stats — skipping anomaly detection.")
            return

        total_anomalies = 0
        total_checks = 0

        print("=" * 60)
        print("  ANOMALY DETECTION REPORT")
        print("=" * 60)

        for column, label in ANOMALY_PARAMETERS.items():
            # Collect non-null values for this parameter
            values = batch_df[column].dropna().tolist()

            if len(values) < 2:
                print(
                    f"\n[{label}] Skipped — need at least 2 "
                    f"data points, found {len(values)}."
                )
                continue

            # Compute historical statistics
            mean = float(np.mean(values))
            std = float(np.std(values, ddof=1))  # sample std

            stats = HistoricalStats(
                parameter=column,
                mean=mean,
                std=std,
                count=len(values),
                computed_at=datetime.utcnow(),
            )

            print(f"\n--- {label} ---")
            print(f"    Historical  mean = {mean:.2f}")
            print(f"    Historical  std  = {std:.2f}")
            print(f"    Data points      = {len(values)}")

            # Check each month against historical stats
            for _, row in batch_df.iterrows():
                value = row.get(column)
                if value is None or pd.isna(value):
                    continue

                year_month = row.get("year_month", "")
                station_id = row.get("station_id", STATION_ID)

                result = detect_anomaly(
                    value=float(value),
                    historical_stats=stats,
                    timestamp=datetime.utcnow(),
                    threshold=ANOMALY_THRESHOLD,
                )

                total_checks += 1

                if result.is_anomaly:
                    total_anomalies += 1
                    print(
                        f"    🚨 ANOMALY  {year_month}: "
                        f"{value:.2f}  (Z={result.z_score:.2f}, "
                        f"{result.severity})"
                    )

                    # Persist alert
                    connection.execute(
                        """
                        INSERT INTO anomaly_alerts (
                            timestamp, parameter, value,
                            historical_mean, historical_std,
                            z_score, severity, is_anomaly,
                            source, station_id, year_month
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            datetime.utcnow().isoformat(),
                            column,
                            float(value),
                            result.historical_mean,
                            result.historical_std,
                            result.z_score,
                            result.severity,
                            1,
                            "batch",
                            station_id,
                            year_month,
                        ),
                    )
                else:
                    print(
                        f"    ✅ Normal   {year_month}: "
                        f"{value:.2f}  (Z={result.z_score:.2f})"
                    )

        connection.commit()

        print("\n" + "=" * 60)
        print(f"  SUMMARY: {total_checks} checks, "
              f"{total_anomalies} anomalies detected")
        print("=" * 60)

    finally:
        connection.close()


# ---------------------------------
# Airflow DAG
# ---------------------------------

default_args = {
    "owner": "person_4",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="noaa_batch_pipeline",
    description=(
        "Download, process, load and detect anomalies in NOAA GSOD data"
    ),
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule="0 6 1 * *",
    catchup=False,
    tags=["task4", "noaa", "batch", "anomaly-detection"],
) as dag:

    download_task = PythonOperator(
        task_id="download_noaa_data",
        python_callable=download_noaa_data,
    )

    process_task = PythonOperator(
        task_id="process_noaa_data",
        python_callable=process_noaa_data,
    )

    load_task = PythonOperator(
        task_id="load_to_sqlite",
        python_callable=load_to_sqlite,
    )

    anomaly_task = PythonOperator(
        task_id="detect_anomalies",
        python_callable=detect_batch_anomalies,
    )

    download_task >> process_task >> load_task >> anomaly_task
