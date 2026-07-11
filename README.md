# Air Quality Monitoring Pipeline 🌍

A real-time and batch data pipeline that processes environmental data and detects anomalies using a Z-score statistical method. 

Currently, the project uses **Paris** as the primary location for both historical batch data and real-time streaming data.

## Architecture
The pipeline consists of the following components running in Docker:
1. **Airflow (Batch Pipeline)**: Downloads daily historical weather data for **Paris Orly Airport (NOAA GSOD - Station 07146099999)** from Amazon S3 and processes monthly aggregates.
2. **Kafka Producer**: Acts as a live sensor station by fetching real-time air quality data for **Paris (LYON Centre proxy)**.
3. **Kafka Consumer**: Subscribes to the live data stream, calculates 5-minute rolling averages, and saves readings to SQLite.
4. **MinIO Data Lake**: Stores raw, processed, and curated pipeline artifacts in an S3-compatible local bucket.
5. **Anomaly Detection**: Both batch and stream pipelines share a unified statistical anomaly detection library that saves threshold violations to the database.
6. **Streamlit Dashboard**: A web interface available at `http://localhost:3030` that plots historical trends, real-time gauges, and triggered anomaly alerts.

## Data Lake
This project uses **MinIO** as a local S3-compatible data lake.

- MinIO API: `http://localhost:9000`
- MinIO console: `http://localhost:9001`
- Username: `minioadmin`
- Password: `minioadmin`
- Bucket: `air-quality-lake`

The lake is organized like this:
```
s3://air-quality-lake/
  raw/
    noaa/
    openaq/
  processed/
    noaa/monthly_stats/
  curated/
    sqlite/
```

The batch pipeline uploads NOAA raw CSV files, processed monthly CSV files, and SQLite database snapshots. The streaming consumer uploads each enriched live reading as JSON.

## Requirements
Ensure you have Docker and Docker Compose installed.

## Real-Time Data Source (OpenAQ)
The Kafka producer pulls real-time PM2.5, PM10, and NO2 values from the **OpenAQ API**.
An API key is required to access OpenAQ. We are using the following key in `kafka/producer.py`:
```
API_KEY: 2e52ccc9702fe9755f4f023580cc68f48111180e64de266e6027d7fbb3c02464
```
To use a different location, modify the `STATION_ID` in `kafka/producer.py`.

## Running the Project
1. Run `docker compose up -d` to build and start all containers (Kafka, Zookeeper, Postgres, Redis, Airflow, MinIO, Dashboard, Producer, Consumer).
2. The batch pipeline runs on a cron schedule (`0 6 1 * *`), but you can trigger it manually through the Airflow UI (`http://localhost:8080`).
3. View the data lake bucket in the MinIO console (`http://localhost:9001`).
4. View the live metrics and alerts on the Streamlit dashboard (`http://localhost:3030`).
