# Air Quality Pipeline - Detailed Beginner Guide

This document explains the project from zero, assuming you know Python, Pandas, SQL, and basic machine learning.

The goal is to help you understand:

- What the project does
- What each tool is used for
- How the data moves between components
- What files are important
- What topics you need to study
- How batch and streaming pipelines work in this project

This guide also explains the local data lake that was added with MinIO. The core project uses APIs, CSV files, Kafka, Airflow, SQLite, Streamlit, and MinIO.

---

## 1. Project Summary

This project is an environmental monitoring pipeline.

It collects air quality and weather data, processes it, stores it, detects anomalies, and displays the result in a dashboard.

In simple words:

```text
Get environmental data
Clean and process it
Store it in a database
Detect unusual values
Show charts and alerts in a dashboard
```

The project has two main data flows:

```text
1. Batch pipeline
2. Streaming pipeline
```

The batch pipeline handles historical weather data.

The streaming pipeline handles live air quality data.

Both pipelines save results into a SQLite database that the dashboard reads.

---

## 2. Big Architecture

The full project can be understood like this:

```text
Historical data flow:

NOAA CSV on Amazon S3
   |
   v
Airflow DAG
   |
   v
Pandas processing
   |
   v
MinIO data lake
   |
   v
SQLite database
   |
   v
Streamlit dashboard


Live data flow:

OpenAQ API
   |
   v
Kafka producer
   |
   v
Kafka topic: air_quality_raw
   |
   v
Kafka consumer
   |
   v
MinIO data lake
   |
   v
SQLite database
   |
   v
Streamlit dashboard
```

The data lake is used to keep copies of raw, processed, and curated data.

The database is used to serve the dashboard and store queryable tables.

Think of it like this:

```text
MinIO data lake = file/object storage
SQLite database = table storage
```

---

## 3. Main Tools Used

### Python

Python is the main programming language.

It is used for:

- Calling APIs
- Reading CSV files
- Cleaning data
- Processing data
- Writing to SQLite
- Running anomaly detection
- Building the dashboard

Important project files written in Python:

```text
dags/noaa_batch_dag.py
kafka/producer.py
kafka/consumer.py
dags/anomaly.py
dashboard.py
```

---

### Pandas

Pandas is used for data processing.

In this project, Pandas is mainly used in the batch pipeline.

It does things like:

- Read CSV files
- Convert date columns
- Convert text values into numbers
- Remove invalid/missing values
- Create monthly groups
- Calculate averages and totals
- Save processed output

Example idea:

```python
df = pd.read_csv(file)
df["DATE"] = pd.to_datetime(df["DATE"])
monthly_stats = df.groupby("year_month").agg(...)
```

You should be comfortable with:

- `read_csv`
- `to_datetime`
- `to_numeric`
- `dropna`
- `groupby`
- `agg`
- `to_csv`
- `read_sql_query`

---

### SQL

SQL is used to create and query tables.

The project uses SQLite as the main analytics database.

SQLite stores:

- Historical monthly weather statistics
- Live stream readings
- Anomaly alerts

Important tables:

```text
batch_stats
stream_readings
anomaly_alerts
```

The dashboard uses SQL queries to read from these tables.

Example:

```sql
SELECT *
FROM batch_stats
ORDER BY year_month;
```

---

### SQLite

SQLite is a lightweight database stored as a file.

In this project, the main database file is:

```text
data/db/environmental.db
```

SQLite is used because it is simple and easy for a local project.

It is not the same as a large production database like PostgreSQL, BigQuery, Snowflake, or Redshift.

---

### Docker

Docker runs services in containers.

A container is like a small isolated environment that runs one service.

Instead of installing Kafka, Airflow, Postgres, Redis, and Streamlit manually on your computer, Docker runs them for you.

This project uses Docker for:

- Kafka
- Zookeeper
- Airflow
- Postgres
- Redis
- Dashboard
- Kafka producer
- Kafka consumer

---

### Docker Compose

Docker Compose starts multiple containers together.

The main file is:

```text
docker-compose.yml
```

This file defines:

- Which services exist
- Which image each service uses
- Which ports are exposed
- Which folders are mounted
- Which services depend on each other
- What command each service runs

You start the whole project with:

```bash
docker compose up -d
```

---

### MinIO Data Lake

MinIO is used as a local data lake.

A data lake is a storage area where you keep data files in different stages.

It usually stores:

- Raw data
- Cleaned data
- Processed data
- Curated data for analytics

In real companies, a data lake is often built with:

```text
Amazon S3
Azure Data Lake Storage
Google Cloud Storage
HDFS
```

In this project, we use MinIO because it behaves like Amazon S3 but runs locally with Docker.

MinIO console:

```text
http://localhost:9001
```

Login:

```text
username: minioadmin
password: minioadmin
```

Bucket name:

```text
air-quality-lake
```

The bucket structure is:

```text
s3://air-quality-lake/
  raw/
    noaa/
    openaq/
  processed/
    noaa/monthly_stats/
  curated/
    sqlite/
```

What each layer means:

```text
raw = original data as close as possible to source
processed = cleaned or aggregated data
curated = final data ready for dashboard/reporting
```

In this project:

- NOAA raw CSV files go to `raw/noaa/`
- OpenAQ stream JSON messages go to `raw/openaq/`
- Monthly weather CSV files go to `processed/noaa/monthly_stats/`
- SQLite database snapshots go to `curated/sqlite/`

Important difference:

```text
The data lake stores files.
The database stores tables.
```

So MinIO does not replace SQLite.

MinIO keeps data artifacts.

SQLite keeps queryable tables for the dashboard.

---

### Airflow

Airflow is used for scheduled workflows.

In this project, Airflow runs the batch pipeline.

Airflow is useful when you want tasks to run in a specific order.

The batch workflow is:

```text
download_noaa_data
   |
   v
process_noaa_data
   |
   v
load_to_sqlite
   |
   v
detect_anomalies
```

This workflow is called a DAG.

---

### Kafka

Kafka is used for streaming data.

Kafka works like a message system.

The producer sends messages.

The consumer reads messages.

The topic is the named channel between them.

In this project:

```text
Kafka topic: air_quality_raw
```

The live flow is:

```text
kafka/producer.py
   |
   v
Kafka topic: air_quality_raw
   |
   v
kafka/consumer.py
```

---

### Streamlit

Streamlit is used to build the dashboard.

The dashboard file is:

```text
dashboard.py
```

The dashboard reads from SQLite and shows:

- Live air quality readings
- Rolling averages
- Historical weather trends
- Anomaly alerts

The dashboard runs at:

```text
http://localhost:3030
```

---

## 4. File-by-File Explanation

### `README.md`

This file gives a short overview of the project.

It explains:

- What the project does
- Main architecture
- Data sources
- How to run it

---

### `docker-compose.yml`

This file starts all project services.

Important services:

```text
zookeeper
kafka
minio
minio-init
postgres
redis
airflow-init
airflow-scheduler
airflow-webserver
dashboard
kafka-producer
kafka-consumer
```

Each service has a job.

`zookeeper` helps Kafka coordinate.

`kafka` stores and transports streaming messages.

`minio` runs the local S3-compatible data lake.

`minio-init` creates the `air-quality-lake` bucket when the project starts.

`postgres` is used by Airflow internally.

`redis` is included as infrastructure.

`airflow-init` prepares the Airflow database and creates an admin user.

`airflow-scheduler` checks when DAGs should run.

`airflow-webserver` gives you the Airflow UI.

`dashboard` runs the Streamlit dashboard.

`kafka-producer` runs `kafka/producer.py`.

`kafka-consumer` runs `kafka/consumer.py`.

---

### `dags/noaa_batch_dag.py`

This is the batch pipeline.

It downloads historical weather data from NOAA.

The station used is:

```text
Paris Orly Airport
Station ID: 07146099999
```

The data source is NOAA GSOD on Amazon S3:

```text
https://noaa-gsod-pds.s3.amazonaws.com/
```

The batch pipeline has four main tasks.

#### Task 1: Download

Function:

```python
download_noaa_data()
```

What it does:

- Calls NOAA URL using `requests`
- Downloads a CSV file
- Saves it locally in the raw data folder

Raw output example:

```text
data/raw/07146099999_2024.csv
```

The raw file is also uploaded to the data lake:

```text
s3://air-quality-lake/raw/noaa/
```

#### Task 2: Process

Function:

```python
process_noaa_data()
```

What it does:

- Reads the raw CSV using Pandas
- Checks required columns exist
- Converts date column to datetime
- Converts weather columns to numbers
- Handles NOAA missing-value codes
- Converts units
- Groups data by month
- Calculates monthly statistics
- Saves processed CSV

Processed output example:

```text
data/processed/07146099999_2024_monthly.csv
```

The processed file is also uploaded to the data lake:

```text
s3://air-quality-lake/processed/noaa/monthly_stats/
```

Important transformations:

```text
Temperature: Fahrenheit -> Celsius
Dewpoint: Fahrenheit -> Celsius
Wind speed: knots -> meters per second
Precipitation: inches -> millimeters
```

#### Task 3: Load

Function:

```python
load_to_sqlite()
```

What it does:

- Reads the processed CSV
- Creates the `batch_stats` table if it does not exist
- Inserts monthly statistics into SQLite

Target database:

```text
data/db/environmental.db
```

Target table:

```text
batch_stats
```

A database snapshot is also uploaded to the curated layer:

```text
s3://air-quality-lake/curated/sqlite/
```

#### Task 4: Detect Batch Anomalies

Function:

```python
detect_batch_anomalies()
```

What it does:

- Reads historical monthly values from `batch_stats`
- Calculates mean and standard deviation
- Checks each monthly value using Z-score
- Saves unusual values into `anomaly_alerts`

---

### `kafka/producer.py`

This is the streaming producer.

It acts like a live sensor.

What it does:

- Connects to Kafka
- Calls OpenAQ API
- Gets air quality values
- Adds small random variation
- Sometimes creates a spike for testing anomalies
- Sends the message into Kafka

Kafka topic:

```text
air_quality_raw
```

Kafka server:

```text
kafka:9092
```

Example message:

```json
{
  "station": "PARIS_18EME_OPENAQ",
  "pm25": 5.27,
  "pm10": 7.87,
  "temperature": 22.33,
  "timestamp": "2026-07-10T06:00:05"
}
```

Important idea:

The producer does not save data directly to the database.

It sends data to Kafka.

Kafka then delivers the data to the consumer.

---

### `kafka/consumer.py`

This is the streaming consumer.

What it does:

- Connects to Kafka
- Reads messages from topic `air_quality_raw`
- Keeps recent readings in a 5-minute window
- Calculates rolling averages
- Saves readings to SQLite
- Runs anomaly detection

Target database:

```text
data/db/environmental.db
```

Target table:

```text
stream_readings
```

Each enriched stream reading is also uploaded as JSON to the data lake:

```text
s3://air-quality-lake/raw/openaq/
```

The consumer calculates:

```text
avg_pm25
avg_pm10
avg_temperature
```

These are rolling averages over recent data.

---

### `dags/anomaly.py`

This is the shared anomaly detection module.

It contains the logic for detecting unusual values.

Main idea:

```text
If a value is far from the historical average, mark it as an anomaly.
```

The project uses Z-score.

Formula:

```text
Z = (X - mean) / standard_deviation
```

Where:

```text
X = current value
mean = historical average
standard_deviation = normal spread of values
```

Meaning:

```text
Z near 0: normal
Z around 2: unusual
Z around 3 or more: very unusual
```

This project uses threshold:

```text
2.0
```

So:

```text
absolute Z-score >= 2 means anomaly
```

Severity levels:

```text
normal
warning
critical
```

---

### `dashboard.py`

This is the Streamlit dashboard.

It reads data from SQLite and displays it visually.

Dashboard tabs:

```text
Live Monitor
Historical Trends
Alerts
```

Live Monitor shows:

- Latest PM2.5
- Latest PM10
- Latest temperature
- 5-minute rolling averages
- Recent stream readings

Historical Trends shows:

- Monthly average temperature
- Monthly average dewpoint
- Monthly average wind speed
- Monthly total precipitation
- Batch statistics table

Alerts shows:

- Total anomaly alerts
- Warning count
- Critical count
- Alert table

Dashboard URL:

```text
http://localhost:3030
```

---

## 5. Data Communication Used in the Project

The project uses multiple communication methods.

### API communication

Used when Python fetches data from external services.

Examples:

```text
NOAA data source
OpenAQ API
```

`requests.get()` is used to call APIs.

---

### Kafka communication

Used for live streaming data.

The producer sends messages to Kafka.

The consumer reads messages from Kafka.

Topic:

```text
air_quality_raw
```

Flow:

```text
producer.py -> Kafka topic -> consumer.py
```

---

### File communication

Used in the batch pipeline.

The batch pipeline downloads a raw CSV, then creates a processed CSV.

Example:

```text
data/raw/file.csv
data/processed/file_monthly.csv
```

---

### Database communication

Used to share final results between processing code and dashboard.

SQLite stores the output.

The dashboard reads from SQLite.

Flow:

```text
Python processing -> SQLite -> Streamlit dashboard
```

---

### Data lake communication

Used to store files and artifacts from the pipeline.

The project writes data into MinIO using S3-style communication.

The Python library used for this is:

```text
boto3
```

Batch data lake flow:

```text
NOAA CSV -> Airflow/Pandas -> MinIO bucket
```

Streaming data lake flow:

```text
Kafka consumer -> JSON message -> MinIO bucket
```

The data lake bucket is:

```text
air-quality-lake
```

The MinIO endpoint inside Docker is:

```text
http://minio:9000
```

The MinIO console in your browser is:

```text
http://localhost:9001
```

---

### Docker network communication

Inside Docker, services talk to each other by service name.

Examples:

```text
Kafka broker: kafka:9092
Postgres host: postgres
```

This works because Docker Compose creates a shared network.

---

## 6. Database Tables

### `batch_stats`

This table stores monthly historical weather statistics.

Example columns:

```text
station_id
station_name
year_month
avg_temperature_c
avg_dewpoint_c
avg_wind_speed_ms
total_precipitation_mm
observation_days
loaded_at
```

This table is created by:

```text
dags/noaa_batch_dag.py
```

---

### `stream_readings`

This table stores live air quality readings.

Example columns:

```text
id
timestamp
station
pm25
pm10
temperature
avg_pm25
avg_pm10
avg_temperature
```

This table is created by:

```text
kafka/consumer.py
```

---

### `anomaly_alerts`

This table stores detected anomalies.

Example columns:

```text
id
timestamp
parameter
value
historical_mean
historical_std
z_score
severity
is_anomaly
source
station_id
year_month
```

This table can receive alerts from:

```text
batch pipeline
streaming pipeline
```

---

## 7. Batch vs Streaming

### Batch

Batch means processing a group of data at once.

In this project:

```text
Download one year of NOAA weather data
Process it
Calculate monthly statistics
Save result
```

Batch is good for:

- Historical reports
- Daily/monthly jobs
- Large files
- Aggregations

---

### Streaming

Streaming means processing data continuously.

In this project:

```text
Producer sends a reading every 30 seconds
Consumer reads it
Consumer calculates rolling averages
Consumer saves it
```

Streaming is good for:

- Live dashboards
- Sensor data
- Real-time alerts
- Continuous monitoring

---

## 8. Anomaly Detection Explained Simply

An anomaly is a value that looks unusual compared to normal values.

Example:

```text
Normal PM2.5: around 10
Current PM2.5: 80
```

That could be an anomaly.

The project does not use a complex ML model.

It uses a statistical method called Z-score.

### Z-score example

Assume:

```text
historical mean = 20
historical standard deviation = 5
current value = 35
```

Formula:

```text
Z = (35 - 20) / 5
Z = 3
```

Z-score is 3.

That means the value is 3 standard deviations away from the average.

This is very unusual.

So the system marks it as an anomaly.

---

## 9. What You Need to Study

Since you already know SQL, Pandas, ML, and Python, these are the missing topics.

### Must understand

- Docker basics
- Docker Compose basics
- What a service/container is
- What a volume is
- What a port mapping is
- What Airflow is
- What an Airflow DAG is
- What a task is
- How task dependencies work
- What Kafka is
- What a Kafka topic is
- What a producer is
- What a consumer is
- What SQLite is
- What a data lake is
- What MinIO is
- Difference between a data lake and a database
- How Streamlit dashboards work
- What batch processing means
- What stream processing means
- What rolling averages are
- What Z-score anomaly detection is

### Nice to understand later

- PostgreSQL
- Redis
- Data warehouses
- Data lakes
- Cloud storage
- Spark
- Parquet files
- Orchestration best practices
- Monitoring and logging
- API rate limits
- Secrets management

---

## 10. Recommended Learning Order

Study the project in this order:

```text
1. README.md
2. docker-compose.yml
3. dags/noaa_batch_dag.py
4. kafka/producer.py
5. kafka/consumer.py
6. dags/anomaly.py
7. dashboard.py
```

Why this order?

`README.md` gives the story.

`docker-compose.yml` shows the services.

`noaa_batch_dag.py` is easier because it uses Pandas and SQL.

`producer.py` introduces Kafka.

`consumer.py` shows how Kafka data becomes database rows.

`anomaly.py` explains the ML/statistics part.

`dashboard.py` shows how final data is presented.

---

## 11. How to Run the Project

Start all services:

```bash
docker compose up -d
```

Open Airflow:

```text
http://localhost:8080
```

Default Airflow login:

```text
username: admin
password: admin
```

Open Streamlit dashboard:

```text
http://localhost:3030
```

Open MinIO data lake console:

```text
http://localhost:9001
```

MinIO login:

```text
username: minioadmin
password: minioadmin
```

Check running containers:

```bash
docker compose ps
```

View logs:

```bash
docker compose logs kafka-producer
docker compose logs kafka-consumer
docker compose logs airflow-webserver
docker compose logs airflow-scheduler
```

Stop services:

```bash
docker compose down
```

---

## 12. How to Explain This Project in an Interview

Short explanation:

```text
This is an air quality monitoring data pipeline. It has a batch pipeline using Airflow and Pandas to process historical NOAA weather data, and a streaming pipeline using Kafka to process live OpenAQ air quality readings. Both pipelines store files in a MinIO data lake, store queryable results in SQLite, run Z-score anomaly detection, and show the output in a Streamlit dashboard.
```

More detailed explanation:

```text
The project combines batch and real-time data processing. For batch data, Airflow runs a DAG that downloads NOAA CSV data, stores raw and processed files in MinIO, cleans it with Pandas, aggregates it monthly, saves queryable results to SQLite, and detects anomalies. For streaming data, a Kafka producer fetches OpenAQ readings and sends them to a Kafka topic. A Kafka consumer reads the topic, calculates rolling averages, stores stream JSON files in MinIO, stores queryable readings in SQLite, and detects anomalies. A Streamlit dashboard reads from the database and displays live metrics, historical trends, and alerts.
```

---

## 13. Common Confusions

### Is Postgres the main database?

No.

Postgres is mainly used by Airflow internally.

The project output is stored in SQLite.

---

### Is Kafka a database?

No.

Kafka is a message broker.

It transports messages between producer and consumer.

The database is SQLite.

---

### Is Airflow processing live data?

No.

Airflow is used for batch scheduled data.

Kafka is used for live streaming data.

---

### Is the anomaly detection deep learning?

No.

It is statistical anomaly detection using Z-score.

---

### Is Streamlit doing the processing?

No.

Streamlit mainly reads the final data and displays it.

The processing happens in Airflow and Kafka consumer.

---

### Is MinIO the same as SQLite?

No.

MinIO is object storage.

It stores files like CSV, JSON, and database snapshots.

SQLite is a database.

It stores structured tables that can be queried with SQL.

---

### Why do we need both MinIO and SQLite?

They solve different problems.

MinIO keeps the pipeline data history as files.

SQLite gives the dashboard fast SQL tables to read.

In real data engineering, this pattern is common:

```text
Data lake -> processing -> database/warehouse -> dashboard
```

---

## 14. Final Mental Model

Remember the project like this:

```text
Airflow = scheduled historical pipeline
Kafka = live data communication
Producer = sends live data
Consumer = receives live data and stores it
Pandas = cleans and aggregates data
MinIO = stores raw, processed, and curated files
SQLite = stores final results
Anomaly module = detects unusual values
Streamlit = shows dashboard
Docker Compose = runs everything together
```

The two most important flows:

```text
Batch:
NOAA -> Airflow -> Pandas -> MinIO + SQLite -> Dashboard

Streaming:
OpenAQ -> Producer -> Kafka -> Consumer -> MinIO + SQLite -> Dashboard
```

If you understand those two lines, you understand the heart of the project.
