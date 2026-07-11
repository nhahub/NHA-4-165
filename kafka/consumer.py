import json
import sqlite3
import logging
import sys
import os
import time
from collections import deque
from datetime import datetime, timedelta

# Add dags folder to path to import anomaly.py
sys.path.append("/app/dags")
try:
    from anomaly import (
        SlidingWindowAnomalyDetector,
        save_anomaly_result
    )
    ANOMALY_AVAILABLE = True
except ImportError:
    ANOMALY_AVAILABLE = False
    print("Warning: anomaly.py not found. Running without anomaly detection.")

from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s - %(levelname)s - %(message)s")

TOPIC = "air_quality_raw"
BROKER = "kafka:9092"
DB_NAME = "/app/data/db/environmental.db"
DATA_LAKE_BUCKET = "air-quality-lake"
DATA_LAKE_ENDPOINT = "http://minio:9000"
DATA_LAKE_ACCESS_KEY = "minioadmin"
DATA_LAKE_SECRET_KEY = "minioadmin"

# Ensure the DB directory exists
os.makedirs(os.path.dirname(DB_NAME), exist_ok=True)

conn = sqlite3.connect(DB_NAME)
cur = conn.cursor()

# Create tables for both stream_readings and anomaly_alerts
cur.executescript("""
CREATE TABLE IF NOT EXISTS stream_readings(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT,
    station TEXT,
    pm25 REAL,
    pm10 REAL,
    temperature REAL,
    avg_pm25 REAL,
    avg_pm10 REAL,
    avg_temperature REAL
);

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
    source TEXT DEFAULT 'stream',
    station_id TEXT,
    year_month TEXT
);
""")
conn.commit()

def connect_consumer():
    while True:
        try:
            kafka_consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BROKER,
                auto_offset_reset="latest",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            logging.info("Connected to Kafka topic: %s", TOPIC)
            return kafka_consumer
        except Exception as exc:
            logging.warning("Kafka not ready yet: %s. Retrying in 5 seconds...", exc)
            time.sleep(5)


consumer = connect_consumer()

window = deque()

# Initialize sliding window detectors for each parameter
if ANOMALY_AVAILABLE:
    logging.info("Initializing sliding window anomaly detectors...")
    detector_pm25 = SlidingWindowAnomalyDetector(window_size=100)
    detector_pm10 = SlidingWindowAnomalyDetector(window_size=100)
    detector_temp = SlidingWindowAnomalyDetector(window_size=100)

def build_data_lake_client():
    try:
        import boto3
        from botocore.client import Config

        return boto3.client(
            "s3",
            endpoint_url=DATA_LAKE_ENDPOINT,
            aws_access_key_id=DATA_LAKE_ACCESS_KEY,
            aws_secret_access_key=DATA_LAKE_SECRET_KEY,
            config=Config(signature_version="s3v4"),
            region_name="us-east-1",
        )
    except Exception as exc:
        logging.warning("Data lake client unavailable: %s", exc)
        return None

def upload_stream_reading_to_data_lake(client, reading_payload):
    if client is None:
        return

    timestamp = datetime.fromisoformat(reading_payload["timestamp"])
    safe_timestamp = reading_payload["timestamp"].replace(":", "-")
    object_key = (
        f"raw/openaq/year={timestamp.year}/month={timestamp.month:02d}/"
        f"day={timestamp.day:02d}/{safe_timestamp}.json"
    )

    try:
        client.put_object(
            Bucket=DATA_LAKE_BUCKET,
            Key=object_key,
            Body=json.dumps(reading_payload).encode("utf-8"),
            ContentType="application/json",
        )
        logging.info("Uploaded stream reading to data lake: s3://%s/%s",
                     DATA_LAKE_BUCKET, object_key)
    except Exception as exc:
        logging.warning("Could not upload stream reading to data lake: %s", exc)

def cleanup():
    now = datetime.utcnow()
    while window and (now - window[0]["time"]) > timedelta(minutes=5):
        window.popleft()

def average(field):
    values = [x[field] for x in window if x[field] is not None]
    if not values:
        return None
    return sum(values) / len(values)

logging.info("Waiting for Kafka messages...")
data_lake_client = build_data_lake_client()

try:
    for message in consumer:
        data = message.value

        reading = {
            "time": datetime.utcnow(),
            "station": data.get("station"),
            "pm25": float(data["pm25"]) if data.get("pm25") is not None else None,
            "pm10": float(data["pm10"]) if data.get("pm10") is not None else None,
            "temperature": float(data["temperature"]) if data.get("temperature") is not None else None
        }

        window.append(reading)
        cleanup()

        avg_pm25 = average("pm25")
        avg_pm10 = average("pm10")
        avg_temp = average("temperature")
        
        timestamp_str = reading["time"].isoformat()

        cur.execute("""
        INSERT INTO stream_readings(
            timestamp,station,pm25,pm10,temperature,
            avg_pm25,avg_pm10,avg_temperature
        )
        VALUES(?,?,?,?,?,?,?,?)
        """,(
            timestamp_str,
            reading["station"],
            reading["pm25"],
            reading["pm10"],
            reading["temperature"],
            avg_pm25,
            avg_pm10,
            avg_temp
        ))
        conn.commit()
        upload_stream_reading_to_data_lake(
            data_lake_client,
            {
                "timestamp": timestamp_str,
                "station": reading["station"],
                "pm25": reading["pm25"],
                "pm10": reading["pm10"],
                "temperature": reading["temperature"],
                "avg_pm25": avg_pm25,
                "avg_pm10": avg_pm10,
                "avg_temperature": avg_temp,
                "source": "kafka-consumer",
            },
        )

        logging.info(
            f"Station {reading['station']} | "
            f"PM2.5 Avg={avg_pm25} | PM10 Avg={avg_pm10} | Temp Avg={avg_temp}"
        )
        
        # ANOMALY DETECTION
        if ANOMALY_AVAILABLE:
            if avg_pm25 is not None:
                result = detector_pm25.update("PM2.5", avg_pm25)
                if result.is_anomaly:
                    logging.warning(f"🚨 ANOMALY: PM2.5={avg_pm25} (Z={result.z_score:.2f}, {result.severity})")
                    save_anomaly_result(DB_NAME, result)
                    
            if avg_pm10 is not None:
                result = detector_pm10.update("PM10", avg_pm10)
                if result.is_anomaly:
                    logging.warning(f"🚨 ANOMALY: PM10={avg_pm10} (Z={result.z_score:.2f}, {result.severity})")
                    save_anomaly_result(DB_NAME, result)

            if avg_temp is not None:
                result = detector_temp.update("Temperature", avg_temp)
                if result.is_anomaly:
                    logging.warning(f"🚨 ANOMALY: Temp={avg_temp} (Z={result.z_score:.2f}, {result.severity})")
                    save_anomaly_result(DB_NAME, result)

except KeyboardInterrupt:
    logging.info("Stopping consumer...")
finally:
    consumer.close()
    conn.close()
