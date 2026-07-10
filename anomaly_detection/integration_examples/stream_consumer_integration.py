"""
================================================================================
STREAM CONSUMER INTEGRATION (Person 3)
================================================================================

This file shows EXACTLY how Person 3 should integrate the anomaly detection
module into their stream consumer (consumer.py).

WHAT THIS DOES:
    - Reads messages from the Kafka topic 'air_quality_raw'
    - Computes 5-minute rolling averages for PM2.5, PM10, and temperature
    - Calls our anomaly detection module to check each average
    - Saves results to the stream_readings table
    - If an anomaly is detected, saves an alert to anomaly_alerts table

WHY THIS INTEGRATION MATTERS:
    The stream consumer runs CONTINUOUSLY, processing real-time data.
    Anomaly detection here provides IMMEDIATE alerts when air quality
    suddenly becomes dangerous (e.g., chemical spill, wildfire smoke).
================================================================================
"""

import json
import logging
import sqlite3
from datetime import datetime, timedelta
from typing import Dict, List

from kafka import KafkaConsumer

# IMPORT OUR ANOMALY DETECTION MODULE
# Person 3 needs to add this import at the top of their consumer.py
from anomaly import (
    detect_anomaly,
    compute_historical_stats,
    precompute_all_stats,
    save_anomaly_result,
    HistoricalStats,
)

# Configuration
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "air_quality_raw"
DB_PATH = "/data/air_quality.db"

# Parameters we want to monitor for anomalies
MONITORED_PARAMETERS = ["PM2.5", "PM10", "TEMP"]

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("StreamConsumer")


def create_tables(db_path: str) -> None:
    """Create the database tables if they don't exist."""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    # stream_readings table (Person 3's main table)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS stream_readings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            parameter TEXT NOT NULL,
            value REAL NOT NULL,
            station_id TEXT,
            window_start TEXT,
            window_end TEXT
        )
    """)

    # anomaly_alerts table (for Person 6's dashboard)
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
            source TEXT DEFAULT 'stream'
        )
    """)

    conn.commit()
    conn.close()


class RollingWindowBuffer:
    """
    Buffers incoming readings and computes rolling averages over 5-minute windows.

    WHY A BUFFER?
    - Raw Kafka messages arrive every 60 seconds (from the producer)
    - We want 5-minute averages for smoother, more reliable anomaly detection
    - Single readings can be noisy; averages reduce false positives
    """

    def __init__(self, window_minutes: int = 5):
        self.window_minutes = window_minutes
        self.buffer: List[Dict] = []
        self.last_flush = datetime.now()

    def add(self, reading: Dict) -> None:
        """Add a reading to the buffer."""
        self.buffer.append(reading)

    def should_flush(self) -> bool:
        """Check if it's time to compute and flush the window."""
        elapsed = datetime.now() - self.last_flush
        return elapsed >= timedelta(minutes=self.window_minutes)

    def flush(self) -> List[Dict]:
        """
        Compute averages for each parameter and return the aggregated readings.

        Returns a list of dicts like:
            [
                {"parameter": "PM2.5", "value": 45.3, "timestamp": "..."},
                {"parameter": "PM10", "value": 67.1, "timestamp": "..."},
            ]
        """
        if not self.buffer:
            return []

        # Group by parameter
        by_param: Dict[str, List[float]] = {}
        for r in self.buffer:
            param = r.get("parameter", "UNKNOWN")
            val = r.get("value")
            if val is not None:
                by_param.setdefault(param, []).append(float(val))

        # Compute averages
        window_end = datetime.now()
        window_start = self.last_flush
        results = []

        for param, values in by_param.items():
            avg_value = sum(values) / len(values)
            results.append({
                "parameter": param,
                "value": avg_value,
                "timestamp": window_end.isoformat(),
                "window_start": window_start.isoformat(),
                "window_end": window_end.isoformat(),
                "sample_count": len(values),
            })

        # Clear buffer and update timestamp
        self.buffer = []
        self.last_flush = window_end

        return results


def run_stream_consumer_with_anomaly_detection():
    """
    MAIN FUNCTION - Run the stream consumer with integrated anomaly detection.

    STEP-BY-STEP FLOW:
    1. Connect to Kafka and subscribe to topic
    2. Pre-compute historical stats for all monitored parameters
    3. For each message received:
       a. Parse the JSON message
       b. Add to rolling window buffer
       c. Every 5 minutes, flush buffer and compute averages
       d. For each averaged reading, run anomaly detection
       e. Save reading to stream_readings table
       f. If anomaly detected, save alert to anomaly_alerts table
       g. Log the result
    """
    logger.info("=" * 60)
    logger.info("Starting Stream Consumer with Anomaly Detection")
    logger.info("=" * 60)

    # Step 1: Ensure database tables exist
    create_tables(DB_PATH)

    # Step 2: Pre-compute historical stats
    # This gives us baseline "normal" values for comparison
    logger.info("Pre-computing historical stats for: %s", MONITORED_PARAMETERS)
    stats_cache = precompute_all_stats(
        db_path=DB_PATH,
        parameters=MONITORED_PARAMETERS,
        table="stream_readings",
        lookback_days=30
    )
    logger.info("Pre-computed stats for %d parameters", len(stats_cache))

    # Step 3: Set up Kafka consumer
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",  # Start from newest messages
        enable_auto_commit=True,
    )

    # Step 4: Initialize the rolling window buffer
    buffer = RollingWindowBuffer(window_minutes=5)

    logger.info("Listening for messages on topic: %s", KAFKA_TOPIC)

    # Step 5: Main processing loop
    try:
        for message in consumer:
            # Parse the incoming message
            reading = message.value
            logger.debug("Received: %s", reading)

            # Add to buffer
            buffer.add(reading)

            # Check if it's time to flush (every 5 minutes)
            if buffer.should_flush():
                logger.info("Flushing 5-minute window...")
                aggregated = buffer.flush()

                for agg_reading in aggregated:
                    param = agg_reading["parameter"]
                    value = agg_reading["value"]
                    ts = datetime.fromisoformat(agg_reading["timestamp"])

                    # Save to stream_readings table (Person 3's job)
                    save_reading_to_db(DB_PATH, agg_reading)

                    # ====== ANOMALY DETECTION INTEGRATION ======
                    # This is where YOUR code gets called!

                    if param in stats_cache:
                        # Use cached stats for performance
                        result = detect_anomaly(
                            value=value,
                            historical_stats=stats_cache[param],
                            timestamp=ts,
                            threshold=2.0
                        )
                    else:
                        # First time seeing this parameter - compute stats on the fly
                        try:
                            stats = compute_historical_stats(
                                db_path=DB_PATH,
                                parameter=param,
                                table="stream_readings"
                            )
                            stats_cache[param] = stats
                            result = detect_anomaly(value, stats, ts)
                        except ValueError:
                            logger.warning(
                                "No historical data for %s yet, skipping anomaly check",
                                param
                            )
                            continue

                    # If anomaly detected, save alert for the dashboard
                    if result.is_anomaly:
                        logger.warning(
                            "🚨 ANOMALY: %s=%.2f (Z-score=%.2f, %s)",
                            param, value, result.z_score, result.severity
                        )
                        save_anomaly_result(DB_PATH, result)
                    else:
                        logger.info(
                            "✅ Normal: %s=%.2f (Z-score=%.2f)",
                            param, value, result.z_score
                        )

                    # Periodically refresh stats (every 30 minutes)
                    # This ensures our "normal" baseline stays current
                    refresh_stats_if_needed(stats_cache, stats_cache.get(param))

    except KeyboardInterrupt:
        logger.info("Shutting down stream consumer...")
    finally:
        consumer.close()


def save_reading_to_db(db_path: str, reading: Dict) -> None:
    """Save an aggregated reading to the stream_readings table."""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    cursor.execute("""
        INSERT INTO stream_readings
        (timestamp, parameter, value, window_start, window_end)
        VALUES (?, ?, ?, ?, ?)
    """, (
        reading["timestamp"],
        reading["parameter"],
        reading["value"],
        reading.get("window_start"),
        reading.get("window_end"),
    ))

    conn.commit()
    conn.close()


def refresh_stats_if_needed(
    stats_cache: Dict[str, HistoricalStats],
    current_stats: HistoricalStats,
    refresh_interval_minutes: int = 30
) -> None:
    """
    Refresh historical stats periodically to keep them current.

    WHY REFRESH?
    - Air quality patterns change with seasons
    - What was "normal" in winter may not be normal in summer
    - Refreshing every 30 minutes keeps our baseline adaptive
    """
    if current_stats is None:
        return

    elapsed = datetime.now() - current_stats.computed_at
    if elapsed > timedelta(minutes=refresh_interval_minutes):
        param = current_stats.parameter
        logger.info("Refreshing historical stats for %s...", param)
        try:
            new_stats = compute_historical_stats(
                db_path=DB_PATH,
                parameter=param,
                table="stream_readings",
                lookback_days=30
            )
            stats_cache[param] = new_stats
        except ValueError as e:
            logger.warning("Could not refresh stats for %s: %s", param, e)


if __name__ == "__main__":
    run_stream_consumer_with_anomaly_detection()
