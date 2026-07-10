"""
================================================================================
Anomaly Detection Module - Z-Score Based Anomaly Detection
================================================================================

This module provides shared anomaly detection functionality for the
Unified Batch & Stream Analytics pipeline. It uses the Z-score statistical
method to flag anomalous air quality readings.

USAGE:
    This module is used by TWO other team members:
    1. Person 3 (Stream Consumer) - for real-time anomaly detection
    2. Person 4 (Airflow Batch Pipeline) - for historical anomaly detection

    Both import from this module - that's why it's called a "shared" module.

Z-SCORE METHOD:
    The Z-score measures how many standard deviations a data point is
    from the mean of the dataset.

    Formula:  Z = (X - μ) / σ

    Where:
        X  = the data point (e.g., PM2.5 reading)
        μ  = mean (average) of historical data
        σ  = standard deviation of historical data

    INTERPRETATION:
        |Z| < 2  →  Normal reading (within 95% of expected values)
        |Z| ≥ 2  →  ANOMALY! (beyond 2 standard deviations)

    Why 2 standard deviations?
    - In normal distribution, ~95% of data falls within ±2σ
    - So only ~5% of readings should be flagged (reducing false positives)
    - This is a standard threshold in statistics for "unusual" values
================================================================================
"""

import logging
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple, Union

import numpy as np

# Configure logging so we can track when anomalies are detected
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


# =============================================================================
# DATA CLASSES - These define the structure of our data
# =============================================================================

@dataclass
class AnomalyResult:
    """
    This dataclass stores the result of an anomaly check.

    Think of it as a container that holds:
    - Was this reading anomalous? (is_anomaly)
    - What was the actual value? (value)
    - What is the expected average? (historical_mean)
    - How spread out is normal data? (historical_std)
    - What Z-score did we calculate? (z_score)
    - Which pollutant are we checking? (parameter)
    - When was this checked? (timestamp)
    - How big is the anomaly? (severity)

    WHY USE A DATACLASS?
    It automatically generates __init__, __repr__, and other methods,
    making our code cleaner and less error-prone than using plain dictionaries.
    """
    is_anomaly: bool
    value: float
    historical_mean: float
    historical_std: float
    z_score: float
    parameter: str  # e.g., "PM2.5", "PM10", "NO2", "CO", "O3", "TEMP"
    timestamp: datetime
    severity: str   # "normal", "warning", "critical"

    def to_dict(self) -> Dict:
        """Convert to dictionary for easy JSON serialization or database insertion."""
        return {
            "is_anomaly": self.is_anomaly,
            "value": self.value,
            "historical_mean": round(self.historical_mean, 4),
            "historical_std": round(self.historical_std, 4),
            "z_score": round(self.z_score, 4),
            "parameter": self.parameter,
            "timestamp": self.timestamp.isoformat(),
            "severity": self.severity,
        }


@dataclass
class HistoricalStats:
    """
    Stores pre-computed historical statistics for a parameter.

    WHY PRE-COMPUTE?
    Calculating mean/std from the database every time would be SLOW.
    We compute these once and reuse them for multiple anomaly checks.
    """
    parameter: str
    mean: float
    std: float
    count: int          # How many historical readings we have
    computed_at: datetime  # When these stats were last updated


# =============================================================================
# CORE Z-SORE CALCULATION
# =============================================================================

def calculate_z_score(value: float, mean: float, std: float) -> float:
    """
    Calculate the Z-score for a single data point.

    THE MATH:
        Z = (X - μ) / σ

    WHAT THIS TELLS US:
        - Z = 0  → The value is exactly at the average (perfectly normal)
        - Z = 1  → The value is 1 standard deviation above average
        - Z = 2  → The value is 2 standard deviations above average (ANOMALY!)
        - Z = -3 → The value is 3 standard deviations below average (MAJOR ANOMALY!)

    EDGE CASE HANDLING:
        - If std is 0 (all historical values are identical), we can't divide by zero.
          In this case, any deviation from the mean is technically infinite,
          but we return 0 to avoid division errors (treat as "insufficient data").

    Args:
        value: The current reading (e.g., 85.3 for PM2.5)
        mean:  The historical average for this parameter
        std:   The historical standard deviation

    Returns:
        The Z-score as a float

    Examples:
        >>> calculate_z_score(85.3, 50.0, 15.0)
        2.3533  # This would be flagged as an anomaly!

        >>> calculate_z_score(52.0, 50.0, 15.0)
        0.1333  # This is perfectly normal
    """
    # Guard against division by zero - this happens when all historical
    # readings are exactly the same (std = 0), which means we don't have
    # enough variation to determine what "normal" looks like.
    if std == 0 or np.isnan(std):
        logger.warning(
            "Standard deviation is zero/NaN for mean=%s. Insufficient data diversity.",
            mean
        )
        return 0.0

    z_score = (value - mean) / std
    return z_score


def classify_severity(z_score: float, threshold: float = 2.0) -> str:
    """
    Classify the severity of a reading based on its Z-score.

    SEVERITY LEVELS:
        "normal"   → |Z| < 2      (within expected range)
        "warning"  → 2 ≤ |Z| < 3  (unusual but not extreme)
        "critical" → |Z| ≥ 3      (very extreme, investigate immediately!)

    WHY THREE LEVELS INSTEAD OF JUST ANOMALY/NORMAL?
    - "warning" helps us distinguish between "slightly unusual" and "very alarming"
    - This gives the dashboard team (Person 6) more granular information to display
    - Critical anomalies might trigger immediate alerts

    Args:
        z_score: The calculated Z-score
        threshold: The anomaly threshold (default: 2.0 standard deviations)

    Returns:
        A string: "normal", "warning", or "critical"
    """
    abs_z = abs(z_score)

    if abs_z < threshold:
        return "normal"
    elif abs_z < 3.0:
        return "warning"
    else:
        return "critical"


# =============================================================================
# HISTORICAL STATS - Computing μ (mean) and σ (std) from database
# =============================================================================

def compute_historical_stats(
    db_path: str,
    parameter: str,
    table: str = "stream_readings",
    value_column: str = "value",
    lookback_days: int = 30
) -> HistoricalStats:
    """
    Compute historical mean and standard deviation from the database.

    WHAT THIS DOES:
    1. Connects to the SQLite database
    2. Queries readings for the specified parameter from the last N days
    3. Calculates the mean (μ) and standard deviation (σ)
    4. Returns these as a HistoricalStats object

    WHY LOOK BACK 30 DAYS?
    - Air quality follows seasonal patterns (winter vs summer pollution)
    - Using ALL historical data would include outdated seasonal patterns
    - 30 days gives us recent "normal" while having enough data for statistics
    - This is configurable via lookback_days parameter

    Args:
        db_path: Path to the SQLite database file
        parameter: Which pollutant to compute stats for (e.g., "PM2.5")
        table: Which table to query ("stream_readings" for stream, "batch_stats" for batch)
        value_column: Column name containing the numeric values
        lookback_days: How many days back to consider (default: 30)

    Returns:
        HistoricalStats object containing mean, std, count, and timestamp

    Raises:
        ValueError: If no historical data is found for the parameter
    """
    # Calculate the cutoff date - we only want data from the last N days
    cutoff_date = datetime.now() - timedelta(days=lookback_days)
    cutoff_str = cutoff_date.isoformat()

    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:
        # Build the query dynamically because table/column names can vary
        # between stream_readings and batch_stats tables
        query = f"""
            SELECT {value_column}
            FROM {table}
            WHERE parameter = ?
              AND timestamp >= ?
        """

        logger.info(
            "Computing historical stats for %s from %s (last %d days)",
            parameter, table, lookback_days
        )

        cursor.execute(query, (parameter, cutoff_str))
        rows = cursor.fetchall()

        # Extract values from query results
        # rows is a list of tuples like [(23.5,), (45.2,), ...]
        values = [row[0] for row in rows if row[0] is not None]

        if len(values) < 2:
            raise ValueError(
                f"Insufficient historical data for {parameter} in {table}. "
                f"Found {len(values)} readings, need at least 2 to compute std."
            )

        # Use numpy for efficient statistical computation
        mean = float(np.mean(values))
        std = float(np.std(values, ddof=1))  # ddof=1 = sample standard deviation (Bessel's correction)
                                             # This gives a better estimate of population std

        logger.info(
            "Stats for %s: mean=%.4f, std=%.4f, n=%d",
            parameter, mean, std, len(values)
        )

        return HistoricalStats(
            parameter=parameter,
            mean=mean,
            std=std,
            count=len(values),
            computed_at=datetime.now()
        )

    except sqlite3.Error as e:
        logger.error("Database error computing stats for %s: %s", parameter, e)
        raise
    finally:
        conn.close()


def compute_batch_historical_stats(
    db_path: str,
    parameter: str = "TEMP",
    table: str = "batch_stats",
    value_column: str = "avg_value",
    months_of_history: int = 12
) -> HistoricalStats:
    """
    Compute historical stats specifically for BATCH data (monthly aggregates).

    WHY A SEPARATE FUNCTION FOR BATCH?
    - Batch data (NOAA GSOD) has different structure than stream data
    - It's stored in monthly aggregates, not 5-minute readings
    - We typically want more history (12 months) for seasonal comparison
    - The default parameter is TEMP (temperature) since that's what GSOD provides

    Args:
        db_path: Path to SQLite database
        parameter: Parameter name in batch_stats (default: "TEMP")
        table: Table name (default: "batch_stats")
        value_column: Column with the averaged values
        months_of_history: How many months back to query (default: 12)

    Returns:
        HistoricalStats with mean, std computed from monthly data
    """
    cutoff_date = datetime.now() - timedelta(days=months_of_history * 30)
    cutoff_str = cutoff_date.isoformat()

    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:
        query = f"""
            SELECT {value_column}
            FROM {table}
            WHERE parameter = ?
              AND month >= ?
        """

        logger.info(
            "Computing batch historical stats for %s (last %d months)",
            parameter, months_of_history
        )

        cursor.execute(query, (parameter, cutoff_str))
        rows = cursor.fetchall()
        values = [row[0] for row in rows if row[0] is not None]

        if len(values) < 2:
            raise ValueError(
                f"Insufficient batch historical data for {parameter}. "
                f"Found {len(values)} monthly records, need at least 2."
            )

        mean = float(np.mean(values))
        std = float(np.std(values, ddof=1))

        logger.info(
            "Batch stats for %s: mean=%.4f, std=%.4f, n=%d",
            parameter, mean, std, len(values)
        )

        return HistoricalStats(
            parameter=parameter,
            mean=mean,
            std=std,
            count=len(values),
            computed_at=datetime.now()
        )

    except sqlite3.Error as e:
        logger.error("Database error computing batch stats: %s", e)
        raise
    finally:
        conn.close()


# =============================================================================
# MAIN ANOMALY DETECTION FUNCTIONS
# =============================================================================

def detect_anomaly(
    value: float,
    historical_stats: HistoricalStats,
    timestamp: Optional[datetime] = None,
    threshold: float = 2.0
) -> AnomalyResult:
    """
    MAIN FUNCTION: Check if a single reading is anomalous.

    This is the primary function that both the stream consumer and batch pipeline call.

    HOW IT WORKS - STEP BY STEP:
    1. Take the current reading value
    2. Look up the pre-computed historical mean and std
    3. Calculate Z = (value - mean) / std
    4. Check if |Z| >= threshold (default: 2.0)
    5. Classify severity (normal/warning/critical)
    6. Return a complete AnomalyResult

    WHY THIS DESIGN?
    - Separates "compute stats" from "detect anomaly" for efficiency
    - We compute stats once per batch of checks, not per reading
    - This is crucial for real-time performance in the stream consumer

    Args:
        value: The current sensor reading
        historical_stats: Pre-computed HistoricalStats (mean, std)
        timestamp: When the reading was taken (default: now)
        threshold: Z-score threshold for anomaly flagging (default: 2.0)

    Returns:
        AnomalyResult with full details of the check
    """
    if timestamp is None:
        timestamp = datetime.now()

    # Calculate the Z-score using our core formula
    z_score = calculate_z_score(value, historical_stats.mean, historical_stats.std)

    # Determine if this is an anomaly
    is_anomaly = abs(z_score) >= threshold

    # Classify severity level
    severity = classify_severity(z_score, threshold)

    # Log if anomaly detected - this helps with debugging and monitoring
    if is_anomaly:
        logger.warning(
            "ANOMALY DETECTED! %s=%.2f | Z-score=%.2f | Mean=%.2f | Std=%.2f | Severity=%s",
            historical_stats.parameter, value, z_score,
            historical_stats.mean, historical_stats.std, severity
        )
    else:
        logger.debug(
            "Normal reading: %s=%.2f | Z-score=%.2f",
            historical_stats.parameter, value, z_score
        )

    return AnomalyResult(
        is_anomaly=is_anomaly,
        value=value,
        historical_mean=historical_stats.mean,
        historical_std=historical_stats.std,
        z_score=z_score,
        parameter=historical_stats.parameter,
        timestamp=timestamp,
        severity=severity
    )


def detect_anomalies_batch(
    readings: List[Dict],
    db_path: str,
    table: str = "stream_readings",
    threshold: float = 2.0
) -> List[AnomalyResult]:
    """
    Check multiple readings for anomalies efficiently.

    WHY BATCH PROCESSING?
    - The stream consumer processes 5-minute windows of data
    - It's more efficient to compute stats ONCE and check all readings
    - Reduces database queries from N to 1 per batch

    EXPECTED INPUT FORMAT:
        readings = [
            {"parameter": "PM2.5", "value": 85.3, "timestamp": "2026-06-21T10:00:00"},
            {"parameter": "PM10", "value": 120.5, "timestamp": "2026-06-21T10:00:00"},
            ...
        ]

    Args:
        readings: List of dicts with 'parameter', 'value', and optionally 'timestamp'
        db_path: Path to SQLite database
        table: Database table to query for historical data
        threshold: Z-score anomaly threshold

    Returns:
        List of AnomalyResult objects, one per input reading
    """
    results = []

    # Group readings by parameter to compute stats once per parameter
    # Example: {"PM2.5": [reading1, reading2], "PM10": [reading3]}
    by_parameter: Dict[str, List[Dict]] = {}
    for reading in readings:
        param = reading.get("parameter", "UNKNOWN")
        by_parameter.setdefault(param, []).append(reading)

    # For each parameter group, compute stats once, then check all readings
    for parameter, param_readings in by_parameter.items():
        try:
            # Compute historical stats ONCE for this parameter
            stats = compute_historical_stats(
                db_path=db_path,
                parameter=parameter,
                table=table,
                lookback_days=30
            )

            # Check each reading against these stats
            for reading in param_readings:
                value = reading["value"]
                ts = reading.get("timestamp")
                if isinstance(ts, str):
                    ts = datetime.fromisoformat(ts)
                else:
                    ts = datetime.now()

                result = detect_anomaly(value, stats, ts, threshold)
                results.append(result)

        except ValueError as e:
            # If we don't have enough historical data for this parameter,
            # mark all its readings as "unknown" rather than crashing
            logger.error("Cannot check %s: %s", parameter, e)
            for reading in param_readings:
                results.append(AnomalyResult(
                    is_anomaly=False,  # Better safe than sorry - don't flag without data
                    value=reading["value"],
                    historical_mean=0.0,
                    historical_std=0.0,
                    z_score=0.0,
                    parameter=parameter,
                    timestamp=datetime.now(),
                    severity="unknown"  # Special severity for "insufficient data"
                ))

    return results


# =============================================================================
# DATABASE INTEGRATION - Storing anomaly results
# =============================================================================

def save_anomaly_result(
    db_path: str,
    result: AnomalyResult,
    table: str = "anomaly_alerts"
) -> None:
    """
    Save an anomaly result to the database for the dashboard to display.

    WHY SAVE TO DATABASE?
    - Person 6 (Dashboard) reads from this table to show alerts
    - Creates a persistent record of all flagged anomalies
    - Allows historical review of when anomalies occurred

    TABLE SCHEMA (should be created by Person 6):
        CREATE TABLE anomaly_alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            parameter TEXT NOT NULL,
            value REAL NOT NULL,
            historical_mean REAL,
            historical_std REAL,
            z_score REAL NOT NULL,
            severity TEXT NOT NULL,  -- "normal", "warning", "critical", "unknown"
            is_anomaly INTEGER NOT NULL,  -- SQLite has no boolean, use 0/1
            source TEXT  -- "stream" or "batch"
        );

    Args:
        db_path: Path to SQLite database
        result: The AnomalyResult to save
        table: Table name for anomaly alerts
    """
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:
        cursor.execute(f"""
            INSERT INTO {table}
            (timestamp, parameter, value, historical_mean, historical_std,
             z_score, severity, is_anomaly)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            result.timestamp.isoformat(),
            result.parameter,
            result.value,
            result.historical_mean,
            result.historical_std,
            result.z_score,
            result.severity,
            1 if result.is_anomaly else 0
        ))

        conn.commit()
        logger.info(
            "Saved anomaly alert for %s (Z=%.2f, severity=%s)",
            result.parameter, result.z_score, result.severity
        )

    except sqlite3.Error as e:
        logger.error("Failed to save anomaly result: %s", e)
        raise
    finally:
        conn.close()


# =============================================================================
# WARM-START / INITIALIZATION
# =============================================================================

def precompute_all_stats(
    db_path: str,
    parameters: List[str],
    table: str = "stream_readings",
    lookback_days: int = 30
) -> Dict[str, HistoricalStats]:
    """
    Pre-compute historical stats for all parameters at startup.

    WHY PRE-COMPUTE?
    - When the stream consumer starts, it needs stats immediately
    - Computing stats on first message would cause delay
    - This function runs at startup to populate a cache

    HOW THE STREAM CONSUMER USES THIS:
        stats_cache = precompute_all_stats(db_path, ["PM2.5", "PM10", "TEMP"])
        # Later, when a message arrives:
        result = detect_anomaly(value, stats_cache["PM2.5"])

    Args:
        db_path: Path to SQLite database
        parameters: List of parameter names to compute stats for
        table: Which table to query
        lookback_days: How many days of history to use

    Returns:
        Dictionary mapping parameter name -> HistoricalStats
    """
    stats_cache = {}

    for param in parameters:
        try:
            stats = compute_historical_stats(
                db_path=db_path,
                parameter=param,
                table=table,
                lookback_days=lookback_days
            )
            stats_cache[param] = stats
            logger.info("Pre-computed stats for %s", param)
        except ValueError as e:
            logger.warning("Could not pre-compute stats for %s: %s", param, e)
            # Stats will be computed later when data becomes available

    return stats_cache


# =============================================================================
# ADVANCED: Sliding Window for Real-Time Stats Update
# =============================================================================

class SlidingWindowAnomalyDetector:
    """
    Advanced detector that maintains a sliding window of recent readings
    to update statistics in real-time.

    WHY THIS CLASS EXISTS:
    - The basic functions above compute stats from the database each time
    - For very high-frequency streams, database queries can be a bottleneck
    - This class keeps recent readings in memory and updates stats incrementally

    WHEN TO USE:
    - Use this when processing thousands of messages per second
    - Use basic functions above for simpler, lower-frequency pipelines
    """

    def __init__(self, window_size: int = 1000, threshold: float = 2.0):
        """
        Initialize the sliding window detector.

        Args:
            window_size: Number of recent readings to keep in memory
            threshold: Z-score threshold for anomaly detection
        """
        self.window_size = window_size
        self.threshold = threshold
        self.windows: Dict[str, List[float]] = {}  # parameter -> list of recent values
        self.stats: Dict[str, HistoricalStats] = {}

    def update(self, parameter: str, value: float) -> AnomalyResult:
        """
        Add a new reading and check if it's anomalous.

        This maintains a rolling window:
        1. Add new value to the window
        2. If window exceeds size, remove oldest value
        3. Recompute mean and std from the window
        4. Check if new value is anomalous

        Args:
            parameter: The pollutant being measured (e.g., "PM2.5")
            value: The sensor reading

        Returns:
            AnomalyResult for the new reading
        """
        # Initialize window for this parameter if not exists
        if parameter not in self.windows:
            self.windows[parameter] = []

        window = self.windows[parameter]

        # Add new value
        window.append(value)

        # Maintain window size
        if len(window) > self.window_size:
            window.pop(0)

        # Need at least 2 values to compute std
        if len(window) < 2:
            return AnomalyResult(
                is_anomaly=False,
                value=value,
                historical_mean=value,
                historical_std=0.0,
                z_score=0.0,
                parameter=parameter,
                timestamp=datetime.now(),
                severity="unknown"
            )

        # Compute stats from current window
        mean = float(np.mean(window))
        std = float(np.std(window, ddof=1))

        self.stats[parameter] = HistoricalStats(
            parameter=parameter,
            mean=mean,
            std=std,
            count=len(window),
            computed_at=datetime.now()
        )

        # Check anomaly (note: we check against stats that INCLUDE the current value)
        # For true anomaly detection, we should compute stats EXCLUDING current value
        # This is the "leave-one-out" approach - see detect_anomaly_leave_one_out below
        return detect_anomaly(value, self.stats[parameter], threshold=self.threshold)

    def detect_leave_one_out(self, parameter: str, value: float) -> AnomalyResult:
        """
        Check anomaly using leave-one-out method (more accurate).

        WHY LEAVE-ONE-OUT?
        - If we include the current (potentially anomalous) value in the stats,
          it skews the mean and std, making anomalies harder to detect
        - Leave-one-out computes stats from historical data ONLY, then checks
          the new value against those stats

        This is more accurate but slightly slower (requires two stat computations).
        """
        if parameter not in self.windows or len(self.windows[parameter]) < 3:
            return AnomalyResult(
                is_anomaly=False,
                value=value,
                historical_mean=value,
                historical_std=0.0,
                z_score=0.0,
                parameter=parameter,
                timestamp=datetime.now(),
                severity="unknown"
            )

        window = self.windows[parameter][:-1]  # Exclude current (last) value
        mean = float(np.mean(window))
        std = float(np.std(window, ddof=1))

        stats = HistoricalStats(
            parameter=parameter,
            mean=mean,
            std=std,
            count=len(window),
            computed_at=datetime.now()
        )

        return detect_anomaly(value, stats, threshold=self.threshold)
