"""
================================================================================
COMPREHENSIVE UNIT TESTS FOR ANOMALY DETECTION MODULE
================================================================================

These tests verify that the anomaly detection module works correctly with
KNOWN VALUES. If the math is wrong, these tests will FAIL and tell us exactly
what's broken.

RUNNING THE TESTS:
    cd /path/to/anomaly_detection
    python -m pytest tests/test_anomaly.py -v

    Or run a specific test:
    python -m pytest tests/test_anomaly.py::TestZScore::test_basic_calculation -v

WHAT WE TEST:
    1. Z-score calculations with hand-verified values
    2. Severity classification (normal/warning/critical)
    3. Full anomaly detection pipeline
    4. Database integration (with in-memory test DB)
    5. Batch processing of multiple readings
    6. Edge cases (zero std, empty data, missing values)
    7. Sliding window detector
================================================================================
"""

import os
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta

import numpy as np

# Add the src directory to Python path so we can import anomaly.py
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from anomaly import (
    calculate_z_score,
    classify_severity,
    compute_batch_historical_stats,
    compute_historical_stats,
    detect_anomalies_batch,
    detect_anomaly,
    HistoricalStats,
    AnomalyResult,
    SlidingWindowAnomalyDetector,
    precompute_all_stats,
    save_anomaly_result,
)


# =============================================================================
# TEST 1: Z-SCORE CALCULATIONS
# =============================================================================

class TestZScore(unittest.TestCase):
    """
    Test the core Z-score calculation function.

    WHY TEST THE MATH?
    The Z-score formula is simple: Z = (X - μ) / σ
    But bugs happen! We verify with hand-calculated values.
    """

    def test_basic_calculation(self):
        """
        Test with simple numbers we can verify by hand.

        If X = 85, μ = 50, σ = 15:
        Z = (85 - 50) / 15 = 35 / 15 = 2.333...
        """
        z = calculate_z_score(value=85, mean=50, std=15)
        expected = 2.333333333
        self.assertAlmostEqual(z, expected, places=5)

    def test_exactly_at_mean(self):
        """
        If value equals the mean, Z-score should be exactly 0.

        Z = (50 - 50) / 15 = 0 / 15 = 0
        """
        z = calculate_z_score(value=50, mean=50, std=15)
        self.assertEqual(z, 0.0)

    def test_negative_z_score(self):
        """
        If value is below the mean, Z-score should be negative.

        Z = (20 - 50) / 15 = -30 / 15 = -2.0
        """
        z = calculate_z_score(value=20, mean=50, std=15)
        self.assertEqual(z, -2.0)

    def test_high_z_score(self):
        """
        Test with an extreme value that should produce a high Z-score.

        Z = (100 - 50) / 10 = 50 / 10 = 5.0
        This is VERY anomalous (5 standard deviations away!)
        """
        z = calculate_z_score(value=100, mean=50, std=10)
        self.assertEqual(z, 5.0)

    def test_zero_std(self):
        """
        Test edge case: what happens when std = 0?

        This occurs when all historical values are identical.
        Division by zero would crash, so our function should handle it gracefully.

        Expected behavior: return 0.0 (indicating "insufficient data to determine")
        """
        z = calculate_z_score(value=50, mean=50, std=0)
        self.assertEqual(z, 0.0)

    def test_very_small_std(self):
        """
        Test with extremely small standard deviation.

        Z = (51 - 50) / 0.001 = 1 / 0.001 = 1000
        This produces a huge Z-score, correctly flagging as anomalous
        """
        z = calculate_z_score(value=51, mean=50, std=0.001)
        self.assertAlmostEqual(z, 1000.0, places=2)

    def test_pm25_realistic_values(self):
        """
        Test with realistic PM2.5 air quality values.

        Typical PM2.5:
        - Good: 0-12 μg/m³
        - Moderate: 12.1-35.4
        - Unhealthy for sensitive: 35.5-55.4
        - Unhealthy: 55.5-150.4

        If historical mean = 25, std = 8:
        - Reading of 45: Z = (45-25)/8 = 2.5 → ANOMALY (unhealthy spike!)
        """
        z = calculate_z_score(value=45, mean=25, std=8)
        self.assertAlmostEqual(z, 2.5, places=5)

    def test_temperature_values(self):
        """
        Test with realistic temperature values.

        If historical July avg = 75°F, std = 5°F:
        - Reading of 95°F: Z = (95-75)/5 = 4.0 → EXTREME HEAT ANOMALY!
        - Reading of 70°F: Z = (70-75)/5 = -1.0 → Normal
        """
        z_hot = calculate_z_score(value=95, mean=75, std=5)
        self.assertEqual(z_hot, 4.0)

        z_normal = calculate_z_score(value=70, mean=75, std=5)
        self.assertEqual(z_normal, -1.0)


# =============================================================================
# TEST 2: SEVERITY CLASSIFICATION
# =============================================================================

class TestClassifySeverity(unittest.TestCase):
    """
    Test the severity classification function.

    Severity levels:
        normal   → |Z| < 2
        warning  → 2 ≤ |Z| < 3
        critical → |Z| ≥ 3
    """

    def test_normal_low(self):
        """Z=0.5 should be normal."""
        self.assertEqual(classify_severity(0.5), "normal")

    def test_normal_negative(self):
        """Z=-1.5 should be normal (absolute value < 2)."""
        self.assertEqual(classify_severity(-1.5), "normal")

    def test_normal_boundary(self):
        """Z=1.99 should be normal (just under the threshold)."""
        self.assertEqual(classify_severity(1.99), "normal")

    def test_warning_low(self):
        """Z=2.0 should be warning (exactly at threshold)."""
        self.assertEqual(classify_severity(2.0), "warning")

    def test_warning_mid(self):
        """Z=2.5 should be warning."""
        self.assertEqual(classify_severity(2.5), "warning")

    def test_warning_high(self):
        """Z=2.99 should be warning (just under critical)."""
        self.assertEqual(classify_severity(2.99), "warning")

    def test_critical_exactly_3(self):
        """Z=3.0 should be critical."""
        self.assertEqual(classify_severity(3.0), "critical")

    def test_critical_high(self):
        """Z=5.0 should be critical."""
        self.assertEqual(classify_severity(5.0), "critical")

    def test_critical_negative(self):
        """Z=-4.0 should be critical (absolute value ≥ 3)."""
        self.assertEqual(classify_severity(-4.0), "critical")

    def test_custom_threshold(self):
        """Test with a custom threshold of 1.5 instead of 2.0."""
        self.assertEqual(classify_severity(1.6, threshold=1.5), "warning")
        self.assertEqual(classify_severity(1.4, threshold=1.5), "normal")


# =============================================================================
# TEST 3: FULL ANOMALY DETECTION
# =============================================================================

class TestDetectAnomaly(unittest.TestCase):
    """
    Test the complete detect_anomaly function that ties everything together.
    """

    def setUp(self):
        """Create a standard HistoricalStats object for testing."""
        self.stats = HistoricalStats(
            parameter="PM2.5",
            mean=25.0,
            std=8.0,
            count=1000,
            computed_at=datetime.now()
        )

    def test_normal_reading(self):
        """
        A normal PM2.5 reading should NOT be flagged.

        Value = 26, Mean = 25, Std = 8
        Z = (26 - 25) / 8 = 0.125 → Normal
        """
        result = detect_anomaly(value=26, historical_stats=self.stats)

        self.assertFalse(result.is_anomaly)
        self.assertEqual(result.severity, "normal")
        self.assertAlmostEqual(result.z_score, 0.125)
        self.assertEqual(result.value, 26)
        self.assertEqual(result.parameter, "PM2.5")

    def test_anomalous_reading(self):
        """
        A high PM2.5 reading SHOULD be flagged.

        Value = 50, Mean = 25, Std = 8
        Z = (50 - 25) / 8 = 3.125 → CRITICAL ANOMALY!
        """
        result = detect_anomaly(value=50, historical_stats=self.stats)

        self.assertTrue(result.is_anomaly)
        self.assertEqual(result.severity, "critical")
        self.assertAlmostEqual(result.z_score, 3.125)

    def test_exactly_at_threshold(self):
        """
        Test reading exactly at the 2.0 threshold.

        We want Z = 2.0, so: value = mean + 2*std = 25 + 16 = 41
        """
        result = detect_anomaly(value=41, historical_stats=self.stats)

        self.assertTrue(result.is_anomaly)
        self.assertEqual(result.severity, "warning")
        self.assertAlmostEqual(result.z_score, 2.0)

    def test_below_threshold(self):
        """
        Test reading just below the threshold.

        Value = 40.9, Mean = 25, Std = 8
        Z = (40.9 - 25) / 8 = 1.9875 → Normal (not quite 2.0)
        """
        result = detect_anomaly(value=40.9, historical_stats=self.stats)

        self.assertFalse(result.is_anomaly)
        self.assertEqual(result.severity, "normal")

    def test_negative_anomaly(self):
        """
        Test extremely LOW value (negative Z-score).

        Value = 5, Mean = 25, Std = 8
        Z = (5 - 25) / 8 = -2.5 → WARNING ANOMALY!

        This catches cases where a sensor might be malfunctioning
        and reporting values that are unrealistically low.
        """
        result = detect_anomaly(value=5, historical_stats=self.stats)

        self.assertTrue(result.is_anomaly)
        self.assertEqual(result.severity, "warning")
        self.assertAlmostEqual(result.z_score, -2.5)

    def test_result_fields(self):
        """
        Verify all fields in AnomalyResult are correctly populated.
        """
        ts = datetime(2026, 6, 21, 10, 0, 0)
        result = detect_anomaly(value=30, historical_stats=self.stats, timestamp=ts)

        self.assertEqual(result.value, 30)
        self.assertEqual(result.historical_mean, 25.0)
        self.assertEqual(result.historical_std, 8.0)
        self.assertEqual(result.parameter, "PM2.5")
        self.assertEqual(result.timestamp, ts)

    def test_to_dict(self):
        """
        Test that AnomalyResult can be serialized to a dictionary.
        This is important for saving to databases or sending over APIs.
        """
        result = detect_anomaly(value=50, historical_stats=self.stats)
        d = result.to_dict()

        self.assertIsInstance(d, dict)
        self.assertEqual(d["is_anomaly"], True)
        self.assertEqual(d["parameter"], "PM2.5")
        self.assertEqual(d["severity"], "critical")
        self.assertIn("timestamp", d)


# =============================================================================
# TEST 4: DATABASE INTEGRATION (with test database)
# =============================================================================

class TestDatabaseIntegration(unittest.TestCase):
    """
    Test functions that interact with SQLite databases.
    We create a temporary in-memory database for testing.
    """

    def setUp(self):
        """
        Create a temporary database with test data before each test.
        """
        self.db_fd, self.db_path = tempfile.mkstemp(suffix=".db")

        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        # Create test table matching the real schema
        cursor.execute("""
            CREATE TABLE stream_readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                parameter TEXT NOT NULL,
                value REAL NOT NULL
            )
        """)

        cursor.execute("""
            CREATE TABLE batch_stats (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                month TEXT NOT NULL,
                station_id TEXT NOT NULL,
                parameter TEXT NOT NULL,
                avg_value REAL NOT NULL,
                UNIQUE(month, station_id, parameter)
            )
        """)

        cursor.execute("""
            CREATE TABLE anomaly_alerts (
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

        # Insert test data for PM2.5
        # Generate 30 days of realistic PM2.5 readings
        # Mean ~25, Std ~8 (moderate air quality)
        # Use dates within the last 30 days so lookback_days=30 includes them all
        base_date = datetime.now() - timedelta(days=15)  # Center data within lookback window
        test_values = [
            18.5, 22.3, 25.1, 30.2, 19.8,  # Day 1-5
            28.4, 21.7, 24.5, 26.3, 23.1,  # Day 6-10
            20.9, 27.8, 29.5, 22.4, 25.6,  # Day 11-15
            19.2, 31.1, 24.8, 26.7, 21.3,  # Day 16-20
            28.9, 23.7, 25.4, 20.6, 27.2,  # Day 21-25
            22.1, 24.9, 26.8, 19.5, 30.3,  # Day 26-30
        ]

        for i, val in enumerate(test_values):
            ts = (base_date + timedelta(days=i)).isoformat()
            cursor.execute(
                "INSERT INTO stream_readings (timestamp, parameter, value) VALUES (?, ?, ?)",
                (ts, "PM2.5", val)
            )

        # Also add some PM10 data
        pm10_values = [35.2, 42.1, 38.7, 45.3, 40.8] * 6  # 30 values
        for i, val in enumerate(pm10_values):
            ts = (base_date + timedelta(days=i)).isoformat()
            cursor.execute(
                "INSERT INTO stream_readings (timestamp, parameter, value) VALUES (?, ?, ?)",
                (ts, "PM10", val)
            )

        # Insert batch data (monthly temperature averages)
        # Use months within the last 12 months from now so they're included in query
        now = datetime.now()
        monthly_temps = []
        for month_offset in range(11, -1, -1):  # 12 months back to now
            month_date = now - timedelta(days=month_offset * 30)
            month_str = month_date.strftime("%Y-%m")
            # Generate realistic temperature based on month (Northern Hemisphere)
            month_num = month_date.month
            if month_num in [12, 1, 2]:
                temp = 35.0 + month_num * 2  # Winter: ~35-40F
            elif month_num in [3, 4, 5]:
                temp = 45.0 + month_num * 4  # Spring: ~55-65F
            elif month_num in [6, 7, 8]:
                temp = 70.0 + month_num * 2  # Summer: ~80-85F
            else:
                temp = 60.0 - month_num       # Fall: ~45-55F
            monthly_temps.append((month_str, "STATION_01", "TEMP", round(temp, 1)))

        for month, station, param, avg_val in monthly_temps:
            cursor.execute(
                "INSERT INTO batch_stats (month, station_id, parameter, avg_value) VALUES (?, ?, ?, ?)",
                (month, station, param, avg_val)
            )

        conn.commit()
        conn.close()

    def tearDown(self):
        """Clean up temporary database after each test."""
        os.close(self.db_fd)
        os.unlink(self.db_path)

    def test_compute_historical_stats(self):
        """
        Test computing historical stats from the database.

        We inserted 30 PM2.5 values with mean ~25 and std ~8.
        Let's verify the computed stats match our expectations.
        """
        stats = compute_historical_stats(
            db_path=self.db_path,
            parameter="PM2.5",
            table="stream_readings",
            value_column="value",
            lookback_days=30
        )

        self.assertEqual(stats.parameter, "PM2.5")
        self.assertEqual(stats.count, 30)

        # Mean should be close to 25 (our test data average)
        self.assertGreater(stats.mean, 20)
        self.assertLess(stats.mean, 30)

        # Std should be > 0 (we have variation in our test data)
        self.assertGreater(stats.std, 0)

        # Timestamp should be recent
        self.assertIsInstance(stats.computed_at, datetime)

    def test_compute_historical_stats_different_parameters(self):
        """Test that we get different stats for different parameters."""
        stats_pm25 = compute_historical_stats(
            db_path=self.db_path,
            parameter="PM2.5",
            table="stream_readings",
            lookback_days=30
        )

        stats_pm10 = compute_historical_stats(
            db_path=self.db_path,
            parameter="PM10",
            table="stream_readings",
            lookback_days=30
        )

        # PM10 values are higher than PM2.5 values
        self.assertGreater(stats_pm10.mean, stats_pm25.mean)

    def test_compute_historical_stats_no_data(self):
        """
        Test that we get a ValueError for a parameter with no data.
        """
        with self.assertRaises(ValueError) as context:
            compute_historical_stats(
                db_path=self.db_path,
                parameter="NO2",  # No NO2 data in our test DB
                table="stream_readings",
                lookback_days=30
            )

        self.assertIn("Insufficient historical data", str(context.exception))

    def test_compute_batch_historical_stats(self):
        """
        Test computing stats from batch_stats table.
        """
        stats = compute_batch_historical_stats(
            db_path=self.db_path,
            parameter="TEMP",
            table="batch_stats",
            value_column="avg_value",
            months_of_history=12
        )

        self.assertEqual(stats.parameter, "TEMP")
        self.assertEqual(stats.count, 12)  # We inserted 12 months

        # Temperature mean should be somewhere between winter (32°F) and summer (79°F)
        self.assertGreater(stats.mean, 50)
        self.assertLess(stats.mean, 65)

    def test_precompute_all_stats(self):
        """
        Test precomputing stats for multiple parameters at once.
        """
        stats_cache = precompute_all_stats(
            db_path=self.db_path,
            parameters=["PM2.5", "PM10"],
            table="stream_readings",
            lookback_days=30
        )

        self.assertIn("PM2.5", stats_cache)
        self.assertIn("PM10", stats_cache)
        self.assertEqual(len(stats_cache), 2)

        # Both should have valid stats
        self.assertGreater(stats_cache["PM2.5"].count, 0)
        self.assertGreater(stats_cache["PM10"].count, 0)

    def test_precompute_all_stats_partial_failure(self):
        """
        Test that precompute continues even if one parameter fails.
        """
        stats_cache = precompute_all_stats(
            db_path=self.db_path,
            parameters=["PM2.5", "NO2"],  # NO2 doesn't exist
            table="stream_readings",
            lookback_days=30
        )

        # PM2.5 should succeed even though NO2 failed
        self.assertIn("PM2.5", stats_cache)
        self.assertNotIn("NO2", stats_cache)

    def test_save_anomaly_result(self):
        """
        Test saving an anomaly result to the database.
        """
        result = AnomalyResult(
            is_anomaly=True,
            value=50.0,
            historical_mean=25.0,
            historical_std=8.0,
            z_score=3.125,
            parameter="PM2.5",
            timestamp=datetime.now(),
            severity="critical"
        )

        save_anomaly_result(self.db_path, result)

        # Verify it was saved
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM anomaly_alerts WHERE parameter = 'PM2.5'")
        rows = cursor.fetchall()
        conn.close()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][2], "PM2.5")  # parameter column
        self.assertEqual(rows[0][3], 50.0)      # value column


# =============================================================================
# TEST 5: BATCH DETECTION OF MULTIPLE READINGS
# =============================================================================

class TestBatchDetection(unittest.TestCase):
    """
    Test the detect_anomalies_batch function that processes multiple readings.
    """

    def setUp(self):
        """Create test database with sample data."""
        self.db_fd, self.db_path = tempfile.mkstemp(suffix=".db")

        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE stream_readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                parameter TEXT NOT NULL,
                value REAL NOT NULL
            )
        """)

        # Insert historical data with recent timestamps (within last 30 days)
        base = datetime.now() - timedelta(days=10)
        for i in range(50):
            cursor.execute(
                "INSERT INTO stream_readings (timestamp, parameter, value) VALUES (?, ?, ?)",
                ((base + timedelta(hours=i)).isoformat(), "PM2.5", 20.0 + (i % 10))
            )
            cursor.execute(
                "INSERT INTO stream_readings (timestamp, parameter, value) VALUES (?, ?, ?)",
                ((base + timedelta(hours=i)).isoformat(), "PM10", 35.0 + (i % 15))
            )

        conn.commit()
        conn.close()

    def tearDown(self):
        os.close(self.db_fd)
        os.unlink(self.db_path)

    def test_batch_detection_all_normal(self):
        """
        Test with readings that should all be normal.
        """
        readings = [
            {"parameter": "PM2.5", "value": 22.0, "timestamp": datetime.now().isoformat()},
            {"parameter": "PM10", "value": 38.0, "timestamp": datetime.now().isoformat()},
        ]

        results = detect_anomalies_batch(readings, self.db_path)

        self.assertEqual(len(results), 2)
        self.assertFalse(results[0].is_anomaly)
        self.assertFalse(results[1].is_anomaly)

    def test_batch_detection_with_anomaly(self):
        """
        Test with one normal and one anomalous reading.
        """
        readings = [
            {"parameter": "PM2.5", "value": 22.0},  # Normal
            {"parameter": "PM2.5", "value": 80.0},  # ANOMALY!
        ]

        results = detect_anomalies_batch(readings, self.db_path)

        self.assertEqual(len(results), 2)
        self.assertFalse(results[0].is_anomaly)
        self.assertTrue(results[1].is_anomaly)
        # Z-score should be very high (value=80 vs mean~24, so Z >> 2)
        self.assertGreater(results[1].z_score, 15.0)

    def test_batch_detection_multiple_parameters(self):
        """
        Test with readings for multiple different parameters.
        """
        readings = [
            {"parameter": "PM2.5", "value": 25.0},
            {"parameter": "PM10", "value": 40.0},
            {"parameter": "PM2.5", "value": 30.0},
        ]

        results = detect_anomalies_batch(readings, self.db_path)

        self.assertEqual(len(results), 3)

        # Check that parameters are preserved
        params = [r.parameter for r in results]
        self.assertEqual(params.count("PM2.5"), 2)
        self.assertEqual(params.count("PM10"), 1)

    def test_batch_detection_unknown_parameter(self):
        """
        Test handling of a parameter with no historical data.
        """
        readings = [
            {"parameter": "PM2.5", "value": 25.0},  # Has data
            {"parameter": "O3", "value": 100.0},     # No historical data!
        ]

        results = detect_anomalies_batch(readings, self.db_path)

        self.assertEqual(len(results), 2)
        # O3 should have severity="unknown" since we have no data
        o3_result = [r for r in results if r.parameter == "O3"][0]
        self.assertEqual(o3_result.severity, "unknown")


# =============================================================================
# TEST 6: SLIDING WINDOW DETECTOR
# =============================================================================

class TestSlidingWindowDetector(unittest.TestCase):
    """
    Test the SlidingWindowAnomalyDetector class.
    """

    def test_sliding_window_basic(self):
        """
        Test basic sliding window operation.
        """
        detector = SlidingWindowAnomalyDetector(window_size=10, threshold=2.0)

        # Feed 20 normal readings (mean ~50, std ~5)
        import random
        random.seed(42)
        for _ in range(20):
            val = random.gauss(50, 5)
            detector.update("PM2.5", val)

        # Now test with a normal value - should not be anomalous
        result = detector.update("PM2.5", 52.0)
        self.assertFalse(result.is_anomaly)

        # Test with an extreme value - should be anomalous
        result = detector.update("PM2.5", 100.0)
        self.assertTrue(result.is_anomaly)

    def test_window_size_limit(self):
        """
        Test that the window doesn't grow beyond its size limit.
        """
        detector = SlidingWindowAnomalyDetector(window_size=5)

        # Add 10 values
        for i in range(10):
            detector.update("TEST", float(i))

        # Window should only contain the last 5 values (5, 6, 7, 8, 9)
        self.assertEqual(len(detector.windows["TEST"]), 5)
        self.assertEqual(detector.windows["TEST"], [5.0, 6.0, 7.0, 8.0, 9.0])

    def test_separate_windows_per_parameter(self):
        """
        Test that different parameters have separate windows.
        """
        detector = SlidingWindowAnomalyDetector(window_size=10)

        detector.update("PM2.5", 25.0)
        detector.update("PM10", 40.0)

        self.assertIn("PM2.5", detector.windows)
        self.assertIn("PM10", detector.windows)
        self.assertEqual(len(detector.windows["PM2.5"]), 1)
        self.assertEqual(len(detector.windows["PM10"]), 1)

    def test_leave_one_out(self):
        """
        Test the leave-one-out detection method.

        This is more accurate because it excludes the current value from stats.
        """
        detector = SlidingWindowAnomalyDetector(window_size=10, threshold=2.0)

        # Fill window with varied values (mean ~25, std ~3)
        # Using varied values ensures std > 0, so anomaly detection works
        test_values = [22.0, 28.0, 24.0, 26.0, 23.0, 27.0, 25.0, 21.0, 29.0, 25.0]
        for val in test_values:
            detector.update("PM2.5", val)

        # With leave-one-out, the stats are computed from the 9 historical values
        # (excluding the one we're testing), so an extreme value should be flagged
        result = detector.detect_leave_one_out("PM2.5", 100.0)
        self.assertTrue(result.is_anomaly)
        # Z-score should be very high for such an extreme value
        self.assertGreater(result.z_score, 10.0)

    def test_insufficient_data(self):
        """
        Test behavior when window has very few values.
        """
        detector = SlidingWindowAnomalyDetector(window_size=10)

        # Only 1 value - not enough for std
        result = detector.update("PM2.5", 25.0)
        self.assertEqual(result.severity, "unknown")


# =============================================================================
# RUN TESTS
# =============================================================================

if __name__ == "__main__":
    unittest.main(verbosity=2)
