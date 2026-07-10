# Anomaly Detection Module - Complete Documentation

## Your Task: Person 5 - Anomaly Detection

You are responsible for building the **shared anomaly detection module** that both the **Stream Consumer** (Person 3) and the **Airflow Batch Pipeline** (Person 4) will use to detect unusual air quality readings.

---

## Table of Contents

1. [What is Anomaly Detection?](#what-is-anomaly-detection)
2. [The Z-Score Method](#the-z-score-method)
3. [Your Deliverables](#your-deliverables)
4. [File Structure](#file-structure)
5. [Core Module: `anomaly.py`](#core-module-anomalypy)
6. [Integration with Stream Consumer](#integration-with-stream-consumer)
7. [Integration with Airflow Batch](#integration-with-airflow-batch)
8. [Testing](#testing)
9. [Understanding the Math](#understanding-the-math)
10. [Common Questions](#common-questions)

---

## What is Anomaly Detection?

**Anomaly detection** is the process of identifying data points that are significantly different from normal patterns.

### Real-World Examples in Our Project:

| Scenario | Normal Reading | Anomalous Reading | Why It's a Problem |
|----------|---------------|-------------------|-------------------|
| Factory accident | PM2.5: 35 ug/m3 | PM2.5: 150 ug/m3 | Toxic air, health emergency |
| Wildfire smoke | PM2.5: 30 ug/m3 | PM2.5: 80 ug/m3 | Respiratory hazard |
| Sensor malfunction | Varies hour to hour | Stuck at 25.0 for 6 hours | Broken equipment |
| Heat wave | July: 75F average | July: 100F average | Climate extreme |

### Why Not Just Use Hard Thresholds?

You might ask: "Why not just flag PM2.5 > 50 as bad?"

**Problem:** Different locations have different baselines:
- Rural area: PM2.5 normally 10 ug/m3 → 50 is EXTREME
- Urban area: PM2.5 normally 40 ug/m3 → 50 is slightly elevated
- Industrial area: PM2.5 normally 80 ug/m3 → 50 is unusually LOW

**Solution:** The Z-score method adapts to each location's normal baseline automatically!

---

## The Z-Score Method

### Formula

```
Z = (X - μ) / σ
```

Where:
- **X** = the current reading (e.g., today's PM2.5)
- **μ** (mu) = the historical average for this parameter at this location
- **σ** (sigma) = the historical standard deviation (how much readings normally vary)
- **Z** = how many standard deviations the reading is from normal

### Interpretation

| Z-Score Range | Severity | Meaning |
|---------------|----------|---------|
| -2 < Z < 2 | normal | Within expected range (95% of data) |
| -3 <= Z <= -2 or 2 <= Z <= 3 | warning | Unusual, worth monitoring |
| Z < -3 or Z > 3 | critical | Very extreme, investigate immediately! |

### Visual Example

```
    Normal Range (95%)              Warning        Critical
<------------------------|------------------|------------------>
         |               |                  |
    μ-2σ  |          μ   |  μ+2σ            |  μ+3σ
         |               |                  |
    15   |      25       |    35            |    45
         |               |                  |
    Reading = 25  (Z=0, normal)
    Reading = 35  (Z=1, normal)
    Reading = 45  (Z=2, WARNING!)
    Reading = 65  (Z=4, CRITICAL!!!)
```

*Example: Historical mean PM2.5 = 25, std = 10*

---

## Your Deliverables

From the task list, you need to deliver:

### 1. Build the shared `anomaly.py` module with Z-score logic
- Calculate Z-scores from historical statistics
- Classify severity (normal/warning/critical)
- Handle edge cases (zero std, missing data)

### 2. Flag readings more than 2 standard deviations from mean
- Default threshold: Z >= 2.0
- Configurable for different sensitivity levels

### 3. Integrate into the Stream Consumer (Person 3)
- Real-time anomaly detection on 5-minute rolling averages
- Save alerts to `anomaly_alerts` table
- Must be fast (sub-millisecond per check)

### 4. Integrate into the Airflow Batch DAG (Person 4)
- Historical anomaly detection on monthly aggregates
- Check each month's temperature against past 12 months
- Save alerts to same `anomaly_alerts` table

### 5. Unit test with known values
- Verify Z-score calculations are mathematically correct
- Test severity classification at boundaries
- Test database integration
- Test batch processing
- All tests must pass

---

## File Structure

```
anomaly_detection/
├── src/
│   └── anomaly.py              # <-- YOUR MAIN MODULE (the shared code)
├── tests/
│   ├── test_anomaly.py         # <-- 41 unit tests (all must pass)
│   └── validate_integration.py # <-- End-to-end validation script
├── integration_examples/
│   ├── stream_consumer_integration.py  # <-- Example for Person 3
│   └── airflow_batch_integration.py    # <-- Example for Person 4
└── docs/
    └── README.md               # <-- This documentation
```

---

## Core Module: `anomaly.py`

### Key Components

#### 1. Data Classes

```python
@dataclass
class AnomalyResult:
    is_anomaly: bool      # Was this flagged?
    value: float          # The reading value
    historical_mean: float# Normal average
    historical_std: float # Normal variation
    z_score: float        # How abnormal (Z = (X-μ)/σ)
    parameter: str        # "PM2.5", "TEMP", etc.
    timestamp: datetime   # When it was checked
    severity: str         # "normal", "warning", "critical"
```

**Why use dataclasses?** They automatically create `__init__`, `__repr__`, and comparison methods, making the code cleaner and less error-prone than dictionaries.

#### 2. Z-Score Calculation

```python
def calculate_z_score(value: float, mean: float, std: float) -> float:
    if std == 0:
        return 0.0  # Can't divide by zero!
    return (value - mean) / std
```

**Edge case handling:** When all historical values are identical (std=0), we return 0 instead of crashing. This happens when a sensor first starts collecting data.

#### 3. Severity Classification

```python
def classify_severity(z_score: float, threshold: float = 2.0) -> str:
    abs_z = abs(z_score)
    if abs_z < threshold:
        return "normal"
    elif abs_z < 3.0:
        return "warning"
    else:
        return "critical"
```

**Three levels instead of two:** This gives the dashboard team (Person 6) more information. Critical anomalies might trigger immediate alerts, while warnings just get logged.

#### 4. Historical Stats Computation

```python
def compute_historical_stats(db_path, parameter, table, lookback_days=30):
    # Queries the database for the last N days
    # Calculates mean and standard deviation
    # Returns HistoricalStats object
```

**Why look back 30 days?**
- Air quality follows seasonal patterns (summer vs winter)
- Too much history includes outdated seasonal patterns
- 30 days provides enough data for statistics while staying current
- Configurable via the `lookback_days` parameter

#### 5. Main Detection Function

```python
def detect_anomaly(value, historical_stats, timestamp, threshold=2.0) -> AnomalyResult:
    # 1. Calculate Z-score
    # 2. Check if |Z| >= threshold
    # 3. Classify severity
    # 4. Return complete result
```

This is the primary function that both Person 3 and Person 4 will call.

#### 6. Performance Optimization

```python
def precompute_all_stats(db_path, parameters, table, lookback_days=30):
    # Compute stats for ALL parameters at once
    # Returns dict: {"PM2.5": stats, "PM10": stats, ...}
```

**Why pre-compute?** Computing stats from the database on every message would be SLOW. We compute once at startup and cache the results. The stream consumer refreshes these every 30 minutes.

#### 7. Sliding Window Detector (Advanced)

```python
class SlidingWindowAnomalyDetector:
    # Maintains a rolling window of recent readings in memory
    # Updates stats incrementally (no database queries needed)
    # Best for very high-frequency streams
```

**When to use:** When processing thousands of messages per second and database queries become a bottleneck.

---

## Integration with Stream Consumer

### What Person 3 Needs to Do

Person 3 has a Kafka consumer that reads air quality data every 60 seconds. Here's how they integrate your module:

```python
# 1. Import your module
from anomaly import detect_anomaly, compute_historical_stats, precompute_all_stats

# 2. At startup, pre-compute historical stats
stats_cache = precompute_all_stats(
    db_path="/data/air_quality.db",
    parameters=["PM2.5", "PM10", "TEMP"],
    table="stream_readings",
    lookback_days=30
)

# 3. For each 5-minute aggregated reading:
result = detect_anomaly(
    value=aggregated_pm25_value,
    historical_stats=stats_cache["PM2.5"],
    threshold=2.0
)

# 4. If anomaly, save alert for dashboard
if result.is_anomaly:
    save_anomaly_result(db_path, result)
```

### Data Flow

```
Kafka Topic (air_quality_raw)
    |
    v
[Person 3: Consumer] reads every 60s
    |
    v
[Rolling Window Buffer] aggregates to 5-min averages
    |
    v
[YOUR MODULE: detect_anomaly()] checks each average
    |
    +---> Normal? -----> Save to stream_readings table
    |
    +---> Anomaly? ----> Save to stream_readings table
                        + Save to anomaly_alerts table
                        + Log warning
```

### Real-Time Requirements

- **Speed:** Each anomaly check takes < 1 millisecond with cached stats
- **Latency:** Total pipeline latency from sensor to alert: < 5 minutes
- **Throughput:** Can handle hundreds of parameters simultaneously

See the full example in `integration_examples/stream_consumer_integration.py`

---

## Integration with Airflow Batch

### What Person 4 Needs to Do

Person 4 has an Airflow DAG that processes NOAA weather data monthly. Here's how they integrate your module:

```python
# 1. Import your module
from anomaly import detect_anomaly, compute_batch_historical_stats

# 2. For each monthly record after saving to batch_stats:
historical_stats = compute_batch_historical_stats(
    db_path="/data/air_quality.db",
    parameter="TEMP",
    table="batch_stats",
    months_of_history=12
)

# 3. Check if this month is anomalous
result = detect_anomaly(
    value=monthly_avg_temp,
    historical_stats=historical_stats,
    threshold=2.0
)

# 4. If anomaly, save with source='batch'
if result.is_anomaly:
    save_anomaly_to_db(result, source="batch")
```

### Data Flow

```
NOAA S3 Bucket (noaa-gsod-pds)
    |
    v
[Person 4: Airflow DAG] downloads monthly
    |
    v
[Pandas Processing] computes monthly averages
    |
    v
[Saves to batch_stats table]
    |
    v
[YOUR MODULE: detect_anomaly()] checks each month
    |
    +---> Normal? -----> Continue
    |
    +---> Anomaly? ----> Save to anomaly_alerts table (source='batch')
```

### Differences from Stream Detection

| Aspect | Stream | Batch |
|--------|--------|-------|
| Time scale | 5 minutes | 1 month |
| Data source | Live sensors | NOAA historical |
| Purpose | Immediate alerts | Climate trends |
| Check frequency | Every 5 minutes | Once per DAG run |
| Historical window | 30 days | 12 months |
| Source tag | "stream" | "batch" |

See the full example in `integration_examples/airflow_batch_integration.py`

---

## Testing

### Running the Tests

```bash
# Run all 41 unit tests
cd anomaly_detection
python -m pytest tests/test_anomaly.py -v

# Run just the Z-score tests
python -m pytest tests/test_anomaly.py::TestZScore -v

# Run the integration validation
python tests/validate_integration.py
```

### Test Coverage

| Test Class | Tests | What It Tests |
|------------|-------|---------------|
| TestZScore | 8 | Core math formula with hand-verified values |
| TestClassifySeverity | 10 | Severity levels at boundaries |
| TestDetectAnomaly | 7 | Full detection pipeline |
| TestDatabaseIntegration | 7 | SQLite queries and data storage |
| TestBatchDetection | 4 | Multiple readings at once |
| TestSlidingWindowDetector | 5 | In-memory window operations |

### Integration Validation Scenarios

| Scenario | Description | Expected Result |
|----------|-------------|-----------------|
| Spike | 5x std above mean | CRITICAL anomaly |
| Gradual rise | 2.5x std above mean | WARNING anomaly |
| Sensor stuck | Identical values | Normal (if near mean) |
| Extreme heat | 95F vs 54F average | WARNING/CRITICAL |
| Normal temp | 73F vs 54F average | Normal |
| Batch processing | 4 readings at once | 2 anomalies detected |
| Performance | Cached stats | < 1ms per check |

---

## Understanding the Math

### Example Walkthrough

**Scenario:** City sensor reports PM2.5 = 85 ug/m3. Is this anomalous?

**Step 1:** Get historical data (last 30 days)
- Readings: [20, 25, 30, 22, 28, 35, 24, 26, 29, 31, ...] (30 values)
- Mean (μ) = 27.3
- Std (σ) = 8.2

**Step 2:** Calculate Z-score
```
Z = (85 - 27.3) / 8.2
Z = 57.7 / 8.2
Z = 7.03
```

**Step 3:** Classify
```
|Z| = 7.03 >= 3.0  →  CRITICAL!
```

**Result:** This is an extreme anomaly! The reading is 7 standard deviations above normal. Something serious is happening (chemical spill, wildfire, etc.).

### Why Standard Deviation?

Standard deviation measures how spread out data is:

- **Low std (σ=2):** Readings are very consistent. Any small deviation is suspicious.
  - Example: Factory cleanroom - PM2.5 normally 2±2. Reading of 10 → Z=4 → CRITICAL!

- **High std (σ=20):** Readings vary a lot. Only large deviations are suspicious.
  - Example: Dusty construction area - PM2.5 normally 50±20. Reading of 10 → Z=-2 → WARNING

This is why Z-scores are better than fixed thresholds!

---

## Common Questions

### Q: Why 2 standard deviations as the threshold?

In a normal distribution:
- ±1σ covers ~68% of data
- ±2σ covers ~95% of data
- ±3σ covers ~99.7% of data

Using 2σ means we flag the most extreme 5% of readings. This is a standard statistical threshold that balances catching real anomalies vs. false positives.

### Q: What if a sensor is brand new and has no history?

The module handles this gracefully:
1. `compute_historical_stats()` raises a `ValueError` if fewer than 2 readings exist
2. The integration code catches this and marks readings as `severity="unknown"`
3. Once enough data is collected (2+ readings), normal detection begins

### Q: What if all historical readings are identical (std=0)?

This happens when a sensor is stuck. The module:
1. Detects std=0 and returns Z=0 (instead of crashing with division by zero)
2. Logs a warning about "insufficient data diversity"
3. The reading is marked as normal (conservative approach)

### Q: How does the stream consumer handle performance?

1. **Pre-computation:** Stats are computed once at startup, not per message
2. **Caching:** Stats are stored in a Python dict: `stats_cache["PM2.5"]`
3. **Periodic refresh:** Stats are refreshed every 30 minutes to stay current
4. **Result:** Each anomaly check takes < 1 millisecond

### Q: How do stream and batch anomalies share the same table?

Both write to the `anomaly_alerts` table with a `source` column:
- Stream anomalies: `source='stream'`
- Batch anomalies: `source='batch'`

The dashboard (Person 6) can filter by source or show all together.

### Q: Can we change the threshold without changing code?

Yes! The threshold is a parameter:
```python
# More sensitive (flag more readings)
detect_anomaly(value, stats, threshold=1.5)

# Less sensitive (only extreme cases)
detect_anomaly(value, stats, threshold=3.0)
```

### Q: What pollutants can this detect anomalies for?

Any! The module is parameter-agnostic. It works for:
- PM2.5, PM10 (particulate matter)
- NO2, CO, O3 (gases)
- TEMP (temperature)
- Any numeric sensor reading

---

## Quick Reference Card

### For Person 3 (Stream Consumer)

```python
from anomaly import detect_anomaly, precompute_all_stats, save_anomaly_result

# Startup
stats_cache = precompute_all_stats(db_path, ["PM2.5", "PM10", "TEMP"])

# Per reading
result = detect_anomaly(value, stats_cache["PM2.5"])
if result.is_anomaly:
    save_anomaly_result(db_path, result)
```

### For Person 4 (Airflow Batch)

```python
from anomaly import detect_anomaly, compute_batch_historical_stats, save_anomaly_result

# Per monthly record
stats = compute_batch_historical_stats(db_path, "TEMP", "batch_stats")
result = detect_anomaly(monthly_avg, stats)
if result.is_anomaly:
    save_anomaly_result(db_path, result)
```

### For Person 6 (Dashboard)

Query the `anomaly_alerts` table:

```sql
-- Get all anomalies from today
SELECT * FROM anomaly_alerts
WHERE is_anomaly = 1
  AND timestamp >= date('now')
ORDER BY z_score DESC;

-- Count by severity
SELECT severity, COUNT(*) FROM anomaly_alerts
WHERE timestamp >= date('now', '-7 days')
GROUP BY severity;
```

---

## Summary

You are building the **brain** of the monitoring system:

1. ** anomaly.py** - The shared math module (Z-score calculations)
2. **Person 3 integration** - Real-time alerts (5-minute latency)
3. **Person 4 integration** - Historical trend detection (monthly)
4. **Tests** - 41 unit tests ensuring correctness
5. **Validation** - 7 realistic scenarios demonstrating functionality

Your module enables the entire team to answer the critical question:

> **"Is the current air quality reading normal for this location and time, or is something unusual happening?"**

The Z-score method provides a statistically rigorous, adaptive answer that works across all locations and seasons.
