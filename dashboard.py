"""
dashboard.py
Streamlit dashboard for the Unified Batch & Stream Analytics project.

Reads team outputs:
- Person 3: air_quality.db -> stream_readings
- Person 4/5: environmental.db -> batch_stats + anomaly_alerts

Run:
    streamlit run dashboard.py
"""

from pathlib import Path
import sqlite3

import pandas as pd
import streamlit as st
try:
    # pyrefly: ignore [missing-import]
    from streamlit_autorefresh import st_autorefresh
    HAS_AUTOREFRESH = True
except ImportError:
    HAS_AUTOREFRESH = False

STREAM_DB_CANDIDATES = [
    Path("air_quality.db"),
    Path("data/db/air_quality.db"),
    Path("data/db/environmental.db"),
]

BATCH_DB_CANDIDATES = [
    Path("environmental.db"),
    Path("data/db/environmental.db"),
]


def first_existing(paths):
    for path in paths:
        if path.exists():
            return path
    return paths[0]


STREAM_DB = first_existing(STREAM_DB_CANDIDATES)
BATCH_DB = first_existing(BATCH_DB_CANDIDATES)

st.set_page_config(page_title="Go Green Environmental Monitoring Dashboard", layout="wide")
st.title("🌍 Go Green Environmental Monitoring Dashboard")
st.caption("Unified Batch & Stream Analytics — Kafka + Airflow + SQLite + Streamlit")


def db_exists(db_path: Path) -> bool:
    return db_path.exists() and db_path.is_file()


def table_exists(db_path: Path, table_name: str) -> bool:
    if not db_exists(db_path):
        return False
    try:
        with sqlite3.connect(db_path) as conn:
            result = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
                (table_name,),
            ).fetchone()
        return result is not None
    except Exception:
        return False


def query(db_path: Path, sql: str) -> pd.DataFrame:
    if not db_exists(db_path):
        return pd.DataFrame()
    try:
        with sqlite3.connect(db_path) as conn:
            return pd.read_sql_query(sql, conn)
    except Exception as exc:
        st.warning(f"Could not read {db_path}: {exc}")
        return pd.DataFrame()


def safe_metric_value(row, column, suffix=""):
    if column not in row.index or pd.isna(row[column]):
        return "N/A"
    return f"{row[column]}{suffix}"


def prepare_time_series(df: pd.DataFrame, timestamp_col: str = "timestamp") -> pd.DataFrame:
    chart_df = df.copy()
    if timestamp_col in chart_df.columns:
        chart_df[timestamp_col] = pd.to_datetime(chart_df[timestamp_col], errors="coerce")
        chart_df = chart_df.dropna(subset=[timestamp_col]).sort_values(timestamp_col)
        chart_df = chart_df.set_index(timestamp_col)
    return chart_df


def available_columns(df: pd.DataFrame, columns: list[str]) -> list[str]:
    return [column for column in columns if column in df.columns]


live_tab, history_tab, alerts_tab = st.tabs([
    "📡 Live Monitor",
    "📈 Historical Trends",
    "🚨 Alerts",
])

# ----------------------------- Live Monitor -----------------------------
with live_tab:
    if HAS_AUTOREFRESH:
        st_autorefresh(interval=30 * 1000, key="live_refresh")
    else:
        st.button("🔄 Refresh Now")

    st.subheader("Live Air Quality Readings")

    if not db_exists(STREAM_DB):
        st.info(
            f"No live stream database found yet: `{STREAM_DB}`. "
            "Ask Person 3 to run `consumer.py`; it should generate `air_quality.db`."
        )
    elif not table_exists(STREAM_DB, "stream_readings"):
        st.info("`air_quality.db` exists, but table `stream_readings` was not found.")
    else:
        stream_df = query(
            STREAM_DB,
            "SELECT * FROM stream_readings ORDER BY timestamp DESC LIMIT 500",
        )

        if stream_df.empty:
            st.info("`stream_readings` table exists but has no rows yet.")
        else:
            latest = stream_df.iloc[0]

            col1, col2, col3 = st.columns(3)
            col1.metric("PM2.5 latest", safe_metric_value(latest, "pm25", " µg/m³"))
            col2.metric("PM10 latest", safe_metric_value(latest, "pm10", " µg/m³"))
            col3.metric("Temperature latest", safe_metric_value(latest, "temperature", " °C"))

            station_col = "station" if "station" in stream_df.columns else "station_id"
            station_value = latest[station_col] if station_col in stream_df.columns else "N/A"
            st.caption(f"Station: {station_value} | Last update: {latest.get('timestamp', 'N/A')}")

            numeric_live_cols = available_columns(
                stream_df,
                ["pm25", "pm10", "temperature", "avg_pm25", "avg_pm10", "avg_temperature"],
            )
            for column in numeric_live_cols:
                stream_df[column] = pd.to_numeric(stream_df[column], errors="coerce")

            latest_100 = prepare_time_series(stream_df.head(100))

            raw_cols = available_columns(stream_df, ["pm25", "pm10", "temperature"])
            if raw_cols:
                st.subheader("Raw Readings Over Time")
                st.line_chart(latest_100[raw_cols])

            avg_cols = ["timestamp", "avg_pm25", "avg_pm10", "avg_temperature"]
            available_avg_cols = [col for col in avg_cols if col in stream_df.columns]
            if len(available_avg_cols) > 1:
                st.subheader("5-minute Rolling Averages")
                chart_df = prepare_time_series(stream_df[available_avg_cols])
                st.line_chart(chart_df)

            compare_pairs = [
                ("PM2.5 Raw vs Rolling Average", ["pm25", "avg_pm25"]),
                ("PM10 Raw vs Rolling Average", ["pm10", "avg_pm10"]),
                ("Temperature Raw vs Rolling Average", ["temperature", "avg_temperature"]),
            ]

            for title, columns in compare_pairs:
                pair_cols = available_columns(stream_df, columns)
                if len(pair_cols) == 2:
                    st.subheader(title)
                    st.line_chart(latest_100[pair_cols])

            if {"pm25", "pm10"}.issubset(stream_df.columns):
                st.subheader("PM2.5 vs PM10 Relationship")
                scatter_df = stream_df[["pm25", "pm10"]].dropna()
                if not scatter_df.empty:
                    st.scatter_chart(scatter_df, x="pm25", y="pm10")

            st.subheader("Recent Stream Readings")
            st.dataframe(stream_df.head(50), use_container_width=True)

# --------------------------- Historical Trends ---------------------------
with history_tab:
    st.subheader("Historical Weather Trends")

    if not db_exists(BATCH_DB):
        st.info(
            f"No batch database found: `{BATCH_DB}`. "
            "Copy Person 4's `environmental.db` into this folder."
        )
    elif not table_exists(BATCH_DB, "batch_stats"):
        st.info("`environmental.db` exists, but table `batch_stats` was not found.")
    else:
        batch_df = query(
            BATCH_DB,
            "SELECT * FROM batch_stats ORDER BY year_month ASC",
        )

        if batch_df.empty:
            st.info("`batch_stats` table exists but has no rows.")
        else:
            station_name = batch_df["station_name"].iloc[0] if "station_name" in batch_df.columns else "N/A"
            st.caption(f"Station: {station_name} | Rows: {len(batch_df)}")

            metric_cols = [
                "avg_temperature_c",
                "avg_dewpoint_c",
                "avg_wind_speed_ms",
                "total_precipitation_mm",
            ]
            for column in available_columns(batch_df, metric_cols):
                batch_df[column] = pd.to_numeric(batch_df[column], errors="coerce")

            summary_cols = st.columns(4)
            if "avg_temperature_c" in batch_df.columns:
                summary_cols[0].metric(
                    "Avg Temperature",
                    f"{batch_df['avg_temperature_c'].mean():.2f} °C",
                )
            if "avg_dewpoint_c" in batch_df.columns:
                summary_cols[1].metric(
                    "Avg Dewpoint",
                    f"{batch_df['avg_dewpoint_c'].mean():.2f} °C",
                )
            if "avg_wind_speed_ms" in batch_df.columns:
                summary_cols[2].metric(
                    "Avg Wind",
                    f"{batch_df['avg_wind_speed_ms'].mean():.2f} m/s",
                )
            if "total_precipitation_mm" in batch_df.columns:
                summary_cols[3].metric(
                    "Total Rain",
                    f"{batch_df['total_precipitation_mm'].sum():.2f} mm",
                )

            col1, col2 = st.columns(2)
            with col1:
                if "avg_temperature_c" in batch_df.columns:
                    st.subheader("🌡️ Monthly Avg Temperature (°C)")
                    st.line_chart(batch_df.set_index("year_month")["avg_temperature_c"])
            with col2:
                if "avg_dewpoint_c" in batch_df.columns:
                    st.subheader("💧 Monthly Avg Dewpoint (°C)")
                    st.line_chart(batch_df.set_index("year_month")["avg_dewpoint_c"])

            col3, col4 = st.columns(2)
            with col3:
                if "avg_wind_speed_ms" in batch_df.columns:
                    st.subheader("💨 Monthly Avg Wind Speed (m/s)")
                    st.line_chart(batch_df.set_index("year_month")["avg_wind_speed_ms"])
            with col4:
                if "total_precipitation_mm" in batch_df.columns:
                    st.subheader("🌧️ Monthly Total Precipitation (mm)")
                    st.bar_chart(batch_df.set_index("year_month")["total_precipitation_mm"])

            weather_cols = available_columns(
                batch_df,
                [
                    "avg_temperature_c",
                    "avg_dewpoint_c",
                    "avg_wind_speed_ms",
                    "total_precipitation_mm",
                ],
            )
            if len(weather_cols) > 1:
                st.subheader("All Historical Weather Metrics")
                st.line_chart(batch_df.set_index("year_month")[weather_cols])

            if {"avg_temperature_c", "avg_dewpoint_c"}.issubset(batch_df.columns):
                st.subheader("Temperature vs Dewpoint")
                st.scatter_chart(
                    batch_df[["avg_temperature_c", "avg_dewpoint_c"]].dropna(),
                    x="avg_temperature_c",
                    y="avg_dewpoint_c",
                )

            st.subheader("batch_stats Table")
            st.dataframe(batch_df, use_container_width=True)

# -------------------------------- Alerts ---------------------------------
with alerts_tab:
    st.subheader("Anomaly Alerts")

    if not db_exists(BATCH_DB):
        st.info(f"No anomaly database found: `{BATCH_DB}`.")
    elif not table_exists(BATCH_DB, "anomaly_alerts"):
        st.info("No `anomaly_alerts` table found yet.")
    else:
        alerts_df = query(
            BATCH_DB,
            "SELECT * FROM anomaly_alerts ORDER BY timestamp DESC",
        )

        if alerts_df.empty:
            st.success("✅ No anomaly alerts found.")
        else:
            total_alerts = len(alerts_df)
            warning_count = len(alerts_df[alerts_df["severity"] == "warning"]) if "severity" in alerts_df.columns else 0
            critical_count = len(alerts_df[alerts_df["severity"] == "critical"]) if "severity" in alerts_df.columns else 0

            c1, c2, c3 = st.columns(3)
            c1.metric("Total Alerts", total_alerts)
            c2.metric("Warnings", warning_count)
            c3.metric("Critical", critical_count)

            if "parameter" in alerts_df.columns:
                st.subheader("Alerts by Parameter")
                parameter_counts = alerts_df["parameter"].value_counts()
                st.bar_chart(parameter_counts)

            if "severity" in alerts_df.columns:
                st.subheader("Alerts by Severity")
                severity_counts = alerts_df["severity"].value_counts()
                st.bar_chart(severity_counts)

            if {"timestamp", "parameter"}.issubset(alerts_df.columns):
                alerts_timeline = alerts_df.copy()
                alerts_timeline["timestamp"] = pd.to_datetime(
                    alerts_timeline["timestamp"],
                    errors="coerce",
                )
                alerts_timeline = alerts_timeline.dropna(subset=["timestamp"])
                if not alerts_timeline.empty:
                    alerts_timeline["date"] = alerts_timeline["timestamp"].dt.date
                    timeline_counts = (
                        alerts_timeline.groupby(["date", "parameter"])
                        .size()
                        .unstack(fill_value=0)
                    )
                    st.subheader("Alerts Over Time")
                    st.line_chart(timeline_counts)

            if "severity" in alerts_df.columns:
                severity_filter = st.selectbox("Filter by severity", ["All", "warning", "critical"])
                if severity_filter != "All":
                    alerts_df = alerts_df[alerts_df["severity"] == severity_filter]

            st.dataframe(alerts_df, use_container_width=True)
