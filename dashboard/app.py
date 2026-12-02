
"""
SensorStream - Real-Time Monitoring Dashboard

The consumer writes to DuckDB and exports Parquet snapshots.
The dashboard reads Parquet through an in-memory DuckDB connection,
avoiding conflicts with the consumer's database writer process.
"""

import json
from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st


# ==================================================
# CONFIGURATION
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

DATABASE_FILE = BASE_DIR / "data" / "sensorstream.duckdb"

PARQUET_FILE = (
    BASE_DIR / "data" / "processed" / "sensor_readings.parquet"
)

METRICS_FILE = BASE_DIR / "logs" / "ingestion_metrics.json"

QUARANTINE_FILE = (
    BASE_DIR / "data" / "quarantine" / "rejected_events.jsonl"
)

ALERT_FILE = BASE_DIR / "logs" / "alerts.jsonl"


# ==================================================
# PAGE CONFIGURATION
# ==================================================

st.set_page_config(
    page_title="SensorStream | Monitoring",
    page_icon="🌡️",
    layout="wide",
    initial_sidebar_state="expanded"
)


# ==================================================
# CUSTOM STYLING
# ==================================================

st.markdown("""
<style>

.block-container {
    padding-top: 2rem;
    padding-bottom: 3rem;
}

[data-testid="stMetric"] {
    background-color: white;
    padding: 18px;
    border-radius: 12px;
    border: 1px solid #E6EAF0;
}

[data-testid="stMetricLabel"] {
    color: #64748B;
}

[data-testid="stMetricValue"] {
    color: #172554;
}

h1, h2, h3 {
    color: #172554;
}

</style>
""", unsafe_allow_html=True)


# ==================================================
# DATA LOADING
# ==================================================

def load_json_file(path):

    if not path.exists():
        return {}

    try:
        return json.loads(
            path.read_text(encoding="utf-8")
        )

    except (json.JSONDecodeError, OSError):
        return {}


def load_jsonl_file(path):

    records = []

    if not path.exists():
        return records

    try:

        with path.open(
            encoding="utf-8"
        ) as file:

            for line in file:

                try:
                    records.append(json.loads(line))

                except json.JSONDecodeError:
                    continue

    except OSError:
        pass

    return records


def load_warehouse():

    """
    Read the latest Parquet snapshot instead of opening
    the DuckDB database file used by the Kafka consumer.
    """

    if not PARQUET_FILE.exists():
        return pd.DataFrame()

    connection = duckdb.connect(database=":memory:")

    try:

        readings = connection.execute(
            """
            SELECT *
            FROM read_parquet(?)
            ORDER BY event_timestamp DESC
            """,
            [str(PARQUET_FILE)]
        ).df()

        return readings

    finally:

        connection.close()


# ==================================================
# LOAD PROJECT DATA
# ==================================================

metrics = load_json_file(METRICS_FILE)

quarantine = load_jsonl_file(QUARANTINE_FILE)

alerts = load_jsonl_file(ALERT_FILE)

try:

    readings = load_warehouse()

except (duckdb.Error, OSError) as error:

    readings = pd.DataFrame()

    st.warning(
        "The Parquet snapshot is currently unavailable. "
        "The consumer may be refreshing it. "
        "Refresh the dashboard again. "
        f"Details: {error}"
    )


# Sort alerts newest first
alerts = sorted(
    alerts,
    key=lambda item: item.get("timestamp", ""),
    reverse=True
)


# ==================================================
# CALCULATE STATISTICS
# ==================================================

total_records = len(readings)

unique_devices = (
    int(readings["device_id"].nunique())
    if total_records else 0
)

total_quarantined = len(quarantine)

total_alerts = len(alerts)

error_alerts = sum(
    1 for item in alerts
    if item.get("severity") == "ERROR"
)

info_alerts = sum(
    1 for item in alerts
    if item.get("severity") == "INFO"
)

latest_accepted = metrics.get("accepted", 0)

latest_rejected = metrics.get("rejected", 0)

latest_consumed = metrics.get("total_consumed", 0)

avg_temperature = (
    round(float(readings["temperature_c"].mean()), 2)
    if total_records else 0
)

avg_humidity = (
    round(float(readings["humidity_pct"].mean()), 2)
    if total_records else 0
)


# ==================================================
# HEADER
# ==================================================

header_left, header_right = st.columns([3, 1])

with header_left:

    st.title("🌡️ SensorStream")

    st.caption(
        "Real-Time IoT Data Ingestion & "
        "Schema Drift Monitoring"
    )

with header_right:

    st.write("")

    if st.button(
        "↻ Refresh Dashboard",
        use_container_width=True
    ):

        st.rerun()

st.divider()


# ==================================================
# SIDEBAR
# ==================================================

st.sidebar.title("SensorStream")

st.sidebar.caption("PIPELINE MONITOR")

st.sidebar.markdown("### System information")

st.sidebar.success(
    "DuckDB warehouse available"
    if DATABASE_FILE.exists()
    else "Warehouse not initialized"
)

st.sidebar.success(
    "Parquet snapshot available"
    if PARQUET_FILE.exists()
    else "Waiting for Parquet export"
)

st.sidebar.info(
    f"Kafka topic: {metrics.get('kafka_topic', 'iot-sensor-data')}"
)

st.sidebar.info(
    f"Consumer group: {metrics.get('consumer_group', 'N/A')}"
)

st.sidebar.divider()

st.sidebar.markdown("### Latest consumer run")

st.sidebar.write(
    f"Consumed: **{latest_consumed}**"
)

st.sidebar.write(
    f"Accepted: **{latest_accepted}**"
)

st.sidebar.write(
    f"Rejected: **{latest_rejected}**"
)

st.sidebar.divider()

st.sidebar.markdown("### Alert summary")

st.sidebar.write(
    f"Total alerts: **{total_alerts}**"
)

st.sidebar.write(
    f"Error alerts: **{error_alerts}**"
)

st.sidebar.caption(
    "SensorStream | Data Engineering Project"
)


# ==================================================
# PIPELINE OVERVIEW
# ==================================================

st.subheader("Pipeline Overview")

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "Stored Records",
    total_records
)

col2.metric(
    "Devices Monitored",
    unique_devices
)

col3.metric(
    "Quarantined Events",
    total_quarantined
)

col4.metric(
    "Total Alerts",
    total_alerts
)

st.caption(
    "Stored records and quarantine counts are cumulative. "
    "Consumer statistics represent its latest run."
)


# ==================================================
# LATEST INGESTION STATUS
# ==================================================

st.divider()

st.subheader("Latest Ingestion Run")

col1, col2, col3 = st.columns(3)

col1.metric(
    "Messages Consumed",
    latest_consumed
)

col2.metric(
    "Accepted",
    latest_accepted
)

col3.metric(
    "Rejected",
    latest_rejected
)

st.caption(
    f"Last run started: {metrics.get('run_started_at', 'N/A')}"
)


# ==================================================
# SENSOR ANALYTICS
# ==================================================

st.divider()

st.subheader("Sensor Analytics")

col1, col2 = st.columns(2)

with col1:

    st.metric(
        "Average Temperature",
        f"{avg_temperature} °C"
    )

with col2:

    st.metric(
        "Average Humidity",
        f"{avg_humidity} %"
    )


# ==================================================
# SCHEMA EVOLUTION
# ==================================================

st.divider()

st.subheader("Schema Evolution")

if total_records:

    schema_counts = (
        readings.groupby("schema_version")
        .size()
        .reset_index(name="records")
        .sort_values("schema_version")
    )

    chart_col, info_col = st.columns([2, 1])

    with chart_col:

        st.bar_chart(
            schema_counts,
            x="schema_version",
            y="records",
            x_label="Schema Version",
            y_label="Number of Records"
        )

    with info_col:

        st.markdown("#### Detected versions")

        for _, item in schema_counts.iterrows():

            st.write(
                f"**V{item['schema_version']}** "
                f"— {item['records']} records"
            )

else:

    st.info("No sensor records available.")


# ==================================================
# SENSOR TRENDS
# ==================================================

st.divider()

st.subheader("Sensor Reading Trends")

if total_records:

    trend_data = readings.sort_values(
        "event_timestamp"
    ).copy()

    temp_col, humidity_col = st.columns(2)

    with temp_col:

        st.markdown("#### Temperature")

        st.line_chart(
            trend_data,
            x="event_timestamp",
            y="temperature_c",
            x_label="Event Time",
            y_label="Temperature (°C)"
        )

    with humidity_col:

        st.markdown("#### Humidity")

        st.line_chart(
            trend_data,
            x="event_timestamp",
            y="humidity_pct",
            x_label="Event Time",
            y_label="Humidity (%)"
        )

else:

    st.info("No sensor trends available.")


# ==================================================
# ALERT MONITORING
# ==================================================

st.divider()

st.subheader("🚨 Pipeline Alerts")

st.caption(
    "Structured alerts generated by schema detection "
    "and data quality validation."
)

alert_col1, alert_col2, alert_col3 = st.columns(3)

alert_col1.metric(
    "Total Alerts",
    total_alerts
)

alert_col2.metric(
    "Informational",
    info_alerts
)

alert_col3.metric(
    "Error Alerts",
    error_alerts
)

if alerts:

    alert_rows = []

    for alert in alerts:

        details = alert.get("details", {})

        alert_rows.append({

            "Timestamp": alert.get("timestamp"),

            "Severity": alert.get("severity"),

            "Alert Type": alert.get("alert_type"),

            "Message": alert.get("message"),

            "Topic": details.get("topic", "N/A"),

            "Offset": details.get("offset", "N/A")

        })

    alert_df = pd.DataFrame(alert_rows)

    severity_filter = st.selectbox(
        "Filter alerts",
        ["All", "INFO", "ERROR"]
    )

    if severity_filter != "All":

        alert_df = alert_df[
            alert_df["Severity"] == severity_filter
        ]

    st.dataframe(
        alert_df,
        use_container_width=True,
        hide_index=True
    )

else:

    st.success("No alerts generated yet.")


# ==================================================
# DATA QUALITY AND QUARANTINE
# ==================================================

st.divider()

st.subheader("Data Quality & Quarantine")

rejection_col, quarantine_col = st.columns([1, 2])

with rejection_col:

    st.metric(
        "Total Quarantined",
        total_quarantined
    )

    rejection_categories = (
        metrics.get("rejection_categories", {})
    )

    if rejection_categories:

        rejection_df = pd.DataFrame(
            list(rejection_categories.items()),
            columns=["Category", "Count"]
        )

        st.bar_chart(
            rejection_df,
            x="Category",
            y="Count"
        )

    else:

        st.info(
            "No rejections in the latest consumer run."
        )

with quarantine_col:

    st.markdown("#### Rejected events")

    if quarantine:

        quarantine_rows = []

        for record in quarantine:

            quarantine_rows.append({

                "Offset": record.get("offset"),

                "Category": record.get("category"),

                "Reason": record.get("reason"),

                "Rejected At": record.get("rejected_at")

            })

        quarantine_df = pd.DataFrame(
            quarantine_rows
        )

        st.dataframe(
            quarantine_df,
            use_container_width=True,
            hide_index=True
        )

    else:

        st.success("No quarantined events.")


# ==================================================
# RECENT SENSOR RECORDS
# ==================================================

st.divider()

st.subheader("Recent Sensor Events")

if total_records:

    display_columns = [

        "device_id",
        "schema_version",
        "event_timestamp",
        "temperature_c",
        "temperature_f",
        "humidity_pct",
        "pressure_hpa",
        "battery_level"

    ]

    st.dataframe(
        readings[display_columns].head(20),
        use_container_width=True,
        hide_index=True
    )

else:

    st.info("No records available in the warehouse.")


# ==================================================
# FOOTER
# ==================================================

st.divider()

st.caption(
    "SensorStream | Apache Kafka • Python • JSON Schema "
    "• DuckDB • Parquet • Streamlit"
)

st.caption(
    "Dashboard refreshed: "
    + datetime.now().strftime("%d %b %Y, %I:%M:%S %p")
)
