
"""
SensorStream - Public Cloud Demo Dashboard

This version uses clearly labelled simulated data.
It is designed for Streamlit Community Cloud.

The real Kafka ingestion pipeline remains separate.
"""

import random
from datetime import datetime, timezone

import pandas as pd
import streamlit as st


# ==================================================
# PAGE CONFIGURATION
# ==================================================

st.set_page_config(
    page_title="SensorStream | IoT Analytics",
    page_icon="🌡️",
    layout="wide",
    initial_sidebar_state="expanded"
)


# ==================================================
# THEME
# ==================================================

st.markdown("""
<style>

.block-container {
    padding-top: 2rem;
    padding-bottom: 3rem;
    max-width: 1500px;
}

[data-testid="stMetric"] {
    background: white;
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
# GENERATE DEMONSTRATION DATA
# ==================================================

@st.cache_data
def generate_demo_data():

    rng = random.Random(42)

    now = datetime.now(timezone.utc)

    records = []

    for index in range(15):

        version = ["1.0", "2.0", "3.0"][index % 3]

        device_id = f"SENSOR_{(index % 5) + 1:03d}"

        temperature = round(
            rng.uniform(23.0, 38.0), 2
        )

        humidity = round(
            rng.uniform(40.0, 85.0), 2
        )

        pressure = (
            round(rng.uniform(990, 1030), 2)
            if version == "3.0"
            else None
        )

        battery = (
            rng.randint(50, 100)
            if version == "2.0"
            else None
        )

        records.append({

            "event_id": f"DEMO_EVENT_{index + 1:03d}",

            "device_id": device_id,

            "schema_version": version,

            "event_timestamp": (
                now - pd.Timedelta(minutes=15-index)
            ),

            "temperature_c": temperature,

            "temperature_f": round(
                (temperature * 9 / 5) + 32, 2
            ),

            "humidity_pct": humidity,

            "pressure_hpa": pressure,

            "battery_level": battery,

            "firmware_version": {
                "1.0": "1.0.0",
                "2.0": "2.1.0",
                "3.0": "3.0.0"
            }[version]

        })

    return pd.DataFrame(records)


def generate_demo_alerts():

    return [

        {
            "severity": "INFO",
            "type": "SCHEMA_VERSION_DETECTED",
            "message": "New schema version V1.0 detected",
            "offset": 0
        },

        {
            "severity": "INFO",
            "type": "SCHEMA_VERSION_DETECTED",
            "message": "New schema version V2.0 detected",
            "offset": 1
        },

        {
            "severity": "INFO",
            "type": "SCHEMA_VERSION_DETECTED",
            "message": "New schema version V3.0 detected",
            "offset": 2
        },

        {
            "severity": "ERROR",
            "type": "SCHEMA_VALIDATION_FAILURE",
            "message": "Unsupported schema version: 4.0",
            "offset": 15
        },

        {
            "severity": "ERROR",
            "type": "INVALID_JSON",
            "message": "Malformed JSON payload",
            "offset": 16
        },

        {
            "severity": "ERROR",
            "type": "DATA_QUALITY_FAILURE",
            "message": "Temperature exceeds allowed maximum",
            "offset": 17
        }

    ]


def generate_demo_quarantine():

    return pd.DataFrame([

        {
            "Offset": 15,
            "Category": "schema_validation_failure",
            "Reason": "Unsupported schema version: 4.0"
        },

        {
            "Offset": 16,
            "Category": "invalid_json",
            "Reason": "Malformed JSON payload"
        },

        {
            "Offset": 17,
            "Category": "data_quality_failure",
            "Reason": "Temperature exceeds 100°C"
        }

    ])


# ==================================================
# LOAD DATA
# ==================================================

readings = generate_demo_data()

alerts = generate_demo_alerts()

quarantine = generate_demo_quarantine()

total_records = len(readings)

unique_devices = readings["device_id"].nunique()

avg_temperature = readings["temperature_c"].mean()

avg_humidity = readings["humidity_pct"].mean()

schema_counts = (
    readings.groupby("schema_version")
    .size()
    .reset_index(name="records")
)


# ==================================================
# HEADER
# ==================================================

header_left, header_right = st.columns([3, 1])

with header_left:

    st.title("🌡️ SensorStream")

    st.caption(
        "REAL-TIME IoT DATA INGESTION & SCHEMA DRIFT MONITORING"
    )

with header_right:

    st.write("")

    st.metric(
        "Pipeline Architecture",
        "Kafka + Python"
    )

st.info(
    "DEMO MODE — This public dashboard uses simulated sensor "
    "events to demonstrate SensorStream analytics. "
    "It is not connected to a live Kafka broker."
)

st.divider()


# ==================================================
# SIDEBAR
# ==================================================

st.sidebar.title("SensorStream")

st.sidebar.caption("PIPELINE MONITOR")

st.sidebar.success("Dashboard online")

st.sidebar.info(
    "Data source: Simulated IoT events"
)

st.sidebar.markdown("### Pipeline components")

st.sidebar.write("✓ Apache Kafka architecture")

st.sidebar.write("✓ Versioned JSON schemas")

st.sidebar.write("✓ Python transformations")

st.sidebar.write("✓ DuckDB analytics")

st.sidebar.write("✓ Parquet storage")

st.sidebar.write("✓ Structured monitoring")


# ==================================================
# PIPELINE OVERVIEW
# ==================================================

st.subheader("Pipeline Overview")

c1, c2, c3, c4 = st.columns(4)

c1.metric(
    "Processed Events",
    total_records
)

c2.metric(
    "Devices Monitored",
    unique_devices
)

c3.metric(
    "Accepted Events",
    15
)

c4.metric(
    "Rejected Events",
    3
)

st.caption(
    "Illustrative demonstration batch: 15 valid and 3 rejected events."
)


# ==================================================
# SENSOR ANALYTICS
# ==================================================

st.divider()

st.subheader("Sensor Analytics")

c1, c2 = st.columns(2)

c1.metric(
    "Average Temperature",
    f"{avg_temperature:.2f} °C"
)

c2.metric(
    "Average Humidity",
    f"{avg_humidity:.2f} %"
)


# ==================================================
# SCHEMA EVOLUTION
# ==================================================

st.divider()

st.subheader("Schema Evolution")

left, right = st.columns([2, 1])

with left:

    st.bar_chart(
        schema_counts,
        x="schema_version",
        y="records",
        x_label="Schema Version",
        y_label="Number of Events"
    )

with right:

    st.markdown("#### Supported versions")

    for _, row in schema_counts.iterrows():

        st.write(
            f"**V{row['schema_version']}** "
            f"— {row['records']} events"
        )

    st.caption(
        "Three different JSON structures normalized "
        "into one analytics-ready format."
    )


# ==================================================
# SENSOR TRENDS
# ==================================================

st.divider()

st.subheader("Sensor Reading Trends")

temp_col, humidity_col = st.columns(2)

trend = readings.sort_values(
    "event_timestamp"
).set_index("event_timestamp")

with temp_col:

    st.markdown("#### Temperature")

    st.line_chart(
        trend["temperature_c"],
        y_label="Temperature (°C)"
    )

with humidity_col:

    st.markdown("#### Humidity")

    st.line_chart(
        trend["humidity_pct"],
        y_label="Humidity (%)"
    )


# ==================================================
# ALERT MONITORING
# ==================================================

st.divider()

st.subheader("🚨 Pipeline Alerts")

a1, a2, a3 = st.columns(3)

a1.metric("Total Alerts", len(alerts))

a2.metric("Informational", 3)

a3.metric("Errors", 3)

alert_filter = st.selectbox(
    "Filter alerts",
    ["All", "INFO", "ERROR"]
)

visible_alerts = [
    alert for alert in alerts
    if alert_filter == "All"
    or alert["severity"] == alert_filter
]

alert_df = pd.DataFrame(visible_alerts)

st.dataframe(
    alert_df,
    use_container_width=True,
    hide_index=True
)


# ==================================================
# DATA QUALITY
# ==================================================

st.divider()

st.subheader("Data Quality & Quarantine")

st.caption(
    "Examples of invalid messages rejected by the schema-aware consumer."
)

st.dataframe(
    quarantine,
    use_container_width=True,
    hide_index=True
)


# ==================================================
# RECENT SENSOR EVENTS
# ==================================================

st.divider()

st.subheader("Recent Sensor Events")

st.dataframe(
    readings.sort_values(
        "event_timestamp",
        ascending=False
    ),
    use_container_width=True,
    hide_index=True
)


# ==================================================
# FOOTER
# ==================================================

st.divider()

st.caption(
    "SensorStream | Apache Kafka • Python • JSON Schema "
    "• DuckDB • Parquet • Streamlit"
)

st.caption(
    "Public demonstration dashboard | "
    + datetime.now().strftime("%d %b %Y, %I:%M:%S %p")
)
