

\# SensorStream


## Public Dashboard

**[Open SensorStream Dashboard](https://sensorstream-am9pf6ysryyjwyez5dghd2.streamlit.app/)**

The public Streamlit demonstration showcases sensor analytics,
schema evolution, data quality monitoring and pipeline alerts.

**Demo data notice:** The hosted dashboard uses simulated
sensor events. It is not connected to the local Kafka pipeline.
The complete ingestion pipeline can be run locally.

---

\### Real-Time IoT Data Ingestion \& Schema Drift Management Pipeline



SensorStream is a real-time IoT data ingestion and transformation project designed to handle evolving JSON schemas from IoT devices without breaking downstream data processing.



The pipeline uses Apache Kafka for event streaming, Python for schema validation and transformation, DuckDB for analytical storage, and Parquet for analytics-ready data. It also includes structured monitoring, alerting, quarantine handling, automated tests, and a Streamlit dashboard.



\---



\## Project Objective



IoT devices frequently receive firmware updates that change the structure and format of their telemetry data.



These changes can break traditional ingestion pipelines.



SensorStream addresses this challenge by detecting schema versions, validating incoming events, normalizing changing data structures, and isolating invalid records without stopping the entire ingestion process.



\## Key Features



\- Real-time JSON event ingestion through Apache Kafka.

\- Versioned JSON Schema management.

\- Support for three evolving sensor event formats (V1, V2 and V3).

\- Automatic field normalization and type casting.

\- Temperature conversion from Celsius to Fahrenheit.

\- Data quality validation and enrichment.

\- Invalid event quarantine.

\- Kafka consumer offset management.

\- Analytics-ready data storage using DuckDB.

\- Parquet export with Zstandard compression.

\- Structured schema-change and error alerts.

\- Ingestion metrics and application logging.

\- Interactive Streamlit monitoring dashboard.

\- Automated unit testing.



\## System Architecture



```mermaid

flowchart TD

&#x20;   A\[IoT Sensor Simulator] --> B\[Apache Kafka]

&#x20;   B --> C\[Python Streaming Consumer]

&#x20;   C --> D\[Schema Registry]

&#x20;   D --> E{Schema Validation}

&#x20;   E -->|Valid| F\[Normalization and Enrichment]

&#x20;   E -->|Invalid| G\[Quarantine]

&#x20;   F --> H\[DuckDB Warehouse]

&#x20;   H --> I\[Parquet Export]

&#x20;   C --> J\[Alert Manager]

&#x20;   C --> K\[Ingestion Metrics]

&#x20;   H --> L\[Streamlit Dashboard]

&#x20;   G --> L

&#x20;   J --> L

&#x20;   K --> L

```



\## Technology Stack



| Component | Technology |

|---|---|

| Programming language | Python 3.12 |

| Streaming platform | Apache Kafka 4.4.0 |

| Kafka architecture | KRaft |

| Schema validation | JSON Schema |

| Python Kafka client | kafka-python |

| Analytics database | DuckDB |

| File format | Apache Parquet |

| Dashboard | Streamlit |

| Data processing | Python |

| Testing | unittest |

| Cloud infrastructure target | OpenStack |

| Version control | Git |



\## Schema Evolution Strategy



SensorStream supports three different JSON message structures.



\### V1 – Original Structure



```json

{

&#x20; "schema\_version": "1.0",

&#x20; "device\_id": "SENSOR\_001",

&#x20; "timestamp": "2026-12-01T12:00:00Z",

&#x20; "temperature": 28.5,

&#x20; "humidity": 65

}

```



\### V2 – Renamed Fields and New Attributes



```json

{

&#x20; "schema\_version": "2.0",

&#x20; "deviceId": "SENSOR\_001",

&#x20; "timestamp": "2026-12-01T12:00:00Z",

&#x20; "temperature\_c": "29.2",

&#x20; "humidity\_pct": "62",

&#x20; "battery\_level": 87,

&#x20; "firmware\_version": "2.1.0"

}

```



\### V3 – Nested Structure



```json

{

&#x20; "schema\_version": "3.0",

&#x20; "device": {

&#x20;   "id": "SENSOR\_001",

&#x20;   "firmware": "3.0.0"

&#x20; },

&#x20; "timestamp\_ms": 1796126400000,

&#x20; "metrics": {

&#x20;   "temperature\_c": 30.2,

&#x20;   "humidity\_pct": 64,

&#x20;   "pressure\_hpa": 1013.25

&#x20; }

}

```



The schema registry loads the appropriate JSON Schema based on the `schema\_version` field.



All supported versions are transformed into a standardized analytical structure.



Unknown versions are rejected and quarantined.



\## Data Quality and Error Handling



The pipeline handles:



\- Unsupported schema versions.

\- Malformed JSON payloads.

\- Invalid numeric measurements.

\- Out-of-range humidity and temperature.

\- Invalid timestamps.

\- Non-finite numerical values.



Rejected events are stored in a JSONL quarantine file with their original payload, Kafka offset, rejection category, and reason.



Kafka offsets are committed after successful storage or quarantine processing.



\## Project Structure



```text

SensorStream/

│

├── src/

│   ├── \_\_init\_\_.py

│   ├── sensor\_simulator.py

│   ├── schema\_registry.py

│   ├── consumer.py

│   ├── alert\_manager.py

│   └── drift\_test\_producer.py

│

├── schemas/

│   ├── v1.schema.json

│   ├── v2.schema.json

│   └── v3.schema.json

│

├── tests/

│   └── test\_pipeline.py

│

├── dashboard/

│   └── app.py

│

├── data/

│   ├── raw/

│   ├── processed/

│   └── quarantine/

│

├── logs/

│   ├── pipeline.log

│   ├── alerts.jsonl

│   └── ingestion\_metrics.json

│

├── docs/

│

├── .streamlit/

│   └── config.toml

│

├── .gitignore

├── requirements.txt

└── README.md

```



Generated database, Parquet, and runtime monitoring files are excluded from Git.



\## Installation and Setup



\### Prerequisites



\- Windows 10/11 or compatible operating system.

\- Python 3.12.

\- Java 17 or newer.

\- Apache Kafka 4.4.0.

\- Git.



\### 1. Clone the Repository



```powershell

git clone YOUR\_REPOSITORY\_URL

cd SensorStream

```



\### 2. Create a Virtual Environment



```powershell

py -3.12 -m venv .venv

```



Activate it:



```powershell

.\\.venv\\Scripts\\Activate.ps1

```



\### 3. Install Dependencies



```powershell

python -m pip install -r requirements.txt

```



\### 4. Start Apache Kafka



Kafka must be installed and configured separately.



For the local Windows development setup:



```powershell

$kafka = "D:\\tools\\kafka\_2.13-4.4.0"



$env:KAFKA\_HEAP\_OPTS = "-Xms512M -Xmx512M"



Set-Location $kafka



.\\bin\\windows\\kafka-server-start.bat .\\config\\server.properties

```



Keep this terminal running.



The Kafka storage directory must be formatted once during initial setup, not on every startup.



\### 5. Create the Kafka Topic



Run in another PowerShell window:



```powershell

$kafka = "D:\\tools\\kafka\_2.13-4.4.0"



Set-Location $kafka



.\\bin\\windows\\kafka-topics.bat --create --topic iot-sensor-data --bootstrap-server 127.0.0.1:9092 --partitions 1 --replication-factor 1

```



Create the topic only once.



\### 6. Generate Sensor Events



From the project directory:



```powershell

python -m src.sensor\_simulator --count 12 --interval 0.5

```



\### 7. Start the Streaming Consumer



```powershell

python -m src.consumer --max-messages 12

```



The consumer reads available events from Kafka and processes them using the registered schemas.



\### 8. Test Schema Drift



Generate invalid test messages:



```powershell

python -m src.drift\_test\_producer

```



Process them:



```powershell

python -m src.consumer --max-messages 3

```



Inspect rejected records:



```powershell

Get-Content .\\data\\quarantine\\rejected\_events.jsonl

```



\### 9. Run Automated Tests



```powershell

python -m unittest discover -s tests -v

```



\### 10. Launch the Monitoring Dashboard



```powershell

python -m streamlit run .\\dashboard\\app.py

```



Open:



```text

http://localhost:8501

```



\## Monitoring and Alerts



SensorStream produces three types of monitoring outputs.



| File | Description |

|---|---|

| `pipeline.log` | Consumer application logs |

| `ingestion\_metrics.json` | Latest consumer-run statistics |

| `alerts.jsonl` | Structured informational and error alerts |



The Streamlit dashboard displays sensor analytics, schema distributions, ingestion statistics, quarantine records, and alerts.



\## Testing Results



The initial implementation successfully demonstrated:



| Test | Result |

|---|---|

| V1 schema validation | Passed |

| V2 schema validation | Passed |

| V3 schema validation | Passed |

| Field normalization | Passed |

| Type casting | Passed |

| Unknown schema rejection | Passed |

| Invalid humidity rejection | Passed |

| Non-finite measurement rejection | Passed |



\*\*Automated unit tests: 8/8 passed.\*\*



The integration demonstration also processed 15 valid records and successfully quarantined six deliberately invalid messages across the recorded runs.



\## Cloud Deployment Direction



OpenStack is the intended cloud infrastructure target.



The local implementation is designed so that Kafka, the Python consumer, analytics storage, and monitoring components can be deployed on OpenStack virtual machines.



Cloud deployment has not yet been performed. The current implementation is a local development environment.



\## Current Development Scope



The current version uses a single local Kafka broker, one partition, and a replication factor of one.



It demonstrates streaming ingestion, schema evolution, validation, quarantine handling, and recovery-oriented offset management.



A production deployment would require additional broker redundancy, replication, durable shared storage, stronger schema compatibility controls, and external monitoring and alert delivery.



\---



\## Author



Developed as a Data Engineering project demonstrating real-time ingestion, schema evolution, and analytics pipeline design.
