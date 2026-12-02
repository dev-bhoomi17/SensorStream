

\# SensorStream – Architecture Documentation



\## 1. Overview



SensorStream is a streaming IoT ingestion system that processes changing sensor event formats and produces analytics-ready records.



\## 2. Data Flow



1\. The sensor simulator generates JSON telemetry.

2\. Apache Kafka receives and stores events in the `iot-sensor-data` topic.

3\. The Python consumer reads messages.

4\. The schema registry identifies and validates the message format.

5\. The transformation layer normalizes field names and types.

6\. Data quality checks validate measurements.

7\. Valid records are stored in DuckDB.

8\. DuckDB exports analytics-ready Parquet data.

9\. Invalid events are written to quarantine.

10\. The alert manager records schema and data-quality alerts.

11\. Streamlit displays the monitoring information.



\## 3. Schema Management



Three schema versions are currently supported:



\- V1: Flat sensor structure.

\- V2: Renamed fields, string measurements, battery and firmware information.

\- V3: Nested device and metric objects with pressure measurements.



The pipeline uses JSON Schema Draft 2020-12 for validation.



Unknown schema versions are quarantined rather than silently accepted.



\## 4. Transformation Strategy



All accepted events are mapped to a common record containing:



\- Event ID

\- Schema version

\- Device ID

\- Event timestamp

\- Temperature in Celsius

\- Temperature in Fahrenheit

\- Humidity

\- Pressure, when available

\- Battery level, when available

\- Firmware version, when available

\- Ingestion timestamp

\- Kafka topic, partition and offset



Optional fields remain null when a source schema does not provide them.



\## 5. Reliability and Error Handling



The consumer uses:



\- Kafka producer acknowledgements.

\- Producer retries.

\- Manual Kafka offset commits.

\- Post-storage offset commits.

\- Duplicate protection through Kafka topic, partition and offset keys.

\- Invalid event quarantine.

\- Structured alert records.



The local configuration uses one broker and one partition. It is a development demonstration, not a high-availability production Kafka cluster.



\## 6. Storage



DuckDB stores normalized analytical records.



Parquet provides a compressed columnar export for downstream analytics.



Rejected messages remain available in JSONL quarantine storage.



\## 7. Monitoring



The monitoring layer tracks:



\- Total consumed messages.

\- Accepted messages.

\- Rejected messages.

\- Schema-version distribution.

\- Rejection categories.

\- Schema detection alerts.

\- Data quality error alerts.



The current metrics file represents the latest consumer execution.



\## 8. OpenStack Deployment Plan



The intended deployment architecture is:



\- OpenStack Nova: Virtual machines for Kafka and pipeline services.

\- OpenStack Neutron: Virtual networking.

\- OpenStack Cinder: Persistent block storage.

\- OpenStack Swift: Optional object storage for archived Parquet files.



These are planned deployment components. They have not yet been provisioned or deployed.



\## 9. Future Enhancements



\- Multi-broker Kafka deployment.

\- Multi-partition ingestion.

\- Centralized schema compatibility management.

\- Cumulative monitoring metrics.

\- External alert notifications.

\- Scheduled Parquet exports.

\- OpenStack deployment.

\- Dashboard authentication.
