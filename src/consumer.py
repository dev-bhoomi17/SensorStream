
"""
SensorStream - Real-Time Streaming Consumer

Features:
- Kafka message consumption
- Versioned JSON schema validation
- Schema drift detection
- Field normalization and type casting
- Data quality validation
- Temperature enrichment
- DuckDB analytics storage
- Parquet export
- Invalid event quarantine
- Structured alert generation
- Ingestion metrics
"""

import argparse
import json
import logging
import math

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition

from src.schema_registry import (
    load_schema_registry,
    validate_event,
    SchemaValidationError
)

from src.alert_manager import emit_alert


# ==================================================
# CONFIGURATION
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

KAFKA_SERVER = "127.0.0.1:9092"
KAFKA_TOPIC = "iot-sensor-data"

CONSUMER_GROUP = "sensorstream-consumer-v1"

DATABASE_FILE = BASE_DIR / "data" / "sensorstream.duckdb"

PARQUET_FILE = (
    BASE_DIR / "data" / "processed" / "sensor_readings.parquet"
)

QUARANTINE_FILE = (
    BASE_DIR / "data" / "quarantine" / "rejected_events.jsonl"
)

LOG_FILE = BASE_DIR / "logs" / "pipeline.log"

METRICS_FILE = BASE_DIR / "logs" / "ingestion_metrics.json"


# ==================================================
# DATA QUALITY ERROR
# ==================================================

class DataQualityError(ValueError):
    """Raised when a record fails data quality checks."""


# ==================================================
# LOGGING
# ==================================================

def configure_logging():

    LOG_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    logger = logging.getLogger("sensorstream")

    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    file_handler = logging.FileHandler(
        LOG_FILE,
        encoding="utf-8"
    )

    console_handler = logging.StreamHandler()

    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger


# ==================================================
# TIMESTAMP NORMALIZATION
# ==================================================

def normalize_timestamp(value):

    try:

        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            raise ValueError(
                "Timestamp has no timezone."
            )

        return parsed.astimezone(
            timezone.utc
        ).isoformat()

    except (ValueError, AttributeError) as error:

        raise DataQualityError(
            f"Invalid event timestamp: {error}"
        ) from error


def normalize_timestamp_ms(value):

    try:

        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                "Timestamp must be an integer."
            )

        if value < 0:
            raise ValueError(
                "Timestamp cannot be negative."
            )

        parsed = datetime.fromtimestamp(
            value / 1000,
            tz=timezone.utc
        )

        return parsed.isoformat()

    except (ValueError, OverflowError, OSError) as error:

        raise DataQualityError(
            f"Invalid millisecond timestamp: {error}"
        ) from error


# ==================================================
# NUMERIC CONVERSION AND VALIDATION
# ==================================================

def normalize_number(
    value,
    field,
    minimum=None,
    maximum=None
):

    try:

        number = float(value)

    except (ValueError, TypeError, OverflowError) as error:

        raise DataQualityError(
            f"{field} must be numeric. Received: {value!r}"
        ) from error

    if not math.isfinite(number):

        raise DataQualityError(
            f"{field} must be a finite number."
        )

    if minimum is not None and number < minimum:

        raise DataQualityError(
            f"{field} is below the allowed minimum "
            f"of {minimum}. Received: {number}"
        )

    if maximum is not None and number > maximum:

        raise DataQualityError(
            f"{field} exceeds the allowed maximum "
            f"of {maximum}. Received: {number}"
        )

    return round(number, 2)


# ==================================================
# SCHEMA NORMALIZATION
# ==================================================

def normalize_event(event, version, message):

    # V1: Original flat structure
    if version == "1.0":

        device_id = event["device_id"]

        event_timestamp = normalize_timestamp(
            event["timestamp"]
        )

        temperature = normalize_number(
            event["temperature"],
            "temperature",
            minimum=-80,
            maximum=100
        )

        humidity = normalize_number(
            event["humidity"],
            "humidity",
            minimum=0,
            maximum=100
        )

        pressure = None
        battery = None
        firmware = None

    # V2: Renamed fields and string measurements
    elif version == "2.0":

        device_id = event["deviceId"]

        event_timestamp = normalize_timestamp(
            event["timestamp"]
        )

        temperature = normalize_number(
            event["temperature_c"],
            "temperature_c",
            minimum=-80,
            maximum=100
        )

        humidity = normalize_number(
            event["humidity_pct"],
            "humidity_pct",
            minimum=0,
            maximum=100
        )

        pressure = None

        battery = (
            normalize_number(
                event["battery_level"],
                "battery_level",
                minimum=0,
                maximum=100
            )
            if event.get("battery_level") is not None
            else None
        )

        firmware = event.get("firmware_version")

    # V3: Nested structure and additional metrics
    elif version == "3.0":

        device = event["device"]
        metrics = event["metrics"]

        device_id = device["id"]

        event_timestamp = normalize_timestamp_ms(
            event["timestamp_ms"]
        )

        temperature = normalize_number(
            metrics["temperature_c"],
            "temperature_c",
            minimum=-80,
            maximum=100
        )

        humidity = normalize_number(
            metrics["humidity_pct"],
            "humidity_pct",
            minimum=0,
            maximum=100
        )

        pressure = (
            normalize_number(
                metrics["pressure_hpa"],
                "pressure_hpa",
                minimum=300,
                maximum=1200
            )
            if metrics.get("pressure_hpa") is not None
            else None
        )

        battery = None
        firmware = device.get("firmware")

    else:

        raise SchemaValidationError(
            f"Unsupported schema version: {version}"
        )

    if not isinstance(device_id, str) or not device_id.strip():

        raise DataQualityError(
            "Invalid device ID."
        )

    temperature_f = round(
        (temperature * 9 / 5) + 32,
        2
    )

    event_id = str(
        event.get("event_id")
        or f"{message.topic}-{message.partition}-{message.offset}"
    )

    ingestion_timestamp = datetime.now(
        timezone.utc
    ).isoformat()

    return {

        "event_id": event_id,

        "schema_version": version,

        "device_id": device_id,

        "event_timestamp": event_timestamp,

        "temperature_c": temperature,

        "temperature_f": temperature_f,

        "humidity_pct": humidity,

        "pressure_hpa": pressure,

        "battery_level": battery,

        "firmware_version": firmware,

        "ingestion_timestamp": ingestion_timestamp,

        "kafka_topic": message.topic,

        "kafka_partition": message.partition,

        "kafka_offset": message.offset
    }


# ==================================================
# DUCKDB INITIALIZATION
# ==================================================

def initialize_warehouse(connection):

    connection.execute("""
        CREATE TABLE IF NOT EXISTS sensor_readings (

            event_id VARCHAR NOT NULL,
            schema_version VARCHAR NOT NULL,
            device_id VARCHAR NOT NULL,

            event_timestamp TIMESTAMPTZ NOT NULL,

            temperature_c DOUBLE NOT NULL,
            temperature_f DOUBLE NOT NULL,
            humidity_pct DOUBLE NOT NULL,

            pressure_hpa DOUBLE,
            battery_level DOUBLE,

            firmware_version VARCHAR,

            ingestion_timestamp TIMESTAMPTZ NOT NULL,

            kafka_topic VARCHAR NOT NULL,
            kafka_partition INTEGER NOT NULL,
            kafka_offset BIGINT NOT NULL,

            PRIMARY KEY (
                kafka_topic,
                kafka_partition,
                kafka_offset
            )
        )
    """)


def store_record(connection, record):

    values = (

        record["event_id"],
        record["schema_version"],
        record["device_id"],
        datetime.fromisoformat(record["event_timestamp"]),
        record["temperature_c"],
        record["temperature_f"],
        record["humidity_pct"],
        record["pressure_hpa"],
        record["battery_level"],
        record["firmware_version"],
        datetime.fromisoformat(record["ingestion_timestamp"]),
        record["kafka_topic"],
        record["kafka_partition"],
        record["kafka_offset"]
    )

    connection.execute("""
        INSERT INTO sensor_readings VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        )
        ON CONFLICT DO NOTHING
    """, values)


# ==================================================
# QUARANTINE AND ALERT GENERATION
# ==================================================

def quarantine_event(
    message,
    raw_payload,
    category,
    reason
):

    QUARANTINE_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    rejected_record = {

        "rejected_at": datetime.now(
            timezone.utc
        ).isoformat(),

        "topic": message.topic,

        "partition": message.partition,

        "offset": message.offset,

        "category": category,

        "reason": str(reason),

        "raw_payload": raw_payload
    }

    with QUARANTINE_FILE.open(
        "a",
        encoding="utf-8"
    ) as file:

        file.write(
            json.dumps(
                rejected_record,
                ensure_ascii=False
            ) + "\n"
        )

        file.flush()

    # Generate structured error alert
    emit_alert(
        alert_type=category.upper(),
        severity="ERROR",
        message=str(reason),
        details={
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset
        }
    )


# ==================================================
# KAFKA OFFSET COMMIT
# ==================================================

def commit_message(consumer, message):

    partition = TopicPartition(
        message.topic,
        message.partition
    )

    offset = OffsetAndMetadata(
        message.offset + 1,
        ""
    )

    consumer.commit({
        partition: offset
    })


# ==================================================
# PARQUET EXPORT
# ==================================================

def export_parquet(connection, logger):

    PARQUET_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    row_count = connection.execute(
        "SELECT COUNT(*) FROM sensor_readings"
    ).fetchone()[0]

    if row_count == 0:

        logger.warning(
            "No analytics records available for Parquet export."
        )

        return

    PARQUET_FILE.unlink(missing_ok=True)

    output_path = (
        PARQUET_FILE.as_posix().replace("'", "''")
    )

    connection.execute(
        f"""
        COPY sensor_readings
        TO '{output_path}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    logger.info(
        "Parquet export completed: %s rows -> %s",
        row_count,
        PARQUET_FILE
    )


# ==================================================
# INGESTION METRICS
# ==================================================

def save_metrics(
    metrics,
    schema_counts,
    rejection_counts
):

    metrics["schema_versions"] = dict(
        schema_counts
    )

    metrics["rejection_categories"] = dict(
        rejection_counts
    )

    metrics["run_finished_at"] = datetime.now(
        timezone.utc
    ).isoformat()

    METRICS_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    METRICS_FILE.write_text(
        json.dumps(metrics, indent=4),
        encoding="utf-8"
    )


# ==================================================
# MAIN STREAMING CONSUMER
# ==================================================

def run_consumer(max_messages, logger):

    logger.info("=" * 55)
    logger.info("SENSORSTREAM - STREAMING CONSUMER")
    logger.info("=" * 55)

    registry = load_schema_registry()

    logger.info(
        "Schema registry loaded: %s versions",
        len(registry)
    )

    DATABASE_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    connection = duckdb.connect(
        str(DATABASE_FILE)
    )

    initialize_warehouse(connection)

    consumer = None

    schema_counts = Counter()
    rejection_counts = Counter()

    seen_versions = set()

    metrics = {

        "run_started_at": datetime.now(
            timezone.utc
        ).isoformat(),

        "kafka_topic": KAFKA_TOPIC,

        "consumer_group": CONSUMER_GROUP,

        "total_consumed": 0,

        "accepted": 0,

        "rejected": 0
    }

    try:

        consumer = KafkaConsumer(

            KAFKA_TOPIC,

            bootstrap_servers=[KAFKA_SERVER],

            group_id=CONSUMER_GROUP,

            auto_offset_reset="earliest",

            enable_auto_commit=False,

            consumer_timeout_ms=10000,

            max_poll_records=1
        )

        logger.info(
            "Connected to Kafka at %s",
            KAFKA_SERVER
        )

        logger.info(
            "Listening on topic: %s",
            KAFKA_TOPIC
        )

        for message in consumer:

            metrics["total_consumed"] += 1

            raw_payload = ""

            # --------------------------------------
            # DECODE AND VALIDATE
            # --------------------------------------

            try:

                raw_payload = message.value.decode(
                    "utf-8"
                )

                event = json.loads(
                    raw_payload
                )

                version = validate_event(
                    event,
                    registry
                )

                record = normalize_event(
                    event,
                    version,
                    message
                )

            except UnicodeDecodeError as error:

                category = "invalid_encoding"

                quarantine_event(
                    message,
                    message.value.decode(
                        "utf-8",
                        errors="replace"
                    ),
                    category,
                    error
                )

                rejection_counts[category] += 1
                metrics["rejected"] += 1

                logger.error(
                    "Rejected invalid encoding at offset %s",
                    message.offset
                )

                commit_message(
                    consumer,
                    message
                )

                continue

            except json.JSONDecodeError as error:

                category = "invalid_json"

                quarantine_event(
                    message,
                    raw_payload,
                    category,
                    error
                )

                rejection_counts[category] += 1
                metrics["rejected"] += 1

                logger.error(
                    "Invalid JSON at offset %s: %s",
                    message.offset,
                    error
                )

                commit_message(
                    consumer,
                    message
                )

                continue

            except SchemaValidationError as error:

                category = "schema_validation_failure"

                quarantine_event(
                    message,
                    raw_payload,
                    category,
                    error
                )

                rejection_counts[category] += 1
                metrics["rejected"] += 1

                logger.error(
                    "Schema validation failed at offset %s: %s",
                    message.offset,
                    error
                )

                commit_message(
                    consumer,
                    message
                )

                continue

            except DataQualityError as error:

                category = "data_quality_failure"

                quarantine_event(
                    message,
                    raw_payload,
                    category,
                    error
                )

                rejection_counts[category] += 1
                metrics["rejected"] += 1

                logger.error(
                    "Data quality failure at offset %s: %s",
                    message.offset,
                    error
                )

                commit_message(
                    consumer,
                    message
                )

                continue

            # --------------------------------------
            # SCHEMA CHANGE MONITORING
            # --------------------------------------

            if version not in seen_versions:

                logger.info(
                    "SCHEMA_CHANGE: First observed schema version V%s",
                    version
                )

                seen_versions.add(version)

                emit_alert(
                    alert_type="SCHEMA_VERSION_DETECTED",
                    severity="INFO",
                    message=(
                        f"New schema version V{version} detected"
                    ),
                    details={
                        "schema_version": version,
                        "topic": message.topic,
                        "partition": message.partition,
                        "offset": message.offset
                    }
                )

            # --------------------------------------
            # STORE VALID RECORD
            # --------------------------------------

            store_record(
                connection,
                record
            )

            # Commit only after storage succeeds
            commit_message(
                consumer,
                message
            )

            metrics["accepted"] += 1
            schema_counts[version] += 1

            logger.info(
                "PROCESSED | V%s | Device: %s | Offset: %s",
                version,
                record["device_id"],
                message.offset
            )

            if metrics["total_consumed"] >= max_messages:
                break

        # ------------------------------------------
        # EXPORT RESULTS AND SAVE METRICS
        # ------------------------------------------

        export_parquet(
            connection,
            logger
        )

        save_metrics(
            metrics,
            schema_counts,
            rejection_counts
        )

        # ------------------------------------------
        # SUMMARY
        # ------------------------------------------

        logger.info("=" * 55)
        logger.info("INGESTION SUMMARY")
        logger.info("=" * 55)

        logger.info(
            "Total consumed : %s",
            metrics["total_consumed"]
        )

        logger.info(
            "Accepted       : %s",
            metrics["accepted"]
        )

        logger.info(
            "Rejected       : %s",
            metrics["rejected"]
        )

        logger.info(
            "Schema versions: %s",
            dict(schema_counts)
        )

        logger.info(
            "Rejections     : %s",
            dict(rejection_counts)
        )

        logger.info("=" * 55)

    finally:

        if consumer is not None:
            consumer.close()

        connection.close()


# ==================================================
# COMMAND LINE INTERFACE
# ==================================================

def main():

    parser = argparse.ArgumentParser(
        description="SensorStream Kafka Streaming Consumer"
    )

    parser.add_argument(
        "--max-messages",
        type=int,
        default=12,
        help="Maximum number of messages to process"
    )

    args = parser.parse_args()

    if args.max_messages < 1:

        parser.error(
            "--max-messages must be at least 1"
        )

    logger = configure_logging()

    run_consumer(
        max_messages=args.max_messages,
        logger=logger
    )


if __name__ == "__main__":
    main()
