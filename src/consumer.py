
"""
SensorStream - Continuous Real-Time Streaming Consumer

Features:
- Continuous Kafka consumption
- Versioned JSON Schema validation
- Schema drift detection
- Field normalization and type casting
- Data quality validation
- Temperature enrichment
- DuckDB analytics storage
- Atomic Parquet snapshots
- Invalid event quarantine
- Structured alerts
- Live ingestion metrics
- Manual Kafka offset management
- Graceful shutdown
- Bounded processing for tests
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

EXPORT_EVERY = 10


# ==================================================
# CUSTOM ERRORS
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
            raise ValueError("Timestamp has no timezone.")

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
            raise ValueError("Timestamp must be an integer.")

        if value < 0:
            raise ValueError("Timestamp cannot be negative.")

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
# NUMERIC VALIDATION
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
            f"{field} is below minimum {minimum}. "
            f"Received: {number}"
        )

    if maximum is not None and number > maximum:

        raise DataQualityError(
            f"{field} exceeds maximum {maximum}. "
            f"Received: {number}"
        )

    return round(number, 2)


# ==================================================
# SCHEMA NORMALIZATION
# ==================================================

def normalize_event(event, version, message):

    if version == "1.0":

        device_id = event["device_id"]

        event_timestamp = normalize_timestamp(
            event["timestamp"]
        )

        temperature = normalize_number(
            event["temperature"],
            "temperature",
            -80,
            100
        )

        humidity = normalize_number(
            event["humidity"],
            "humidity",
            0,
            100
        )

        pressure = None
        battery = None
        firmware = None

    elif version == "2.0":

        device_id = event["deviceId"]

        event_timestamp = normalize_timestamp(
            event["timestamp"]
        )

        temperature = normalize_number(
            event["temperature_c"],
            "temperature_c",
            -80,
            100
        )

        humidity = normalize_number(
            event["humidity_pct"],
            "humidity_pct",
            0,
            100
        )

        pressure = None

        battery = (
            normalize_number(
                event["battery_level"],
                "battery_level",
                0,
                100
            )
            if event.get("battery_level") is not None
            else None
        )

        firmware = event.get("firmware_version")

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
            -80,
            100
        )

        humidity = normalize_number(
            metrics["humidity_pct"],
            "humidity_pct",
            0,
            100
        )

        pressure = (
            normalize_number(
                metrics["pressure_hpa"],
                "pressure_hpa",
                300,
                1200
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

        raise DataQualityError("Invalid device ID.")

    return {

        "event_id": str(
            event.get("event_id")
            or f"{message.topic}-{message.partition}-{message.offset}"
        ),

        "schema_version": version,

        "device_id": device_id,

        "event_timestamp": event_timestamp,

        "temperature_c": temperature,

        "temperature_f": round(
            (temperature * 9 / 5) + 32,
            2
        ),

        "humidity_pct": humidity,

        "pressure_hpa": pressure,

        "battery_level": battery,

        "firmware_version": firmware,

        "ingestion_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),

        "kafka_topic": message.topic,

        "kafka_partition": message.partition,

        "kafka_offset": message.offset
    }


# ==================================================
# DUCKDB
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
# QUARANTINE AND ALERTS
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
            json.dumps(rejected_record) + "\n"
        )

        file.flush()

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
# KAFKA OFFSET MANAGEMENT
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
# PARQUET SNAPSHOTS
# ==================================================

def export_parquet(connection, logger):

    PARQUET_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    count = connection.execute(
        "SELECT COUNT(*) FROM sensor_readings"
    ).fetchone()[0]

    if count == 0:
        return

    temporary_file = PARQUET_FILE.with_name(
        "sensor_readings.tmp.parquet"
    )

    temporary_file.unlink(missing_ok=True)

    connection.execute(
        f"""
        COPY sensor_readings
        TO '{temporary_file.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
        """
    )

    temporary_file.replace(PARQUET_FILE)

    logger.info(
        "Parquet snapshot exported: %s rows",
        count
    )


# ==================================================
# METRICS
# ==================================================

def save_metrics(
    metrics,
    schema_counts,
    rejection_counts,
    status="running"
):

    metrics["schema_versions"] = dict(schema_counts)

    metrics["rejection_categories"] = dict(
        rejection_counts
    )

    metrics["run_status"] = status

    metrics["run_last_updated_at"] = datetime.now(
        timezone.utc
    ).isoformat()

    if status != "running":

        metrics["run_finished_at"] = datetime.now(
            timezone.utc
        ).isoformat()

    else:

        metrics.pop("run_finished_at", None)

    METRICS_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary_file = METRICS_FILE.with_suffix(".tmp")

    temporary_file.write_text(
        json.dumps(metrics, indent=4),
        encoding="utf-8"
    )

    temporary_file.replace(METRICS_FILE)


# ==================================================
# REJECT MESSAGE
# ==================================================

def reject_message(
    consumer,
    message,
    raw_payload,
    category,
    reason,
    metrics,
    schema_counts,
    rejection_counts,
    logger
):

    quarantine_event(
        message,
        raw_payload,
        category,
        reason
    )

    rejection_counts[category] += 1
    metrics["rejected"] += 1

    logger.error(
        "%s at offset %s: %s",
        category.upper(),
        message.offset,
        reason
    )

    commit_message(consumer, message)

    save_metrics(
        metrics,
        schema_counts,
        rejection_counts
    )


# ==================================================
# SUMMARY
# ==================================================

def log_summary(
    metrics,
    schema_counts,
    rejection_counts,
    logger
):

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

    logger.info(
        "Run status     : %s",
        metrics["run_status"]
    )

    logger.info("=" * 55)


# ==================================================
# STREAMING CONSUMER
# ==================================================

def run_consumer(max_messages, logger):

    logger.info("=" * 55)
    logger.info("SENSORSTREAM - REAL-TIME STREAMING CONSUMER")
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

        "rejected": 0,

        "run_status": "running"
    }

    status = "completed"

    save_metrics(
        metrics,
        schema_counts,
        rejection_counts
    )

    try:

        # IMPORTANT:
        # Bounded mode waits up to 10 seconds for messages.
        # Continuous mode uses Kafka's default infinite timeout.
        # Do not pass consumer_timeout_ms=0.

        consumer_options = {

            "bootstrap_servers": [KAFKA_SERVER],

            "group_id": CONSUMER_GROUP,

            "auto_offset_reset": "earliest",

            "enable_auto_commit": False,

            "max_poll_records": 1
        }

        if max_messages is not None:

            consumer_options["consumer_timeout_ms"] = 10000

        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            **consumer_options
        )

        logger.info(
            "Connected to Kafka at %s",
            KAFKA_SERVER
        )

        logger.info(
            "Listening on topic: %s",
            KAFKA_TOPIC
        )

        if max_messages is None:

            logger.info(
                "Mode: CONTINUOUS - Press Ctrl+C to stop."
            )

        else:

            logger.info(
                "Mode: BOUNDED - Maximum messages: %s",
                max_messages
            )

        for message in consumer:

            metrics["total_consumed"] += 1

            raw_payload = ""

            # Decode
            if message.value is None:

                reject_message(
                    consumer, message, None,
                    "empty_payload",
                    "Kafka message contains no payload.",
                    metrics, schema_counts,
                    rejection_counts, logger
                )

            else:

                try:

                    raw_payload = message.value.decode("utf-8")

                except UnicodeDecodeError as error:

                    raw_payload = message.value.decode(
                        "utf-8",
                        errors="replace"
                    )

                    reject_message(
                        consumer, message, raw_payload,
                        "invalid_encoding", error,
                        metrics, schema_counts,
                        rejection_counts, logger
                    )

                    raw_payload = None

                if raw_payload is not None:

                    # Parse JSON
                    try:

                        event = json.loads(raw_payload)

                    except json.JSONDecodeError as error:

                        reject_message(
                            consumer, message, raw_payload,
                            "invalid_json", error,
                            metrics, schema_counts,
                            rejection_counts, logger
                        )

                        event = None

                    if event is not None:

                        # Validate schema
                        try:

                            version = validate_event(
                                event,
                                registry
                            )

                        except SchemaValidationError as error:

                            reject_message(
                                consumer, message, raw_payload,
                                "schema_validation_failure", error,
                                metrics, schema_counts,
                                rejection_counts, logger
                            )

                            version = None

                        if version is not None:

                            # Normalize and transform
                            try:

                                record = normalize_event(
                                    event,
                                    version,
                                    message
                                )

                            except DataQualityError as error:

                                reject_message(
                                    consumer, message, raw_payload,
                                    "data_quality_failure", error,
                                    metrics, schema_counts,
                                    rejection_counts, logger
                                )

                                record = None

                            if record is not None:

                                # Schema change alert
                                if version not in seen_versions:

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

                                    seen_versions.add(version)

                                    logger.info(
                                        "SCHEMA_CHANGE: First observed schema version V%s",
                                        version
                                    )

                                # Store before committing offset
                                store_record(
                                    connection,
                                    record
                                )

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

                                # Update live metrics
                                save_metrics(
                                    metrics,
                                    schema_counts,
                                    rejection_counts
                                )

                                # Periodic Parquet export
                                if (
                                    metrics["accepted"] % EXPORT_EVERY == 0
                                ):

                                    export_parquet(
                                        connection,
                                        logger
                                    )

            # Stop only when a bounded limit is reached
            if (
                max_messages is not None
                and metrics["total_consumed"] >= max_messages
            ):
                break

    except KeyboardInterrupt:

        status = "stopped"

        logger.info(
            "Shutdown requested. Preparing final snapshot."
        )

    except Exception:

        status = "failed"

        logger.exception(
            "Unexpected consumer failure."
        )

        raise

    finally:

        if consumer is not None:
            consumer.close()

        try:

            export_parquet(
                connection,
                logger
            )

        except Exception:

            status = "failed"

            logger.exception(
                "Final Parquet export failed."
            )

        save_metrics(
            metrics,
            schema_counts,
            rejection_counts,
            status=status
        )

        log_summary(
            metrics,
            schema_counts,
            rejection_counts,
            logger
        )

        connection.close()

        logger.info(
            "SensorStream consumer stopped. Status: %s",
            status
        )


# ==================================================
# COMMAND LINE
# ==================================================

def main():

    parser = argparse.ArgumentParser(
        description="SensorStream Real-Time Kafka Consumer"
    )

    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help=(
            "Maximum messages to consume. "
            "Omit for continuous streaming."
        )
    )

    args = parser.parse_args()

    if (
        args.max_messages is not None
        and args.max_messages < 1
    ):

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
