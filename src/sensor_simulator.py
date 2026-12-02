
"""
SensorStream - IoT Sensor Simulator

Generates three evolving JSON schema versions
and publishes sensor events to Apache Kafka.
"""

import argparse
import json
import random
import time
import uuid

from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

KAFKA_SERVER = "127.0.0.1:9092"
KAFKA_TOPIC = "iot-sensor-data"


# --------------------------------------------------
# TIMESTAMP GENERATOR
# --------------------------------------------------

def current_timestamp():
    """Return an ISO-8601 UTC timestamp."""

    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


# --------------------------------------------------
# SENSOR EVENT GENERATOR
# --------------------------------------------------

def generate_sensor_reading(version, device_number):
    """
    Generate sensor data using one of three
    evolving JSON schema versions.
    """

    device_id = f"SENSOR_{device_number:03d}"

    temperature = round(random.uniform(20.0, 40.0), 2)
    humidity = round(random.uniform(30.0, 85.0), 2)

    event_id = str(uuid.uuid4())
    timestamp = datetime.now(timezone.utc)

    # Schema V1: Original flat structure
    if version == 1:

        return {
            "event_id": event_id,
            "schema_version": "1.0",
            "device_id": device_id,
            "timestamp": current_timestamp(),
            "temperature": temperature,
            "humidity": humidity
        }

    # Schema V2: Renamed fields and type changes
    elif version == 2:

        return {
            "event_id": event_id,
            "schema_version": "2.0",
            "deviceId": device_id,
            "timestamp": current_timestamp(),
            "temperature_c": str(temperature),
            "humidity_pct": str(humidity),
            "battery_level": random.randint(50, 100),
            "firmware_version": "2.1.0"
        }

    # Schema V3: Nested structure and new metrics
    elif version == 3:

        return {
            "event_id": event_id,
            "schema_version": "3.0",
            "device": {
                "id": device_id,
                "firmware": "3.0.0"
            },
            "timestamp_ms": int(
                timestamp.timestamp() * 1000
            ),
            "metrics": {
                "temperature_c": temperature,
                "humidity_pct": humidity,
                "pressure_hpa": round(
                    random.uniform(990.0, 1030.0), 2
                )
            }
        }

    raise ValueError(
        f"Unsupported schema version: {version}"
    )


# --------------------------------------------------
# KAFKA PRODUCER
# --------------------------------------------------

def create_producer():
    """Create a connection to the Kafka broker."""

    return KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        acks="all",
        retries=5,
        max_block_ms=15000
    )


# --------------------------------------------------
# PUBLISH SENSOR EVENTS
# --------------------------------------------------

def publish_events(count, interval):

    producer = None

    try:

        producer = create_producer()

        print("\n" + "=" * 55)
        print("       SENSORSTREAM - IoT SENSOR SIMULATOR")
        print("=" * 55)

        print(f"Kafka broker : {KAFKA_SERVER}")
        print(f"Kafka topic  : {KAFKA_TOPIC}")
        print(f"Total events : {count}")

        print("=" * 55 + "\n")

        for index in range(count):

            # Rotate between V1, V2 and V3
            version = (index % 3) + 1

            # Simulate five different IoT devices
            device_number = (index % 5) + 1

            # Generate sensor event
            event = generate_sensor_reading(
                version,
                device_number
            )

            # Extract device ID across all versions
            device_key = (
                event.get("device_id")
                or event.get("deviceId")
                or event["device"]["id"]
            )

            # Convert JSON event to bytes
            message_key = device_key.encode("utf-8")

            message_value = json.dumps(
                event
            ).encode("utf-8")

            # Publish event to Kafka
            future = producer.send(
                KAFKA_TOPIC,
                key=message_key,
                value=message_value
            )

            # Wait for broker acknowledgement
            metadata = future.get(timeout=15)

            print(
                f"[SENT] V{version} | "
                f"Device: {device_key} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

            # Delay between events
            if index < count - 1:
                time.sleep(interval)

        producer.flush(timeout=15)

        print("\n" + "=" * 55)
        print("ALL SENSOR EVENTS PUBLISHED SUCCESSFULLY!")
        print("=" * 55)

    except KafkaError as error:

        print("\nKAFKA ERROR:")
        print(error)
        raise

    except (OSError, ValueError) as error:

        print("\nSIMULATOR ERROR:")
        print(error)
        raise

    finally:

        if producer is not None:
            producer.close(timeout=10)


# --------------------------------------------------
# COMMAND LINE INTERFACE
# --------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="SensorStream IoT Sensor Simulator"
    )

    parser.add_argument(
        "--count",
        type=int,
        default=12,
        help="Number of sensor events to generate"
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=0.5,
        help="Delay between sensor events in seconds"
    )

    args = parser.parse_args()

    if args.count < 1:
        parser.error("--count must be at least 1")

    if args.interval < 0:
        parser.error("--interval cannot be negative")

    publish_events(
        count=args.count,
        interval=args.interval
    )


# --------------------------------------------------
# APPLICATION ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":
    main()
