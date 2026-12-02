
"""
SensorStream - Schema Drift Test Producer

Sends deliberately problematic events to Kafka
to test schema validation and data quality handling.

Test cases:
1. Unsupported schema version V4.
2. Malformed JSON.
3. Invalid temperature measurement.
"""

import json

from datetime import datetime, timezone

from kafka import KafkaProducer


KAFKA_SERVER = "127.0.0.1:9092"
KAFKA_TOPIC = "iot-sensor-data"


def current_timestamp():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def main():

    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        acks="all",
        retries=5
    )

    timestamp = current_timestamp()

    test_events = [

        # TEST 1: Unsupported schema version
        (
            "TEST_UNKNOWN_SCHEMA",
            b'{"schema_version":"4.0","device_id":"SENSOR_TEST_001","timestamp":"'
            + timestamp.encode("utf-8")
            + b'","temperature":26.5,"humidity":50}'
        ),

        # TEST 2: Malformed JSON
        (
            "TEST_INVALID_JSON",
            b'{"schema_version":"1.0","device_id":'
        ),

        # TEST 3: Valid schema but invalid measurement
        (
            "TEST_INVALID_TEMPERATURE",
            json.dumps({
                "event_id": "TEST_EVENT_003",
                "schema_version": "1.0",
                "device_id": "SENSOR_TEST_003",
                "timestamp": timestamp,
                "temperature": 150.0,
                "humidity": 50
            }).encode("utf-8")
        )
    ]

    try:

        print("\nSENSORSTREAM - SCHEMA DRIFT TEST")
        print("=" * 50)

        for label, payload in test_events:

            future = producer.send(
                KAFKA_TOPIC,
                key=label.encode("utf-8"),
                value=payload
            )

            metadata = future.get(timeout=15)

            print(
                f"[SENT] {label} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

        producer.flush(timeout=15)

        print("\nAll three test events published!")

    finally:

        producer.close(timeout=10)


if __name__ == "__main__":
    main()
