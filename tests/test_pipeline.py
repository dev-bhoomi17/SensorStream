
"""
SensorStream - Automated Pipeline Tests

Tests:
1. Schema registry loading
2. V1, V2 and V3 validation
3. Field normalization
4. Temperature conversion
5. Unknown schema rejection
6. Invalid measurement rejection
7. Non-finite measurement rejection
"""

import unittest

from datetime import datetime, timezone
from types import SimpleNamespace

from src.schema_registry import (
    load_schema_registry,
    validate_event,
    SchemaValidationError
)

from src.consumer import (
    normalize_event,
    normalize_number,
    DataQualityError
)


class SensorStreamTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        """Load schemas once for all tests."""

        cls.registry = load_schema_registry()

        cls.message = SimpleNamespace(
            topic="iot-sensor-data",
            partition=0,
            offset=100
        )

    def test_schema_registry_loads_all_versions(self):

        self.assertEqual(
            set(self.registry.keys()),
            {"1.0", "2.0", "3.0"}
        )

    def test_v1_event_validation_and_normalization(self):

        event = {
            "schema_version": "1.0",
            "device_id": "SENSOR_001",
            "timestamp": "2026-12-01T12:00:00Z",
            "temperature": 25.0,
            "humidity": 50.0
        }

        version = validate_event(
            event,
            self.registry
        )

        record = normalize_event(
            event,
            version,
            self.message
        )

        self.assertEqual(version, "1.0")
        self.assertEqual(record["device_id"], "SENSOR_001")
        self.assertEqual(record["temperature_c"], 25.0)
        self.assertEqual(record["temperature_f"], 77.0)
        self.assertEqual(record["humidity_pct"], 50.0)

    def test_v2_event_validation_and_type_casting(self):

        event = {
            "schema_version": "2.0",
            "deviceId": "SENSOR_002",
            "timestamp": "2026-12-01T12:00:00Z",
            "temperature_c": "26.5",
            "humidity_pct": "60",
            "battery_level": 87,
            "firmware_version": "2.1.0"
        }

        version = validate_event(
            event,
            self.registry
        )

        record = normalize_event(
            event,
            version,
            self.message
        )

        self.assertEqual(version, "2.0")
        self.assertEqual(record["temperature_c"], 26.5)
        self.assertEqual(record["humidity_pct"], 60.0)
        self.assertEqual(record["battery_level"], 87.0)
        self.assertEqual(record["firmware_version"], "2.1.0")

    def test_v3_event_validation_and_nested_fields(self):

        timestamp_ms = int(
            datetime(
                2026, 12, 1, 12, 0,
                tzinfo=timezone.utc
            ).timestamp() * 1000
        )

        event = {
            "schema_version": "3.0",
            "device": {
                "id": "SENSOR_003",
                "firmware": "3.0.0"
            },
            "timestamp_ms": timestamp_ms,
            "metrics": {
                "temperature_c": 30.0,
                "humidity_pct": 65.0,
                "pressure_hpa": 1013.25
            }
        }

        version = validate_event(
            event,
            self.registry
        )

        record = normalize_event(
            event,
            version,
            self.message
        )

        self.assertEqual(version, "3.0")
        self.assertEqual(record["device_id"], "SENSOR_003")
        self.assertEqual(record["temperature_c"], 30.0)
        self.assertEqual(record["humidity_pct"], 65.0)
        self.assertEqual(record["pressure_hpa"], 1013.25)
        self.assertEqual(record["firmware_version"], "3.0.0")

    def test_unknown_schema_version_is_rejected(self):

        event = {
            "schema_version": "4.0"
        }

        with self.assertRaises(SchemaValidationError):

            validate_event(
                event,
                self.registry
            )

    def test_invalid_humidity_is_rejected_by_schema(self):

        event = {
            "schema_version": "1.0",
            "device_id": "SENSOR_004",
            "timestamp": "2026-12-01T12:00:00Z",
            "temperature": 25.0,
            "humidity": 150.0
        }

        with self.assertRaises(SchemaValidationError):

            validate_event(
                event,
                self.registry
            )

    def test_temperature_outside_quality_limit_is_rejected(self):

        with self.assertRaises(DataQualityError):

            normalize_number(
                150,
                "temperature",
                minimum=-80,
                maximum=100
            )

    def test_non_finite_measurement_is_rejected(self):

        with self.assertRaises(DataQualityError):

            normalize_number(
                float("nan"),
                "temperature"
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
