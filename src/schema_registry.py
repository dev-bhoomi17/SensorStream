
"""
SensorStream - Schema Registry

Loads and validates versioned IoT JSON schemas.
"""

import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"

SCHEMA_FILES = {
    "1.0": "v1.schema.json",
    "2.0": "v2.schema.json",
    "3.0": "v3.schema.json",
}


class SchemaValidationError(ValueError):
    """Raised when an event does not match its schema."""


def load_schema_registry():
    """Load and compile all supported JSON schemas."""

    registry = {}

    for version, filename in SCHEMA_FILES.items():

        schema_path = SCHEMA_DIR / filename

        if not schema_path.exists():
            raise FileNotFoundError(
                f"Schema file not found: {schema_path}"
            )

        with schema_path.open(encoding="utf-8-sig") as file:
            schema = json.load(file)

        Draft202012Validator.check_schema(schema)

        registry[version] = Draft202012Validator(
            schema,
            format_checker=FormatChecker()
        )

    return registry


def validate_event(event, registry):
    """Validate an event against its declared schema version."""

    if not isinstance(event, dict):
        raise SchemaValidationError(
            "Sensor event must be a JSON object."
        )

    version = event.get("schema_version")

    if not isinstance(version, str):
        raise SchemaValidationError(
            "Missing or invalid schema_version."
        )

    validator = registry.get(version)

    if validator is None:
        raise SchemaValidationError(
            f"Unsupported schema version: {version}"
        )

    errors = sorted(
        validator.iter_errors(event),
        key=lambda error: list(map(str, error.absolute_path))
    )

    if errors:

        error = errors[0]

        field = ".".join(
            str(part) for part in error.absolute_path
        ) or "<root>"

        raise SchemaValidationError(
            f"Schema V{version} validation failed "
            f"at '{field}': {error.message}"
        )

    return version
