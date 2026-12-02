
"""
SensorStream - Alert Manager

Creates structured alerts for schema changes,
validation failures and data quality problems.
"""

import json

from datetime import datetime, timezone
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent

ALERT_FILE = BASE_DIR / "logs" / "alerts.jsonl"


def emit_alert(
    alert_type,
    severity,
    message,
    details=None
):
    """Create and save a structured pipeline alert."""

    ALERT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    alert = {
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),

        "alert_type": alert_type,
        "severity": severity,
        "message": str(message),
        "details": details or {}
    }

    try:

        with ALERT_FILE.open(
            "a",
            encoding="utf-8"
        ) as file:

            file.write(
                json.dumps(
                    alert,
                    ensure_ascii=False
                ) + "\n"
            )

            file.flush()

        print(
            f"[ALERT][{severity}] "
            f"{alert_type}: {message}"
        )

        return alert

    except OSError as error:

        print(
            f"[ALERT-WRITE-FAILED] {error}"
        )

        return None
