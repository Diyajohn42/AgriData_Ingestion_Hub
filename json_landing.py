
"""Raw JSON landing for API weather responses."""

import json
from datetime import datetime, timezone
from pathlib import Path

from config import LANDING_JSON_DIR


def save_raw_json(data: dict, run_id=None) -> str:
    """
    Save the original API response without modifying its contents.
    Returns the saved file path.
    """
    LANDING_JSON_DIR.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    run_label = f"run_{run_id}" if run_id is not None else "run_unknown"

    filename = f"weather_{run_label}_{timestamp}.json"
    file_path = LANDING_JSON_DIR / filename

    with file_path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False)

    return str(file_path)
