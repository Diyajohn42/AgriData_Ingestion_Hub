"""Physically-impossible value checks (assignment rule: reject these FIRST).

Shared by CSV (Member 1), API (Member 2). Limits are deliberately about what is
physically impossible on Earth, not merely unusual for Delhi.
"""
import math

WEATHER_COLS = ["meantemp", "humidity", "wind_speed", "meanpressure"]

LIMITS = {
    "meantemp": (-90.0, 60.0),       # deg C   (Earth records: -89.2 .. 56.7)
    "humidity": (0.0, 100.0),        # %
    "wind_speed": (0.0, 400.0),      # km/h    (cannot be negative)
    "meanpressure": (850.0, 1090.0),  # hPa     (sea-level records: ~870 .. ~1085)
}


def validate_weather(values: dict):
    """Return None if the row is valid, otherwise a human-readable reject reason."""
    problems = []
    for col in WEATHER_COLS:
        v = values.get(col)
        if v is None or (isinstance(v, float) and not math.isfinite(v)):
            problems.append(f"{col} missing/non-numeric")
            continue
        lo, hi = LIMITS[col]
        if v < lo or v > hi:
            problems.append(f"{col}={v:g} outside [{lo:g},{hi:g}]")
    return "; ".join(problems) if problems else None
