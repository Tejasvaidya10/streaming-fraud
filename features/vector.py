"""The model's 45 features. Training and the scorer both call this code, and nothing else builds features."""

import math

from events import AMOUNT, RAW_FIELDS

WINDOWS = {"1h": 3600, "24h": 86400, "7d": 7 * 86400}
LONGEST_WINDOW = max(WINDOWS.values())

ROLLING_FEATURES = (
    "seconds_since_last",
    *(f"{kind}_{name}" for name in WINDOWS for kind in ("count", "sum")),
)
FEATURES = ROLLING_FEATURES + RAW_FIELDS


def _rolling(event_time: int, earlier: list[tuple[int, float]]) -> list[float]:
    """earlier: (event time, amount) of the card's transactions in the 7 days before this one.

    With none in 7 days, the time since the last one is missing. Transactions in
    the same second do not count each other, so arrival order cannot matter.
    fsum gives the same total whatever the order of the entries.
    """
    values = [float(event_time - max(t for t, _ in earlier)) if earlier else math.nan]
    for seconds in WINDOWS.values():
        amounts = [amount for t, amount in earlier if t >= event_time - seconds]
        values += [float(len(amounts)), math.fsum(amounts)]
    return values


def feature_vector(event: dict, earlier: list[tuple[int, float]]) -> list[float]:
    """Values in the order of FEATURES. Missing values are NaN."""
    raw = event["raw"]
    return _rolling(event["event_time"], earlier) + [
        math.nan if raw[name] is None else float(raw[name]) for name in RAW_FIELDS
    ]


def live_features(event: dict, history) -> list[float]:
    """Record the event in the card's history, and build its features from what came before it."""
    earlier = history.record(event["card_key"], event["transaction_id"], event["event_time"], event["raw"][AMOUNT])
    return feature_vector(event, earlier)
