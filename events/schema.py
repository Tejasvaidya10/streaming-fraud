"""The transaction event: one JSON object per Kafka message, keyed by card.

See docs/events.md for the field list. The fraud label is never part of an
event, because real labels arrive long after the transaction.
"""

import json

SCHEMA_VERSION = 1
TOPIC = "transactions"
SCORES_TOPIC = "scores"
DEAD_LETTER_TOPIC = "transactions.dlq"

AMOUNT = "TransactionAmt"
CARD_FIELDS = ("card1", "card2", "card3", "card5", "addr1", "addr2")
# The 38 dataset columns the model reads straight from the event. All may be null except the amount.
RAW_FIELDS = (
    AMOUNT, "dist1", "dist2", *CARD_FIELDS,
    *(f"C{i}" for i in range(1, 15)),
    *(f"D{i}" for i in range(1, 16)),
)

_HEADER = {
    "schema_version": int,
    "transaction_id": str,
    "run_id": str,
    "sequence": int,
    "card_key": str,
    "event_time": int,
    "sent_at_us": int,
    "raw": dict,
}


class InvalidEvent(ValueError):
    """The message is not a usable event. str(error) is the reason."""


def card_key(raw: dict) -> str:
    """Stand-in for a card ID, which IEEE-CIS does not have.

    Joins the card and address fields, so different cards that share all six
    values get the same key.
    """
    return "_".join("na" if raw[f] is None else f"{raw[f]:g}" for f in CARD_FIELDS)


def build_event(raw: dict, *, source_id: int, run_id: str, sequence: int, event_time: int, loop: int = 0) -> dict:
    """Everything except sent_at_us, which is stamped at the moment of sending."""
    fields = {f: raw[f] for f in RAW_FIELDS}
    return {
        "schema_version": SCHEMA_VERSION,
        "transaction_id": f"{run_id}-{loop}-{source_id}",
        "run_id": run_id,
        "sequence": sequence,
        "card_key": card_key(fields),
        "event_time": event_time,
        "raw": fields,
    }


def encode(event: dict) -> bytes:
    return json.dumps(event, separators=(",", ":"), allow_nan=False).encode()


def _is_number(value) -> bool:
    """Finite, and small enough for the model's float32."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and abs(value) < 1e30


def _is_plain_text(value: str) -> bool:
    """Safe to use as a key and to store: Postgres rejects NUL and broken Unicode."""
    return 0 < len(value) <= 200 and value.isprintable()


def decode(data: bytes | None) -> dict:
    """Parse and check a message. Raises InvalidEvent with a reason."""
    try:
        event = json.loads(data)
    except (TypeError, ValueError, RecursionError) as error:
        raise InvalidEvent("not valid JSON") from error
    if not isinstance(event, dict):
        raise InvalidEvent("not a JSON object")
    for name, kind in _HEADER.items():
        if name not in event:
            raise InvalidEvent(f"missing {name}")
        if not isinstance(event[name], kind) or isinstance(event[name], bool):
            raise InvalidEvent(f"{name} must be {kind.__name__}")
        if kind is int and not 0 <= event[name] < 2**53:  # exact as a Redis score
            raise InvalidEvent(f"{name} is out of range")
        if kind is str and not _is_plain_text(event[name]):
            raise InvalidEvent(f"{name} must be 1 to 200 printable characters")
    if event["schema_version"] != SCHEMA_VERSION:
        raise InvalidEvent(f"unsupported schema_version {event['schema_version']}")
    raw = event["raw"]
    for name in RAW_FIELDS:
        if name not in raw:
            raise InvalidEvent(f"missing raw.{name}")
        if raw[name] is not None and not _is_number(raw[name]):
            raise InvalidEvent(f"raw.{name} must be a number or null")
    if raw[AMOUNT] is None or raw[AMOUNT] < 0:
        raise InvalidEvent(f"raw.{AMOUNT} must be zero or more")
    return event
