"""Break events on purpose, to exercise the dead-letter topic."""

from events import AMOUNT, encode

_WAYS = (
    lambda event: encode(event)[:-20],  # cut short
    lambda event: encode({k: v for k, v in event.items() if k != "event_time"}),
    lambda event: encode(event | {"raw": event["raw"] | {AMOUNT: -1.0}}),
    lambda event: encode(event | {"schema_version": 99}),
)
KINDS = len(_WAYS)


def break_event(event: dict, i: int) -> bytes:
    return _WAYS[i % KINDS](event)
