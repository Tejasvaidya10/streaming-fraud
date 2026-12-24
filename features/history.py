"""Each card's recent transactions, in memory for training and in Redis for the scorer.

record() stores a list of events in order. For each one it returns the (event
time, amount) pairs of the card's transactions in the 7 days before it.
Recording the same event again changes nothing and returns the same pairs, so a
redelivered event gets the same features.

Histories are kept per run, so one replay never sees another's transactions.

Old entries are dropped by event time. They are kept for twice the longest
window, so an event redelivered after newer ones still finds its full window.
"""

from bisect import bisect_left, insort

from events import AMOUNT
from features.vector import LONGEST_WINDOW

KEEP_SECONDS = 2 * LONGEST_WINDOW


class MemoryHistory:
    def __init__(self):
        self._cards: dict[tuple[str, str], list[tuple[int, str, float]]] = {}

    def record(self, events: list[dict]) -> list[list[tuple[int, float]]]:
        return [self._record(event) for event in events]

    def _record(self, event: dict) -> list[tuple[int, float]]:
        now = event["event_time"]
        entries = self._cards.setdefault((event["run_id"], event["card_key"]), [])
        entry = (now, event["transaction_id"], event["raw"][AMOUNT])
        at = bisect_left(entries, entry)
        if at == len(entries) or entries[at] != entry:
            insort(entries, entry)
        del entries[:bisect_left(entries, (now - KEEP_SECONDS,))]
        start, end = bisect_left(entries, (now - LONGEST_WINDOW,)), bisect_left(entries, (now,))
        return [(t, amount) for t, _, amount in entries[start:end]]


class RedisHistory:
    """One sorted set per run and card: member "<amount>|<transaction ID>", score event time.

    Keys have no expiry time, because the wall clock says nothing about event
    time in a replay. Clear Redis (`make clear-history`) when old runs pile up.
    """

    def __init__(self, client):
        self._client = client

    def record(self, events: list[dict]) -> list[list[tuple[int, float]]]:
        """One round trip for the whole batch. Redis runs the commands in order."""
        pipe = self._client.pipeline(transaction=False)
        for event in events:
            now = event["event_time"]
            key = f"history:{event['run_id']}:{event['card_key']}"
            pipe.zadd(key, {f"{event['raw'][AMOUNT]!r}|{event['transaction_id']}": now})
            pipe.zremrangebyscore(key, "-inf", f"({now - KEEP_SECONDS}")
            pipe.zrange(key, now - LONGEST_WINDOW, f"({now}", byscore=True, withscores=True)
        return [
            [(int(t), float(member.split(b"|", 1)[0])) for member, t in entries]
            for entries in pipe.execute()[2::3]
        ]
