"""Each card's recent transactions, in memory for training and in Redis for the scorer.

record() stores one transaction and returns the (event time, amount) pairs of
the card's transactions in the 7 days before it. Recording the same transaction
again changes nothing and returns the same pairs, so a redelivered event gets
the same features.

Old entries are dropped by event time. They are kept for twice the longest
window, so an event redelivered after newer ones still finds its full window.
"""

from bisect import bisect_left, insort

from features.vector import LONGEST_WINDOW

KEEP_SECONDS = 2 * LONGEST_WINDOW


class MemoryHistory:
    def __init__(self):
        self._cards: dict[str, list[tuple[int, str, float]]] = {}

    def record(self, card: str, transaction_id: str, event_time: int, amount: float) -> list[tuple[int, float]]:
        entries = self._cards.setdefault(card, [])
        entry = (event_time, transaction_id, amount)
        at = bisect_left(entries, entry)
        if at == len(entries) or entries[at] != entry:
            insort(entries, entry)
        del entries[:bisect_left(entries, (event_time - KEEP_SECONDS,))]
        start = bisect_left(entries, (event_time - LONGEST_WINDOW,))
        end = bisect_left(entries, (event_time,))
        return [(t, a) for t, _, a in entries[start:end]]


class RedisHistory:
    """One sorted set per card: member "<amount>|<transaction ID>", score event time.

    The namespace keeps runs apart. Keys have no expiry time, because the wall
    clock says nothing about event time in a replay.
    """

    def __init__(self, client, namespace: str):
        self._client = client
        self._namespace = namespace

    def record(self, card: str, transaction_id: str, event_time: int, amount: float) -> list[tuple[int, float]]:
        key = f"history:{self._namespace}:{card}"
        pipe = self._client.pipeline(transaction=True)
        pipe.zadd(key, {f"{amount!r}|{transaction_id}": event_time})
        pipe.zremrangebyscore(key, "-inf", f"({event_time - KEEP_SECONDS}")
        pipe.zrange(key, event_time - LONGEST_WINDOW, f"({event_time}", byscore=True, withscores=True)
        entries = pipe.execute()[-1]
        return [(int(t), float(member.split(b"|", 1)[0])) for member, t in entries]
