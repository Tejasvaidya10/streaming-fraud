"""Scores in Postgres, one row per transaction."""

import json
import threading
from collections.abc import Callable

import psycopg
from confluent_kafka import Message
from psycopg.types.json import Jsonb

from service.loop import retry
from writer.metrics import ROWS_WRITTEN

TABLE = """
CREATE TABLE IF NOT EXISTS scores (
    transaction_id  text PRIMARY KEY,
    run_id          text NOT NULL,
    sequence        bigint NOT NULL,
    card_key        text NOT NULL,
    event_time      bigint NOT NULL,
    sent_at_us      bigint NOT NULL,
    scored_at_us    bigint NOT NULL,
    published_at_us bigint NOT NULL,
    score           double precision NOT NULL,
    flagged         boolean NOT NULL,
    model_version   text NOT NULL,
    features        jsonb NOT NULL,
    written_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS scores_run ON scores (run_id, sequence);
CREATE INDEX IF NOT EXISTS scores_recent ON scores (written_at DESC);
"""
COLUMNS = ("transaction_id", "run_id", "sequence", "card_key", "event_time", "sent_at_us", "scored_at_us",
           "published_at_us", "score", "flagged", "model_version", "features")
UPSERT = (
    f"INSERT INTO scores ({', '.join(COLUMNS)}) VALUES ({', '.join(f'%({c})s' for c in COLUMNS)}) "
    "ON CONFLICT (transaction_id) DO UPDATE SET "
    + ", ".join(f"{c} = excluded.{c}" for c in (*COLUMNS[1:], "written_at"))
)


def ping(url: str) -> None:
    """For the readiness check, on its own connection because the check runs in another thread."""
    with psycopg.connect(url, connect_timeout=2) as connection:
        connection.execute("SELECT 1")


class ScoreStore:
    def __init__(self, url: str, stop: threading.Event, beat: Callable[[], None] = lambda: None):
        self._url = url
        self._stop = stop
        self._beat = beat
        self._connection: psycopg.Connection | None = None

    def handle(self, messages: list[Message]) -> None:
        """Returns only when the rows are committed. Waits out a Postgres outage."""
        rows = [json.loads(m.value()) for m in messages]
        for row, message in zip(rows, messages):
            row["features"] = Jsonb(row["features"])
            row["published_at_us"] = message.timestamp()[1] * 1000  # the broker's clock, in milliseconds
        retry(lambda: self._write(rows), (psycopg.OperationalError,), "Postgres", self._stop, self._beat)
        ROWS_WRITTEN.inc(len(rows))

    def _write(self, rows: list[dict]) -> None:
        if self._connection is None or self._connection.closed:
            self._connection = psycopg.connect(self._url, connect_timeout=3)
            with self._connection.transaction():
                # Several writers may start at once, and CREATE IF NOT EXISTS can still collide.
                self._connection.execute("SELECT pg_advisory_xact_lock(7201)")
                self._connection.execute(TABLE)
        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.executemany(UPSERT, rows)

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
