"""Turn a batch of transaction messages into scores, and bad ones into dead letters."""

import json
import math
import time
from collections.abc import Callable

from confluent_kafka import KafkaException, Message, Producer

from events import InvalidEvent, decode
from features import FEATURES, live_features
from scorer import metrics
from scorer.model import Model


def score_message(event: dict, features: list[float], score: float, model: Model) -> dict:
    """The features travel with the score, so the drift job can read both from Postgres."""
    return {
        "transaction_id": event["transaction_id"],
        "run_id": event["run_id"],
        "sequence": event["sequence"],
        "card_key": event["card_key"],
        "event_time": event["event_time"],
        "sent_at_us": event["sent_at_us"],
        "scored_at_us": time.time_ns() // 1000,
        "score": score,
        "flagged": score >= model.threshold,
        "model_version": model.version,
        "features": {n: None if math.isnan(v) else v for n, v in zip(FEATURES, features)},
    }


class Scorer:
    def __init__(self, model: Model, history, producer: Producer, scores_topic: str, dead_letter_topic: str,
                 beat: Callable[[], None] = lambda: None):
        self._model = model
        self._history = history
        self._producer = producer
        self._scores_topic = scores_topic
        self._dead_letter_topic = dead_letter_topic
        self._beat = beat
        self._errors: list = []

    def handle(self, messages: list[Message]) -> None:
        """Returns only when the broker has confirmed every score and dead letter."""
        events, bad = [], []
        for message in messages:
            try:
                events.append(decode(message.value()))
            except InvalidEvent as reason:
                bad.append((message, str(reason)))
        # Redis comes first: if it is away, nothing has been published and the batch can be repeated.
        rows = []
        if events:
            with metrics.FEATURE_SECONDS.time():
                rows = live_features(events, self._history)
        for message, reason in bad:
            self._dead_letter(message, reason)
        flagged = 0
        if events:
            with metrics.MODEL_SECONDS.time():
                scores = self._model.score(rows)
            flagged = sum(score >= self._model.threshold for score in scores)
            for event, row, score in zip(events, rows, scores):
                body = json.dumps(score_message(event, row, score, self._model), separators=(",", ":"))
                self._produce(self._scores_topic, event["card_key"], body)
        while self._producer.flush(1):  # the client gives up on a message after 5 minutes
            self._beat()
        if self._errors:
            raise KafkaException(self._errors[0])
        self._count(events, flagged, len(bad))

    def _count(self, events: list[dict], flagged: int, bad: int) -> None:
        """After the broker has confirmed the batch, so the numbers never run ahead of what was published."""
        now = time.time_ns() // 1000
        for event in events:
            metrics.END_TO_END_SECONDS.observe((now - event["sent_at_us"]) / 1e6)
        metrics.BATCH_SIZE.observe(len(events) + bad)
        metrics.SCORED.inc(len(events))
        metrics.FLAGGED.inc(flagged)
        metrics.DEAD_LETTERS.inc(bad)

    def _dead_letter(self, message: Message, reason: str) -> None:
        """The original bytes, unchanged, with the reason and where it came from in the headers."""
        self._produce(self._dead_letter_topic, message.key(), message.value(), headers={
            "reason": reason,
            "source": f"{message.topic()}/{message.partition()}/{message.offset()}",
        })

    def _produce(self, topic: str, key, value, **extra) -> None:
        self._producer.produce(topic, key=key, value=value, on_delivery=self._delivered, **extra)

    def _delivered(self, error, _message) -> None:
        if error:
            self._errors.append(error)
