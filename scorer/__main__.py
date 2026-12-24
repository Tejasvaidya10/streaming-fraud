"""Score transactions as they arrive.

    uv run python -m scorer

Settings come from the environment: BROKERS, REDIS_URL, MODEL_DIR, GROUP.
"""

import logging
import os
from pathlib import Path

import redis
from confluent_kafka import Producer

from events import DEAD_LETTER_TOPIC, SCORES_TOPIC, TOPIC
from features import RedisHistory
from scorer.model import Model
from scorer.scorer import Scorer
from service.loop import make_consumer, retry, run, stop_on_signals

log = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = stop_on_signals()
    brokers = os.environ.get("BROKERS", "127.0.0.1:19092")
    model = Model(Path(os.environ.get("MODEL_DIR", "models/ieee-cis")))
    client = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:16379/0"),
                                  socket_timeout=2, socket_connect_timeout=2)
    producer = Producer({"bootstrap.servers": brokers, "enable.idempotence": True})
    scorer = Scorer(model, RedisHistory(client), producer, SCORES_TOPIC, DEAD_LETTER_TOPIC)

    def handle(messages) -> None:
        # A Redis error comes before anything is published, so repeating the whole batch is safe.
        retry(lambda: scorer.handle(messages), (redis.ConnectionError, redis.TimeoutError), "Redis", stop)

    log.info("scoring with model %s", model.version)
    run(make_consumer(brokers, os.environ.get("GROUP", "scorer")), TOPIC, handle, stop)
    log.info("stopped")


if __name__ == "__main__":
    main()
