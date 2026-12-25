"""Score transactions as they arrive.

    uv run python -m scorer

Settings come from the environment: BROKERS, REDIS_URL, MODEL_DIR, GROUP and
HEALTH_PORT (no health server without it).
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
from service.health import Health
from service.loop import CONNECTION, make_consumer, retry, run, stop_on_signals, wait_for_topic

log = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = stop_on_signals()
    brokers = os.environ.get("BROKERS", "127.0.0.1:19092")
    model = Model(Path(os.environ.get("MODEL_DIR", "models/ieee-cis")))
    client = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:16379/0"),
                                  socket_timeout=2, socket_connect_timeout=2)
    producer = Producer(CONNECTION | {"bootstrap.servers": brokers, "enable.idempotence": True})
    # The health server starts after the model has loaded, so an answer means it has.
    health = Health({"redis": client.ping, "broker": lambda: producer.list_topics(TOPIC, timeout=2)})
    if port := os.environ.get("HEALTH_PORT"):
        health.serve(int(port))
    scorer = Scorer(model, RedisHistory(client), producer, SCORES_TOPIC, DEAD_LETTER_TOPIC, health.beat)

    def handle(messages) -> None:
        # A Redis error comes before anything is published, so repeating the whole batch is safe.
        retry(lambda: scorer.handle(messages), (redis.ConnectionError, redis.TimeoutError), "Redis", stop,
              health.beat)

    wait_for_topic(brokers, TOPIC, stop, health.beat)
    log.info("scoring with model %s", model.version)
    run(make_consumer(brokers, os.environ.get("GROUP", "scorer")), TOPIC, handle, stop, health.beat,
        joined=health.joined)
    log.info("stopped")


if __name__ == "__main__":
    main()
