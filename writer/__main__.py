"""Copy scores from the broker to Postgres.

    uv run python -m writer

Settings come from the environment: BROKERS, POSTGRES_URL, GROUP and
HEALTH_PORT (no health server without it).
"""

import logging
import os

from confluent_kafka.admin import AdminClient

from events import SCORES_TOPIC
from service.health import Health
from service.loop import CONNECTION, make_consumer, run, stop_on_signals, wait_for_topic
from writer.store import ScoreStore, ping

LOCAL_POSTGRES = "postgresql://fraud:fraud_dev_only@127.0.0.1:15432/fraud"

log = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = stop_on_signals()
    brokers = os.environ.get("BROKERS", "127.0.0.1:19092")
    admin = AdminClient(CONNECTION | {"bootstrap.servers": brokers})
    url = os.environ.get("POSTGRES_URL", LOCAL_POSTGRES)
    health = Health({
        "broker": lambda: admin.list_topics(SCORES_TOPIC, timeout=2),
        "postgres": lambda: ping(url),
    })
    store = ScoreStore(url, stop, health.beat)
    if port := os.environ.get("HEALTH_PORT"):
        health.serve(int(port))
    wait_for_topic(brokers, SCORES_TOPIC, stop, health.beat)
    log.info("writing scores")
    try:
        consumer = make_consumer(brokers, os.environ.get("GROUP", "writer"))
        run(consumer, SCORES_TOPIC, store.handle, stop, health.beat, batch_size=500, joined=health.joined)
    finally:
        store.close()
    log.info("stopped")


if __name__ == "__main__":
    main()
