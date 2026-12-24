"""Copy scores from the broker to Postgres.

    uv run python -m writer

Settings come from the environment: BROKERS, POSTGRES_URL, GROUP.
"""

import logging
import os

from events import SCORES_TOPIC
from service.loop import make_consumer, run, stop_on_signals
from writer.store import ScoreStore

LOCAL_POSTGRES = "postgresql://fraud:fraud_dev_only@127.0.0.1:15432/fraud"

log = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = stop_on_signals()
    store = ScoreStore(os.environ.get("POSTGRES_URL", LOCAL_POSTGRES), stop)
    consumer = make_consumer(os.environ.get("BROKERS", "127.0.0.1:19092"), os.environ.get("GROUP", "writer"))
    log.info("writing scores")
    try:
        run(consumer, SCORES_TOPIC, store.handle, stop, batch_size=500)
    finally:
        store.close()
    log.info("stopped")


if __name__ == "__main__":
    main()
