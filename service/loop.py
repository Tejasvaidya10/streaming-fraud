"""Consume in batches, and commit a batch only after it is fully handled.

A crash between handling and committing means the batch is handled again, so
handlers must give the same result when they see a message twice.
"""

import logging
import signal
import threading
from collections.abc import Callable

from confluent_kafka import Consumer, KafkaError, KafkaException, Message
from confluent_kafka.admin import AdminClient

log = logging.getLogger(__name__)

_OUTAGE = {KafkaError._TRANSPORT, KafkaError._ALL_BROKERS_DOWN, KafkaError._TIMED_OUT, KafkaError._RESOLVE}


# When the broker restarts, a new connection can get no answer at all. The client then waits this long
# before it tries again. The default is 30 seconds, and nothing is read or committed in the meantime.
CONNECTION = {"socket.connection.setup.timeout.ms": 3000}

# Every batch costs a few round trips, whatever its size. Taking messages one by one as they arrive
# keeps a scorer busy with overhead, so it hits its CPU limit at a fraction of the load it can handle.
GATHER_SECONDS = 0.01


def stop_on_signals() -> threading.Event:
    """Set on SIGTERM or SIGINT, so the service can finish its batch before leaving."""
    stop = threading.Event()
    for name in (signal.SIGTERM, signal.SIGINT):
        signal.signal(name, lambda *_: stop.set())
    return stop


def wait_for_topic(brokers: str, topic: str, stop: threading.Event, beat: Callable[[], None]) -> None:
    """Services may start before the broker is up or its topics exist."""
    admin = AdminClient(CONNECTION | {"bootstrap.servers": brokers, "log_level": 0})

    def look() -> None:
        if topic not in admin.list_topics(timeout=5).topics:
            raise LookupError(f"no topic {topic}")

    retry(look, (KafkaException, LookupError), "Broker", stop, beat)


def make_consumer(brokers: str, group: str) -> Consumer:
    return Consumer(CONNECTION | {
        "bootstrap.servers": brokers,
        "group.id": group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        # How long a crashed pod's partitions wait before another pod takes them over.
        "session.timeout.ms": 10000,
        # Consumers learn of a rebalance from a heartbeat, so this bounds the pause when pods come and go.
        "heartbeat.interval.ms": 1000,
        # Only the partitions that move are paused when a pod joins or leaves.
        "partition.assignment.strategy": "cooperative-sticky",
    })


def _next_batch(consumer: Consumer, size: int) -> list[Message]:
    """Wait for one message, then gather more for a few milliseconds."""
    first = consumer.poll(0.5)
    if first is None:
        return []
    batch = []
    for message in [first, *consumer.consume(size - 1, timeout=GATHER_SECONDS)]:
        error = message.error()
        if error is None:
            batch.append(message)
        elif error.retriable() or error.code() in _OUTAGE:
            log.warning("broker problem, the client keeps retrying: %s", error)
        else:
            raise KafkaException(error)
    return batch


def run(
    consumer: Consumer, topic: str, handle: Callable[[list[Message]], None], stop: threading.Event,
    beat: Callable[[], None] = lambda: None, batch_size: int = 200, joined: Callable[[], None] = lambda: None,
) -> None:
    """Handle batches until stop is set, then leave the group. An error in handle ends the loop uncommitted.

    joined is called once the group has given this consumer its partitions.
    """
    consumer.subscribe([topic], on_assign=lambda *_: joined())
    try:
        while not stop.is_set():
            beat()
            batch = _next_batch(consumer, batch_size)
            if not batch:
                continue
            handle(batch)
            try:
                consumer.commit(asynchronous=False)
            except KafkaException as error:
                # The partitions moved, or the broker is away. The batch may come again, which is safe.
                log.warning("commit failed: %s", error)
    finally:
        consumer.close()


def retry(
    action: Callable, errors: tuple[type[Exception], ...], what: str, stop: threading.Event,
    beat: Callable[[], None] = lambda: None,
):
    """Repeat action until it works, so an outage pauses the service. Raises if asked to stop meanwhile."""
    delay = 0.1
    while True:
        beat()  # waiting for something else is not being stuck
        try:
            return action()
        except errors as error:
            log.warning("%s unavailable, trying again in %.1f s: %s", what, delay, error)
            if stop.wait(delay):
                raise
            delay = min(delay * 2, 2)
