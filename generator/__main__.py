"""Replay transactions to the broker at a fixed rate.

    uv run python -m generator --rate 500 --count 30000
"""

import argparse
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
from confluent_kafka import Producer

from events import TOPIC, encode
from generator.replay import pace, replay_events


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input", type=Path, default=Path("data/transactions.parquet"))
    parser.add_argument("--rate", type=float, default=100, help="events per second")
    parser.add_argument("--count", type=int, help="events to send (default: the whole file, once)")
    parser.add_argument("--run-id", default=datetime.now(UTC).strftime("%Y%m%dT%H%M%S"))
    parser.add_argument("--brokers", default="127.0.0.1:19092")
    args = parser.parse_args()

    # Idempotence keeps the order within a partition when the client retries.
    producer = Producer({
        "bootstrap.servers": args.brokers,
        "enable.idempotence": True,
        "partitioner": "murmur2_random",
        "linger.ms": 5,
    })
    producer.list_topics(TOPIC, timeout=10)  # fail now, not halfway, if the broker is away
    producer.poll(1)  # let the idempotent producer finish its setup, or the first half second arrives in a burst
    delivered = failed = 0

    def on_delivery(error, _message) -> None:
        nonlocal delivered, failed
        if error:
            failed += 1
            print(f"delivery failed: {error}", file=sys.stderr)
        else:
            delivered += 1

    def send(event: dict) -> None:
        event["sent_at_us"] = time.time_ns() // 1000
        data = encode(event)
        while True:
            try:
                producer.produce(TOPIC, key=event["card_key"], value=data, on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: the broker is away or too slow
                producer.poll(0.01)
        producer.poll(0)

    print(f"run {args.run_id}: sending at {args.rate:g} events per second", flush=True)
    late, seconds = pace(replay_events(args.input, args.run_id, args.count), args.rate, send)
    unsent = producer.flush(60)
    late_ms = np.array(late) * 1000
    print(f"sent {len(late)}, delivered {delivered}, failed {failed + unsent}, "
          f"rate {len(late) / seconds:.1f} per second")
    print(f"behind schedule: p50 {np.median(late_ms):.2f} ms, p99 {np.percentile(late_ms, 99):.2f} ms, "
          f"max {late_ms.max():.2f} ms")
    return 1 if failed or unsent else 0


if __name__ == "__main__":
    sys.exit(main())
