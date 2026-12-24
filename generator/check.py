"""Read one run back from the broker and check its order, completeness and rate.

    uv run python -m generator.check --run-id RUN --count 30000
"""

import argparse
import sys
from collections import Counter

from confluent_kafka import Consumer, KafkaException, TopicPartition

from events import TOPIC, InvalidEvent, decode


class RunCheck:
    """Feed it messages in partition order, then read problems()."""

    def __init__(self, run_id: str):
        self.run_id = run_id
        self.seen: Counter[int] = Counter()
        self.arrivals: list[int] = []
        self.last: dict[str, tuple[int, int, int]] = {}  # card -> partition, sequence, event time
        self.out_of_order = self.split_cards = self.wrong_key = self.invalid = 0

    def add(self, partition: int, key: bytes | None, value: bytes, arrived_ms: int) -> None:
        try:
            event = decode(value)
        except InvalidEvent:
            self.invalid += 1  # an unreadable event cannot be tied to a run
            return
        if event["run_id"] != self.run_id:
            return
        card, sequence, event_time = event["card_key"], event["sequence"], event["event_time"]
        self.wrong_key += key != card.encode()
        if card in self.last:
            last_partition, last_sequence, last_time = self.last[card]
            self.split_cards += partition != last_partition
            self.out_of_order += sequence <= last_sequence or event_time < last_time
        self.last[card] = (partition, sequence, event_time)
        self.seen[sequence] += 1
        self.arrivals.append(arrived_ms)

    def problems(self, count: int) -> dict[str, int]:
        return {
            "missing": count - sum(1 for s in self.seen if 0 <= s < count),
            "unexpected": sum(1 for s in self.seen if not 0 <= s < count),
            "duplicates": sum(self.seen.values()) - len(self.seen),
            "out of order within a card": self.out_of_order,
            "cards on more than one partition": self.split_cards,
            "wrong message key": self.wrong_key,
        }


def read_topic(brokers: str, check: RunCheck) -> None:
    consumer = Consumer({"bootstrap.servers": brokers, "group.id": "run-check", "enable.auto.commit": False})
    try:
        partitions = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
        left = {}
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)
            if high > low:
                left[p] = (low, high)
        consumer.assign([TopicPartition(TOPIC, p, low) for p, (low, _) in left.items()])
        while left:
            messages = consumer.consume(1000, timeout=10)
            if not messages:
                raise TimeoutError(f"no messages for 10 seconds, partitions {sorted(left)} unfinished")
            for m in messages:
                if m.error():
                    raise KafkaException(m.error())
                check.add(m.partition(), m.key(), m.value(), m.timestamp()[1])
                if m.partition() in left and m.offset() + 1 >= left[m.partition()][1]:
                    del left[m.partition()]
    finally:
        consumer.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--count", type=int, required=True, help="events the run sent")
    parser.add_argument("--brokers", default="127.0.0.1:19092")
    args = parser.parse_args()

    check = RunCheck(args.run_id)
    read_topic(args.brokers, check)
    problems = check.problems(args.count)
    print(f"run {args.run_id}: {len(check.arrivals)} events, {len(check.last)} cards")
    if check.invalid:
        print(f"skipped {check.invalid} unreadable messages on the topic")
    for name, n in problems.items():
        print(f"  {name}: {n}")
    if len(check.arrivals) > 1:
        first, last = min(check.arrivals), max(check.arrivals)
        print(f"  arrival rate: {(len(check.arrivals) - 1) * 1000 / max(last - first, 1):.1f} per second")
        whole = Counter((t - first) // 1000 for t in check.arrivals)
        full = [whole[s] for s in range((last - first) // 1000)]
        if full:
            print(f"  events in each full second: lowest {min(full)}, highest {max(full)}")
    return 1 if any(problems.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
