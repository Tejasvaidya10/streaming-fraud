"""Read prepared transactions in time order, and pace them at a fixed rate."""

import time
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path

import pyarrow.parquet as pq

from events import RAW_FIELDS, build_event

READ_COLUMNS = ["TransactionID", "TransactionDT", *RAW_FIELDS]


def replay_events(path: Path, run_id: str, count: int | None = None, start: int = 0) -> Iterator[dict]:
    """Yield events in time order. With a count, stop there, looping the file if it is shorter.

    Each loop shifts event times past the end of the previous one, so time never goes backwards.
    start skips that many transactions, in the first loop only.
    """
    file = pq.ParquetFile(path)
    if file.metadata.num_rows == 0:
        raise ValueError(f"{path} has no transactions")
    if start >= file.metadata.num_rows:
        raise ValueError(f"{path} has only {file.metadata.num_rows} transactions")
    sequence, loop, shift = 0, 0, 0
    while True:
        first = last = None
        # Small batches: converting a big one would stall the send schedule.
        for batch in file.iter_batches(batch_size=250, columns=READ_COLUMNS):
            if first is None:
                first = batch["TransactionDT"][0].as_py()
            skip = min(start, len(batch))
            start -= skip
            for row in batch.slice(skip).to_pylist():
                if count is not None and sequence >= count:
                    return
                last = row["TransactionDT"]
                yield build_event(row, source_id=row["TransactionID"], run_id=run_id, sequence=sequence,
                                  event_time=last + shift, loop=loop)
                sequence += 1
        if count is None:
            return
        loop += 1
        shift += last - first + 1


def pace(
    items: Iterable, rate: float, send: Callable[[dict], None],
    clock: Callable[[], float] = time.perf_counter, sleep: Callable[[float], None] = time.sleep,
) -> tuple[list[float], float]:
    """Send item i at start + i / rate. Returns how late each send was, and the elapsed seconds.

    The schedule is fixed up front and nothing downstream can move it. After a
    stall, late items go out at once until the schedule is met again. Waiting
    between sends instead would quietly lower the rate and flatter the latency.
    """
    if rate <= 0:
        raise ValueError("rate must be above zero")
    late = []
    start = clock()
    for i, item in enumerate(items):
        due = start + i / rate
        while (wait := due - clock()) > 0:
            sleep(wait)
        late.append(clock() - due)
        send(item)
    return late, clock() - start
