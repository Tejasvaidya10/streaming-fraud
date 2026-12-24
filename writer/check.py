"""Wait for a run to reach Postgres, then check that every event has exactly one row.

    uv run python -m writer.check --run-id RUN --count 5000
"""

import argparse
import os
import sys
import time

import psycopg

from writer.__main__ import LOCAL_POSTGRES

SUMMARY = """
SELECT count(*), count(DISTINCT sequence), coalesce(min(sequence), 0), coalesce(max(sequence), -1),
       count(*) FILTER (WHERE flagged),
       percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY (published_at_us - sent_at_us) / 1000.0)
FROM scores WHERE run_id = %s
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--count", type=int, required=True, help="valid events the run sent")
    parser.add_argument("--timeout", type=float, default=60, help="seconds to wait for the last row")
    args = parser.parse_args()

    deadline = time.monotonic() + args.timeout
    with psycopg.connect(os.environ.get("POSTGRES_URL", LOCAL_POSTGRES), autocommit=True) as connection:
        while True:
            (rows,) = connection.execute("SELECT count(*) FROM scores WHERE run_id = %s", [args.run_id]).fetchone()
            if rows >= args.count or time.monotonic() > deadline:
                break
            time.sleep(0.5)
        rows, distinct, low, high, flagged, latency = connection.execute(SUMMARY, [args.run_id]).fetchone()

    whole = rows == distinct == args.count and low == 0 and high == args.count - 1
    print(f"run {args.run_id}: {rows} rows for {args.count} events, each event once: {'yes' if whole else 'NO'}")
    if rows:
        print(f"  flagged for review: {flagged} ({flagged / rows:.1%})")
        print("  sent to published: p50 {:.1f} ms, p95 {:.1f} ms, p99 {:.1f} ms".format(*latency))
    return 0 if whole else 1


if __name__ == "__main__":
    sys.exit(main())
