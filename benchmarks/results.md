# Results

## Model

Both models train on the first 70% of the IEEE-CIS time range (413,378 transactions) and are tested on the same later 177,162, of which 3.5% are fraud.

| Model | Features | PR-AUC | Recall when reviewing 3% |
|---|---|---|---|
| SentryNet, retrained from its repo (offline) | 387 | 0.5022 | 45.7% |
| This project, on live features | 45 | 0.4774 | 43.9% |

"Recall when reviewing 3%" is the share of all fraud found by checking the 3% of transactions with the highest scores.

What to know when reading this:

- SentryNet's graph features were built from all transactions, so its training rows can see later activity. The live model has no such look-ahead.
- The rolling features do not raise accuracy here. In an early test, the 38 columns read straight from the event scored 0.487 without them. They are kept to show stateful streaming features.
- SentryNet ran on XGBoost 3.2 and this project on 3.5, both with default settings plus class weighting. Neither was tuned.

Reproduce with `make data`, `make train` and `make compare`. The last one needs the SentryNet folder with its feature table (`data/features.parquet`) already built.

## Latency baseline

One scorer pod with a limit of 1 CPU, real transactions, 12 seconds per run. Latency runs from sending an event to the scorer finishing its score, just before publishing.

| Rate per second | p50 | p95 | p99 |
|---|---|---|---|
| 500 | 4.0 ms | 7.0 ms | 7.4 ms |
| 500, repeated | 4.3 ms | 7.1 ms | 7.4 ms |
| 1,000 | 3.8 ms | 6.6 ms | 6.9 ms |
| 2,000 | 3.7 ms | 6.1 ms | 6.7 ms |
| 3,000 | 3.9 ms | 6.3 ms | 7.0 ms |

Measured on an Apple M4 with 10 cores and 16 GB of memory, with 7.75 GB given to Docker. Everything ran on that one machine: the generator, the broker, Redis, Postgres and the scorer. These are short baseline runs, not the load tests.

## Load tests

Each scorer is limited to **0.2 CPU**, low on purpose so that one is not enough. Every number is the median of 3 runs of 60 seconds each.

| Rate per second | Scorers | p50 | p95 | p95, lowest to highest run | p99 | p95, last 20 s | Max lag |
|---|---|---|---|---|---|---|---|
| 500 (low) | 4, fixed | 15.1 ms | 18.2 ms | 18.0 ms to 19.1 ms | 30.5 ms | 18.2 ms | 99 |
| 500 (low) | Autoscaled, stayed at 1 | 12.8 ms | 18.9 ms | 18.9 ms to 19.9 ms | 21.8 ms | 18.9 ms | 86 |
| 2,500 (target) | 4, fixed | 13.3 ms | 25.1 ms | 22.3 ms to 25.3 ms | 67.2 ms | 21.8 ms | 522 |
| 2,500 (target) | Autoscaled, 1 to 4 | 15.3 ms | 96.3 ms | 61.8 ms to 463 ms | 845 ms | 24.9 ms | 2,624 |
| 5,000 (2x) | 4, fixed | 18.6 ms | 208 ms | 96.3 ms to 1.3 s | 449 ms | 182 ms | 1,980 |
| 5,000 (2x) | Autoscaled, 1 to 8 | 268 ms | 7.4 s | 7.1 s to 9.2 s | 8.9 s | 46.4 ms | 42,438 |

- **Autoscaling reacts, it does not predict.** Those runs start with one scorer and get the full rate at once. Latency climbs until the new scorers are ready, which took about 25 seconds in the chart below.
- **At 2x, only autoscaling ends up under the 50 ms target.** Four fixed scorers handle the jump far better, but stay above the target. With autoscaling, one of the three runs had not settled by its last 20 seconds.
- **Nothing was lost in these runs.** Every one ended with one row per event, 2.9 million in all.
- **This is the second round.** The first ran before the [failure tests](../docs/failure-tests.md) showed that the broker confirmed messages without saving them to disk. These numbers include the fix. Four fixed scorers at 2x were faster without it, with a median p95 of 52 ms.

![Scorers going from 1 to 8 and back to 1 as the rate goes from 500 to 5,000 and back to 500](scaling.png)

*A separate run. Removing scorers has a cost too: each time, partitions move, and p95 jumps for a few seconds, up to 1.5 s here.*

**Setup:** Apple M4, 10 cores, 16 GB of memory, 7.75 GB of it for Docker, with everything on that one machine. One broker, 12 partitions, 1 to 8 scorers ([how it scales](../docs/kubernetes.md#autoscaling)). Latency runs from sending an event to the broker storing its score, which is slightly longer than in the baseline above. Max lag is the largest number of events sent but not yet scored at one moment. Each run starts with empty topics and card histories, after a warm-up of 2,500 events.

**Fixed along the way:** with 6 scorers limited to 0.15 CPU at 5,000 per second, p95 was 5.8 s. Reading Redis replies with `hiredis` instead of plain Python, and waiting up to 10 ms to fill a batch, brought it to 33 ms.

`make load-test` repeats all of this. The raw numbers are in [load_runs.json](load_runs.json) and [trace.json](trace.json).

## Drift

The alert fired within 45 seconds of amounts rising by 10%, 25% or 50%, and stayed quiet over 200,162 normal transactions. See [drift.md](../docs/drift.md).

## Failure tests

In the tested crashes, no transaction was lost or stored twice. See [failure-tests.md](../docs/failure-tests.md).

## Demo video

The [video](../docs/demo.mp4) shows one session on 24 December 2026, with the real transactions and model, 0.2 CPU per scorer, and scaling from 1 to 8 scorers. It sent 542,500 transactions in three parts:

| Part | Transactions | Rows in Postgres |
|---|---|---|
| 500 per second for 35 s | 17,500 | 17,500 |
| 5,000 per second for 90 s, with one scorer killed (SIGKILL) 25 s after all 8 were ready | 450,000 | 450,000 |
| 500 per second for 150 s | 75,000 | 75,000 |

The rows were counted with `writer.check`, as shown at the end of the video. This is separate from `make demo`, which sends 1,000 made-up transactions.
