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

Each scorer is limited to **0.2 CPU**, low on purpose so that one is not enough. Every number is the median of 5 runs of 60 seconds each.

| Rate per second | Scorers | p50 | p95 | p95, lowest to highest run | p99 | p95, last 20 s | Max lag |
|---|---|---|---|---|---|---|---|
| 500 (low) | 4, fixed | 14.8 ms | 17.7 ms | 17.7 ms to 19.9 ms | 18.9 ms | 17.6 ms | 37 |
| 500 (low) | Autoscaled, stayed at 1 | 12.4 ms | 18.3 ms | 17.8 ms to 771 ms | 20.0 ms | 18.3 ms | 49 |
| 2,500 (target) | 4, fixed | 11.4 ms | 17.5 ms | 17.5 ms to 3.3 s | 23.0 ms | 17.9 ms | 478 |
| 2,500 (target) | Autoscaled, 1 to 4 or 5 | 13.7 ms | 94.3 ms | 45.5 ms to 1.6 s | 805 ms | 18.2 ms | 2,727 |
| 5,000 (2x) | 4, fixed | 12.8 ms | 51.8 ms | 19.3 ms to 1.3 s | 186 ms | 49.0 ms | 970 |
| 5,000 (2x) | Autoscaled, 1 to 8 | 24.3 ms | 6.2 s | 5.6 s to 12.2 s | 7.6 s | 22.4 ms | 35,038 |

- **Autoscaling reacts, it does not predict.** Those runs start with one scorer and get the full rate at once. Latency climbs until the new scorers are ready, which took about 35 seconds in the chart below. By the last 20 seconds, p95 is back near 20 ms.
- **Four scorers that are already running do better when traffic jumps.** They even came close to the 50 ms target at 2x. Autoscaling saves scorers when traffic is low, and costs latency when it jumps.
- **Nothing was lost.** Every run ended with exactly one row per event, 4.8 million in all.
- **Some runs were much slower than the rest.** Most were in the first repeat. In several of them the generator itself also fell behind, which points to the machine being busy. No run was left out. Three repeats were planned, and two more were added because of this.

![Scorers going from 1 to 8 and back to 1 as the rate goes from 500 to 5,000 and back to 500](scaling.png)

*A separate run. The bumps near the end come just as scorers are removed and their partitions move.*

**Setup:** Apple M4, 10 cores, 16 GB of memory, 7.75 GB of it for Docker, with everything on that one machine. One broker, 12 partitions, 1 to 8 scorers ([how it scales](../docs/kubernetes.md#autoscaling)). Latency runs from sending an event to the broker storing its score, which is slightly longer than in the baseline above. Max lag is the largest number of events sent but not yet scored at one moment. Each run starts with empty topics and card histories, after a warm-up of 2,500 events.

**Fixed along the way:** with 6 scorers limited to 0.15 CPU at 5,000 per second, p95 was 5.8 s. Reading Redis replies with `hiredis` instead of plain Python, and waiting up to 10 ms to fill a batch, brought it to 33 ms.

`make load-test` repeats all of this. The raw numbers are in [load_runs.json](load_runs.json) and [trace.json](trace.json).

## Failure tests

Not run yet.
