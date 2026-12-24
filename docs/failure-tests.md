# Failure tests

Each test sends 1,000 real transactions per second for 60 seconds to 3 scorers, and breaks one thing after about 15 seconds. Every fault was run 3 times. **No transaction was lost or stored twice in any run.**

| Fault | Sent and stored, each run | Missing | Stored twice | Wrong history | Back to normal after |
|---|---|---|---|---|---|
| Kill a scorer | 60,000 | 0 | 0 | 0 | 11 to 18 s |
| Kill the broker | 60,000 | 0 | 0 | 0 | 4 to 5 s |
| Kill Redis | 60,000 | 0 | 0 | 0 | 2 to 4 s |
| Send 100 bad events | 60,000 | 0 | 0 | 0 | no clear effect |
| Stop Postgres for 30 s | 60,000 | 0 | 0 | 0 | 34 s, counted from the stop |

- **Sent and stored** compares the transaction IDs in the broker with the IDs in Postgres.
- **Wrong history** counts rows whose 45 features differ from a clean replay of the same transactions. It would show a card history that lost an event or counted one twice. As a check on the test itself, wiping Redis mid-run made 15,077 rows wrong.
- **Back to normal** is the start of the first 5 seconds in a row with p95 latency under 50 ms, counted from the fault. For Postgres it is the time from score to stored row, under 250 ms. It is rounded up to whole seconds, and the slowest and fastest of the 3 runs are shown.

A kill is SIGKILL, so the process gets no chance to clean up. Kubernetes restarts it.

## What happens

- **Scorer:** its partitions wait 10 seconds, until the broker decides it is gone, and then move to the other scorers. The rest keep scoring. At most 1 transaction per run was scored twice, and the writer kept one row. One crashed scorer means a wait of up to 11 seconds for about a third of the transactions.
- **Broker:** the generator and all services reconnect by themselves, and the generator sends what it had queued. In one of the three runs the writer was slow to resume: scores were on time, but some rows reached Postgres 34 seconds late. The cause has not been looked into.
- **Redis:** scoring pauses, then goes on with the histories Redis saved. Redis syncs to disk once a second, so a power cut, unlike a crash, could lose up to a second of history. That was not tested.
- **Bad events:** all 100 went to `transactions.dlq`, and the good events carried on.
- **Postgres:** scoring is not affected. Scores wait in the broker, and the writer catches up within seconds of Postgres coming back.

If the same pod crashes again and again, Kubernetes waits longer before each restart. In an earlier round that reused one pod, the third Redis crash took 26 seconds to recover from, and one broker crash held up some events for 73 seconds. Up to 8 transactions per run were scored twice. Nothing was lost, and Postgres still had one row for each. The table uses a new pod for each run.

## Problems these tests found

- **The broker lost messages it had confirmed.** It confirmed them before saving them to disk, because its image starts in development mode. After a crash the scorer had read further than the log went, and the generator stopped with an error. The broker now saves first (`write_caching_default: false`, `--unsafe-bypass-fsync=false`).
- **A new cluster could get 1 partition instead of 12.** A service that asked for the `transactions` topic before the setup job had run made the broker create it. The broker now refuses that from its first start, and the setup job fails if the number is wrong.

With one broker, losing its disk still loses everything on it.

## Run them

```bash
make failure-test
```

It takes about 25 minutes, needs `make deploy MODEL=ieee-cis`, and deletes the scores, card histories and messages in the cluster. The raw numbers are in [failure_runs.json](../benchmarks/failure_runs.json).
