# Streaming Fraud Scoring on Kubernetes

Scores card transactions for fraud as they arrive, on a local Kubernetes cluster, with lag-based autoscaling, failure recovery and drift monitoring.

**Status:** in progress. Transactions are generated, scored and stored on a local Kubernetes cluster. It adds and removes scorers with the load, and has metrics, a dashboard and alerts. It loses nothing when a scorer, the broker, Redis or Postgres fails. An alert fires when the incoming data drifts away from what the model was built on.

![Scorers going from 1 to 8 and back to 1 as traffic rises and falls](benchmarks/scaling.png)

## Try it

You need Docker with at least 6 GB of memory, `make`, [uv](https://docs.astral.sh/uv/), [kind](https://kind.sigs.k8s.io) and `kubectl`. This uses a small made-up sample, so no dataset is needed.

```bash
make demo
```

It creates a local cluster, deploys everything, sends 1,000 transactions, and checks that each one ends up as exactly one row in Postgres. `make dashboard` opens the dashboard, and `make undeploy` deletes the cluster.

## Real data

The [IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) dataset is not included. Accept the competition rules on Kaggle, set up an API token, then:

```bash
./scripts/download_data.sh
make data
make train
make deploy MODEL=ieee-cis
make load MODEL=ieee-cis RATE=500 COUNT=5000
```

`make load-test` repeats the load tests in [the results](benchmarks/results.md).

If you already have the file, use `make data RAW=path/to/train_transaction.csv`.

## Development

`make up` starts only the broker, Redis and Postgres in Docker. Run `make scorer` and `make writer` in their own terminals, then `make check-scores`. `make test` runs the tests, which start the containers they need.

## Docs

- [Event format and card key](docs/events.md)
- [Features and how training and scoring stay the same](docs/features.md)
- [Scoring, dead letters and the writer](docs/scoring.md)
- [Kubernetes setup and autoscaling](docs/kubernetes.md)
- [Monitoring, latency target and alerts](docs/monitoring.md)
- [Drift](docs/drift.md)
- [Failure tests](docs/failure-tests.md)
- [Results](benchmarks/results.md)

Builds on the data and drift work in [SentryNet](https://github.com/Tejasvaidya10/SentryNet).
