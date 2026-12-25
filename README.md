# Streaming Fraud Scoring on Kubernetes

[![CI](https://github.com/Tejasvaidya10/streaming-fraud/actions/workflows/ci.yml/badge.svg)](https://github.com/Tejasvaidya10/streaming-fraud/actions/workflows/ci.yml)

A fraud check is only useful while the payment is still in progress. This project scores card transactions within milliseconds of arrival, adds scorers when traffic rises, and warns when the data drifts away from what the model was built on. It lost nothing in the [tested crashes](docs/failure-tests.md). It runs on a local Kubernetes cluster and replays the public IEEE-CIS transactions.

[![Demo: the load rises, scorers are added, one is killed, and no transaction is missing](docs/demo.jpg)](docs/demo.mp4)

*Click for the demo video (73 seconds). It shows the load jump from 500 to 5,000 transactions per second, KEDA add scorers, one scorer get killed, and the final check: all 542,500 transactions sent have one row each in Postgres ([setup](benchmarks/results.md#demo-video)).*

## Results

Measured on one Apple M4 laptop, with each scorer held to 0.2 CPU. The [full results](benchmarks/results.md) have every setting, the spread between runs and the setup.

| What | Result |
|---|---|
| 500 transactions per second, one scorer | 95% scored within 19 ms |
| 2,500 per second, 4 fixed scorers | 95% within 25 ms |
| 5,000 per second, scaling from 1 to 8 scorers | 95% within 7.4 s over the whole minute, mostly while scorers start. 46 ms in the last 20 seconds |
| Kill a scorer, the broker or Redis under load | Back to normal in 11 to 18 s, 4 to 5 s and 2 to 4 s. [Nothing lost or stored twice](docs/failure-tests.md) |
| Raise all amounts by 10% | [Drift alert](docs/drift.md) after 40 s. No alert on 200,162 normal transactions |
| Model, reviewing the riskiest 3% of transactions | Catches 43.9% of fraud, with 45 features that can be computed live |

## Try it

You need Docker with at least 6 GB of memory, `make`, [uv](https://docs.astral.sh/uv/), [kind](https://kind.sigs.k8s.io) and `kubectl`. No dataset is needed: this uses a small made-up sample.

```bash
make demo
```

It creates a local cluster, deploys everything, sends 1,000 transactions, and checks that each one has one row in Postgres. `make dashboard` opens the dashboard, and `make undeploy` deletes the cluster.

## How it works

```mermaid
flowchart LR
    G[Generator<br>fixed rate] -->|transactions| B[(Redpanda<br>12 partitions)]
    B --> S[Scorer<br>1 to 8 pods]
    S <-->|card histories| R[(Redis)]
    S -->|scores| B
    S -->|bad events| B
    B -->|scores| W[Writer]
    W --> P[(Postgres)]
    P --> D[Drift check]
    K[KEDA] -.->|adds and removes| S
    M[Prometheus and Grafana] -.->|metrics and alerts| S
```

- **The same feature code trains the model and scores live events**, and [tests check](docs/features.md#parity-tests) that both give identical values.
- **Scores are delivered at least once, and stored once.** A crash repeats a batch, and the writer replaces rows by transaction ID.
- **Scaling follows both the backlog and the arrival rate**, because [the backlog alone](docs/kubernetes.md#autoscaling) made it remove scorers too early.

## Real data

The [IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) dataset is not included. Accept the competition rules on Kaggle, set up an API token, then:

```bash
./scripts/download_data.sh
make data
make train
make deploy MODEL=ieee-cis
make load MODEL=ieee-cis RATE=500 COUNT=5000
```

If you already have the file, use `make data RAW=path/to/train_transaction.csv`. After that, `make load-test`, `make failure-test` and `make drift-test` repeat the published tests.

## Limits

- The results come from one laptop running everything, including the generator. This is not production traffic.
- There is one broker, so its disk is a single point of failure.
- When traffic jumps, latency reaches seconds until new scorers are ready, about 25 seconds in the recorded run.
- Removing scorers costs latency too. Each time, partitions move, and p95 can pass a second for a few seconds, even at low traffic.
- The dataset has no card number. The card key joins six card and address fields, so different cards can share a history.
- The rolling features do not make the model more accurate on this dataset. They are there to show streaming state.
- The model leaves out SentryNet's graph features, which cannot be computed live. SentryNet catches 45.7% of fraud at the same review rate.

## Development

`make up` starts only the broker, Redis and Postgres in Docker. Run `make scorer` and `make writer` in their own terminals, then `make check-scores`. `make test` runs the tests, which start the containers they need. GitHub runs them on every pull request, and runs `make demo` on every change to main.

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

## License

[MIT](LICENSE). It covers this code, not the IEEE-CIS dataset, which has its own terms on Kaggle.
