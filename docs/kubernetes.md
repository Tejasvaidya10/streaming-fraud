# Kubernetes

Everything runs on a local [kind](https://kind.sigs.k8s.io) cluster named `streaming-fraud`, in the namespace `fraud`. The scripts always name that cluster, so they can't touch another one.

| Command | What it does |
|---|---|
| `make demo` | From nothing: creates the cluster, deploys everything with a model trained on the made-up sample, sends 1,000 events and checks the rows |
| `make deploy MODEL=ieee-cis` | Creates or updates the cluster with the real model (after `make data` and `make train`) |
| `make load MODEL=ieee-cis RATE=500 COUNT=5000` | Sends a run from inside the cluster and checks it |
| `make load-test` | Runs the load tests and draws the scaling chart, about 35 minutes. Deletes the scores, card histories and messages in the cluster |
| `make failure-test` | Breaks each part under load and checks that nothing is lost, see [failure-tests.md](failure-tests.md) |
| `make drift-test` | Checks that the drift alert fires when it should, see [drift.md](drift.md) |
| `make dashboard` | Opens Grafana and Prometheus on this machine, see [monitoring.md](monitoring.md) |
| `make status` | Lists the pods and jobs |
| `make undeploy` | Deletes the cluster and all its data |

## What runs

| Workload | Kind | Memory limit |
|---|---|---|
| Redpanda, one broker | StatefulSet with a volume | 1.5 GiB |
| Redis, append-only file on | StatefulSet with a volume | 512 MiB |
| Postgres | StatefulSet with a volume | 512 MiB |
| Scorer | Deployment | 512 MiB |
| Writer | Deployment | 256 MiB |
| Drift check | Deployment | 256 MiB |
| Prometheus, Grafana | Deployments | 512 MiB each |
| Broker setup, and each generator run | Job | 256 and 512 MiB |

- The scorer, writer and generator share one image, built locally and loaded into kind.
- The model is a ConfigMap, so changing it does not need a new image. A ConfigMap holds at most 1 MiB; the current model is about 0.4 MiB.
- The Postgres password is generated on first deploy and kept in a Secret. It is never in the repo.
- The generator reads transactions from the repo's `data` folder, mounted read-only.

## Autoscaling

[KEDA](https://keda.sh) runs between 1 and 8 scorers. It checks every 5 seconds, and uses whichever of these asks for more:

- **Lag:** one scorer per 500 waiting messages. This clears a backlog.
- **Arrival rate:** one scorer per 625 events per second. This keeps enough scorers once the backlog is gone. With lag alone, KEDA removed scorers in the middle of the load, and latency went back up to seconds.

When traffic drops, it waits a minute, then removes one scorer every 15 seconds.

Each scorer is limited to 0.2 CPU. That is low on purpose: with a full CPU, one scorer handles 3,000 events per second and a laptop could not send enough to need more. The topic has 12 partitions, so more than 12 scorers would leave some idle.

To hold a fixed number of scorers, and to hand control back:

```bash
kubectl --context kind-streaming-fraud -n fraud annotate scaledobject scorer autoscaling.keda.sh/paused-replicas=4 --overwrite
kubectl --context kind-streaming-fraud -n fraud annotate scaledobject scorer autoscaling.keda.sh/paused-replicas-
```

A cluster made before autoscaling was added has an older table. Run `make undeploy` once, then deploy again.

## Probes

- **Ready** means the service has joined its consumer group, and the broker and Redis (scorer) or Postgres (writer) answer.
- **Live** means the service's loop has moved in the last two minutes. It ignores the broker, Redis and Postgres, so an outage doesn't restart every pod.

## Stopping

On SIGTERM, the scorer and writer finish their batch, commit and leave the group. Their partitions then move to the other pods. Scoring pauses for a moment while that happens.
