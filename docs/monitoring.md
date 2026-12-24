# Monitoring

`make dashboard` opens Grafana on http://localhost:13000 and Prometheus on http://localhost:19090. Prometheus reads every service every 5 seconds.

![The dashboard during a test where Redis was switched off for 22 seconds](dashboard.jpg)

*A test at 500 events per second with Redis switched off for 22 seconds. The scorer became unready, 10,000 messages queued up, and it caught up within seconds of Redis coming back. The two alerts are latency and dead letters: 10 broken events were sent on purpose.*

## Metrics

| What | Metric | From |
|---|---|---|
| Events scored, flagged | `fraud_events_scored_total`, `fraud_events_flagged_total` | scorer |
| End-to-end latency | `fraud_end_to_end_seconds` | scorer |
| Time per batch for features and model | `fraud_feature_seconds`, `fraud_model_seconds` | scorer |
| Dead letters | `fraud_dead_letters_total` | scorer |
| Ready replicas | `fraud_service_ready` | scorer, writer |
| Rows written, counting repeats | `fraud_rows_written_total` | writer |
| Drift, per input | `fraud_drift_psi`, `fraud_drift_ks` | drift |
| Consumer lag | `redpanda_kafka_consumer_group_lag_sum` | broker |

End-to-end latency runs from the moment the generator sends an event to the moment the broker has confirmed its score. Lag comes from the broker, so it is still reported when every scorer is down.

## Target

**95% of events scored within 50 ms at 500 events per second.** The baseline was about 7 ms ([results](../benchmarks/results.md)). The target leaves room for a busy machine, while still catching a real slowdown.

## Alerts

| Alert | Fires when |
|---|---|
| `HighConsumerLag` | The scorer or writer is over 2,000 messages behind for 15 seconds |
| `LatencyAboveTarget` | p95 latency over the last minute stays above 50 ms for 30 seconds |
| `DeadLetters` | Any bad event arrived in the last 5 minutes |
| `Drift` | An input's PSI stays above 0.2 for 30 seconds, see [drift.md](drift.md) |

Alerts show in Grafana and Prometheus. They are not sent anywhere, because there is nobody on call for a local cluster.

To see them fire:

```bash
make load RATE=100 COUNT=2000 BAD=10      # DeadLetters

kubectl --context kind-streaming-fraud -n fraud scale statefulset/redis --replicas=0
make load RATE=500 COUNT=15000 TIMEOUT=5  # HighConsumerLag, then reports missing rows
kubectl --context kind-streaming-fraud -n fraud scale statefulset/redis --replicas=1   # LatencyAboveTarget as it catches up
```
