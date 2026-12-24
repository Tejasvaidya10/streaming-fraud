# Scoring

```
transactions -> scorer <-> Redis
                  |-> scores -> writer -> Postgres
                  |-> transactions.dlq
```

## Scorer

For each batch (what arrives within 10 ms of the first message, up to 200 messages):

1. Check each message. See [events.md](events.md) for the format.
2. Record the events in Redis and build their features, in one round trip.
3. Score them.
4. Publish the scores, and send bad messages to `transactions.dlq`.
5. When the broker has confirmed everything, commit the offsets.

A crash at any point means the batch is read again, and gives the same features and scores. Delivery is at least once: the `scores` topic can hold duplicates, and the writer removes them. This is not "exactly once".

If Redis is away, the scorer waits and repeats the batch. If the broker rejects a score, the scorer exits without committing.

A crashed scorer's partitions wait about 10 seconds before another scorer takes them over (`session.timeout.ms`). A scorer that is asked to stop finishes its batch, commits and leaves at once.

## Dead letters

The original bytes and key, unchanged, with two headers: `reason`, and `source` as topic/partition/offset. After a crash the same bad message can appear twice, with the same `source`.

## Writer

Upserts into the `scores` table by transaction ID, then commits. If Postgres is away, it waits. Each row holds the score, whether it passed the review threshold, the model version, the send and scoring times, and the 45 features for the drift job.

## Settings

| Variable | Used by | Default |
|---|---|---|
| `BROKERS` | both | `127.0.0.1:19092` |
| `GROUP` | both | `scorer`, `writer` |
| `REDIS_URL` | scorer | `redis://127.0.0.1:16379/0` |
| `MODEL_DIR` | scorer | `models/ieee-cis` |
| `POSTGRES_URL` | writer | the local container |
