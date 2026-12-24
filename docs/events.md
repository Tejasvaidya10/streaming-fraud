# Transaction events

Topic `transactions`, one JSON object per message. The message key is `card_key`, so all events of one card land on one partition, in order. The code is in `events/schema.py`.

| Field | Type | Meaning |
|---|---|---|
| `schema_version` | int | Currently 1. Other versions are rejected. |
| `transaction_id` | string | `<run_id>-<loop>-<dataset TransactionID>`. Unique across runs. |
| `run_id` | string | One replay run. Each run has its own card histories. |
| `sequence` | int | Position in the run, from 0. |
| `card_key` | string | Stand-in card ID, see below. |
| `event_time` | int | Seconds, from the dataset's `TransactionDT`. Drives the rolling windows. |
| `sent_at_us` | int | Wall clock at sending, in microseconds since 1970. Drives latency. |
| `raw` | object | 38 dataset columns: `TransactionAmt`, `dist1-2`, `card1-3`, `card5`, `addr1-2`, `C1-C14`, `D1-D15`. Numbers, or null when missing. Only the amount is required. |

IDs are 1 to 200 printable characters. A message that breaks any of these rules goes to `transactions.dlq` with the reason.

The fraud label is never in an event, because real labels arrive much later.

## Event time and send time

The dataset covers 182 days at about 0.04 transactions per second. At 500 per second, the replay runs about 13,000 times faster than real time, so event time and the wall clock can't be mixed.

When a run asks for more events than the file holds, the generator starts the file again with event times shifted past the end. Time never goes backwards.

## Card key

IEEE-CIS has no card ID. The key joins `card1`, `card2`, `card3`, `card5`, `addr1` and `addr2`, with `na` for missing values. Different cards that share all six values are merged. The real data has about 43,000 keys, and the busiest one has 1.7% of all transactions.
