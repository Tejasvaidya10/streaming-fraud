# Features

The model uses 45 features, all built by `features/vector.py`. Training and the scorer call the same `live_features` function. They differ only in where a card's history is kept: in memory for training, in Redis for the scorer.

- **38 from the event:** the `raw` columns listed in [events.md](events.md).
- **7 rolling, per card key:** seconds since the card's last transaction, and the count and total amount over the previous 1 hour, 24 hours and 7 days.

Rules for the rolling features:

- Only transactions with an earlier event time count. Those in the same second do not count each other.
- A window includes a transaction exactly at its far edge.
- If the card has no transaction in the past 7 days, seconds since last is missing.
- Fraud labels are never used, because real labels arrive late.

## Redis

Each card has one sorted set, `history:<namespace>:<card key>`. The member is `<amount>|<transaction ID>` and the score is the event time. A redelivered event overwrites itself, so it is never counted twice.

Entries are dropped by event time, 14 days behind the card's newest event. That is twice the longest window, so an event redelivered after newer ones still finds its full window. A retry more than 7 days of event time late could get different features.

## Parity tests

`tests/test_features.py` checks that the scorer's path (message bytes and a real Redis) gives exactly the same 45 values as the training path, that redelivered events get the same features, and that the rolling values match a separate calculation.
