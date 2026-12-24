# Drift

The drift service checks whether the most recent events still look like the data the model was built on. Every 5 seconds it reads the last 10,000 scored events from Postgres and compares 8 inputs with a reference period: the score, `TransactionAmt`, `C1`, `C5`, `C14`, `D2`, `card1` and the rolling `count_24h`.

![PSI and KS during one normal run and three runs with changed amounts](drift.jpg)

*Left to right: normal traffic, then amounts raised by 50%, 25% and 10%. Only the amount goes above the dashed line.*

## How it compares

- **PSI** drives the alert. Each input is cut into 10 bins with equal shares of the reference, plus one bin for missing values. PSI measures how far the recent shares are from those.
- **KS** is shown for information, and no alert uses it. Its p-value is not computed: with this many events it calls normal traffic drift.
- **The reference** is the last 20% of the training period, scored by a model that never saw it. A model scores its own training rows differently, so those would look like drift. Training saves a small summary of it, `drift.json`, next to the model.
- **A fixed number of events, not a time span.** Nothing is reported until 10,000 events are there. With 2,000 events, normal traffic alone pushed the score's PSI to 0.41.

## Alert

`Drift` fires when an input's PSI stays above 0.2 for 30 seconds. On the 177,162 transactions of the test period, no input went above 0.112 (10,000-event windows, one every 500 events).

## Live test

Each run sent 1,000 events per second. In the changed runs, amounts were multiplied after 30,000 events.

| Traffic | Events | Highest PSI, amount | Highest PSI, any other input | Alert |
|---|---|---|---|---|
| Normal, whole test period | 200,162 | 0.02 | 0.11 (`D2`) | none |
| Amounts +50% | 60,000 | 0.63 | 0.03 | amount, 40 s after the change |
| Amounts +25% | 60,000 | 0.51 | 0.04 | amount, 45 s after the change |
| Amounts +10% | 60,000 | 0.27 | 0.05 | amount, 40 s after the change |

## What to know

- **The score hardly reacts.** Even with doubled amounts its PSI was only 0.01 in an offline check. Watching the score alone would have missed this.
- **Small amount changes stand out because prices repeat.** Many amounts sit on a few round prices, and any factor moves them off. An input without such peaks needs a bigger change.
- **It would have raised false alarms on older data.** In the training period before the reference, 8% of the windows were above 0.2, all of them between days 21 and 28 of the dataset. No drift was injected, so that week was simply different.
- **A PSI above 0.2 means the data changed, not that the model got worse.** Checking that needs fraud labels, which arrive late.
- **Replays from the start of the dataset** begin with empty card histories and rows the model was trained on. Use `START` to begin later.

## Try it

After `make deploy MODEL=ieee-cis`, with `make dashboard` open in another terminal:

```bash
make load MODEL=ieee-cis START=390378 RATE=1000 COUNT=60000 DRIFT_AFTER=30000 DRIFT_AMOUNT=1.5 TIMEOUT=180
```

`make drift-test` runs all four tests, in about 12 minutes. It deletes the scores, card histories and messages in the cluster. The raw numbers are in [drift_runs.json](../benchmarks/drift_runs.json).
