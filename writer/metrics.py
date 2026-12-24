from prometheus_client import Counter

ROWS_WRITTEN = Counter("fraud_rows_written", "Score rows committed to Postgres, counting repeats")
