from prometheus_client import Counter, Histogram

SCORED = Counter("fraud_events_scored", "Events scored, with the score confirmed by the broker")
FLAGGED = Counter("fraud_events_flagged", "Scored events that passed the review threshold")
DEAD_LETTERS = Counter("fraud_dead_letters", "Bad events sent to the dead-letter topic")

_STAGE = (.0005, .001, .002, .003, .005, .0075, .01, .02, .05, .1, .25, .5, 1, 2.5)
FEATURE_SECONDS = Histogram("fraud_feature_seconds", "Building features for one batch, including Redis", buckets=_STAGE)
MODEL_SECONDS = Histogram("fraud_model_seconds", "Scoring one batch with the model", buckets=_STAGE)
BATCH_SIZE = Histogram("fraud_batch_size", "Messages per batch", buckets=(1, 2, 5, 10, 20, 50, 100, 200))
END_TO_END_SECONDS = Histogram(
    "fraud_end_to_end_seconds", "From sending an event to the broker confirming its score",
    buckets=(.002, .003, .004, .005, .006, .008, .01, .015, .02, .03, .04, .05, .075, .1, .15, .25, .5,
             1, 2.5, 5, 10, 20, 40, 80),
)
