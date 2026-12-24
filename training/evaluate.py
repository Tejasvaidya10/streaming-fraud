import numpy as np
from sklearn.metrics import average_precision_score

REVIEW_RATE = 0.03


def recall_at_review_rate(labels, scores, rate: float = REVIEW_RATE) -> float:
    """Share of all fraud found when reviewing the highest-scoring `rate` of transactions."""
    labels = np.asarray(labels)
    reviewed = np.argsort(-np.asarray(scores), kind="stable")[: int(len(labels) * rate)]
    return float(labels[reviewed].sum() / labels.sum())


def evaluate(labels, scores) -> dict[str, float]:
    return {
        "pr_auc": round(float(average_precision_score(labels, scores)), 4),
        f"recall_at_{REVIEW_RATE:.0%}_review": round(recall_at_review_rate(labels, scores), 4),
    }
