"""How far recent values are from the reference: PSI, and the KS statistic.

The reference is reduced to a small profile when the model is trained, so the
drift service does not need the training data.
"""

import numpy as np

# The score, the model's most used inputs, and one rolling feature.
WATCHED = ("score", "TransactionAmt", "C1", "C5", "C14", "D2", "card1", "count_24h")
BINS = 10
POINTS = 100


def _counts(edges: np.ndarray, values: np.ndarray) -> np.ndarray:
    """Values per bin, and missing values in a bin of their own: more missing data is drift too."""
    missing = np.isnan(values)
    bins = np.searchsorted(edges, values[~missing], side="left")
    return np.append(np.bincount(bins, minlength=len(edges) + 1), missing.sum())


def _quantiles(values: np.ndarray, parts: int) -> np.ndarray:
    """Cut points for equal shares. Fewer when one value fills several shares."""
    return np.unique(np.quantile(values[~np.isnan(values)], np.linspace(0, 1, parts + 1)[1:-1]))


def _cdf(points: np.ndarray, values: np.ndarray) -> np.ndarray:
    present = np.sort(values[~np.isnan(values)])
    return np.searchsorted(present, points, side="right") / max(len(present), 1)


def profile(values: np.ndarray) -> dict:
    edges, points = _quantiles(values, BINS), _quantiles(values, POINTS)
    return {"edges": edges.tolist(), "counts": _counts(edges, values).tolist(),
            "points": points.tolist(), "cdf": _cdf(points, values).tolist()}


def psi(reference: dict, values: np.ndarray) -> float:
    """Population stability index. 0 means the same shares in every bin."""
    expected = np.array(reference["counts"], dtype=float)
    actual = _counts(np.array(reference["edges"]), values).astype(float)
    # Half an event more in every bin, so an empty one does not make the result infinite.
    expected = (expected + 0.5) / (expected + 0.5).sum()
    actual = (actual + 0.5) / (actual + 0.5).sum()
    return float(((actual - expected) * np.log(actual / expected)).sum())


def ks(reference: dict, values: np.ndarray) -> float:
    """Largest gap between the two cumulative distributions, at up to 99 points of the reference."""
    return float(np.abs(_cdf(np.array(reference["points"]), values) - np.array(reference["cdf"])).max())
