import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xgboost as xgb

from features import FEATURES
from generator.prepare import prepare
from training.compare import compare
from training.dataset import build_table, time_split
from training.evaluate import recall_at_review_rate
from training.train import train

SAMPLE = Path(__file__).parents[1] / "sample" / "transactions.csv"


def test_recall_at_review_rate():
    labels = [1, 0, 0, 1, 0, 0, 0, 0, 0, 0]
    scores = [0.9, 0.8, 0.1, 0.2, 0, 0, 0, 0, 0, 0]
    assert recall_at_review_rate(labels, scores, 0.2) == 0.5
    assert recall_at_review_rate(labels, scores, 0.3) == 1.0


def test_time_split_trains_on_the_past():
    times = pd.Series([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
    assert time_split(times, 0.7).tolist() == [True] * 7 + [False] * 3


def test_train_saves_a_model_that_reproduces_its_scores(tmp_path):
    prepare(SAMPLE, tmp_path / "t.parquet")
    info = train(tmp_path / "t.parquet", tmp_path / "model")
    assert info == json.loads((tmp_path / "model" / "model.json").read_text())
    assert info["features"] == list(FEATURES)

    table = build_table(tmp_path / "t.parquet")
    test = table[~time_split(table["TransactionDT"], 0.7)]
    booster = xgb.Booster(model_file=tmp_path / "model" / "model.ubj")
    saved = pd.read_parquet(tmp_path / "model" / "test_scores.parquet")
    np.testing.assert_allclose(booster.inplace_predict(test[list(FEATURES)]), saved["score"], rtol=1e-6)

    reference = pd.read_parquet(tmp_path / "model" / "reference.parquet")
    assert list(reference.columns) == [*FEATURES, "score"]
    assert len(reference) == info["rows"]["reference"] == 140


def test_compare_refuses_different_transactions(tmp_path):
    a = pd.DataFrame({"TransactionID": [1, 2], "isFraud": [0, 1], "score": [0.1, 0.9]})
    a.to_parquet(tmp_path / "a")
    a.assign(TransactionID=[1, 3]).to_parquet(tmp_path / "b")
    with pytest.raises(ValueError, match="different transactions"):
        compare([str(tmp_path / "a"), str(tmp_path / "b")])
