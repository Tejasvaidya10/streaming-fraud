import json
from pathlib import Path

import numpy as np
import xgboost as xgb

from features import FEATURES


class Model:
    def __init__(self, folder: Path):
        info = json.loads((folder / "model.json").read_text())
        if info["features"] != list(FEATURES):
            raise ValueError(f"{folder} was trained on different features than this code builds")
        self.version: str = info["model_version"]
        self.threshold: float = info["review_threshold"]
        self._booster = xgb.Booster(model_file=folder / "model.ubj")
        self._booster.set_param({"nthread": 1})  # a pod gets about one CPU, and batches are small

    def score(self, rows: list[list[float]]) -> list[float]:
        # Training reads its features as float32 too.
        return self._booster.inplace_predict(np.array(rows, dtype="float32")).tolist()
