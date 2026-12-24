#!/usr/bin/env bash
# Download the one IEEE-CIS file this project needs into data/raw.
# First accept the rules at https://www.kaggle.com/c/ieee-fraud-detection/rules
# and set up a Kaggle API token in ~/.kaggle.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/raw
uvx kaggle competitions download -c ieee-fraud-detection -f train_transaction.csv -p data/raw
if [[ -f data/raw/train_transaction.csv.zip ]]; then
  unzip -o data/raw/train_transaction.csv.zip -d data/raw
  rm data/raw/train_transaction.csv.zip
fi
