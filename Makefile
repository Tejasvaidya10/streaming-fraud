RATE ?= 100
COUNT ?= 3000
RAW ?= data/raw/train_transaction.csv
INPUT ?= data/transactions.parquet
RUN_ID ?= $(shell date -u +%Y%m%dT%H%M%S)
RUN_ID := $(RUN_ID)

SENTRYNET ?= ../SentryNet

.PHONY: up down test data sample generate check-run train compare

up:            ## start the broker and Redis, and create the topics
	docker compose up -d --wait redpanda redis
	docker compose run --rm topics

down:          ## stop everything, keep the data
	docker compose down

test:          ## needs Docker: the parity tests use a real Redis
	docker compose up -d --wait redis
	uv run ruff check .
	uv run pytest -q

data:          ## prepare the real dataset for replay
	uv run python -m generator.prepare --raw "$(RAW)"

sample:        ## prepare the made-up sample for replay
	uv run python -m generator.prepare --raw sample/transactions.csv --out data/sample.parquet

generate:      ## send COUNT events at RATE per second
	uv run python -m generator --input $(INPUT) --rate $(RATE) --count $(COUNT) --run-id $(RUN_ID)

check-run:     ## send a run, then check its order, completeness and rate
	uv run python -m generator --input $(INPUT) --rate $(RATE) --count $(COUNT) --run-id $(RUN_ID)
	uv run python -m generator.check --run-id $(RUN_ID) --count $(COUNT)

train:         ## train on the prepared real dataset
	uv run python -m training.train

compare:       ## retrain SentryNet from its folder, and compare both models on the same test period
	$(SENTRYNET)/.venv/bin/python training/score_sentrynet.py $(SENTRYNET) models/sentrynet_test_scores.parquet
	uv run python -m training.compare models/sentrynet_test_scores.parquet models/ieee-cis/test_scores.parquet
