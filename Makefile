RATE ?= 100
COUNT ?= 3000
BAD ?= 0
START ?= 0
DRIFT_AMOUNT ?= 1
DRIFT_AFTER ?= 0
TIMEOUT ?= 60
RAW ?= data/raw/train_transaction.csv
INPUT ?= data/transactions.parquet
MODEL_DIR ?= models/ieee-cis
RUN_ID ?= $(shell date -u +%Y%m%dT%H%M%S)
RUN_ID := $(RUN_ID)
SENTRYNET ?= ../SentryNet

.PHONY: up down test data sample generate check-run train compare scorer writer check-scores clear-history \
	demo deploy load load-test failure-test drift-test status dashboard undeploy

up:            ## start the broker, Redis and Postgres, and create the topics
	docker compose up -d --wait redpanda redis postgres
	docker compose run --rm topics

down:          ## stop everything, keep the data
	docker compose down

test:          ## needs Docker: some tests use the real broker, Redis and Postgres
	docker compose up -d --wait redpanda redis postgres
	uv run ruff check .
	uv run pytest -q

data:          ## prepare the real dataset for replay
	uv run python -m generator.prepare --raw "$(RAW)"

sample:        ## prepare the made-up sample for replay, and train a model on it
	uv run python -m generator.prepare --raw sample/transactions.csv --out data/sample.parquet
	uv run python -m training.train --input data/sample.parquet --out models/sample

generate:      ## send COUNT events at RATE per second
	uv run python -m generator --input $(INPUT) --rate $(RATE) --count $(COUNT) --run-id $(RUN_ID)

check-run: generate  ## send a run, then check its order, completeness and rate
	uv run python -m generator.check --run-id $(RUN_ID) --count $(COUNT)

train:         ## train on the prepared real dataset
	uv run python -m training.train

compare:       ## retrain SentryNet from its folder, and compare both models on the same test period
	$(SENTRYNET)/.venv/bin/python training/score_sentrynet.py $(SENTRYNET) models/sentrynet_test_scores.parquet
	uv run python -m training.compare models/sentrynet_test_scores.parquet models/ieee-cis/test_scores.parquet

scorer:        ## run one scorer in this terminal
	MODEL_DIR=$(MODEL_DIR) uv run python -m scorer

writer:        ## run the writer in this terminal
	uv run python -m writer

check-scores: generate  ## send a run through the scorer and writer, and check each event has one row
	uv run python -m writer.check --run-id $(RUN_ID) --count $(COUNT)

clear-history: ## delete all card histories in Redis
	docker compose exec redis redis-cli -n 0 flushdb

# Kubernetes. MODEL is sample (made up) or ieee-cis (after make data and make train).
MODEL ?= sample
FILE ?= $(if $(filter sample,$(MODEL)),sample,transactions).parquet

demo:          ## from nothing to scores in Postgres, on a local cluster
	$(MAKE) sample
	MODEL=sample ./scripts/deploy.sh
	INPUT=sample.parquet RATE=100 COUNT=1000 ./scripts/load.sh

deploy:        ## create or update the cluster
	MODEL=$(MODEL) ./scripts/deploy.sh

load:          ## send COUNT events at RATE per second inside the cluster, and check the rows. BAD adds broken ones
	INPUT=$(FILE) RATE=$(RATE) COUNT=$(COUNT) BAD=$(BAD) START=$(START) DRIFT_AMOUNT=$(DRIFT_AMOUNT) \
		DRIFT_AFTER=$(DRIFT_AFTER) RUN_ID=$(shell echo $(RUN_ID) | tr A-Z a-z) TIMEOUT=$(TIMEOUT) ./scripts/load.sh

load-test:     ## run the load tests (about 35 minutes) and draw the chart. Clears the cluster's scores and histories
	rm -f benchmarks/load_runs.json
	uv run python -m benchmarks.load_test matrix
	uv run python -m benchmarks.load_test trace
	uv run python -m benchmarks.report

failure-test:  ## break each part under load, 3 times each, and check nothing is lost (about 30 minutes)
	uv run python -m benchmarks.failure_test

drift-test:    ## check that the drift alert fires on changed amounts and not on normal traffic (about 12 minutes)
	uv run python -m benchmarks.drift_test

status:
	kubectl --context kind-streaming-fraud -n fraud get pods,jobs

dashboard:     ## Grafana on http://localhost:13000 and Prometheus on http://localhost:19090, until Ctrl-C
	./scripts/dashboard.sh

undeploy:      ## delete the cluster and everything in it
	kind delete cluster --name streaming-fraud
