RATE ?= 100
COUNT ?= 3000
RAW ?= data/raw/train_transaction.csv
INPUT ?= data/transactions.parquet
RUN_ID ?= $(shell date -u +%Y%m%dT%H%M%S)
RUN_ID := $(RUN_ID)

.PHONY: up down test data sample generate check-run

up:            ## start the broker and create the topics
	docker compose up -d --wait redpanda
	docker compose run --rm topics

down:          ## stop the broker, keep its data
	docker compose down

test:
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
