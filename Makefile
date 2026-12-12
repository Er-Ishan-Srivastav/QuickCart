COMPOSE := docker compose -f infra/docker-compose.yml

.PHONY: help up down logs ps bootstrap stream simulator ui batch train test lint clean beacon sim100 sim1000 sim5000 schedule recovery

help:
	@echo "up          Build and start core services, Kafka topics and API"
	@echo "bootstrap   Load FreshRetailNet reference data and opening inventory"
	@echo "stream      Start Spark Structured Streaming Bronze ingestion"
	@echo "simulator   Start live customer-order and telemetry simulator"
	@echo "ui          Start React customer + operations UI"
	@echo "batch       Run historical Bronze/Silver/Gold batch pipeline"
	@echo "schedule    Start recurring historical/live Gold ETL scheduler"
	@echo "train       Train ETA and 4-hour demand models (local Python env)"
	@echo "test        Run Python unit tests"
	@echo "beacon      Start the Saarthi telemetry beacon (requires .env keys)"
	@echo "sim100      Run the Kafka simulator at 100 EPS for 1 minute"
	@echo "sim1000     Run the Kafka simulator at 1,000 EPS for 5 minutes"
	@echo "sim5000     Run the Kafka simulator at 5,000 EPS for 10 minutes"
	@echo "down        Stop containers but retain persistent volumes"
	@echo "clean       Remove containers and persistent volumes (destructive)"

up:
	$(COMPOSE) up -d --build

bootstrap:
	$(COMPOSE) --profile init run --rm bootstrap

stream:
	$(COMPOSE) --profile streaming up -d --build spark-stream spark-aggregations

simulator:
	$(COMPOSE) --profile demo up -d --build simulator

ui:
	$(COMPOSE) --profile ui up -d --build frontend

batch:
	$(COMPOSE) --profile batch run --rm spark-batch

train:
	python -m ml.train_eta
	python -m ml.train_demand
	python -m ml.write_forecasts

test:
	python -m pytest -q

lint:
	python -m compileall -q api services simulator streaming batch ml scripts tests

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=200

down:
	$(COMPOSE) down

clean:
	$(COMPOSE) down -v

beacon:
	$(COMPOSE) --profile grading up -d --build saarthi-beacon

sim100:
	$(COMPOSE) --profile demo run --rm --no-deps simulator python simulator/quickcart_simulator.py --mode kafka --rate 100 --duration 60

sim1000:
	$(COMPOSE) --profile demo run --rm --no-deps simulator python simulator/quickcart_simulator.py --mode kafka --rate 1000 --duration 300

sim5000:
	$(COMPOSE) --profile demo run --rm --no-deps simulator python simulator/quickcart_simulator.py --mode kafka --rate 5000 --duration 600

schedule:
	$(COMPOSE) --profile scheduler up -d --build batch-scheduler

recovery:
	bash scripts/run_fault_recovery_check.sh
