COMPOSE := docker compose -f infra/docker-compose.yml

.PHONY: help up down logs ps bootstrap stream simulator ui batch train test lint clean beacon sim100 sim1000 sim5000

help:
	@echo "up          Build and start core services, Kafka topics and API"
	@echo "bootstrap   Load FreshRetailNet reference data and opening inventory"
	@echo "stream      Start Spark Structured Streaming Bronze ingestion"
	@echo "simulator   Start live customer-order and telemetry simulator"
	@echo "ui          Start React customer + operations UI"
	@echo "batch       Run historical Bronze/Silver/Gold batch pipeline"
	@echo "train       Train ETA and 4-hour demand models (local Python env)"
	@echo "test        Run Python unit tests"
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
