.PHONY: install up down reset demo-reset demo-reset-debezium debezium-up debezium-down debezium-status logs ps test test-integration test-debezium lint format seed erp-api erp-publisher erp-publisher-once erp-ui catalog-seed catalog-consumer catalog-api catalog-ui

install:
	uv sync --all-packages --locked

up:
	docker compose up -d --wait postgres kafka
	docker compose up -d kafka-ui kafka-init
	docker compose wait kafka-init

demo-reset:
	$(MAKE) reset
	$(MAKE) up
	$(MAKE) seed
	$(MAKE) catalog-seed

debezium-up:
	docker compose --profile debezium up -d --wait kafka-connect
	uv run python scripts/debezium.py register

debezium-down:
	docker compose --profile debezium stop kafka-connect
	docker compose --profile debezium rm -f kafka-connect

debezium-status:
	uv run python scripts/debezium.py status

demo-reset-debezium:
	$(MAKE) reset
	$(MAKE) up
	$(MAKE) seed
	$(MAKE) catalog-seed
	$(MAKE) debezium-up

down:
	docker compose --profile debezium down

reset:
	docker compose --profile debezium down -v

logs:
	docker compose logs -f

ps:
	docker compose ps

test:
	uv run pytest -q

test-integration:
	RUN_INTEGRATION=1 uv run pytest -q -m integration

test-debezium:
	RUN_DEBEZIUM=1 uv run pytest -v -m debezium

seed:
	uv run --package erp-sim python -m erp_sim.seed

erp-api:
	uv run --package erp-sim uvicorn erp_sim.api:app --reload --port 8000

erp-publisher:
	uv run --package erp-sim python -m erp_sim.publisher

erp-publisher-once:
	uv run --package erp-sim python -m erp_sim.publisher --once

erp-ui:
	uv run --package erp-sim python -m erp_sim.ui

catalog-seed:
	uv run --package catalog python -m catalog.seed

catalog-consumer:
	uv run --package catalog python -m catalog.consumer

catalog-api:
	uv run --package catalog uvicorn catalog.api:app --reload --port 8001

catalog-ui:
	uv run --package catalog python -m catalog.ui

lint:
	uv run ruff check .

format:
	uv run ruff format .
