.PHONY: up down backfill streaming dbt-run test ge-validate reset

up:
	docker compose -f docker/docker-compose.yml --env-file .env up -d

down:
	docker compose -f docker/docker-compose.yml --env-file .env down

backfill:
	spark-submit spark/bronze/backfill.py

streaming:
	spark-submit spark/bronze/streaming.py

dbt-run:
	cd dbt && dbt run

test:
	pytest tests/

ge-validate:
	great_expectations checkpoint run main

reset:
	docker compose -f docker/docker-compose.yml --env-file .env down -v
	rm -rf spark-warehouse/ metastore_db/ derby.log
