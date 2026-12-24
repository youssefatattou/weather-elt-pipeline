.PHONY: env up down logs test reset

env:    ## Generate .env with random secrets
	./scripts/init_env.sh
up:     ## Start all services
	docker compose up -d --build
down:   ## Stop containers and keep data
	docker compose down
logs:   ## Follow scheduler logs
	docker compose logs -f airflow_scheduler
test:   ## Run unit tests locally
	pytest -q
reset:  ## WARNING: Delete ALL volumes and data!
	docker compose down -v
