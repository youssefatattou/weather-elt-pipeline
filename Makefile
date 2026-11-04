.PHONY: env up down logs test reset

env:    ## Genera .env con secretos aleatorios
	./scripts/init_env.sh
up:     ## Levanta toda la plataforma
	docker compose up -d --build
down:   ## Detiene los contenedores (conserva datos)
	docker compose down
logs:   ## Sigue los logs del scheduler
	docker compose logs -f airflow_scheduler
test:   ## Tests unitarios (local)
	pytest -q
reset:  ## ¡Borra TODOS los volúmenes y datos!
	docker compose down -v
