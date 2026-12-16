.PHONY: up down restart logs ps verify stress-test stop-burst clean

up:
	docker compose up -d --build

down:
	docker compose down

restart:
	docker compose down && docker compose up -d --build

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100

verify:
	python3 tests/verify_pipeline.py || python tests/verify_pipeline.py

stress-test:
	curl -X POST http://localhost:8000/api/v1/system/burst -H "Content-Type: application/json" -d '{"burst": true}'

stop-burst:
	curl -X POST http://localhost:8000/api/v1/system/burst -H "Content-Type: application/json" -d '{"burst": false}'

clean:
	docker compose down -v --remove-orphans

