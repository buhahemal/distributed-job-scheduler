.PHONY: up down test test-stress demo explain logs seed lint typecheck security audit check

up:
	cp -n .env.example .env || true
	docker compose up --build -d
	@echo "Waiting for API health..."
	@for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do \
		curl -sf http://127.0.0.1:8000/health >/dev/null && break; \
		sleep 2; \
	done
	curl -s http://127.0.0.1:8000/health

down:
	docker compose down -v

seed:
	docker compose run --rm seed

test:
	cp -n .env.example .env || true
	docker compose up -d mongo
	docker compose --profile test run --rm -e PYTEST_ADDOPTS="-m 'not stress'" tests

test-stress:
	cp -n .env.example .env || true
	docker compose up -d mongo
	docker compose --profile test run --rm -e PYTEST_ADDOPTS="-m stress" tests pytest -m stress -v -s

lint:
	uvx ruff check app tests

typecheck:
	uvx --with pydantic --with pydantic-settings --with fastapi --with pymongo --with croniter --with httpx mypy app

security:
	uvx bandit -r app -ll -ii

audit:
	uvx pip-audit

check: lint typecheck security test

demo:
	bash scripts/demo.sh

explain:
	docker compose run --rm -e MONGO_URI=mongodb://mongo:27017/?replicaSet=rs0\&directConnection=true api datastride-explain

logs:
	docker compose logs -f api worker-1 worker-2 worker-3
