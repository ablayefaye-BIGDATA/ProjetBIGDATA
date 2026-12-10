.PHONY: up down verify test test-docker producer correcteur dashboard
up:
	docker compose up -d
down:
	docker compose down
verify:
	./verify.sh
test:
	pip install -r requirements-dev.txt && pytest tests/
test-docker:
	docker run --rm --user root -v "${PWD}:/work" -w /work python:3.11-slim bash -lc "apt-get update -qq && apt-get install -y -qq default-jre-headless >/dev/null && pip install -q pytest 'pyspark==3.5.3' && python -m pytest tests/ -q"
producer:
	docker compose up -d kafka-init producer
correcteur:
	python infra/metabase/provision_correcteur.py
dashboard:
	python infra/metabase/provision_dashboard.py
