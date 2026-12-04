.PHONY: up down verify test
up:
	docker compose up -d
down:
	docker compose down
verify:
	./verify.sh
test:
	pip install -r requirements-dev.txt && pytest tests/
