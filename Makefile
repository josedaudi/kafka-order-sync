.PHONY: up down build logs logs-consumers backlog metrics reset test group-status

up:
	docker compose up -d --build

down:
	docker compose down -v

build:
	docker compose build

logs:
	docker compose logs -f partner-api consumer-1 consumer-2

logs-consumers:
	docker compose logs -f consumer-1 consumer-2

backlog:
	docker compose run --rm producer --orders $(or $(ORDERS),50) --events-per-order 5

metrics:
	@curl -s http://localhost:8000/api/v1/metrics | python3 -m json.tool

reset:
	@curl -s -X POST http://localhost:8000/api/v1/reset | python3 -m json.tool

group-status:
	docker exec order-sync-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
		--bootstrap-server localhost:9092 \
		--group order-sync-group \
		--describe

test:
	pytest -v
