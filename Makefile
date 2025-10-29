.PHONY: help setup docker-up docker-down producer consumer api test clean

help:
	@echo "E-Commerce Real-Time Analytics - Available Commands"
	@echo ""
	@echo "  make setup        - Set up Python virtual environment and install dependencies"
	@echo "  make docker-up    - Start Docker infrastructure (Kafka, ClickHouse, etc.)"
	@echo "  make docker-down  - Stop Docker infrastructure"
	@echo "  make producer     - Start event producer (5k events/sec)"
	@echo "  make consumer     - Start Kafka consumer"
	@echo "  make api          - Start FastAPI query server"
	@echo "  make test         - Run tests"
	@echo "  make clean        - Clean up Python cache files"
	@echo "  make all          - Start all services"
	@echo ""

setup:
	./setup.sh

docker-up:
	docker-compose up -d
	@echo "Waiting for services to be healthy..."
	@sleep 10
	docker-compose ps

docker-down:
	docker-compose down

producer:
	@echo "Starting producer (5k events/sec)..."
	python -m producer.producer

consumer:
	@echo "Starting consumer..."
	python -m consumer.consumer

api:
	@echo "Starting API server..."
	uvicorn api.main:app --host 0.0.0.0 --port 8002 --reload

test:
	pytest tests/ -v

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true

all: docker-up
	@echo "All services started! Open:"
	@echo "  Grafana:    http://localhost:3000 (admin/admin)"
	@echo "  Prometheus: http://localhost:9090"
	@echo "  API Docs:   http://localhost:8002/docs"
