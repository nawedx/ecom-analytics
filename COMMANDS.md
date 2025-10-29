# Command Reference

Quick reference for common operations.

## Infrastructure

```bash
# Start all services
docker-compose up -d

# Stop all services
docker-compose down

# View service status
docker-compose ps

# View logs
docker-compose logs -f [service]

# Restart a service
docker-compose restart [service]

# Remove all data (DESTRUCTIVE)
docker-compose down -v
```

## Python Setup

```bash
# Setup environment
./setup.sh

# Or manually
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Clean Python cache
make clean
```

## Services

```bash
# Producer (5k events/sec)
source venv/bin/activate
python -m producer.producer

# Consumer
source venv/bin/activate
python -m consumer.consumer

# API
source venv/bin/activate
python -m api.main

# Or with hot reload
uvicorn api.main:app --reload
```

## Kafka Operations

```bash
# List topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Create topic
docker exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic ecommerce_events \
  --partitions 3 \
  --replication-factor 1

# Describe topic
docker exec kafka kafka-topics --describe \
  --bootstrap-server localhost:9092 \
  --topic ecommerce_events

# Consume messages (view events)
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ecommerce_events \
  --from-beginning \
  --max-messages 10

# Delete topic
docker exec kafka kafka-topics --delete \
  --bootstrap-server localhost:9092 \
  --topic ecommerce_events
```

## ClickHouse Operations

```bash
# Connect to ClickHouse client
docker exec -it clickhouse clickhouse-client --password=clickhouse123

# Run query
docker exec clickhouse clickhouse-client --password=clickhouse123 \
  --query "SELECT count() FROM analytics.events"

# Show tables
docker exec clickhouse clickhouse-client --password=clickhouse123 \
  --query "SHOW TABLES FROM analytics"

# View recent events
docker exec clickhouse clickhouse-client --password=clickhouse123 \
  --query "SELECT * FROM analytics.events ORDER BY event_time DESC LIMIT 10 FORMAT Pretty"

# Get table size
docker exec clickhouse clickhouse-client --password=clickhouse123 \
  --query "SELECT formatReadableSize(sum(bytes)) as size FROM system.parts WHERE table = 'events'"

# Drop table (DESTRUCTIVE)
docker exec clickhouse clickhouse-client --password=clickhouse123 \
  --query "DROP TABLE IF EXISTS analytics.events"
```

## API Operations

```bash
# Health check
curl http://localhost:8002/health

# Real-time metrics (last 5 minutes)
curl http://localhost:8002/metrics/realtime | python -m json.tool

# Overall summary
curl http://localhost:8002/metrics/summary | python -m json.tool

# Top 10 products
curl "http://localhost:8002/products/top?limit=10&hours=1" | python -m json.tool

# Category performance
curl "http://localhost:8002/categories/performance?hours=1" | python -m json.tool

# Event count
curl http://localhost:8002/events/count | python -m json.tool

# Events by type
curl "http://localhost:8002/events/by-type?hours=24" | python -m json.tool
```

## Prometheus Queries

Open http://localhost:9090 and run:

```promql
# Current throughput
rate(events_produced_total[1m])

# Consumer lag
sum(events_produced_total) - sum(events_written_total)

# Producer latency (p95)
histogram_quantile(0.95, rate(producer_latency_seconds_bucket[1m]))

# Error rate
rate(producer_errors_total[1m])
rate(consumer_errors_total[1m])

# API request rate
rate(api_requests_total{status="success"}[1m])

# Batch size (p95)
histogram_quantile(0.95, rate(batch_size_bucket[1m]))
```

## Monitoring

```bash
# Producer metrics
curl http://localhost:8000/metrics

# Consumer metrics
curl http://localhost:8001/metrics

# API metrics
curl http://localhost:8002/metrics

# Prometheus targets
curl http://localhost:9090/api/v1/targets

# Grafana health
curl http://localhost:3000/api/health
```

## Testing & Validation

```bash
# Test event generator
python -m producer.generator

# Test ClickHouse writer
python -m consumer.writer

# Test API imports
python -c "from api.main import app; print('OK')"

# Run tests
pytest tests/ -v

# Load test API
ab -n 1000 -c 10 http://localhost:8002/metrics/realtime
```

## Configuration

```bash
# Edit environment variables
nano .env

# View current config
cat .env

# Producer config
cat producer/config.py

# Consumer config
cat consumer/config.py

# API config
cat api/config.py
```

## Makefile Commands

```bash
# View all commands
make help

# Setup Python environment
make setup

# Start Docker services
make docker-up

# Stop Docker services
make docker-down

# Start producer
make producer

# Start consumer
make consumer

# Start API
make api

# Run tests
make test

# Clean Python cache
make clean

# Start everything
make all
```

## Troubleshooting

```bash
# Check Docker service logs
docker-compose logs kafka
docker-compose logs clickhouse
docker-compose logs prometheus
docker-compose logs grafana

# Check if ports are in use
lsof -i :9092  # Kafka
lsof -i :8123  # ClickHouse
lsof -i :9090  # Prometheus
lsof -i :3000  # Grafana
lsof -i :8000  # Producer metrics
lsof -i :8001  # Consumer metrics
lsof -i :8002  # API

# Restart everything
docker-compose restart

# Full reset (removes all data)
docker-compose down -v
rm -rf venv
./setup.sh
docker-compose up -d
```

## Data Management

```bash
# Export ClickHouse data
docker exec clickhouse clickhouse-client --password=clickhouse123 \
  --query "SELECT * FROM analytics.events FORMAT CSVWithNames" > events.csv

# Import ClickHouse data
cat events.csv | docker exec -i clickhouse \
  clickhouse-client --password=clickhouse123 \
  --query "INSERT INTO analytics.events FORMAT CSVWithNames"

# Backup ClickHouse
docker exec clickhouse clickhouse-client --password=clickhouse123 \
  --query "BACKUP TABLE analytics.events TO Disk('default', 'backup.zip')"

# View ClickHouse metrics
docker exec clickhouse clickhouse-client --password=clickhouse123 \
  --query "SELECT * FROM system.metrics LIMIT 20 FORMAT Pretty"
```

## Performance Tuning

```bash
# Increase producer rate
# Edit .env: EVENTS_PER_SECOND=10000
# Restart producer

# Increase consumer batch size
# Edit .env: CONSUMER_BATCH_SIZE=20000
# Restart consumer

# Add more Kafka partitions
docker exec kafka kafka-topics --alter \
  --bootstrap-server localhost:9092 \
  --topic ecommerce_events \
  --partitions 6

# View consumer group lag
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group clickhouse_consumer_group
```
