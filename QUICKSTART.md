# E-Commerce Real-Time Analytics - Quick Start Guide

Complete guide to running the real-time analytics system at 5,000+ events/sec.

---

## Prerequisites

- Docker & Docker Compose
- Python 3.12+
- 8GB RAM minimum
- macOS/Linux (Windows with WSL)

---

## Step 1: Start Infrastructure (2 minutes)

```bash
# Start all Docker services
docker-compose up -d

# Wait for services to be healthy (30-60 seconds)
docker-compose ps

# Verify all services are healthy:
# ✓ zookeeper  
# ✓ kafka
# ✓ clickhouse
# ✓ prometheus
# ✓ grafana
```

**Verify each service:**

```bash
# ClickHouse
curl http://localhost:8123/ping
# Expected: Ok.

# Kafka
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
# Expected: ecommerce_events

# Prometheus
curl http://localhost:9090/-/healthy
# Expected: Prometheus Server is Healthy.

# Grafana
curl http://localhost:3000/api/health
# Expected: {"database":"ok",...}
```

---

## Step 2: Set Up Python Environment (1 minute)

```bash
# Run setup script
./setup.sh

# Or manually:
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

---

## Step 3: Start the Producer (Terminal 1)

```bash
# Activate virtual environment
source venv/bin/activate

# Start producer at 5000 events/sec
python -m producer.producer

# You should see:
# ======================================================================
# E-Commerce Event Producer
# ======================================================================
# Target rate: 5,000 events/sec
# Kafka topic: ecommerce_events
# ...
# [HH:MM:SS] Rate:  5000.0 events/sec | Total:    150,000 | Queue:     0
```

**Producer runs at**: http://localhost:8000/metrics

---

## Step 4: Start the Consumer (Terminal 2)

```bash
# Activate virtual environment
source venv/bin/activate

# Start consumer
python -m consumer.consumer

# You should see:
# ======================================================================
# E-Commerce Event Consumer
# ======================================================================
# Kafka topic: ecommerce_events
# Batch size: 10000
# ...
# [HH:MM:SS] Consumed:    150,000 | Written:    150,000 | Buffer:     0 | Lag:      0
```

**Consumer runs at**: http://localhost:8001/metrics

---

## Step 5: Start the API (Terminal 3)

```bash
# Activate virtual environment
source venv/bin/activate

# Start API server
python -m api.main

# Or using uvicorn directly:
uvicorn api.main:app --host 0.0.0.0 --port 8002 --reload

# You should see:
# INFO:     Uvicorn running on http://0.0.0.0:8002
# INFO:     Application startup complete.
```

**API Documentation**: http://localhost:8002/docs

---

## Step 6: Access Dashboards

### Grafana Dashboard
1. Open: http://localhost:3000
2. Login: `admin` / `admin` (skip password change)
3. Navigate to Dashboards
4. Import the dashboard:
   - Click "+" → "Import"
   - Upload: `monitoring/grafana/dashboards/analytics-dashboard.json`
   - Select datasource: "Prometheus"
   - Click "Import"

You should now see:
- **Events Per Second** - Real-time throughput
- **Total Events** - Cumulative counts
- **Consumer Lag** - Processing delay
- **Latency Charts** - p50, p95 metrics
- **Error Rates** - System health

### Prometheus Metrics
- Producer: http://localhost:8000/metrics
- Consumer: http://localhost:8001/metrics
- API: http://localhost:8002/metrics
- Prometheus UI: http://localhost:9090

### API Endpoints
Visit http://localhost:8002/docs for interactive API documentation.

**Key endpoints:**
```bash
# Real-time metrics (last 5 minutes)
curl http://localhost:8002/metrics/realtime

# Overall summary
curl http://localhost:8002/metrics/summary

# Top 10 products
curl http://localhost:8002/products/top?limit=10

# Category performance
curl http://localhost:8002/categories/performance

# Event count
curl http://localhost:8002/events/count
```

---

## Step 7: Verify Data Flow

### Check Event Count in ClickHouse
```bash
docker exec clickhouse clickhouse-client --password=clickhouse123 --query \
  "SELECT count() FROM analytics.events"

# Should show increasing count
```

### Check Real-Time Dashboard
```bash
curl http://localhost:8002/metrics/realtime | python -m json.tool

# Expected output:
# {
#   "time_window": "5min",
#   "total_events": 1500000,
#   "events_per_second": 5000.00,
#   "unique_users": 9847,
#   "by_type": {
#     "page_view": 900000,
#     "product_view": 450000,
#     "add_to_cart": 120000,
#     "purchase": 30000
#   },
#   "total_revenue": 450125.50,
#   ...
# }
```

### Query Top Products
```bash
curl "http://localhost:8002/products/top?limit=5&hours=1" | python -m json.tool

# Shows top 5 products by purchases and revenue
```

---

## Performance Tuning

### Increase Event Rate

Edit `.env`:
```bash
EVENTS_PER_SECOND=10000  # Increase from 5000
```

Restart producer.

### Optimize Consumer Batching

Edit `.env`:
```bash
CONSUMER_BATCH_SIZE=20000  # Increase from 10000
CONSUMER_FLUSH_INTERVAL_SEC=0.5  # Decrease from 1.0
```

Restart consumer.

---

## Monitoring

### Key Metrics to Watch

1. **Throughput**
   - Producer: `events_per_second` gauge
   - Consumer: `rate(events_consumed_total[1m])`
   - Should match configured rate (±5%)

2. **Latency**
   - Producer: `producer_latency_seconds` histogram
   - Consumer: `write_latency_seconds` histogram
   - API: `api_request_duration_seconds` histogram
   - Target: p95 < 500ms for end-to-end

3. **Consumer Lag**
   - Formula: `events_produced_total - events_written_total`
   - Target: < 10,000 events
   - If lag increases → consumer can't keep up

4. **Error Rates**
   - `producer_errors_total`
   - `consumer_errors_total`
   - `api_requests_total{status="error"}`
   - Target: 0 errors/sec

---

## Troubleshooting

### Producer not sending events
```bash
# Check Kafka topic exists
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Create topic if missing
docker exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic ecommerce_events \
  --partitions 3 \
  --replication-factor 1
```

### Consumer lag increasing
```bash
# Check ClickHouse is accessible
docker exec clickhouse clickhouse-client --password=clickhouse123 --query "SELECT 1"

# Increase batch size or add more consumer instances
```

### API slow responses
```bash
# Check ClickHouse query performance
docker exec clickhouse clickhouse-client --password=clickhouse123 --query \
  "SELECT count() FROM analytics.events WHERE event_time >= now() - INTERVAL 5 MINUTE"

# Add indexes if needed (already included in schema)
```

### Docker services unhealthy
```bash
# View logs
docker-compose logs kafka
docker-compose logs clickhouse

# Restart services
docker-compose restart kafka clickhouse

# Full reset (DELETES DATA)
docker-compose down -v
docker-compose up -d
```

---

## Stopping Services

### Graceful Shutdown

1. **Stop Producer** (Terminal 1): `Ctrl+C`
2. **Stop Consumer** (Terminal 2): `Ctrl+C` (waits for final flush)
3. **Stop API** (Terminal 3): `Ctrl+C`
4. **Stop Docker Services**:
   ```bash
   docker-compose down
   ```

### Clean Shutdown (Remove Data)
```bash
# Stop and remove all data
docker-compose down -v

# Remove Python cache
make clean
```

---

## System Validation

### End-to-End Test

Run all services for 2 minutes and verify:

```bash
# 1. Producer rate = 5000 events/sec
# 2. Consumer lag < 10,000 events
# 3. ClickHouse has ~600,000 events (5000 * 120 seconds)
# 4. API response time < 100ms
# 5. Zero errors in all services
```

**Automated validation:**
```bash
# Total events produced
curl http://localhost:8000/metrics | grep events_produced_total

# Total events in ClickHouse
curl http://localhost:8002/events/count

# Should match (± a few thousand for in-flight events)
```

---

## Architecture Summary

```
Producer (5k/sec) → Kafka → Consumer (batched) → ClickHouse → API
                       ↓           ↓                ↓           ↓
                   Prometheus ← Metrics ← Metrics ← Metrics
                       ↓
                   Grafana (visualization)
```

**Data Flow:**
1. Producer generates 5,000 events/sec
2. Events sent to Kafka topic (3 partitions)
3. Consumer reads in batches of 10,000 or 1-second timeout
4. ClickHouse stores with real-time aggregations (materialized views)
5. API queries ClickHouse for analytics
6. Grafana visualizes Prometheus metrics

---

## Next Steps

- **Scale Up**: Increase to 50k+ events/sec
- **Add Consumers**: Run multiple consumer instances for higher throughput
- **Custom Dashboards**: Create your own Grafana panels
- **ClickHouse Tuning**: Optimize table engines and indexes
- **Production Deploy**: Add authentication, monitoring alerts, backups

---

## Support

- **Logs**: `docker-compose logs [service]`
- **Metrics**: http://localhost:9090 (Prometheus)
- **API Docs**: http://localhost:8002/docs
- **ClickHouse**: http://localhost:8123

Enjoy your real-time analytics system! 🚀
