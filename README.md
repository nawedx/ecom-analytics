# Real-Time E-Commerce Analytics System

A high-performance real-time analytics pipeline for processing e-commerce events at scale (5k+ events/sec).

## Architecture

```
Load Generator → Kafka → Consumer → ClickHouse → Query API
                   ↓          ↓          ↓           ↓
                        Prometheus ← Grafana
```

## Components

- **Kafka**: Event streaming platform (KRaft mode)
- **ClickHouse**: OLAP database for real-time analytics
- **Prometheus**: Metrics collection
- **Grafana**: Visualization and monitoring
- **Python Services**: Producer, Consumer, and Query API

## Quick Start

### 1. Start Infrastructure

```bash
docker-compose up -d
```

Wait for all services to be healthy:
```bash
docker-compose ps
```

### 2. Verify Services

- Grafana: http://localhost:3000 (admin/admin)
- Prometheus: http://localhost:9090
- ClickHouse: http://localhost:8123
- Kafka: localhost:9092

### 3. Check Health

```bash
# ClickHouse
curl http://localhost:8123/ping

# Kafka
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Prometheus
curl http://localhost:9090/-/healthy

# Grafana
curl http://localhost:3000/api/health
```

## Configuration

Edit `.env` file to adjust:
- Event generation rate (default: 5000 events/sec)
- Batch sizes
- Connection parameters

## Monitoring

Access Grafana at http://localhost:3000 to view:
- Real-time event throughput
- End-to-end latency
- System health metrics
- Resource usage

## Stopping Services

```bash
docker-compose down
```

To also remove volumes:
```bash
docker-compose down -v
```

## Next Steps

After infrastructure is running:
1. Initialize ClickHouse schema (Phase 2)
2. Set up Python environment (Phase 3)
3. Start load generator (Phase 4)
4. Start consumer (Phase 5)
5. Start query API (Phase 6)
