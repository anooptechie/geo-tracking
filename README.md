# Fleet Geo-Tracking & Geofencing Pipeline

A distributed, event-driven backend system that ingests real-time vehicle coordinates at high throughput, detects geofence boundary crossings in sub-millisecond time, and scales horizontally across Kafka partitions — with end-to-end distributed tracing via OpenTelemetry and Jaeger, and infrastructure monitoring via Prometheus and Grafana.

---

## What makes this non-trivial

This isn't a location-storing CRUD app. It solves real distributed systems problems:

- **Decoupled ingestion** — the HTTP producer hands off to Kafka in ~1ms and returns immediately. The consumer processes asynchronously and independently. No blocking, no backpressure on the API.
- **At-least-once delivery** — manual offset commits ensure offsets are acknowledged only after successful Redis writes. A crashed worker replays from the last committed offset — zero data loss.
- **Dead Letter Queue** — malformed or unparseable payloads are caught, wrapped with failure metadata, and routed to `vehicle-coordinates-dlq` instead of blocking the primary partition.
- **Stateful geofencing** — an in-memory Redis state engine tracks `ENTER`/`EXIT` transitions per vehicle. Only real boundary crossings fire alerts — no duplicate noise on every coordinate update.
- **Partition-aware scaling** — consistent key-based hashing on `vehicleId` guarantees in-order processing per vehicle across any number of consumer instances.
- **Consumer rebalancing** — validated live: run two consumer instances, kill one, watch Kafka redistribute partitions automatically.
- **End-to-end tracing** — OTel context propagates from the HTTP ingestion span across the Kafka boundary into the async consumer span. One trace ID follows a coordinate from API entry to Redis write to geofence check.

---

## Architecture

```
Fleet Simulator (500 vehicles × 250ms)
        ↓
Express Producer API  (~1ms handoff)
        ↓
Kafka Topic: vehicle-coordinates  (3 partitions, keyed by vehicleId)
        ↓
        ├──► Consumer Instance A  (partitions 0, 1)
        └──► Consumer Instance B  (partition 2)
                    ↓
        Redis GEOADD  (current position)
        Redis HSET    (metadata history)
        Redis GEOSEARCH  (geofence radius check, sub-ms)
        Redis state engine  (ENTER/EXIT transition tracking)
                    ↓
        Malformed payload → DLQ topic (vehicle-coordinates-dlq)

Observability:
        OpenTelemetry → Jaeger  (distributed traces)
        Prometheus → Grafana    (metrics dashboards)
```

---

## Performance Numbers

| Operation | Latency | Notes |
|---|---|---|
| HTTP ingestion handoff | ~1.38ms | Producer returns before consumer processes |
| Kafka message handoff | ~11ms | Producer → consumer end-to-end |
| Redis GEOSEARCH | ~491µs – 920µs | Sub-millisecond, O(log N) |
| Backlog catchup | Thousands of events/sec | Consumer catches up instantly after restart |

---

## Tech Stack

| Layer | Technology |
|---|---|
| Runtime | Node.js + TypeScript |
| Message broker | Apache Kafka (KRaft, 3 partitions) |
| Geospatial cache | Redis (GEOADD, GEOSEARCH, HSET) |
| Tracing | OpenTelemetry SDK + Jaeger |
| Metrics | Prometheus + Grafana |
| Load testing | Custom fleet simulator (Axios) |
| Containerisation | Docker Compose |

---

## Phase-Wise Implementation

### Phase 1 — Core Streaming Infrastructure
- Docker Compose topology: Kafka, Redis, Jaeger
- Express producer → Kafka topic (`vehicle-coordinates`)
- OTel SDK wired across HTTP → async consumer boundary

### Phase 2 — High-Throughput Simulation
- Fleet simulator: 500 vehicles, GPS update every 250ms
- Kafka consumer offset tracking (`__consumer_offsets`) — safe shutdown + zero-loss catchup

### Phase 3 — Spatial Computing & Geofencing
- Redis `GEOADD` for current position, `HSET` for metadata history
- `GEOSEARCH` radius check — sub-millisecond, O(log N)
- Isolated OTel sub-span for spatial latency profiling

### Phase 4 — Stateful Notification Optimisation
- Redis state engine tracks `ENTER`/`EXIT` per vehicle
- Suppresses duplicate alerts on every coordinate — fires only on real boundary transitions

### Phase 4.5 — Reliable Message Delivery
- Switched from auto-commit to **manual offset commits** (`enableAutoCommit: false`)
- Offsets committed only after successful Redis write — zero data loss on worker crash
- Corrupted payloads caught, wrapped with failure context, routed to **DLQ** topic

### Phase 5 — Horizontal Partition Scaling
- Topic scaled from 1 → 3 partitions
- Producer uses consistent `vehicleId` key hashing — in-order processing per vehicle guaranteed
- Consumer group rebalancing validated live under parallel worker instances

### Phase 6 — Prometheus + Grafana Observability
- Prometheus scraping pipeline metrics
- Grafana dashboards: throughput, geofence crossings, P95 Redis latency
- AWS Security Group hardened to isolate dashboard exposure

---

## Key Kafka Concepts Demonstrated

| Concept | Where |
|---|---|
| Manual offset commits | Phase 4.5 — committed after Redis write, not on receive |
| At-least-once delivery | Crash worker mid-processing → message replayed on restart |
| Partition key hashing | `vehicleId` → same partition → in-order processing per vehicle |
| Consumer group rebalancing | Kill one consumer instance → Kafka redistributes partitions |
| Dead Letter Queue | Malformed payload → `vehicle-coordinates-dlq` → non-blocking |
| Consumer lag inspection | `kafka-consumer-groups --describe` |

---

## Prometheus Metrics & PromQL

```promql
# Message throughput per partition
sum(rate(fleet_messages_processed_total[1m])) by (partition)

# Geofence boundary crossings by event type
sum by (event_type) (fleet_geofence_transitions_total)

# P95 Redis GEOSEARCH latency
histogram_quantile(0.95,
  sum(rate(fleet_redis_spatial_search_duration_seconds_bucket[5m])) by (le)
)
```

---

## How to Run

### 1. Start infrastructure

```bash
docker compose up -d
```

Ports: Grafana `3000`, Prometheus `9090`, Redis `6379`, Kafdrop `9001`, Jaeger `16687`

### 2. Scale Kafka topic to 3 partitions

```bash
docker exec -it geo-kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic vehicle-coordinates \
  --partitions 3
```

### 3. Launch the cluster

Run each in a separate terminal:

```bash
npm run start:producer    # Terminal 1 — Ingestion API (port 8000)
npm run start:consumer    # Terminal 2A — Consumer Instance A
npm run start:consumer    # Terminal 2B — Consumer Instance B
npm run start:simulator   # Terminal 3 — Fleet load generator
```

### 4. Inspect consumer group lag

```bash
docker exec -it geo-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group fleet-tracking-workers
```

### 5. Inspect the DLQ

```bash
docker exec -it geo-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic vehicle-coordinates-dlq \
  --from-beginning
```

### 6. Dashboards

| Dashboard | URL |
|---|---|
| Grafana | `http://<ec2-ip>:3000` (admin/admin) |
| Prometheus | `http://geo-prometheus:9090` |
| Jaeger | `http://<ec2-ip>:16687` |

### Troubleshooting — port already in use

```bash
sudo fuser -k 8000/tcp
```
