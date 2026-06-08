# High-Throughput Real-Time Geo-Tracking & Geofencing Pipeline

A distributed, event-driven backend system built with Node.js, TypeScript, Kafka, and Redis to ingest, process, and track vehicle fleet coordinates in real-time. The architecture includes end-to-end distributed tracing via OpenTelemetry and Jaeger alongside real-time time-series infrastructure monitoring via Prometheus and Grafana.

---

## 🏗️ System Architecture Overview

The system decouples high-frequency network ingestion from heavy state computation and spatial searching using a robust message bus pattern:

- **Ingestion Layer (Producer):** A non-blocking Express API endpoint that transfers telemetry data to Kafka in ~1ms, freeing the HTTP thread pool instantly.
- **Streaming Log (Broker):** Apache Kafka handles message durability, offset preservation, and sequential guarantees across scaled partitions.
- **Processing Layer (Consumer):** A background worker group running independently to handle state updates, caching, and spatial checks.
- **Processing Layer (Consumer):** A background worker group running independently to handle state updates, caching, and spatial checks.
- **Resilience & Fault Tolerance (DLQ):** Employs explicit manual offset acknowledgment protocols to guarantee At-Least-Once delivery. Malformed or unparseable coordinate payloads are safely diverted into a dedicated Dead Letter Queue (`vehicle-coordinates-dlq`) topic, preventing poison-pill blocks from stalling the primary ingestion partitions.
- **Telemetry & Observability:** A unified scraping stack pulling multidimensional engine metrics into Prometheus, visualized via a localized Grafana monitoring plane.

---

## 📈 Phase-Wise Implementation Roadmap

### 🔹 Phase 1: Core Streaming Infrastructure & Telemetry Link
- Established the foundational Docker Compose topology containing Kafka, Redis, and Jaeger engines.
- Designed the decoupled Express HTTP producer to stream incoming vehicle payloads (`vehicleId`, `latitude`, `longitude`) directly to Kafka.
- Wired global OpenTelemetry SDK tracing hooks across network boundaries, linking the synchronous HTTP context directly to the asynchronous background worker spans to measure baseline distributed handoff delays.

### 🔹 Phase 2: High-Throughput Simulation & Load Testing
- Designed an automated fleet load generator using concurrent Axios posting routines to stress-test ingest thresholds.
- Simulates distinct tracking vectors traversing across metropolitan coordinates every 250ms per vehicle.
- Leveraged Kafka consumer offsets (`__consumer_offsets`) to allow safe shutdown and massive, zero-loss catch-up capabilities (clearing backlogs of thousands of events in seconds).

### 🔹 Phase 3: Spatial Computing & Native Geofencing
- Upgraded the worker to write data points atomically to a primary Redis Geospatial index (`GEOADD`) alongside historical metadata hashes (`HSET`).
- Integrated native Redis C-level `GEOSEARCH` radius execution routines to match live locations against operational bounds in sub-millisecond intervals ($\mathcal{O}(\log(N))$ time complexity).
- Isolated the spatial search block inside an explicit sub-span trace layer for isolated latency profiling.

### 🔹 Phase 4: Stateful Notification Optimization
- Implemented an in-memory state engine within Redis to track state transitions (`ENTER` and `EXIT`), suppressing redundant log loops and solving alert fatigue.

### 🔹 Phase 4.5: Architectural Hardening & Reliable Message Delivery (New)
- Shifted from Kafka auto-commits to **Manual Offset Commits** (`enableAutoCommit: false`). Offsets are explicitly committed to the broker *only* after successful Redis spatial evaluation and processing, ensuring zero data loss during sudden worker crashes.
- Wrapped the consumer parsing logic in an isolated `try/catch` safety boundary. Corrupted payloads are automatically caught, wrapped with metadata context, and pushed to a **Dead Letter Queue (DLQ)** topic, maintaining a fully non-blocking processing loop.
Add to 🛠️ Execution Playbook

### 🔹 Phase 5: Horizontal Partition Scaling
- Scaled out the Kafka topic topology from a single partition to 3 distinct partitions.
- Updated the producer architecture to run consistent key-based hashing on `vehicleId`, guaranteeing in-order sequential message processing for specific assets.
- Validated dynamic consumer group rebalancing protocols by running parallel worker processes simultaneously.

### 🔹 Phase 6: Time-Series Observability & Infrastructure Monitoring (New)
- Provisions local Prometheus and Grafana container targets bound to the internal Docker bridge network (`geo-prometheus:9090` ingress routing).
- Hardened the host cloud firewall topology via targeted AWS Security Group ingress configurations, isolating exposed data visualization contexts safely.
- Engineered optimized, real-time PromQL dashboards capturing core pipeline engine throughput, cross-boundary transitions, and P95 database computational thresholds simultaneously.

---

## 📊 Operational Profiles & Tracing Metrics

Verified under heavy load generator stress tests inside the Jaeger Profiler and Grafana Engine dashboards:
* **Ingestion API Overhead:** ~1.38ms (Fully unblocked thread loops running on port `8000`)
* **Kafka Handoff Network Delta:** ~11ms (Decoupled queue latency)
* **Redis Spatial Search Latency:** ~491µs to 920µs (Sub-millisecond native in-memory compute)

### 📈 Core PromQL Telemetry Profiles

The following native PromQL formulas drive our internal Grafana infrastructure visibility cockpit:

#### 

```promql

1. System Message Throughput (Velocity Engine)
Tracks the real-time velocity of incoming coordinate packets being pulled from Kafka partitions per second:

sum(rate(fleet_messages_processed_total[1m])) by (partition)

2. Total Fleet Geofence Crossings (State Machine Transitions)
Monitors edge events when vehicles transition across physical boundary limits:

sum by (event_type) (fleet_geofence_transitions_total)

3. P95 Redis Spatial Compute Latency (Database Boundaries)
Measures the 95th percentile execution duration of structural GEOSEARCH evaluations to guard against processing degradation:

histogram_quantile(0.95, sum(rate(fleet_redis_spatial_search_duration_seconds_bucket[5m])) by (le))

🛠️  Execution Playbook
### 1. Boot up Infrastructure Engines
Ensure ports 3000 (Grafana), 9090 (Prometheus), 6379 (Redis), and 9001 (Kafdrop) are unblocked locally before spawning:

docker compose up -d

### 2. Scale the Kafka Topic Topology
Ensure the topic is configured for parallel worker horizontal distribution:

docker exec -it geo-kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic vehicle-coordinates \
  --partitions 3

### 3. Clear Process Zombie Holds (Troubleshooting)
If an application run unexpectedly crashes with an EADDRINUSE: address already in use error on port 8000, clear the process socket bind manually:

sudo fuser -k 8000/tcp

### 4. Launch Cluster Ecosystem
Run each command in a dedicated terminal pane to witness parallel execution and consumer group rebalancing:

npm run start:producer   # Terminal 1: Ingestion API (Port 8000)
npm run start:consumer   # Terminal 2A: Scaled Worker Instance A
npm run start:consumer   # Terminal 2B: Scaled Worker Instance B
npm run start:simulator  # Terminal 3: High-Throughput Load Generator

### 5. Inspect Consumer Group Lag Matrices

docker exec -it geo-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group fleet-tracking-workers

### 6. Access Telemetry Dashboards
Grafana Cockpit: http://<your-ec2-public-ip>:3000 (Default: admin/admin)

Data Source Target Engine: http://geo-prometheus:9090

Jaeger Profiler Traces: http://<your-ec2-public-ip>:16687

### 7. Inspect the Dead Letter Queue (DLQ)
To verify if any poison-pill payloads or corrupted coordinate structures have been isolated by the workers, inspect the DLQ topic via Kafdrop (`http://localhost:9001`) or run a console consumer directly against the cluster:

docker exec -it geo-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic vehicle-coordinates-dlq \
  --from-beginning
