# High-Throughput Real-Time Geo-Tracking & Geofencing Pipeline

A distributed, event-driven backend system built with Node.js, TypeScript, Kafka, and Redis to ingest, process, and track vehicle fleet coordinates in real-time. The architecture includes end-to-end distributed tracing via OpenTelemetry and Jaeger to profile pipeline latencies under heavy load.

---

## 🏗️ System Architecture Overview

The system decouples high-frequency network ingestion from heavy state computation and spatial searching using a robust message bus pattern:

- **Ingestion Layer (Producer):** A non-blocking Express API endpoint that transfers telemetry data to Kafka in ~1ms, freeing the HTTP thread pool instantly.
- **Streaming Log (Broker):** Apache Kafka handles message durability, offset preservation, and sequential guarantees.
- **Processing Layer (Consumer):** A background worker group running independently to handle state updates, caching, and spatial checks.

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

### 🔹 Phase 5: Horizontal Partition Scaling
- Scaled out the Kafka topic topology from a single partition to 3 distinct partitions.
- Updated the producer architecture to run consistent key-based hashing on `vehicleId`, guaranteeing in-order sequential message processing for specific assets.
- Validated dynamic consumer group rebalancing protocols by running parallel worker processes simultaneously.

---

## 📊 Operational Profiles & Tracing Metrics

Verified under heavy load generator stress tests inside the Jaeger Profiler:
* **Ingestion API Overhead:** ~1.38ms (Fully unblocked thread loops)
* **Kafka Handoff Network Delta:** ~11ms (Decoupled queue latency)
* **Redis Spatial Search Latency:** ~491µs (Sub-millisecond native in-memory compute)

---

## 🛠️ Execution Playbook

### 1. Boot up Infrastructure Engines
```bash
docker compose up -d

2. Scale the Kafka Topic Topology
Ensure the topic is configured for parallel worker horizontal distribution:

docker exec -it geo-kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic vehicle-coordinates \
  --partitions 3

3. Launch Cluster Ecosystem
Run each command in a dedicated terminal pane to witness parallel execution and consumer group rebalancing

npm run start:producer    # Terminal 1: Ingestion API
npm run start:consumer    # Terminal 2A: Scaled Worker Instance A
npm run start:consumer    # Terminal 2B: Scaled Worker Instance B
npm run start:simulator   # Terminal 3: High-Throughput Load Generator

4. Inspect Consumer Group Lag Matrices

docker exec -it geo-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group fleet-tracking-workers

---


