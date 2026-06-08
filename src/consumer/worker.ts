import "../shared/telemetry.js"; 
import { Kafka, KafkaMessage } from "kafkajs";
import Redis from "ioredis";
import { tracer } from "../shared/telemetry.js";
import opentelemetry from "@opentelemetry/api";
import { z } from "zod";
import client from "prom-client";
import express from "express";

// ============================================================================
// 📊 PROMETHEUS METRICS CONFIGURATION
// ============================================================================
const registry = new client.Registry();
client.collectDefaultMetrics({ register: registry });

const messagesProcessedCounter = new client.Counter({
  name: "fleet_messages_processed_total",
  help: "Total number of vehicle coordinate messages processed successfully",
  labelNames: ["partition"],
  registers: [registry],
});

const geofenceTransitionCounter = new client.Counter({
  name: "fleet_geofence_transitions_total",
  help: "Total number of discrete geofence crossing state changes detected",
  labelNames: ["event_type"], // "ENTER" or "EXIT"
  registers: [registry],
});

const redisLatencyHistogram = new client.Histogram({
  name: "fleet_redis_spatial_search_duration_seconds",
  help: "Time spent executing native Redis geosearch routines",
  buckets: [0.0005, 0.001, 0.002, 0.005, 0.01, 0.05], // Fine-grained sub-millisecond buckets
  registers: [registry],
});

// Spin up a dedicated metrics server on Port 9000
const metricsApp = express();
metricsApp.get("/metrics", async (req, res) => {
  res.set("Content-Type", registry.contentType);
  res.end(await registry.metrics());
});
const METRICS_PORT = process.env.METRICS_PORT || 9000;
metricsApp.listen(METRICS_PORT, () => {
  console.log(`📊 Prometheus scraping endpoint active at http://localhost:${METRICS_PORT}/metrics`);
});
// ============================================================================

const CoordinatePayloadSchema = z.object({
  vehicleId: z.string().min(1),
  latitude: z.number().min(-90).max(90),
  longitude: z.number().min(-180).max(180),
  timestamp: z.number().positive(),
});

type CoordinatePayload = z.infer<typeof CoordinatePayloadSchema>;

const redis = new Redis({ host: "localhost", port: 6379 });
const kafka = new Kafka({
  clientId: "geo-consumer-cluster",
  brokers: ["127.0.0.1:9092"],
});

const consumer = kafka.consumer({ groupId: "fleet-tracking-workers" });
const dlqProducer = kafka.producer();

const TOPIC_NAME = "vehicle-coordinates";
const DLQ_TOPIC_NAME = "vehicle-coordinates-dlq";
const REDIS_GEO_KEY = "fleet:locations";

function extractParentContext(message: KafkaMessage) {
  const carrier: Record<string, string> = {};
  if (message.headers) {
    for (const [key, value] of Object.entries(message.headers)) {
      if (value) carrier[key] = value.toString();
    }
  }
  return opentelemetry.propagation.extract(opentelemetry.context.active(), carrier);
}

async function runConsumer() {
  console.log("Connecting Kafka Cluster Components & Redis Cache Layer...");
  await consumer.connect();
  await dlqProducer.connect();
  
  await consumer.subscribe({ topic: TOPIC_NAME, fromBeginning: false });
  console.log("Consumer cluster online. Awaiting system coordinate signals...");

  await consumer.run({
    autoCommit: false, 
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value?.toString();
      const parentContext = extractParentContext(message);

      const span = tracer.startSpan(
        `Worker Process - Compute & Guard Pipeline`,
        { attributes: { "kafka.partition": partition, "kafka.offset": message.offset } },
        parentContext
      );

      await opentelemetry.context.with(opentelemetry.trace.setSpan(opentelemetry.context.active(), span), async () => {
        try {
          if (!rawValue) throw new Error("Empty Kafka payload string.");

          let parsedPayload: CoordinatePayload;
          try {
            const rawJson = JSON.parse(rawValue);
            parsedPayload = CoordinatePayloadSchema.parse(rawJson);
          } catch (validationError: any) {
            console.error(`⚠️ [MALFORMED PAYLOAD] Routing poison pill to DLQ!`);
            await dlqProducer.send({
              topic: DLQ_TOPIC_NAME,
              messages: [{
                key: message.key?.toString() || "unknown-vehicle",
                value: rawValue,
              }]
            });
            await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);
            return;
          }

          const { vehicleId, latitude, longitude, timestamp } = parsedPayload;

          // 1. Write to Redis
          await redis.geoadd(REDIS_GEO_KEY, longitude, latitude, vehicleId);
          await redis.hset(`vehicle:meta:${vehicleId}`, {
            "last_seen": timestamp.toString(),
            "latitude": latitude.toString(),
            "longitude": longitude.toString()
          });

          // 2. Geofencing Boundary Check (Timed via Prometheus)
          const HUB_LAT = 12.9716; 
          const HUB_LNG = 77.5946; 
          const GEOFENCE_RADIUS_KM = 5.0;

          const endTimer = redisLatencyHistogram.startTimer(); // ⏱️ Start Prom Timer
          const nearbyVehicles = await redis.geosearch(
            REDIS_GEO_KEY,
            "FROMLONLAT", HUB_LNG, HUB_LAT,
            "BYRADIUS", GEOFENCE_RADIUS_KM, "km"
          );
          endTimer(); // ⏱️ Stop Prom Timer

          const currentlyInside = nearbyVehicles.includes(vehicleId);
          
          // 3. State Machine & Transition Counters
          const stateKey = `vehicle:state:${vehicleId}`;
          const previousState = await redis.get(stateKey);

          if (currentlyInside) {
            if (previousState !== "INSIDE") {
              await redis.set(stateKey, "INSIDE");
              console.log(`🟢 [GEOFENCE ENTER] Vehicle [${vehicleId}] has crossed INTO the Central Logistics Hub!`);
              geofenceTransitionCounter.inc({ event_type: "ENTER" }); // 📈 Increment counter
            }
          } else {
            if (previousState === "INSIDE") {
              await redis.set(stateKey, "OUTSIDE");
              console.log(`🔴 [GEOFENCE EXIT] Vehicle [${vehicleId}] has left the Central Logistics Hub.`);
              geofenceTransitionCounter.inc({ event_type: "EXIT" }); // 📈 Increment counter
            } else {
              if (previousState !== "OUTSIDE") await redis.set(stateKey, "OUTSIDE");
            }
          }

          // Increment successful processing counter per partition
          messagesProcessedCounter.inc({ partition: partition.toString() });

          // Simulation delay buffer
          await new Promise((resolve) => setTimeout(resolve, 10));

          // 4. Commit Pointers Manually
          const nextOffsetToRead = (BigInt(message.offset) + 1n).toString();
          await consumer.commitOffsets([{ topic, partition, offset: nextOffsetToRead }]);

        } catch (error: any) {
          console.error(`🚨 Processing Exception on offset ${message.offset}:`, error);
        }
      });
    },
  });
}

const cleanup = async () => {
  console.log("Shutting down worker ecosystem...");
  await consumer.disconnect();
  await dlqProducer.disconnect();
  await redis.quit();
  process.exit(0);
};

process.on("SIGINT", cleanup);
process.on("SIGTERM", cleanup);
runConsumer().catch(console.error);
