// Enforce telemetry initialization before loading anything else!
import "../shared/telemetry.js"; 
import { Kafka } from "kafkajs";
import Redis from "ioredis";
import { tracer } from "../shared/telemetry.js";
import opentelemetry from "@opentelemetry/api";

// 1. Initialize Redis Client
const redis = new Redis({
  host: "localhost",
  port: 6379,
});

// 2. Initialize Kafka Consumer Driver with Host Listener Alignment
const kafka = new Kafka({
  clientId: "geo-consumer",
  brokers: ["127.0.0.1:9092"], // Forcing direct IPv4 loopback bypasses DNS resolution snags
  retry: {
    initialRetryTime: 300, 
    retries: 10,           
  },
});

// Consumer group isolates processing workloads
const consumer = kafka.consumer({ groupId: "fleet-tracking-workers" });
const TOPIC_NAME = "vehicle-coordinates";
const REDIS_GEO_KEY = "fleet:locations";

async function runConsumer() {
  console.log("Connecting Kafka Consumer & Redis Client...");
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC_NAME, fromBeginning: false });
  console.log("Consumer subscribed to event stream. Awaiting coordinates...");

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      // Safely parse incoming payload buffer
      const rawValue = message.value?.toString();
      if (!rawValue) return;
      
      const { vehicleId, latitude, longitude, timestamp } = JSON.parse(rawValue);

      // --- CROSSING THE NETWORK BOUNDARY ---
      // Reconstruct the trace parent carrier object from the incoming Kafka message headers
      const carrier: Record<string, string> = {};
      if (message.headers) {
        for (const [key, value] of Object.entries(message.headers)) {
          if (value) carrier[key] = value.toString();
        }
      }

      // Extract the parent context using OpenTelemetry's global propagation tool
      const parentContext = opentelemetry.propagation.extract(opentelemetry.context.active(), carrier);

      // Start a linked worker span attached directly to the extracted parent context
      const span = tracer.startSpan(
        `Worker Process - Compute & Geofence Location`,
        { attributes: { "kafka.partition": partition } },
        parentContext
      );
      
      span.setAttributes({
        "vehicle.id": vehicleId,
        "vehicle.latitude": latitude,
        "vehicle.longitude": longitude
      });

      // Execute Redis storage operations inside our newly extracted context loop
      await opentelemetry.context.with(opentelemetry.trace.setSpan(opentelemetry.context.active(), span), async () => {
        try {
          // 1. Atomic update to the primary geospatial index
          await redis.geoadd(REDIS_GEO_KEY, longitude, latitude, vehicleId);
          
          // Track individual historical audit trails via a hash table
          await redis.hset(`vehicle:meta:${vehicleId}`, {
            "last_seen": timestamp,
            "latitude": latitude,
            "longitude": longitude
          });

          // 2. GEOFENCING CORE LOGIC
          // Central Logistics Hub area coordinates
          const HUB_LAT = 12.9716;
          const HUB_LNG = 77.5946;
          const GEOFENCE_RADIUS_KM = 5.0;

          // Create an isolated sub-span for tracking spatial search query performance
          const geoSpan = tracer.startSpan(
            "Redis Geospatial Boundary Search", 
            undefined, 
            opentelemetry.context.active()
          );
          
          // Execute native spatial radius lookup
          const nearbyVehicles = await redis.geosearch(
            REDIS_GEO_KEY,
            "FROMLONLAT", HUB_LNG, HUB_LAT,
            "BYRADIUS", GEOFENCE_RADIUS_KM, "km"
          );
          
          geoSpan.end();

          const isInsideHub = nearbyVehicles.includes(vehicleId);

          if (isInsideHub) {
            console.log(`⚠️  [GEOFENCE ALERT] Vehicle [${vehicleId}] has crossed into the CENTRAL LOGISTICS HUB radius!`);
            span.setAttribute("geofence.status", "INSIDE_HUB");
          } else {
            console.log(`📥 Processing coordinates for vehicle [${vehicleId}] on Partition [${partition}]`);
            span.setAttribute("geofence.status", "OUTSIDE_BOUNDS");
          }

          // Simulate brief residual computational delay
          await new Promise((resolve) => setTimeout(resolve, 10));

        } catch (error: any) {
          span.recordException(error);
          console.error(`🚨 Failed to process geo-event for vehicle ${vehicleId}:`, error);
        } finally {
          span.end();
        }
      });
    },
  });
}

// Graceful Shutdown Configuration
const errorTypes = ["unhandledRejection", "uncaughtException"];
const signalTypes = ["SIGINT", "SIGTERM", "SIGQUIT"];

errorTypes.forEach((type) => {
  process.on(type, async (e) => {
    try {
      console.log(`Process triggered exit via ${type}`);
      console.log(e);
      await consumer.disconnect();
      await redis.quit();
      process.exit(0);
    } catch (_) {
      process.exit(1);
    }
  });
});

signalTypes.forEach((type) => {
  process.once(type, async () => {
    try {
      console.log(`Graceful shutdown initiated via ${type}`);
      await consumer.disconnect();
      await redis.quit();
      process.exit(0);
    } finally {
      process.exit(0);
    }
  });
});

runConsumer().catch(console.error);
