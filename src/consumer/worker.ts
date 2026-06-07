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
        `Worker Process - Compute & Cache Location`,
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
          console.log(`📥 Processing coordinates for vehicle [${vehicleId}] on Partition [${partition}]`);

          // Execute atomic high-performance Redis GEOADD command
          await redis.geoadd(REDIS_GEO_KEY, longitude, latitude, vehicleId);
          
          // Track individual historical audit trails via a hash table
          await redis.hset(`vehicle:meta:${vehicleId}`, {
            "last_seen": timestamp,
            "latitude": latitude,
            "longitude": longitude
          });

          // Simulate a brief computational workload for visualization in Jaeger
          await new Promise((resolve) => setTimeout(resolve, 40));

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
