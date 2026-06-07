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
  brokers: ["127.0.0.1:9092"], 
  retry: {
    initialRetryTime: 300, 
    retries: 10,           
  },
});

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
      const rawValue = message.value?.toString();
      if (!rawValue) return;
      
      const { vehicleId, latitude, longitude, timestamp } = JSON.parse(rawValue);

      // --- CROSSING THE NETWORK BOUNDARY ---
      const carrier: Record<string, string> = {};
      if (message.headers) {
        for (const [key, value] of Object.entries(message.headers)) {
          if (value) carrier[key] = value.toString();
        }
      }

      const parentContext = opentelemetry.propagation.extract(opentelemetry.context.active(), carrier);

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

      await opentelemetry.context.with(opentelemetry.trace.setSpan(opentelemetry.context.active(), span), async () => {
        try {
          // 1. Update primary geospatial index & metadata hash
          await redis.geoadd(REDIS_GEO_KEY, longitude, latitude, vehicleId);
          await redis.hset(`vehicle:meta:${vehicleId}`, {
            "last_seen": timestamp,
            "latitude": latitude,
            "longitude": longitude
          });

          // 2. Geofencing Coordinates Boundary Check
          const HUB_LAT = 12.9716; // Centered near your fleet route
          const HUB_LNG = 77.5946; 
          const GEOFENCE_RADIUS_KM = 5.0;

          const geoSpan = tracer.startSpan("Redis Geospatial Boundary Search", undefined, opentelemetry.context.active());
          const nearbyVehicles = await redis.geosearch(
            REDIS_GEO_KEY,
            "FROMLONLAT", HUB_LNG, HUB_LAT,
            "BYRADIUS", GEOFENCE_RADIUS_KM, "km"
          );
          geoSpan.end();

          const currentlyInside = nearbyVehicles.includes(vehicleId);
          
          // 3. STATE MACHINE TRANSITION LOGIC
          const stateKey = `vehicle:state:${vehicleId}`;
          const previousState = await redis.get(stateKey); // Will be null, "INSIDE", or "OUTSIDE"

          if (currentlyInside) {
            if (previousState !== "INSIDE") {
              // TRANSITION: OUTSIDE -> INSIDE (or first time seeing it inside)
              await redis.set(stateKey, "INSIDE");
              console.log(`🟢 [GEOFENCE ENTER] Vehicle [${vehicleId}] has crossed INTO the Central Logistics Hub!`);
              span.setAttribute("geofence.event", "ENTER");
            } else {
              // STABLE STATE: INSIDE -> INSIDE
              span.setAttribute("geofence.event", "NO_CHANGE_INSIDE");
            }
          } else {
            if (previousState === "INSIDE") {
              // TRANSITION: INSIDE -> OUTSIDE
              await redis.set(stateKey, "OUTSIDE");
              console.log(`🔴 [GEOFENCE EXIT] Vehicle [${vehicleId}] has left the Central Logistics Hub.`);
              span.setAttribute("geofence.event", "EXIT");
            } else {
              // STABLE STATE: OUTSIDE -> OUTSIDE
              if (previousState !== "OUTSIDE") await redis.set(stateKey, "OUTSIDE");
              span.setAttribute("geofence.event", "NO_CHANGE_OUTSIDE");
            }
          }

          // Visual buffer simulation loop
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

// Graceful Shutdown Setup
const errorTypes = ["unhandledRejection", "uncaughtException"];
const signalTypes = ["SIGINT", "SIGTERM", "SIGQUIT"];

errorTypes.forEach((type) => {
  process.on(type, async (e) => {
    try {
      console.log(`Process triggered exit via ${type}`);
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
