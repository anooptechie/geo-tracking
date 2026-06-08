import "../shared/telemetry.js"; 
import { Kafka, KafkaMessage } from "kafkajs";
import Redis from "ioredis";
import { tracer } from "../shared/telemetry.js";
import opentelemetry from "@opentelemetry/api";
import { z } from "zod";

// 1. Define Schema Validation Matrix using Zod
const CoordinatePayloadSchema = z.object({
  vehicleId: z.string().min(1),
  latitude: z.number().min(-90).max(90),
  longitude: z.number().min(-180).max(180),
  timestamp: z.number().positive(),
});

type CoordinatePayload = z.infer<typeof CoordinatePayloadSchema>;

// 2. Initialize Redis Client
const redis = new Redis({
  host: "localhost",
  port: 6379,
});

// 3. Initialize Shared Kafka Topology Drivers
const kafka = new Kafka({
  clientId: "geo-consumer-cluster",
  brokers: ["127.0.0.1:9092"], 
  retry: {
    initialRetryTime: 300, 
    retries: 10,           
  },
});

const consumer = kafka.consumer({ groupId: "fleet-tracking-workers" });
// We need a producer instance here to route corrupted traffic to the DLQ topic
const dlqProducer = kafka.producer();

const TOPIC_NAME = "vehicle-coordinates";
const DLQ_TOPIC_NAME = "vehicle-coordinates-dlq";
const REDIS_GEO_KEY = "fleet:locations";

// Helper function to safely extract trace contexts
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
  
  // CRITICAL: We subscribe but disable auto-commit configurations on execution loops below
  await consumer.subscribe({ topic: TOPIC_NAME, fromBeginning: false });
  console.log("Consumer cluster online. Awaiting system coordinate signals...");

  await consumer.run({
    // Disable auto-commit entirely! Worker assumes full data ownership liability.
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
          // --- FAILURE VECTOR 1: EMPTY PAYLOADS ---
          if (!rawValue) {
            throw new Error("Received completely empty or null Kafka payload string.");
          }

          // --- FAILURE VECTOR 2: SCHEMATIC OR SYNTAX CORRUPTION ---
          let parsedPayload: CoordinatePayload;
          try {
            const rawJson = JSON.parse(rawValue);
            // Run Zod schema parsing to guarantee data integrity
            parsedPayload = CoordinatePayloadSchema.parse(rawJson);
          } catch (validationError: any) {
            console.error(`⚠️ [MALFORMED PAYLOAD] Routing poison pill on offset ${message.offset} to DLQ queue!`);
            
            const dlqSpan = tracer.startSpan("Route to Dead Letter Queue", undefined, opentelemetry.context.active());
            // Forward the original, un-parsable string payload directly to the DLQ topic for inspection
            await dlqProducer.send({
              topic: DLQ_TOPIC_NAME,
              messages: [{
                key: message.key?.toString() || "unknown-vehicle",
                value: rawValue,
                headers: {
                  "x-original-topic": TOPIC_NAME,
                  "x-original-partition": partition.toString(),
                  "x-original-offset": message.offset,
                  "x-error-reason": validationError?.message || "Schema compilation error",
                }
              }]
            });
            dlqSpan.end();
            
            span.setAttribute("pipeline.outcome", "FORWARDED_TO_DLQ");
            
            // CRITICAL STRATEGY: Even if data is bad, we must commit the offset anyway.
            // Otherwise, your worker would get stuck on this poison pill indefinitely!
            await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);
            return;
          }

          const { vehicleId, latitude, longitude, timestamp } = parsedPayload;
          span.setAttributes({
            "vehicle.id": vehicleId,
            "vehicle.latitude": latitude,
            "vehicle.longitude": longitude
          });

          // 1. Update primary geospatial index & metadata hash
          await redis.geoadd(REDIS_GEO_KEY, longitude, latitude, vehicleId);
          await redis.hset(`vehicle:meta:${vehicleId}`, {
            "last_seen": timestamp.toString(),
            "latitude": latitude.toString(),
            "longitude": longitude.toString()
          });

          // 2. Geofencing Coordinates Boundary Check
          const HUB_LAT = 12.9716; 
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
          
          // 3. State Machine Transition Execution
          const stateKey = `vehicle:state:${vehicleId}`;
          const previousState = await redis.get(stateKey);

          if (currentlyInside) {
            if (previousState !== "INSIDE") {
              await redis.set(stateKey, "INSIDE");
              console.log(`🟢 [GEOFENCE ENTER] Vehicle [${vehicleId}] has crossed INTO the Central Logistics Hub!`);
              span.setAttribute("geofence.event", "ENTER");
            } else {
              span.setAttribute("geofence.event", "NO_CHANGE_INSIDE");
            }
          } else {
            if (previousState === "INSIDE") {
              await redis.set(stateKey, "OUTSIDE");
              console.log(`🔴 [GEOFENCE EXIT] Vehicle [${vehicleId}] has left the Central Logistics Hub.`);
              span.setAttribute("geofence.event", "EXIT");
            } else {
              if (previousState !== "OUTSIDE") await redis.set(stateKey, "OUTSIDE");
              span.setAttribute("geofence.event", "NO_CHANGE_OUTSIDE");
            }
          }

          // Simulation delay buffer
          await new Promise((resolve) => setTimeout(resolve, 10));

          // 4. ATOMIC MANUAL OFFSET COMMIT HANDSHAKE
          // We add 1 to the current offset because Kafka commits point to the NEXT message it should read.
          const nextOffsetToRead = (BigInt(message.offset) + 1n).toString();
          await consumer.commitOffsets([{ topic, partition, offset: nextOffsetToRead }]);
          span.setAttribute("pipeline.outcome", "SUCCESSFULLY_COMMITTED");

        } catch (error: any) {
          span.recordException(error);
          console.error(`🚨 Processing Exception on offset ${message.offset}. Rollback offset commit sequence:`, error);
          // Notice we DO NOT commit the offset here. If Redis crashes, the message remains uncommitted,
          // ready to be picked up again upon worker reboot!
        } finally {
          span.end();
        }
      });
    },
  });
}

// Graceful Shutdown Orchestration
const cleanup = async () => {
  try {
    console.log("Shutting down worker ecosystem...");
    await consumer.disconnect();
    await dlqProducer.disconnect();
    await redis.quit();
    process.exit(0);
  } catch (_) {
    process.exit(1);
  }
};

process.on("unhandledRejection", cleanup);
process.on("uncaughtException", cleanup);
process.on("SIGINT", cleanup);
process.on("SIGTERM", cleanup);

runConsumer().catch(console.error);
