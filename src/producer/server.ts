import "../shared/telemetry.js"; 
import express from "express";
import { Kafka } from "kafkajs";
import { tracer } from "../shared/telemetry.js";
import opentelemetry from "@opentelemetry/api";

const app = express();
app.use(express.json());

const kafka = new Kafka({
  clientId: "geo-producer",
  brokers: ["127.0.0.1:9092"], // Matches explicit IPv4 mapping
});
const producer = kafka.producer();
const TOPIC_NAME = "vehicle-coordinates";

app.post("/api/v1/coordinates", async (req, res) => {
  const { vehicleId, latitude, longitude } = req.body;

  if (!vehicleId || latitude === undefined || longitude === undefined) {
    return res.status(400).json({ error: "Missing telemetry payload properties." });
  }

  const span = tracer.startSpan("Ingestion Endpoint - Receive Coordinates");
  span.setAttributes({
    "vehicle.id": vehicleId,
    "vehicle.latitude": latitude,
    "vehicle.longitude": longitude,
  });

  try {
    await opentelemetry.context.with(opentelemetry.trace.setSpan(opentelemetry.context.active(), span), async () => {
      const messageHeaders: Record<string, string> = {};
      opentelemetry.propagation.inject(opentelemetry.context.active(), messageHeaders);

      const payload = JSON.stringify({ vehicleId, latitude, longitude, timestamp: Date.now() });

      await producer.send({
        topic: TOPIC_NAME,
        messages: [
          {
            key: vehicleId, 
            value: payload,
            headers: messageHeaders, 
          },
        ],
      });
    });

    res.status(202).json({ status: "Accepted", detail: "Stream event buffered successfully." });
  } catch (error: any) {
    span.recordException(error);
    res.status(500).json({ error: "Internal message broker buffer assignment failure." });
  } finally {
    span.end();
  }
});

async function startServer() {
  console.log("Connecting Kafka Ingestion Producer...");
  await producer.connect();
  console.log("Kafka Producer connection stable.");

  app.listen(3000, () => {
    console.log("🚀 Ingestion Server listening on port 3000.");
  });
}

startServer().catch(console.error);
