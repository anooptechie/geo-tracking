import { NodeSDK } from "@opentelemetry/sdk-node";
import { SimpleSpanProcessor } from "@opentelemetry/sdk-trace-base";
import { ZipkinExporter } from "@opentelemetry/exporter-zipkin";
import opentelemetry from "@opentelemetry/api";

// 1. Inject the service name identity directly into the native runtime environment fallback
process.env.OTEL_SERVICE_NAME = "fleet-geo-tracking-pipeline";

// 2. Configure the Zipkin Exporter to target our custom container port (9412)
const exporter = new ZipkinExporter({
  url: "http://localhost:9412/api/v2/spans",
});

// 3. Initialize the unified NodeSDK wrapper
const sdk = new NodeSDK({
  spanProcessors: [new SimpleSpanProcessor(exporter)],
});

// 4. Start the SDK subsystem synchronously upstream
try {
  sdk.start();
  console.log("⚡ [Telemetry] Unified OpenTelemetry Node SDK fully bootstrapped upstream.");
} catch (error) {
  console.error("🚨 Failed to initialize OpenTelemetry SDK:", error);
}

export const tracer = opentelemetry.trace.getTracer("geo-tracking-tracer");
