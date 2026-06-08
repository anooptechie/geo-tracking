import axios from "axios";

interface Vehicle {
  id: string;
  lat: number;
  lng: number;
  speedLat: number;
  speedLng: number;
}

// 1. Initialize a mock fleet of distinct commercial vehicles around Bangalore coordinates
const fleet: Vehicle[] = [
  { id: "delivery-truck-101", lat: 12.9716, lng: 77.5946, speedLat: 0.0002, speedLng: 0.0001 },
  { id: "delivery-truck-202", lat: 12.9352, lng: 77.6245, speedLat: -0.0001, speedLng: 0.0003 },
  { id: "ev-van-303", lat: 12.9784, lng: 77.6408, speedLat: 0.0003, speedLng: -0.0002 },
  { id: "logistics-semi-404", lat: 13.0285, lng: 77.5462, speedLat: -0.0002, speedLng: -0.0002 },
  { id: "bike-courier-505", lat: 12.9226, lng: 77.5861, speedLat: 0.0004, speedLng: 0.0004 },
];

const INGESTION_URL = "http://localhost:8000/api/v1/coordinates";
const EMIT_INTERVAL_MS = 250; // High throughput: every vehicle pings 4 times a second

/**
 * Simulates continuous spatial movement and fires telemetry payloads to the ingest server
 */
function simulateVehicle(vehicle: Vehicle) {
  setInterval(async () => {
    // Increment coordinates with slight random jitter to simulate city driving variations
    vehicle.lat += vehicle.speedLat + (Math.random() - 0.5) * 0.00005;
    vehicle.lng += vehicle.speedLng + (Math.random() - 0.5) * 0.00005;

    const payload = {
      vehicleId: vehicle.id,
      latitude: parseFloat(vehicle.lat.toFixed(6)),
      longitude: parseFloat(vehicle.lng.toFixed(6)),
    };

    try {
      // Fire HTTP POST request asynchronously to maximize concurrency stress
      await axios.post(INGESTION_URL, payload);
    } catch (error: any) {
      console.error(`❌ [Simulator] Failed dispatch for ${vehicle.id}: ${error.message}`);
    }
  }, EMIT_INTERVAL_MS);
}

function startSimulator() {
  console.log(`⚡ [Simulator] Bootstrapping high-throughput fleet load generator...`);
  console.log(`🚀 [Simulator] Emitting coordinate telemetry loops for ${fleet.length} vehicles every ${EMIT_INTERVAL_MS}ms.`);
  
  // Spin up parallel generation threads for each asset
  fleet.forEach(simulateVehicle);
}

startSimulator();
