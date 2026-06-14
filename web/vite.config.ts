import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// Dev-mode proxy: the browser talks to Vite on :5173, which forwards the
// WebSocket and the read API to the Go server on :8080 — same-origin from the
// browser's point of view, matching the production layout where the Go
// server (or nginx) serves the built bundle itself.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/ws": { target: "ws://localhost:8080", ws: true },
      "/api": { target: "http://localhost:8080" },
    },
  },
  test: {
    environment: "node",
    include: ["src/**/*.test.ts"],
  },
});
