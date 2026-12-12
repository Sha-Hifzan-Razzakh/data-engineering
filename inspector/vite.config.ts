import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// Built to inspector/dist; the API (de_core.inspect.api) serves it at /inspect when the folder exists.
// In development the proxy sends /api to a local `de-inspect serve` (port 8090). With VITE_FIXTURES=1 the app
// reads src/fixtures/*.json instead and needs no API at all.
export default defineConfig({
  base: "/inspect/",
  plugins: [react()],
  build: { outDir: "dist", emptyOutDir: true, chunkSizeWarningLimit: 1500 },
  server: {
    port: 5173,
    proxy: {
      "/api": { target: "http://localhost:8090", changeOrigin: true },
      "/health": { target: "http://localhost:8090", changeOrigin: true },
    },
  },
  preview: { port: 4173 },
});
