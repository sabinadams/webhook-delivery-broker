import { defineConfig } from "vite"
import react from "@vitejs/plugin-react"

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5174,
    proxy: {
      "/users": "http://127.0.0.1:8081",
      "/webhooks": "http://127.0.0.1:8081",
      "/deliveries": "http://127.0.0.1:8081",
      "/healthz": "http://127.0.0.1:8081",
      "/sink": {
        target: "http://127.0.0.1:8090",
        rewrite: (path) => path.replace(/^\/sink/, ""),
      },
    },
  },
})
