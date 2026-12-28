// Muah: Vite config with dev proxy for /api, /ws, and /healthz -> http://localhost:8081
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: 'http://localhost:8081',
        changeOrigin: true,
      },
      '/healthz': {
        target: 'http://localhost:8081',
        changeOrigin: true,
      },
      // Muah: Proxy /metrics for Milestone 4 telemetry dashboard
      '/metrics': {
        target: 'http://localhost:8081',
        changeOrigin: true,
      },
      '/ws': {
        target: 'ws://localhost:8081',
        ws: true,
        changeOrigin: true,
      },
    },
  },
})
