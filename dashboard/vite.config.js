import { defineConfig } from "vite";

const proxy = {
  "/stats.json": "http://127.0.0.1:18180",
  "/activity.json": "http://127.0.0.1:18180",
};

export default defineConfig({
  server: { proxy },
  preview: { proxy },
});
