import { defineConfig } from "vite";

const target = process.env.IMAGE_SERVICE_URL ?? "http://127.0.0.1:8080";
const proxy = {
  "/stats.json": target,
  "/activity.json": target,
};

export default defineConfig({
  server: { proxy },
  preview: { proxy },
});
