#!/usr/bin/env node

import { TunnelServer } from "../server.js";

const port = Number(process.env.PORT ?? "8080");
if (!Number.isFinite(port) || port <= 0) {
  throw new Error("PORT must be a positive integer.");
}

const server = new TunnelServer({
  host: process.env.HOST ?? "0.0.0.0",
  port,
  authToken: process.env.TUNNEL_AUTH_TOKEN,
  registerPath: process.env.TUNNEL_REGISTER_PATH
});

server.on("clientRegistered", ({ clientId }) => {
  console.log(`[server] client registered: ${clientId}`);
});

server.on("clientDisconnected", ({ clientId, reason }) => {
  console.log(`[server] client disconnected: ${clientId} (${reason})`);
});

const address = await server.start();
console.log(`[server] listening on http://${address.address}:${address.port}`);

const shutdown = async (signal: string): Promise<void> => {
  console.log(`[server] shutting down on ${signal}`);
  await server.stop();
  process.exit(0);
};

process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
