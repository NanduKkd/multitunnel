#!/usr/bin/env node

import { TunnelClient } from "../client.js";

const serverUrl = process.env.TUNNEL_SERVER_URL;
if (!serverUrl) {
  throw new Error("TUNNEL_SERVER_URL is required.");
}

const localPort = Number(process.env.LOCAL_PORT ?? "");
if (!Number.isFinite(localPort) || localPort <= 0) {
  throw new Error("LOCAL_PORT must be a positive integer.");
}

const client = new TunnelClient({
  serverUrl,
  localPort,
  localHost: process.env.LOCAL_HOST ?? "127.0.0.1",
  requestedId: process.env.TUNNEL_REQUESTED_ID,
  authToken: process.env.TUNNEL_AUTH_TOKEN,
  registerPath: process.env.TUNNEL_REGISTER_PATH,
  localProtocol: process.env.LOCAL_PROTOCOL === "https" ? "https" : "http",
  autoReconnect: process.env.AUTO_RECONNECT !== "false"
});

client.on("registered", ({ clientId }) => {
  console.log(`[client] registered as ${clientId}`);
});

client.on("disconnected", ({ reason }) => {
  console.log(`[client] disconnected (${reason || "no reason"})`);
});

client.on("error", (error) => {
  console.error("[client] error:", error);
});

await client.start();

const shutdown = async (signal: string): Promise<void> => {
  console.log(`[client] shutting down on ${signal}`);
  await client.stop();
  process.exit(0);
};

process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
