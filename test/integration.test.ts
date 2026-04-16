import { once } from "node:events";
import { createServer, type IncomingMessage, type Server as HttpServer, type ServerResponse } from "node:http";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import WebSocket, { WebSocketServer } from "ws";
import { TunnelClient } from "../src/client.js";
import { TunnelServer } from "../src/server.js";

interface Harness {
  upstreamServer: HttpServer;
  upstreamWss: WebSocketServer;
  upstreamPort: number;
  tunnelServer: TunnelServer;
  tunnelPort: number;
  tunnelBaseUrl: string;
  tunnelBaseWsUrl: string;
  client: TunnelClient;
  clientId: string;
}

test("forwards HTTP requests to a requested tunnel client ID", { concurrency: false }, async (t) => {
  const harness = await createHarness(t, { requestedId: "demo-client" });

  const response = await fetch(`${harness.tunnelBaseUrl}/demo-client/inspect?hello=world`, {
    method: "POST",
    headers: {
      "content-type": "text/plain",
      "x-custom-header": "from-test"
    },
    body: "payload"
  });

  assert.equal(response.status, 200);
  assert.equal(response.headers.get("x-upstream"), "inspect");

  const payload = (await response.json()) as {
    method: string;
    path: string;
    body: string;
    headers: Record<string, string | string[] | undefined>;
  };

  assert.equal(payload.method, "POST");
  assert.equal(payload.path, "/inspect?hello=world");
  assert.equal(payload.body, "payload");
  assert.equal(payload.headers["x-custom-header"], "from-test");
  assert.equal(payload.headers["x-tunnel-client-id"], "demo-client");
  assert.equal(payload.headers["x-forwarded-host"], `127.0.0.1:${harness.tunnelPort}`);
});

test("assigns random client IDs when the tunnel client does not request one", { concurrency: false }, async (t) => {
  const harness = await createHarness(t);

  assert.match(harness.clientId, /^[a-z0-9]{12}$/);

  const response = await fetch(`${harness.tunnelBaseUrl}/${harness.clientId}/inspect`);
  assert.equal(response.status, 200);

  const payload = (await response.json()) as { headers: Record<string, string | string[] | undefined> };
  assert.equal(payload.headers["x-tunnel-client-id"], harness.clientId);
});

test("handles multiple concurrent HTTP requests against one tunnel client", { concurrency: false }, async (t) => {
  const harness = await createHarness(t, { requestedId: "batch-client" });

  const responses = await Promise.all(
    Array.from({ length: 12 }, async (_value, index) => {
      const response = await fetch(
        `${harness.tunnelBaseUrl}/batch-client/delay?ms=${40 + (index % 3) * 25}&id=${index}`
      );
      assert.equal(response.status, 200);
      return response.text();
    })
  );

  assert.deepEqual(responses, Array.from({ length: 12 }, (_value, index) => `done:${index}`));
});

test(
  "streams SSE responses through the tunnel without buffering the entire body",
  { concurrency: false },
  async (t) => {
  const harness = await createHarness(t, { requestedId: "stream-client" });

  const startedAt = Date.now();
  const response = await fetch(`${harness.tunnelBaseUrl}/stream-client/sse`);
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("content-type"), "text/event-stream");
  assert.ok(response.body);

  const reader = response.body.getReader();
  let body = "";

  while (!body.includes("data: first")) {
    const { done, value } = await reader.read();
    assert.equal(done, false);
    body += Buffer.from(value).toString("utf8");
  }

  const firstChunkAt = Date.now() - startedAt;
  assert.ok(firstChunkAt < 200, `expected first SSE bytes quickly, got ${firstChunkAt}ms`);

  while (true) {
    const { done, value } = await reader.read();
    if (done) {
      break;
    }

    body += Buffer.from(value).toString("utf8");
  }

  const completedAt = Date.now() - startedAt;
  assert.ok(completedAt >= 300, `expected streaming response to stay open, completed in ${completedAt}ms`);
  assert.match(body, /data: first/);
  assert.match(body, /data: second/);
  assert.match(body, /data: third/);
  }
);

test("proxies WebSocket traffic bidirectionally", { concurrency: false }, async (t) => {
  const harness = await createHarness(t, { requestedId: "socket-client" });
  const socket = new WebSocket(`${harness.tunnelBaseWsUrl}/socket-client/ws/echo?room=blue`, ["chat.v1"]);
  const inbox = createSocketInbox(socket);

  t.after(async () => {
    if (socket.readyState === WebSocket.OPEN || socket.readyState === WebSocket.CONNECTING) {
      socket.close(1000, "test done");
      await once(socket, "close");
    }
  });

  await once(socket, "open");

  const greeting = await inbox.next();
  assert.deepEqual(JSON.parse(greeting.toString("utf8")), {
    type: "connected",
    path: "/ws/echo?room=blue",
    protocol: "chat.v1"
  });

  socket.send("hello");
  assert.equal((await inbox.next()).toString("utf8"), "echo:hello");

  socket.send(Buffer.from([1, 2, 3, 4]));
  assert.deepEqual(await inbox.next(), Buffer.from([1, 2, 3, 4]));
});

test("returns 404 for unknown tunnel clients", { concurrency: false }, async (t) => {
  const harness = await createHarness(t, { requestedId: "known-client" });

  const response = await fetch(`${harness.tunnelBaseUrl}/missing-client/inspect`);
  assert.equal(response.status, 404);
  assert.match(await response.text(), /Unknown tunnel client/);
});

test("rejects duplicate requested tunnel client IDs", { concurrency: false }, async (t) => {
  const upstreamOne = createUpstreamService();
  const upstreamTwo = createUpstreamService();
  const upstreamPortOne = await listen(upstreamOne.server);
  const upstreamPortTwo = await listen(upstreamTwo.server);

  const tunnelServer = new TunnelServer({
    host: "127.0.0.1",
    port: 0
  });
  const listeningAddress = await tunnelServer.start();

  const clientOne = new TunnelClient({
    serverUrl: `http://127.0.0.1:${listeningAddress.port}`,
    localPort: upstreamPortOne,
    requestedId: "shared-id"
  });
  const clientTwo = new TunnelClient({
    serverUrl: `http://127.0.0.1:${listeningAddress.port}`,
    localPort: upstreamPortTwo,
    requestedId: "shared-id"
  });

  t.after(async () => {
    await clientOne.stop();
    await clientTwo.stop();
    await tunnelServer.stop();
    await closeUpstream(upstreamOne.server, upstreamOne.wss);
    await closeUpstream(upstreamTwo.server, upstreamTwo.wss);
  });

  assert.equal(await clientOne.start(), "shared-id");
  await assert.rejects(clientTwo.start(), /already connected/i);
});

test("rejects tunnel clients with the wrong auth token", { concurrency: false }, async (t) => {
  const upstream = createUpstreamService();
  const upstreamPort = await listen(upstream.server);

  const tunnelServer = new TunnelServer({
    host: "127.0.0.1",
    port: 0,
    authToken: "top-secret"
  });
  const listeningAddress = await tunnelServer.start();

  const client = new TunnelClient({
    serverUrl: `http://127.0.0.1:${listeningAddress.port}`,
    localPort: upstreamPort,
    requestedId: "auth-client",
    authToken: "wrong-secret"
  });

  t.after(async () => {
    await client.stop();
    await tunnelServer.stop();
    await closeUpstream(upstream.server, upstream.wss);
  });

  await assert.rejects(client.start(), /authentication failed/i);
});

test("returns 502 when the local HTTP upstream is unavailable", { concurrency: false }, async (t) => {
  const tunnelServer = new TunnelServer({
    host: "127.0.0.1",
    port: 0
  });
  const listeningAddress = await tunnelServer.start();
  const unavailablePort = await getUnusedPort();

  const client = new TunnelClient({
    serverUrl: `http://127.0.0.1:${listeningAddress.port}`,
    localPort: unavailablePort,
    requestedId: "broken-http-client"
  });

  t.after(async () => {
    await client.stop();
    await tunnelServer.stop();
  });

  await client.start();

  const response = await fetch(`${`http://127.0.0.1:${listeningAddress.port}`}/broken-http-client/inspect`);
  assert.equal(response.status, 502);
  assert.match(await response.text(), /(connect|ECONNREFUSED)/i);
});

test("returns 502 when the local WebSocket upstream is unavailable", { concurrency: false }, async (t) => {
  const tunnelServer = new TunnelServer({
    host: "127.0.0.1",
    port: 0
  });
  const listeningAddress = await tunnelServer.start();
  const unavailablePort = await getUnusedPort();

  const client = new TunnelClient({
    serverUrl: `http://127.0.0.1:${listeningAddress.port}`,
    localPort: unavailablePort,
    requestedId: "broken-ws-client"
  });

  t.after(async () => {
    await client.stop();
    await tunnelServer.stop();
  });

  await client.start();

  const socket = new WebSocket(`ws://127.0.0.1:${listeningAddress.port}/broken-ws-client/ws/echo`);
  const response = await waitForUnexpectedResponse(socket);
  const body = await readBody(response);

  assert.equal(response.statusCode, 502);
  assert.match(body, /(connect|ECONNREFUSED|handshake completed)/i);
});

async function createHarness(
  t: test.TestContext,
  options: { requestedId?: string; authToken?: string } = {}
): Promise<Harness> {
  const upstream = createUpstreamService();
  const upstreamPort = await listen(upstream.server);

  const tunnelServer = new TunnelServer({
    host: "127.0.0.1",
    port: 0,
    authToken: options.authToken
  });
  const listeningAddress = await tunnelServer.start();
  const tunnelPort = listeningAddress.port;

  const client = new TunnelClient({
    serverUrl: `http://127.0.0.1:${tunnelPort}`,
    localPort: upstreamPort,
    requestedId: options.requestedId,
    authToken: options.authToken
  });
  const clientId = await client.start();

  t.after(async () => {
    await client.stop();
    await tunnelServer.stop();
    await closeUpstream(upstream.server, upstream.wss);
  });

  return {
    upstreamServer: upstream.server,
    upstreamWss: upstream.wss,
    upstreamPort,
    tunnelServer,
    tunnelPort,
    tunnelBaseUrl: `http://127.0.0.1:${tunnelPort}`,
    tunnelBaseWsUrl: `ws://127.0.0.1:${tunnelPort}`,
    client,
    clientId
  };
}

function createUpstreamService(): { server: HttpServer; wss: WebSocketServer } {
  const server = createServer((request, response) => {
    void handleUpstreamRequest(request, response);
  });

  const wss = new WebSocketServer({
    noServer: true,
    handleProtocols: (protocols) => {
      if (protocols.has("chat.v1")) {
        return "chat.v1";
      }

      return false;
    }
  });

  wss.on("connection", (socket, request) => {
    socket.send(
      JSON.stringify({
        type: "connected",
        path: request.url,
        protocol: socket.protocol
      })
    );

    socket.on("message", (payload, isBinary) => {
      if (isBinary) {
        socket.send(payload, { binary: true });
        return;
      }

      socket.send(`echo:${payload.toString("utf8")}`);
    });
  });

  server.on("upgrade", (request, socket, head) => {
    const pathname = new URL(request.url ?? "/", "http://127.0.0.1").pathname;
    if (!pathname.startsWith("/ws/")) {
      socket.destroy();
      return;
    }

    wss.handleUpgrade(request, socket, head, (webSocket, upgradedRequest) => {
      wss.emit("connection", webSocket, upgradedRequest);
    });
  });

  return { server, wss };
}

async function handleUpstreamRequest(request: IncomingMessage, response: ServerResponse): Promise<void> {
  const url = new URL(request.url ?? "/", "http://127.0.0.1");

  switch (url.pathname) {
    case "/inspect": {
      const body = await readBody(request);
      const headers = Object.fromEntries(Object.entries(request.headers));
      response.statusCode = 200;
      response.setHeader("content-type", "application/json");
      response.setHeader("x-upstream", "inspect");
      response.end(
        JSON.stringify({
          method: request.method,
          path: `${url.pathname}${url.search}`,
          body,
          headers
        })
      );
      return;
    }
    case "/delay": {
      const ms = Number(url.searchParams.get("ms") ?? "50");
      const id = url.searchParams.get("id") ?? "none";
      await delay(ms);
      response.statusCode = 200;
      response.setHeader("content-type", "text/plain; charset=utf-8");
      response.end(`done:${id}`);
      return;
    }
    case "/sse": {
      response.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
        connection: "keep-alive"
      });
      response.flushHeaders();
      response.write("data: first\n\n");
      await delay(150);
      response.write("data: second\n\n");
      await delay(170);
      response.end("data: third\n\n");
      return;
    }
    default:
      response.statusCode = 404;
      response.end("upstream route not found");
  }
}

async function readBody(request: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) {
    chunks.push(Buffer.from(chunk));
  }

  return Buffer.concat(chunks).toString("utf8");
}

async function listen(server: HttpServer): Promise<number> {
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });

  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return address.port;
}

async function getUnusedPort(): Promise<number> {
  const server = createServer((_request, response) => {
    response.statusCode = 204;
    response.end();
  });
  const port = await listen(server);
  await new Promise<void>((resolve, reject) => {
    server.close((error) => {
      if (error) {
        reject(error);
        return;
      }

      resolve();
    });
  });
  return port;
}

async function closeUpstream(server: HttpServer, wss: WebSocketServer): Promise<void> {
  for (const client of wss.clients) {
    client.terminate();
  }

  await new Promise<void>((resolve) => wss.close(() => resolve()));
  await new Promise<void>((resolve, reject) => {
    server.close((error) => {
      if (error) {
        reject(error);
        return;
      }

      resolve();
    });

    server.closeIdleConnections?.();
    server.closeAllConnections?.();
  });
}

function createSocketInbox(socket: WebSocket): { next(): Promise<Buffer> } {
  const pending: Buffer[] = [];
  const waiters: Array<(payload: Buffer) => void> = [];

  socket.on("message", (payload) => {
    const normalized = Buffer.from(payload as Buffer);
    const waiter = waiters.shift();
    if (waiter) {
      waiter(normalized);
      return;
    }

    pending.push(normalized);
  });

  return {
    async next(): Promise<Buffer> {
      if (pending.length > 0) {
        return pending.shift()!;
      }

      return new Promise<Buffer>((resolve) => {
        waiters.push(resolve);
      });
    }
  };
}

async function waitForUnexpectedResponse(socket: WebSocket): Promise<IncomingMessage> {
  return new Promise<IncomingMessage>((resolve, reject) => {
    socket.once("unexpected-response", (_request, response) => {
      resolve(response);
    });
    socket.once("error", reject);
  });
}
