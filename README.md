# MyTunnel

`mytunnel` is a self-hosted multi-client reverse tunnel system for HTTP, Server-Sent Events, and WebSockets.

One cloud-hosted tunnel server accepts many long-lived tunnel clients. Each tunnel client forwards traffic to one local application port. Public traffic is routed by prefixing the client ID into the request path:

```text
https://your-tunnel-host.example.com/{tunnel_client_id}/...
```

Examples:

```text
GET  /demo-client/api/users
POST /demo-client/webhooks/incoming
WS   /demo-client/socket/chat
```

The tunnel server strips the `/{tunnel_client_id}` prefix before forwarding the request to the local app.

## Features

- Multiple tunnel clients connected to one server at the same time
- Requested IDs or server-assigned random IDs
- Concurrent HTTP streams per client
- Streaming HTTP body forwarding for uploads and responses
- SSE support without buffering the full response
- Full-duplex WebSocket forwarding
- Optional client authentication token
- End-to-end integration test coverage plus protocol unit tests

## Architecture

- The tunnel client opens one persistent control WebSocket to the tunnel server.
- Each incoming public HTTP or WebSocket request becomes a multiplexed stream on that control socket.
- HTTP request/response bodies are relayed as binary frames.
- WebSocket text and binary messages are relayed as binary frames.
- Control events such as registration, stream open, stream end, aborts, and errors are exchanged as JSON frames.

Reserved server paths live under `/_tunnel/*`. Public tunnel client IDs cannot start with `_tunnel`.

## Install

```bash
npm install
npm run build
```

## Run The Tunnel Server

```bash
PORT=8080 HOST=0.0.0.0 npm run dev:server
```

Environment variables:

- `PORT`: public tunnel server port
- `HOST`: bind address, default `0.0.0.0`
- `TUNNEL_AUTH_TOKEN`: optional shared secret required from tunnel clients
- `TUNNEL_REGISTER_PATH`: optional control WebSocket path override, default `/_tunnel/register`

Health endpoint:

```text
GET /_tunnel/health
```

## Run A Tunnel Client

```bash
TUNNEL_SERVER_URL=http://127.0.0.1:8080 \
LOCAL_PORT=3000 \
TUNNEL_REQUESTED_ID=demo-client \
npm run dev:client
```

Environment variables:

- `TUNNEL_SERVER_URL`: base URL of the tunnel server
- `LOCAL_PORT`: local app port to forward traffic to
- `LOCAL_HOST`: local app host, default `127.0.0.1`
- `LOCAL_PROTOCOL`: `http` or `https`, default `http`
- `TUNNEL_REQUESTED_ID`: optional requested client ID; if omitted the server assigns a random 12-character ID
- `TUNNEL_AUTH_TOKEN`: optional shared secret matching the server
- `TUNNEL_REGISTER_PATH`: optional control WebSocket path override
- `AUTO_RECONNECT`: defaults to enabled; set `false` to disable reconnect attempts

## Public Routing Behavior

- Public requests use `/{clientId}/...`
- `/{clientId}` maps to the local `/`
- Query strings are preserved
- Incoming request headers are forwarded with hop-by-hop headers stripped
- The client adds:
  - `x-forwarded-for`
  - `x-forwarded-proto`
  - `x-forwarded-host`
  - `x-tunnel-client-id`

## Development Commands

```bash
npm run build
npm test
npm run test:coverage
```

Current coverage from `npm run test:coverage`:

- Statements: `81.23%`
- Branches: `64.11%`
- Functions: `83.54%`
- Lines: `81.23%`

## CLI Binaries

After building, the following binaries are available:

- `mytunnel-server`
- `mytunnel-client`

## Notes

- The server currently accepts one active connection per client ID.
- Duplicate requested IDs are rejected.
- WebSocket subprotocol negotiation is forwarded through the tunnel.
- If a local upstream is unavailable, the public side receives `502 Bad Gateway`.
