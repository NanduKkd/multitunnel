import type {
  IncomingHttpHeaders,
  OutgoingHttpHeaders,
  ServerResponse
} from "node:http";
import { randomBytes } from "node:crypto";
import type WebSocket from "ws";
import { BinaryMessageType, type BinaryFrame, type ControlMessage, type HeaderValue, type JsonHeaders } from "./types.js";

export const DEFAULT_REGISTER_PATH = "/_tunnel/register";
export const HEALTH_PATH = "/_tunnel/health";
export const RESERVED_PREFIX = "/_tunnel";
export const RESERVED_CLIENT_PREFIX = "_tunnel";
export const DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000;
export const DEFAULT_STREAM_OPEN_TIMEOUT_MS = 15_000;
export const DEFAULT_CONNECT_TIMEOUT_MS = 15_000;
export const DEFAULT_RECONNECT_DELAY_MS = 1_000;
export const DEFAULT_MAX_RECONNECT_DELAY_MS = 30_000;

const CLIENT_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;
const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade"
]);
const WS_HANDSHAKE_HEADERS = new Set([
  "sec-websocket-accept",
  "sec-websocket-extensions",
  "sec-websocket-key",
  "sec-websocket-protocol",
  "sec-websocket-version"
]);

export function normalizeRegisterPath(path = DEFAULT_REGISTER_PATH): string {
  if (!path.startsWith("/")) {
    return `/${path}`;
  }

  return path === "/" ? DEFAULT_REGISTER_PATH : path.replace(/\/+$/, "") || DEFAULT_REGISTER_PATH;
}

export function isValidClientId(clientId: string): boolean {
  return CLIENT_ID_PATTERN.test(clientId) && !clientId.startsWith(RESERVED_CLIENT_PREFIX);
}

export function assertValidClientId(clientId: string): void {
  if (!isValidClientId(clientId)) {
    throw new Error(
      "Client IDs must be 1-64 characters of letters, numbers, underscores, or hyphens and cannot start with '_tunnel'."
    );
  }
}

export function generateClientId(length = 12): string {
  const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789";
  const bytes = randomBytes(length);
  let id = "";

  for (const byte of bytes) {
    id += alphabet[byte % alphabet.length];
  }

  return id;
}

export function buildRegisterWebSocketUrl(serverUrl: string, registerPath = DEFAULT_REGISTER_PATH): URL {
  const url = new URL(serverUrl);
  if (url.protocol === "http:") {
    url.protocol = "ws:";
  } else if (url.protocol === "https:") {
    url.protocol = "wss:";
  }

  url.pathname = normalizeRegisterPath(registerPath);
  url.search = "";
  url.hash = "";
  return url;
}

export function encodeControlMessage(message: ControlMessage): string {
  return JSON.stringify(message);
}

export function decodeControlMessage(raw: Buffer | string): ControlMessage {
  const parsed = JSON.parse(typeof raw === "string" ? raw : raw.toString("utf8")) as ControlMessage;
  return parsed;
}

export function encodeBinaryFrame(type: BinaryMessageType, streamId: number, payload: Buffer): Buffer {
  const frame = Buffer.allocUnsafe(5 + payload.length);
  frame.writeUInt8(type, 0);
  frame.writeUInt32BE(streamId, 1);
  payload.copy(frame, 5);
  return frame;
}

export function decodeBinaryFrame(frame: Buffer): BinaryFrame {
  if (frame.length < 5) {
    throw new Error("Binary frame too short.");
  }

  return {
    type: frame.readUInt8(0) as BinaryMessageType,
    streamId: frame.readUInt32BE(1),
    payload: frame.subarray(5)
  };
}

export function sendControlMessage(socket: WebSocket, message: ControlMessage): void {
  socket.send(encodeControlMessage(message), { binary: false });
}

export function sendBinaryMessage(socket: WebSocket, type: BinaryMessageType, streamId: number, payload: Buffer): void {
  socket.send(encodeBinaryFrame(type, streamId, payload), { binary: true });
}

export function normalizeHeaders(headers: IncomingHttpHeaders | OutgoingHttpHeaders | JsonHeaders): JsonHeaders {
  const normalized: JsonHeaders = {};

  for (const [name, rawValue] of Object.entries(headers)) {
    if (rawValue === undefined) {
      continue;
    }

    if (Array.isArray(rawValue)) {
      normalized[name.toLowerCase()] = rawValue.map((value) => String(value));
      continue;
    }

    normalized[name.toLowerCase()] = String(rawValue);
  }

  return normalized;
}

export function filterHttpRequestHeaders(headers: IncomingHttpHeaders | JsonHeaders): JsonHeaders {
  return filterHeaders(headers, HOP_BY_HOP_HEADERS);
}

export function filterHttpResponseHeaders(headers: OutgoingHttpHeaders | JsonHeaders): JsonHeaders {
  return filterHeaders(headers, HOP_BY_HOP_HEADERS);
}

export function filterWebSocketRequestHeaders(headers: IncomingHttpHeaders | JsonHeaders): JsonHeaders {
  const excluded = new Set([...HOP_BY_HOP_HEADERS, ...WS_HANDSHAKE_HEADERS]);
  return filterHeaders(headers, excluded);
}

function filterHeaders(
  headers: IncomingHttpHeaders | OutgoingHttpHeaders | JsonHeaders,
  excluded: ReadonlySet<string>
): JsonHeaders {
  const normalized = normalizeHeaders(headers);
  const filtered: JsonHeaders = {};

  for (const [name, value] of Object.entries(normalized)) {
    if (excluded.has(name)) {
      continue;
    }

    filtered[name] = value;
  }

  return filtered;
}

export function appendForwardedFor(existing: HeaderValue, forwardedFor?: string): string | string[] | undefined {
  if (!forwardedFor) {
    return existing;
  }

  if (!existing) {
    return forwardedFor;
  }

  if (Array.isArray(existing)) {
    return [...existing, forwardedFor];
  }

  return `${existing}, ${forwardedFor}`;
}

export function splitTunnelRequest(rawUrl = ""):
  | { kind: "health" }
  | { kind: "reserved" }
  | { kind: "client"; clientId: string; path: string; query: string } {
  const [rawPath, rawQuery = ""] = rawUrl.split("?", 2);
  const path = rawPath || "/";

  if (path === HEALTH_PATH) {
    return { kind: "health" };
  }

  if (path === RESERVED_PREFIX || path.startsWith(`${RESERVED_PREFIX}/`)) {
    return { kind: "reserved" };
  }

  const match = path.match(/^\/([^/]+)(\/.*)?$/);
  if (!match) {
    return { kind: "reserved" };
  }

  return {
    kind: "client",
    clientId: match[1]!,
    path: match[2] ?? "/",
    query: rawQuery ? `?${rawQuery}` : ""
  };
}

export function setResponseHeaders(response: ServerResponse, headers: JsonHeaders): void {
  for (const [name, value] of Object.entries(headers)) {
    if (value === undefined) {
      continue;
    }

    response.setHeader(name, value);
  }
}

export function writeJson(response: ServerResponse, statusCode: number, payload: unknown): void {
  const body = Buffer.from(JSON.stringify(payload));
  response.statusCode = statusCode;
  response.setHeader("content-type", "application/json; charset=utf-8");
  response.setHeader("content-length", String(body.length));
  response.end(body);
}

export function writeHttpError(response: ServerResponse, statusCode: number, message: string): void {
  if (response.headersSent || response.writableEnded) {
    response.destroy(new Error(message));
    return;
  }

  response.statusCode = statusCode;
  response.setHeader("content-type", "text/plain; charset=utf-8");
  response.end(message);
}

export function writeRawUpgradeError(
  socket: NodeJS.WritableStream & { destroy(error?: Error): void },
  statusCode: number,
  message: string
): void {
  const reason = getReasonPhrase(statusCode);
  socket.write(
    `HTTP/1.1 ${statusCode} ${reason}\r\n` +
      "Connection: close\r\n" +
      "Content-Type: text/plain; charset=utf-8\r\n" +
      `Content-Length: ${Buffer.byteLength(message)}\r\n\r\n` +
      message
  );
  socket.destroy();
}

export function clampWebSocketCloseReason(reason: string): string {
  const bytes = Buffer.from(reason, "utf8");
  if (bytes.length <= 123) {
    return reason;
  }

  return bytes.subarray(0, 123).toString("utf8");
}

export function normalizeWebSocketCloseCode(code: number): number {
  if (code >= 1000 && code <= 4999 && code !== 1004 && code !== 1005 && code !== 1006 && code !== 1015) {
    return code;
  }

  return 1011;
}

function getReasonPhrase(statusCode: number): string {
  switch (statusCode) {
    case 400:
      return "Bad Request";
    case 401:
      return "Unauthorized";
    case 404:
      return "Not Found";
    case 408:
      return "Request Timeout";
    case 409:
      return "Conflict";
    case 426:
      return "Upgrade Required";
    case 502:
      return "Bad Gateway";
    case 504:
      return "Gateway Timeout";
    default:
      return "Error";
  }
}
