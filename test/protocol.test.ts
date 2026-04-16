import assert from "node:assert/strict";
import test from "node:test";
import {
  BinaryMessageType,
  type ControlMessage
} from "../src/types.js";
import {
  appendForwardedFor,
  assertValidClientId,
  buildRegisterWebSocketUrl,
  clampWebSocketCloseReason,
  decodeBinaryFrame,
  decodeControlMessage,
  encodeBinaryFrame,
  encodeControlMessage,
  normalizeRegisterPath,
  normalizeWebSocketCloseCode,
  splitTunnelRequest
} from "../src/protocol.js";

test("converts register URLs to WebSocket endpoints", () => {
  assert.equal(buildRegisterWebSocketUrl("http://example.com:8080").toString(), "ws://example.com:8080/_tunnel/register");
  assert.equal(
    buildRegisterWebSocketUrl("https://example.com/app", "/custom/register").toString(),
    "wss://example.com/custom/register"
  );
  assert.equal(normalizeRegisterPath("custom/path"), "/custom/path");
});

test("round-trips control messages and binary frames", () => {
  const control: ControlMessage = {
    type: "stream_error",
    streamId: 42,
    message: "broken",
    statusCode: 502
  };
  assert.deepEqual(decodeControlMessage(encodeControlMessage(control)), control);

  const payload = Buffer.from("hello");
  const frame = decodeBinaryFrame(encodeBinaryFrame(BinaryMessageType.WsText, 7, payload));
  assert.equal(frame.type, BinaryMessageType.WsText);
  assert.equal(frame.streamId, 7);
  assert.deepEqual(frame.payload, payload);
});

test("parses public tunnel paths and reserved routes", () => {
  assert.deepEqual(splitTunnelRequest("/_tunnel/health"), { kind: "health" });
  assert.deepEqual(splitTunnelRequest("/_tunnel/register"), { kind: "reserved" });
  assert.deepEqual(splitTunnelRequest("/demo/api/items?x=1"), {
    kind: "client",
    clientId: "demo",
    path: "/api/items",
    query: "?x=1"
  });
  assert.deepEqual(splitTunnelRequest("/demo"), {
    kind: "client",
    clientId: "demo",
    path: "/",
    query: ""
  });
});

test("validates IDs and forwarding helpers", () => {
  assert.doesNotThrow(() => assertValidClientId("demo_client-1"));
  assert.throws(() => assertValidClientId("_tunnel-secret"), /cannot start/);
  assert.throws(() => assertValidClientId("bad/id"), /Client IDs/);

  assert.equal(appendForwardedFor(undefined, "1.2.3.4"), "1.2.3.4");
  assert.equal(appendForwardedFor("5.6.7.8", "1.2.3.4"), "5.6.7.8, 1.2.3.4");
  assert.deepEqual(appendForwardedFor(["5.6.7.8"], "1.2.3.4"), ["5.6.7.8", "1.2.3.4"]);
});

test("normalizes WebSocket close metadata", () => {
  assert.equal(normalizeWebSocketCloseCode(1000), 1000);
  assert.equal(normalizeWebSocketCloseCode(1005), 1011);

  const longReason = "x".repeat(200);
  assert.equal(Buffer.byteLength(clampWebSocketCloseReason(longReason)), 123);
});
