import { EventEmitter } from "node:events";
import {
  createServer,
  type IncomingMessage,
  type Server as HttpServer,
  type ServerResponse
} from "node:http";
import type { Socket } from "node:net";
import { TLSSocket } from "node:tls";
import WebSocket, { WebSocketServer } from "ws";
import {
  BinaryMessageType,
  type ControlMessage,
  type HttpResponseStartMessage,
  type StreamErrorMessage,
  type TunnelServerListeningAddress,
  type TunnelServerOptions,
  type WsOpenAckMessage
} from "./types.js";
import {
  DEFAULT_HEARTBEAT_INTERVAL_MS,
  DEFAULT_REGISTER_PATH,
  DEFAULT_STREAM_OPEN_TIMEOUT_MS,
  assertValidClientId,
  clampWebSocketCloseReason,
  decodeBinaryFrame,
  decodeControlMessage,
  filterHttpRequestHeaders,
  filterHttpResponseHeaders,
  filterWebSocketRequestHeaders,
  generateClientId,
  normalizeRegisterPath,
  normalizeWebSocketCloseCode,
  sendBinaryMessage,
  sendControlMessage,
  setResponseHeaders,
  splitTunnelRequest,
  writeHttpError,
  writeJson,
  writeRawUpgradeError
} from "./protocol.js";

const SELECTED_PROTOCOL = Symbol("selectedProtocol");

interface HttpStreamState {
  kind: "http";
  response: ServerResponse;
  completed: boolean;
  responseStarted: boolean;
}

interface PendingWsStreamState {
  kind: "ws-pending";
  request: IncomingMessage;
  socket: Socket;
  head: Buffer;
  timeout: NodeJS.Timeout;
  releaseSocketListeners: () => void;
}

interface OpenWsStreamState {
  kind: "ws-open";
  socket: WebSocket;
  closeSent: boolean;
}

type WsStreamState = PendingWsStreamState | OpenWsStreamState;

interface ClientSession {
  clientId: string;
  socket: WebSocket;
  nextStreamId: number;
  isAlive: boolean;
  registered: boolean;
  heartbeatTimer?: NodeJS.Timeout;
  registrationTimer?: NodeJS.Timeout;
  httpStreams: Map<number, HttpStreamState>;
  wsStreams: Map<number, WsStreamState>;
}

type RequestWithProtocol = IncomingMessage & { [SELECTED_PROTOCOL]?: string };

export class TunnelServer extends EventEmitter {
  private readonly httpServer: HttpServer;
  private readonly controlWss: WebSocketServer;
  private readonly externalWss: WebSocketServer;
  private readonly clients = new Map<string, ClientSession>();
  private readonly options: Required<
    Pick<TunnelServerOptions, "host" | "port" | "registerPath" | "heartbeatIntervalMs" | "streamOpenTimeoutMs">
  > &
    Pick<TunnelServerOptions, "authToken">;
  private started = false;
  private stopping = false;

  constructor(options: TunnelServerOptions) {
    super();

    this.options = {
      host: options.host ?? "0.0.0.0",
      port: options.port,
      authToken: options.authToken,
      registerPath: normalizeRegisterPath(options.registerPath ?? DEFAULT_REGISTER_PATH),
      heartbeatIntervalMs: options.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS,
      streamOpenTimeoutMs: options.streamOpenTimeoutMs ?? DEFAULT_STREAM_OPEN_TIMEOUT_MS
    };

    this.httpServer = createServer(this.handleHttpRequest.bind(this));
    this.httpServer.on("upgrade", this.handleUpgrade.bind(this));

    this.controlWss = new WebSocketServer({
      noServer: true,
      clientTracking: false,
      perMessageDeflate: false
    });
    this.controlWss.on("connection", this.handleControlConnection.bind(this));

    this.externalWss = new WebSocketServer({
      noServer: true,
      clientTracking: false,
      perMessageDeflate: false,
      handleProtocols: (protocols, request) => {
        const chosen = (request as RequestWithProtocol)[SELECTED_PROTOCOL];
        if (!chosen) {
          return false;
        }

        return protocols.has(chosen) ? chosen : false;
      }
    });
  }

  async start(): Promise<TunnelServerListeningAddress> {
    if (this.started) {
      return this.getListeningAddress();
    }

    await new Promise<void>((resolve, reject) => {
      this.httpServer.once("error", reject);
      this.httpServer.listen(this.options.port, this.options.host, () => {
        this.httpServer.off("error", reject);
        resolve();
      });
    });

    this.started = true;
    this.stopping = false;
    return this.getListeningAddress();
  }

  async stop(): Promise<void> {
    if (!this.started || this.stopping) {
      return;
    }

    this.stopping = true;

    for (const client of this.clients.values()) {
      if (client.socket.readyState === WebSocket.OPEN || client.socket.readyState === WebSocket.CONNECTING) {
        client.socket.close(1001, "Tunnel server shutting down.");
      }
      this.destroyClientSession(client, "Tunnel server shutting down.");
    }

    await new Promise<void>((resolve, reject) => {
      this.httpServer.close((error) => {
        if (error) {
          reject(error);
          return;
        }

        resolve();
      });

      this.httpServer.closeIdleConnections?.();
      this.httpServer.closeAllConnections?.();
    });

    this.controlWss.close();
    this.externalWss.close();
    this.started = false;
    this.stopping = false;
  }

  listClients(): string[] {
    return [...this.clients.keys()];
  }

  private getListeningAddress(): TunnelServerListeningAddress {
    const address = this.httpServer.address();
    if (!address || typeof address === "string") {
      throw new Error("Tunnel server is not listening on a TCP socket.");
    }

    return address;
  }

  private handleHttpRequest(request: IncomingMessage, response: ServerResponse): void {
    const target = splitTunnelRequest(request.url ?? "/");
    if (target.kind === "health") {
      writeJson(response, 200, { ok: true, clients: this.clients.size });
      return;
    }

    if (target.kind !== "client") {
      writeHttpError(response, 404, "Unknown tunnel path.");
      return;
    }

    const client = this.clients.get(target.clientId);
    if (!client) {
      writeHttpError(response, 404, `Unknown tunnel client '${target.clientId}'.`);
      return;
    }

    const streamId = client.nextStreamId++;
    const stream: HttpStreamState = {
      kind: "http",
      response,
      completed: false,
      responseStarted: false
    };
    client.httpStreams.set(streamId, stream);

    const fail = (message: string, statusCode = 502): void => {
      if (stream.completed) {
        return;
      }

      stream.completed = true;
      client.httpStreams.delete(streamId);
      writeHttpError(response, statusCode, message);
    };

    try {
      sendControlMessage(client.socket, {
        type: "http_request_start",
        streamId,
        method: request.method ?? "GET",
        path: target.path,
        query: target.query,
        headers: filterHttpRequestHeaders(request.headers),
        forwardedFor: request.socket.remoteAddress,
        forwardedProto: request.socket instanceof TLSSocket && request.socket.encrypted ? "https" : "http",
        forwardedHost: request.headers.host
      });
    } catch (error) {
      fail(error instanceof Error ? error.message : "Failed to reach tunnel client.");
      return;
    }

    request.on("data", (chunk: Buffer) => {
      if (stream.completed) {
        return;
      }

      try {
        sendBinaryMessage(client.socket, BinaryMessageType.HttpRequestBody, streamId, Buffer.from(chunk));
      } catch (error) {
        fail(error instanceof Error ? error.message : "Failed to stream request body.");
      }
    });

    request.on("end", () => {
      if (stream.completed) {
        return;
      }

      try {
        sendControlMessage(client.socket, { type: "http_request_end", streamId });
      } catch (error) {
        fail(error instanceof Error ? error.message : "Failed to finalize request body.");
      }
    });

    request.on("aborted", () => {
      this.abortServerHttpStream(client, streamId, "External HTTP request aborted.");
    });

    response.on("close", () => {
      if (!stream.completed) {
        this.abortServerHttpStream(client, streamId, "External HTTP response closed.");
      }
    });
  }

  private handleUpgrade(request: IncomingMessage, socket: Socket, head: Buffer): void {
    const pathname = new URL(request.url ?? "/", "http://127.0.0.1").pathname;

    if (pathname === this.options.registerPath) {
      this.controlWss.handleUpgrade(request, socket, head, (webSocket, upgradedRequest) => {
        this.controlWss.emit("connection", webSocket, upgradedRequest);
      });
      return;
    }

    const target = splitTunnelRequest(request.url ?? "/");
    if (target.kind !== "client") {
      writeRawUpgradeError(socket, 404, "Unknown tunnel path.");
      return;
    }

    const client = this.clients.get(target.clientId);
    if (!client) {
      writeRawUpgradeError(socket, 404, `Unknown tunnel client '${target.clientId}'.`);
      return;
    }

    const streamId = client.nextStreamId++;
    const abortPending = (): void => {
      this.abortServerWsStream(client, streamId, "External WebSocket closed before tunnel opened.");
    };

    const pending: PendingWsStreamState = {
      kind: "ws-pending",
      request,
      socket,
      head: Buffer.from(head),
      timeout: setTimeout(() => {
        if (client.wsStreams.get(streamId)?.kind !== "ws-pending") {
          return;
        }

        client.wsStreams.delete(streamId);
        pending.releaseSocketListeners();
        writeRawUpgradeError(socket, 504, "Tunnel client timed out while opening WebSocket.");
        this.sendBestEffortControl(client, { type: "stream_abort", streamId, reason: "WebSocket open timed out." });
      }, this.options.streamOpenTimeoutMs),
      releaseSocketListeners: () => {
        socket.off("close", abortPending);
        socket.off("error", abortPending);
      }
    };

    socket.once("close", abortPending);
    socket.once("error", abortPending);
    client.wsStreams.set(streamId, pending);

    try {
      sendControlMessage(client.socket, {
        type: "ws_open",
        streamId,
        path: target.path,
        query: target.query,
        headers: filterWebSocketRequestHeaders(request.headers),
        protocols: this.parseProtocols(request.headers["sec-websocket-protocol"]),
        forwardedFor: request.socket.remoteAddress,
        forwardedProto: request.socket instanceof TLSSocket && request.socket.encrypted ? "https" : "http",
        forwardedHost: request.headers.host
      });
    } catch (error) {
      clearTimeout(pending.timeout);
      pending.releaseSocketListeners();
      client.wsStreams.delete(streamId);
      writeRawUpgradeError(
        socket,
        502,
        error instanceof Error ? error.message : "Failed to reach tunnel client for WebSocket."
      );
    }
  }

  private handleControlConnection(socket: WebSocket): void {
    const client: ClientSession = {
      clientId: "",
      socket,
      nextStreamId: 1,
      isAlive: true,
      registered: false,
      httpStreams: new Map(),
      wsStreams: new Map()
    };

    client.registrationTimer = setTimeout(() => {
      if (!client.registered) {
        this.sendBestEffortControl(client, {
          type: "registration_error",
          message: "Tunnel client did not register in time."
        });
        socket.close(1008, "Registration timeout");
      }
    }, this.options.streamOpenTimeoutMs);

    socket.on("pong", () => {
      client.isAlive = true;
    });

    socket.on("message", (payload, isBinary) => {
      try {
        if (isBinary) {
          this.handleControlBinary(client, Buffer.from(payload as Buffer));
          return;
        }

        this.handleControlJson(client, decodeControlMessage(Buffer.from(payload as Buffer)));
      } catch (error) {
        this.sendBestEffortControl(client, {
          type: "registration_error",
          message: error instanceof Error ? error.message : "Malformed control message."
        });
        socket.close(1008, "Malformed control message");
      }
    });

    socket.on("close", () => {
      this.destroyClientSession(client, "Tunnel client disconnected.");
    });

    socket.on("error", () => {
      this.destroyClientSession(client, "Tunnel client socket errored.");
    });
  }

  private handleControlJson(client: ClientSession, message: ControlMessage): void {
    if (!client.registered) {
      if (message.type !== "register") {
        throw new Error("First control message must be a register request.");
      }

      if (this.options.authToken && message.token !== this.options.authToken) {
        sendControlMessage(client.socket, {
          type: "registration_error",
          message: "Tunnel authentication failed."
        });
        client.socket.close(1008, "Authentication failed");
        return;
      }

      const clientId = message.requestedId ?? generateClientId();
      assertValidClientId(clientId);

      const existing = this.clients.get(clientId);
      if (existing) {
        sendControlMessage(client.socket, {
          type: "registration_error",
          message: `Tunnel client '${clientId}' is already connected.`
        });
        client.socket.close(1008, "Client ID already in use");
        return;
      }

      client.clientId = clientId;
      client.registered = true;
      client.registrationTimer && clearTimeout(client.registrationTimer);
      client.registrationTimer = undefined;
      this.clients.set(clientId, client);
      client.heartbeatTimer = setInterval(() => {
        if (!client.isAlive) {
          client.socket.terminate();
          return;
        }

        client.isAlive = false;
        client.socket.ping();
      }, this.options.heartbeatIntervalMs);

      sendControlMessage(client.socket, {
        type: "registered",
        clientId
      });
      this.emit("clientRegistered", { clientId });
      return;
    }

    switch (message.type) {
      case "http_response_start":
        this.handleHttpResponseStart(client, message);
        break;
      case "http_response_end":
        this.handleHttpResponseEnd(client, message.streamId);
        break;
      case "ws_open_ack":
        this.handleWsOpenAck(client, message);
        break;
      case "ws_close":
        this.handleClientWsClose(client, message.streamId, message.code, message.reason);
        break;
      case "stream_abort":
        this.abortClientOwnedStream(client, message.streamId, message.reason ?? "Tunnel client aborted stream.");
        break;
      case "stream_error":
        this.handleStreamError(client, message);
        break;
      default:
        throw new Error(`Unexpected control message type '${message.type}' from registered tunnel client.`);
    }
  }

  private handleControlBinary(client: ClientSession, payload: Buffer): void {
    if (!client.registered) {
      throw new Error("Tunnel client sent binary data before registering.");
    }

    const frame = decodeBinaryFrame(payload);
    switch (frame.type) {
      case BinaryMessageType.HttpResponseBody:
        this.handleHttpResponseChunk(client, frame.streamId, frame.payload);
        break;
      case BinaryMessageType.WsBinary:
      case BinaryMessageType.WsText:
        this.handleClientWsFrame(client, frame.streamId, frame.type, frame.payload);
        break;
      default:
        throw new Error(`Unexpected binary frame type '${frame.type}' from tunnel client.`);
    }
  }

  private handleHttpResponseStart(client: ClientSession, message: HttpResponseStartMessage): void {
    const stream = client.httpStreams.get(message.streamId);
    if (!stream || stream.completed) {
      return;
    }

    if (stream.responseStarted) {
      return;
    }

    stream.responseStarted = true;
    const headers = filterHttpResponseHeaders(message.headers);
    setResponseHeaders(stream.response, headers);
    stream.response.statusCode = message.statusCode;
    if (message.statusMessage) {
      stream.response.statusMessage = message.statusMessage;
    }
    stream.response.flushHeaders();
  }

  private handleHttpResponseChunk(client: ClientSession, streamId: number, payload: Buffer): void {
    const stream = client.httpStreams.get(streamId);
    if (!stream || stream.completed || stream.response.destroyed) {
      return;
    }

    if (!stream.responseStarted) {
      stream.responseStarted = true;
      stream.response.flushHeaders();
    }

    stream.response.write(payload);
  }

  private handleHttpResponseEnd(client: ClientSession, streamId: number): void {
    const stream = client.httpStreams.get(streamId);
    if (!stream || stream.completed) {
      return;
    }

    stream.completed = true;
    client.httpStreams.delete(streamId);
    stream.response.end();
  }

  private handleWsOpenAck(client: ClientSession, message: WsOpenAckMessage): void {
    const stream = client.wsStreams.get(message.streamId);
    if (!stream || stream.kind !== "ws-pending") {
      return;
    }

    clearTimeout(stream.timeout);
    stream.releaseSocketListeners();

    try {
      (stream.request as RequestWithProtocol)[SELECTED_PROTOCOL] = message.protocol;
      this.externalWss.handleUpgrade(stream.request, stream.socket, stream.head, (webSocket, request) => {
        const opened: OpenWsStreamState = {
          kind: "ws-open",
          socket: webSocket,
          closeSent: false
        };

        client.wsStreams.set(message.streamId, opened);
        this.attachExternalWebSocket(client, message.streamId, opened);
        this.externalWss.emit("connection", webSocket, request);
      });
    } catch (error) {
      client.wsStreams.delete(message.streamId);
      writeRawUpgradeError(
        stream.socket,
        502,
        error instanceof Error ? error.message : "Failed to upgrade public WebSocket."
      );
    }
  }

  private handleClientWsFrame(
    client: ClientSession,
    streamId: number,
    frameType: BinaryMessageType.WsText | BinaryMessageType.WsBinary,
    payload: Buffer
  ): void {
    const stream = client.wsStreams.get(streamId);
    if (!stream || stream.kind !== "ws-open" || stream.socket.readyState !== WebSocket.OPEN) {
      return;
    }

    if (frameType === BinaryMessageType.WsBinary) {
      stream.socket.send(payload, { binary: true });
      return;
    }

    stream.socket.send(payload.toString("utf8"), { binary: false });
  }

  private handleClientWsClose(client: ClientSession, streamId: number, code: number, reason: string): void {
    const stream = client.wsStreams.get(streamId);
    if (!stream) {
      return;
    }

    if (stream.kind === "ws-pending") {
      clearTimeout(stream.timeout);
      stream.releaseSocketListeners();
      client.wsStreams.delete(streamId);
      writeRawUpgradeError(stream.socket, 502, reason || "Tunnel client rejected WebSocket.");
      return;
    }

    if (stream.socket.readyState === WebSocket.OPEN || stream.socket.readyState === WebSocket.CONNECTING) {
      stream.closeSent = true;
      stream.socket.close(normalizeWebSocketCloseCode(code), clampWebSocketCloseReason(reason));
    }
  }

  private handleStreamError(client: ClientSession, message: StreamErrorMessage): void {
    const httpStream = client.httpStreams.get(message.streamId);
    if (httpStream && !httpStream.completed) {
      httpStream.completed = true;
      client.httpStreams.delete(message.streamId);
      writeHttpError(httpStream.response, message.statusCode ?? 502, message.message);
      return;
    }

    const wsStream = client.wsStreams.get(message.streamId);
    if (!wsStream) {
      return;
    }

    if (wsStream.kind === "ws-pending") {
      clearTimeout(wsStream.timeout);
      wsStream.releaseSocketListeners();
      client.wsStreams.delete(message.streamId);
      writeRawUpgradeError(wsStream.socket, message.statusCode ?? 502, message.message);
      return;
    }

    if (wsStream.socket.readyState === WebSocket.OPEN || wsStream.socket.readyState === WebSocket.CONNECTING) {
      wsStream.closeSent = true;
      wsStream.socket.close(1011, clampWebSocketCloseReason(message.message));
    }
  }

  private attachExternalWebSocket(client: ClientSession, streamId: number, stream: OpenWsStreamState): void {
    stream.socket.on("message", (payload, isBinary) => {
      if (client.socket.readyState !== WebSocket.OPEN) {
        return;
      }

      sendBinaryMessage(
        client.socket,
        isBinary ? BinaryMessageType.WsBinary : BinaryMessageType.WsText,
        streamId,
        Buffer.from(payload as Buffer)
      );
    });

    stream.socket.on("close", (code, reason) => {
      const current = client.wsStreams.get(streamId);
      if (current?.kind === "ws-open") {
        client.wsStreams.delete(streamId);
      }

      if (!stream.closeSent && client.socket.readyState === WebSocket.OPEN) {
        sendControlMessage(client.socket, {
          type: "ws_close",
          streamId,
          code,
          reason: reason.toString("utf8")
        });
      }
    });

    stream.socket.on("error", () => {
      if (stream.socket.readyState === WebSocket.OPEN) {
        stream.socket.close(1011, "Public WebSocket errored.");
      }
    });
  }

  private abortServerHttpStream(client: ClientSession, streamId: number, reason: string): void {
    const stream = client.httpStreams.get(streamId);
    if (!stream || stream.completed) {
      return;
    }

    stream.completed = true;
    client.httpStreams.delete(streamId);
    if (!stream.response.destroyed) {
      stream.response.destroy();
    }
    this.sendBestEffortControl(client, { type: "stream_abort", streamId, reason });
  }

  private abortServerWsStream(client: ClientSession, streamId: number, reason: string): void {
    const stream = client.wsStreams.get(streamId);
    if (!stream) {
      return;
    }

    if (stream.kind === "ws-pending") {
      clearTimeout(stream.timeout);
      stream.releaseSocketListeners();
      client.wsStreams.delete(streamId);
      this.sendBestEffortControl(client, { type: "stream_abort", streamId, reason });
      if (!stream.socket.destroyed) {
        stream.socket.destroy();
      }
      return;
    }

    client.wsStreams.delete(streamId);
    stream.closeSent = true;
    if (stream.socket.readyState === WebSocket.OPEN || stream.socket.readyState === WebSocket.CONNECTING) {
      stream.socket.close(1011, clampWebSocketCloseReason(reason));
    }
    this.sendBestEffortControl(client, { type: "stream_abort", streamId, reason });
  }

  private abortClientOwnedStream(client: ClientSession, streamId: number, reason: string): void {
    if (client.httpStreams.has(streamId)) {
      const stream = client.httpStreams.get(streamId)!;
      stream.completed = true;
      client.httpStreams.delete(streamId);
      if (!stream.response.destroyed) {
        stream.response.destroy(new Error(reason));
      }
      return;
    }

    this.abortServerWsStream(client, streamId, reason);
  }

  private destroyClientSession(client: ClientSession, reason: string): void {
    if (client.heartbeatTimer) {
      clearInterval(client.heartbeatTimer);
      client.heartbeatTimer = undefined;
    }

    if (client.registrationTimer) {
      clearTimeout(client.registrationTimer);
      client.registrationTimer = undefined;
    }

    if (client.registered && this.clients.get(client.clientId) === client) {
      this.clients.delete(client.clientId);
      this.emit("clientDisconnected", { clientId: client.clientId, reason });
    }

    for (const [streamId, stream] of client.httpStreams) {
      stream.completed = true;
      client.httpStreams.delete(streamId);
      writeHttpError(stream.response, 502, reason);
    }

    for (const [streamId, stream] of client.wsStreams) {
      client.wsStreams.delete(streamId);
      if (stream.kind === "ws-pending") {
        clearTimeout(stream.timeout);
        stream.releaseSocketListeners();
        writeRawUpgradeError(stream.socket, 502, reason);
        continue;
      }

      stream.closeSent = true;
      if (stream.socket.readyState === WebSocket.OPEN || stream.socket.readyState === WebSocket.CONNECTING) {
        stream.socket.close(1011, clampWebSocketCloseReason(reason));
      }
    }
  }

  private parseProtocols(header: string | string[] | undefined): string[] {
    if (!header) {
      return [];
    }

    const raw = Array.isArray(header) ? header.join(",") : header;
    return raw
      .split(",")
      .map((value) => value.trim())
      .filter(Boolean);
  }

  private sendBestEffortControl(client: ClientSession, message: ControlMessage): void {
    if (client.socket.readyState !== WebSocket.OPEN) {
      return;
    }

    try {
      sendControlMessage(client.socket, message);
    } catch {
      // Ignore failures while tearing down streams.
    }
  }
}
