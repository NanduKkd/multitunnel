import { EventEmitter } from "node:events";
import { request as httpRequest, type ClientRequest, type IncomingMessage } from "node:http";
import { request as httpsRequest } from "node:https";
import WebSocket from "ws";
import {
  BinaryMessageType,
  type ControlMessage,
  type JsonHeaders,
  type StreamErrorMessage,
  type TunnelClientOptions
} from "./types.js";
import {
  DEFAULT_CONNECT_TIMEOUT_MS,
  DEFAULT_MAX_RECONNECT_DELAY_MS,
  DEFAULT_RECONNECT_DELAY_MS,
  DEFAULT_REGISTER_PATH,
  appendForwardedFor,
  assertValidClientId,
  buildRegisterWebSocketUrl,
  clampWebSocketCloseReason,
  decodeBinaryFrame,
  decodeControlMessage,
  filterHttpResponseHeaders,
  filterWebSocketRequestHeaders,
  normalizeHeaders,
  normalizeWebSocketCloseCode,
  sendBinaryMessage,
  sendControlMessage
} from "./protocol.js";

interface Deferred<T> {
  promise: Promise<T>;
  resolve(value: T): void;
  reject(error: unknown): void;
}

interface HttpLocalStreamState {
  kind: "http";
  request: ClientRequest;
  completed: boolean;
}

interface WsLocalStreamState {
  kind: "ws";
  socket: WebSocket;
  closeSent: boolean;
  opened: boolean;
  failureReported: boolean;
}

type LocalStreamState = HttpLocalStreamState | WsLocalStreamState;

export class TunnelClient extends EventEmitter {
  private readonly options: Required<
    Pick<
      TunnelClientOptions,
      | "localHost"
      | "localPort"
      | "localProtocol"
      | "registerPath"
      | "connectTimeoutMs"
      | "autoReconnect"
      | "reconnectDelayMs"
      | "maxReconnectDelayMs"
      | "serverUrl"
    >
  > &
    Pick<TunnelClientOptions, "requestedId" | "authToken">;
  private controlSocket?: WebSocket;
  private clientId?: string;
  private readonly streams = new Map<number, LocalStreamState>();
  private started = false;
  private stopped = false;
  private reconnectTimer?: NodeJS.Timeout;
  private reconnectDelayMs: number;
  private initialStart?: Deferred<string>;
  private connectionGeneration = 0;

  constructor(options: TunnelClientOptions) {
    super();

    if (options.requestedId) {
      assertValidClientId(options.requestedId);
    }

    this.options = {
      serverUrl: options.serverUrl,
      localPort: options.localPort,
      localHost: options.localHost ?? "127.0.0.1",
      localProtocol: options.localProtocol ?? "http",
      requestedId: options.requestedId,
      authToken: options.authToken,
      registerPath: options.registerPath ?? DEFAULT_REGISTER_PATH,
      connectTimeoutMs: options.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS,
      autoReconnect: options.autoReconnect ?? false,
      reconnectDelayMs: options.reconnectDelayMs ?? DEFAULT_RECONNECT_DELAY_MS,
      maxReconnectDelayMs: options.maxReconnectDelayMs ?? DEFAULT_MAX_RECONNECT_DELAY_MS
    };
    this.reconnectDelayMs = this.options.reconnectDelayMs;
  }

  async start(): Promise<string> {
    if (this.started && this.clientId) {
      return this.clientId;
    }

    this.started = true;
    this.stopped = false;

    if (!this.initialStart) {
      this.initialStart = this.createDeferred<string>();
    }

    this.openControlSocket();
    return this.initialStart.promise;
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.started = false;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = undefined;
    }

    this.abortAllStreams("Tunnel client shutting down.");

    if (!this.controlSocket) {
      return;
    }

    const socket = this.controlSocket;
    this.controlSocket = undefined;

    if (socket.readyState === WebSocket.CLOSED) {
      return;
    }

    await new Promise<void>((resolve) => {
      socket.once("close", () => resolve());
      if (socket.readyState === WebSocket.CLOSING) {
        return;
      }

      socket.close(1000, "Tunnel client stopped");
    });
  }

  getClientId(): string | undefined {
    return this.clientId;
  }

  private openControlSocket(): void {
    if (this.stopped) {
      return;
    }

    if (this.controlSocket && this.controlSocket.readyState === WebSocket.OPEN) {
      return;
    }

    const generation = ++this.connectionGeneration;
    const socket = new WebSocket(buildRegisterWebSocketUrl(this.options.serverUrl, this.options.registerPath), {
      handshakeTimeout: this.options.connectTimeoutMs,
      perMessageDeflate: false
    });

    this.controlSocket = socket;

    socket.on("open", () => {
      this.reconnectDelayMs = this.options.reconnectDelayMs;
      sendControlMessage(socket, {
        type: "register",
        requestedId: this.options.requestedId,
        token: this.options.authToken
      });
    });

    socket.on("message", (payload, isBinary) => {
      try {
        if (isBinary) {
          this.handleBinaryFrame(Buffer.from(payload as Buffer));
          return;
        }

        this.handleControlMessage(decodeControlMessage(Buffer.from(payload as Buffer)));
      } catch (error) {
        this.emit("error", error);
        socket.close(1008, "Malformed server frame");
      }
    });

    socket.on("close", (_code, reason) => {
      if (this.controlSocket === socket) {
        this.controlSocket = undefined;
      }

      this.abortAllStreams(`Tunnel server disconnected: ${reason.toString("utf8") || "no reason provided"}`);
      this.emit("disconnected", { reason: reason.toString("utf8") });

      if (!this.stopped && this.options.autoReconnect && generation === this.connectionGeneration) {
        this.scheduleReconnect();
        return;
      }

      if (!this.clientId && this.initialStart) {
        this.initialStart.reject(new Error("Tunnel client disconnected before registering."));
        this.initialStart = undefined;
      }
    });

    socket.on("error", (error) => {
      this.emit("error", error);

      if (!this.clientId && this.initialStart && !this.options.autoReconnect) {
        this.initialStart.reject(error);
        this.initialStart = undefined;
      }
    });
  }

  private scheduleReconnect(): void {
    if (this.reconnectTimer || this.stopped) {
      return;
    }

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      this.openControlSocket();
    }, this.reconnectDelayMs);

    this.reconnectDelayMs = Math.min(this.reconnectDelayMs * 2, this.options.maxReconnectDelayMs);
  }

  private handleControlMessage(message: ControlMessage): void {
    switch (message.type) {
      case "registered":
        this.clientId = message.clientId;
        if (this.initialStart) {
          this.initialStart.resolve(message.clientId);
          this.initialStart = undefined;
        }
        this.emit("registered", { clientId: message.clientId });
        return;
      case "registration_error":
        if (this.initialStart) {
          this.initialStart.reject(new Error(message.message));
          this.initialStart = undefined;
        }
        this.controlSocket?.close(1008, message.message);
        return;
      case "http_request_start":
        this.openLocalHttpRequest(message.streamId, message.method, message.path, message.query, message.headers, {
          forwardedFor: message.forwardedFor,
          forwardedHost: message.forwardedHost,
          forwardedProto: message.forwardedProto
        });
        return;
      case "http_request_end":
        this.finishLocalHttpRequest(message.streamId);
        return;
      case "ws_open":
        this.openLocalWebSocket(message.streamId, message.path, message.query, message.headers, message.protocols, {
          forwardedFor: message.forwardedFor,
          forwardedHost: message.forwardedHost,
          forwardedProto: message.forwardedProto
        });
        return;
      case "ws_close":
        this.closeLocalWebSocket(message.streamId, message.code, message.reason);
        return;
      case "stream_abort":
        this.abortLocalStream(message.streamId, message.reason ?? "Tunnel server aborted stream.");
        return;
      case "stream_error":
        this.handleRemoteStreamError(message);
        return;
      default:
        throw new Error(`Unexpected server control message '${message.type}'.`);
    }
  }

  private handleBinaryFrame(payload: Buffer): void {
    const frame = decodeBinaryFrame(payload);
    switch (frame.type) {
      case BinaryMessageType.HttpRequestBody:
        this.writeHttpRequestChunk(frame.streamId, frame.payload);
        return;
      case BinaryMessageType.WsBinary:
      case BinaryMessageType.WsText:
        this.writeWebSocketFrame(frame.streamId, frame.type, frame.payload);
        return;
      default:
        throw new Error(`Unexpected binary frame '${frame.type}' from tunnel server.`);
    }
  }

  private openLocalHttpRequest(
    streamId: number,
    method: string,
    path: string,
    query: string,
    rawHeaders: JsonHeaders,
    forwarded: {
      forwardedFor?: string;
      forwardedHost?: string;
      forwardedProto: string;
    }
  ): void {
    const requestFn = this.options.localProtocol === "https" ? httpsRequest : httpRequest;
    const headers = this.buildForwardedHeaders(rawHeaders, forwarded);
    headers.host = `${this.options.localHost}:${this.options.localPort}`;

    const request = requestFn({
      protocol: `${this.options.localProtocol}:`,
      hostname: this.options.localHost,
      port: this.options.localPort,
      method,
      path: `${path}${query}`,
      headers
    });

    const stream: HttpLocalStreamState = {
      kind: "http",
      request,
      completed: false
    };
    this.streams.set(streamId, stream);

    request.on("response", (response) => {
      this.handleLocalHttpResponse(streamId, response);
    });

    request.on("error", (error) => {
      this.sendStreamError(streamId, error.message, 502);
      this.streams.delete(streamId);
    });
  }

  private handleLocalHttpResponse(streamId: number, response: IncomingMessage): void {
    this.sendControl({
      type: "http_response_start",
      streamId,
      statusCode: response.statusCode ?? 502,
      statusMessage: response.statusMessage ?? "",
      headers: filterHttpResponseHeaders(normalizeHeaders(response.headers))
    });

    response.on("data", (chunk: Buffer) => {
      this.sendBinary(BinaryMessageType.HttpResponseBody, streamId, Buffer.from(chunk));
    });

    response.on("end", () => {
      this.sendControl({ type: "http_response_end", streamId });
      this.streams.delete(streamId);
    });

    response.on("error", (error) => {
      this.sendStreamError(streamId, error.message, 502);
      this.streams.delete(streamId);
    });
  }

  private writeHttpRequestChunk(streamId: number, payload: Buffer): void {
    const stream = this.streams.get(streamId);
    if (!stream || stream.kind !== "http" || stream.completed) {
      return;
    }

    stream.request.write(payload);
  }

  private finishLocalHttpRequest(streamId: number): void {
    const stream = this.streams.get(streamId);
    if (!stream || stream.kind !== "http" || stream.completed) {
      return;
    }

    stream.request.end();
  }

  private openLocalWebSocket(
    streamId: number,
    path: string,
    query: string,
    rawHeaders: JsonHeaders,
    protocols: string[],
    forwarded: {
      forwardedFor?: string;
      forwardedHost?: string;
      forwardedProto: string;
    }
  ): void {
    const url = new URL(`${path}${query}`, `${this.options.localProtocol}://${this.options.localHost}:${this.options.localPort}`);
    url.protocol = this.options.localProtocol === "https" ? "wss:" : "ws:";

    const headers = filterWebSocketRequestHeaders(this.buildForwardedHeaders(rawHeaders, forwarded));
    headers.host = `${this.options.localHost}:${this.options.localPort}`;
    const socket = new WebSocket(url, protocols.length > 0 ? protocols : undefined, {
      headers,
      handshakeTimeout: this.options.connectTimeoutMs,
      perMessageDeflate: false
    });

    const stream: WsLocalStreamState = {
      kind: "ws",
      socket,
      closeSent: false,
      opened: false,
      failureReported: false
    };
    this.streams.set(streamId, stream);

    socket.on("open", () => {
      stream.opened = true;
      this.sendControl({
        type: "ws_open_ack",
        streamId,
        protocol: socket.protocol || undefined
      });
    });

    socket.on("message", (payload, isBinary) => {
      this.sendBinary(
        isBinary ? BinaryMessageType.WsBinary : BinaryMessageType.WsText,
        streamId,
        Buffer.from(payload as Buffer)
      );
    });

    socket.on("close", (code, reason) => {
      this.streams.delete(streamId);
      if (stream.failureReported) {
        return;
      }

      if (!stream.closeSent) {
        if (!stream.opened) {
          stream.failureReported = true;
          this.sendStreamError(streamId, "Local WebSocket closed before the handshake completed.", 502);
          return;
        }

        this.sendControl({
          type: "ws_close",
          streamId,
          code,
          reason: reason.toString("utf8")
        });
      }
    });

    socket.on("error", (error) => {
      if (socket.readyState === WebSocket.CONNECTING) {
        stream.failureReported = true;
        this.sendStreamError(streamId, error.message, 502);
        this.streams.delete(streamId);
        return;
      }

      if (socket.readyState === WebSocket.OPEN) {
        stream.closeSent = true;
        socket.close(1011, "Local WebSocket errored.");
      }
    });
  }

  private writeWebSocketFrame(
    streamId: number,
    frameType: BinaryMessageType.WsText | BinaryMessageType.WsBinary,
    payload: Buffer
  ): void {
    const stream = this.streams.get(streamId);
    if (!stream || stream.kind !== "ws" || stream.socket.readyState !== WebSocket.OPEN) {
      return;
    }

    if (frameType === BinaryMessageType.WsBinary) {
      stream.socket.send(payload, { binary: true });
      return;
    }

    stream.socket.send(payload.toString("utf8"), { binary: false });
  }

  private closeLocalWebSocket(streamId: number, code: number, reason: string): void {
    const stream = this.streams.get(streamId);
    if (!stream || stream.kind !== "ws") {
      return;
    }

    stream.closeSent = true;
    stream.socket.close(normalizeWebSocketCloseCode(code), clampWebSocketCloseReason(reason));
  }

  private abortLocalStream(streamId: number, reason: string): void {
    const stream = this.streams.get(streamId);
    if (!stream) {
      return;
    }

    this.streams.delete(streamId);

    if (stream.kind === "http") {
      stream.completed = true;
      stream.request.destroy(new Error(reason));
      return;
    }

    stream.closeSent = true;
    if (stream.socket.readyState === WebSocket.OPEN || stream.socket.readyState === WebSocket.CONNECTING) {
      stream.socket.close(1011, clampWebSocketCloseReason(reason));
    }
  }

  private handleRemoteStreamError(message: StreamErrorMessage): void {
    this.abortLocalStream(message.streamId, message.message);
  }

  private abortAllStreams(reason: string): void {
    for (const streamId of [...this.streams.keys()]) {
      this.abortLocalStream(streamId, reason);
    }
  }

  private buildForwardedHeaders(
    rawHeaders: JsonHeaders,
    forwarded: {
      forwardedFor?: string;
      forwardedHost?: string;
      forwardedProto: string;
    }
  ): Record<string, string | string[]> {
    const headers = { ...normalizeHeaders(rawHeaders) } as Record<string, string | string[]>;

    const forwardedFor = appendForwardedFor(headers["x-forwarded-for"], forwarded.forwardedFor);
    if (forwardedFor) {
      headers["x-forwarded-for"] = forwardedFor;
    }
    headers["x-forwarded-proto"] = forwarded.forwardedProto;
    if (forwarded.forwardedHost) {
      headers["x-forwarded-host"] = forwarded.forwardedHost;
    }
    if (this.clientId) {
      headers["x-tunnel-client-id"] = this.clientId;
    }

    return headers;
  }

  private sendControl(message: ControlMessage): void {
    if (!this.controlSocket || this.controlSocket.readyState !== WebSocket.OPEN) {
      return;
    }

    sendControlMessage(this.controlSocket, message);
  }

  private sendBinary(type: BinaryMessageType, streamId: number, payload: Buffer): void {
    if (!this.controlSocket || this.controlSocket.readyState !== WebSocket.OPEN) {
      return;
    }

    sendBinaryMessage(this.controlSocket, type, streamId, payload);
  }

  private sendStreamError(streamId: number, message: string, statusCode = 502): void {
    this.sendControl({
      type: "stream_error",
      streamId,
      message,
      statusCode
    });
  }

  private createDeferred<T>(): Deferred<T> {
    let resolve!: (value: T) => void;
    let reject!: (error: unknown) => void;

    const promise = new Promise<T>((promiseResolve, promiseReject) => {
      resolve = promiseResolve;
      reject = promiseReject;
    });

    return { promise, resolve, reject };
  }
}
