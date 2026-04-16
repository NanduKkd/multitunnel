import type { IncomingHttpHeaders, OutgoingHttpHeaders } from "node:http";

export type HeaderValue = string | string[] | undefined;
export type JsonHeaders = Record<string, HeaderValue>;

export interface RegisterMessage {
  type: "register";
  requestedId?: string;
  token?: string;
}

export interface RegisteredMessage {
  type: "registered";
  clientId: string;
}

export interface RegistrationErrorMessage {
  type: "registration_error";
  message: string;
}

export interface HttpRequestStartMessage {
  type: "http_request_start";
  streamId: number;
  method: string;
  path: string;
  query: string;
  headers: JsonHeaders;
  forwardedFor?: string;
  forwardedProto: string;
  forwardedHost?: string;
}

export interface HttpRequestEndMessage {
  type: "http_request_end";
  streamId: number;
}

export interface HttpResponseStartMessage {
  type: "http_response_start";
  streamId: number;
  statusCode: number;
  statusMessage: string;
  headers: JsonHeaders;
}

export interface HttpResponseEndMessage {
  type: "http_response_end";
  streamId: number;
}

export interface WsOpenMessage {
  type: "ws_open";
  streamId: number;
  path: string;
  query: string;
  headers: JsonHeaders;
  protocols: string[];
  forwardedFor?: string;
  forwardedProto: string;
  forwardedHost?: string;
}

export interface WsOpenAckMessage {
  type: "ws_open_ack";
  streamId: number;
  protocol?: string;
}

export interface WsCloseMessage {
  type: "ws_close";
  streamId: number;
  code: number;
  reason: string;
}

export interface StreamAbortMessage {
  type: "stream_abort";
  streamId: number;
  reason?: string;
}

export interface StreamErrorMessage {
  type: "stream_error";
  streamId: number;
  message: string;
  statusCode?: number;
}

export type ControlMessage =
  | RegisterMessage
  | RegisteredMessage
  | RegistrationErrorMessage
  | HttpRequestStartMessage
  | HttpRequestEndMessage
  | HttpResponseStartMessage
  | HttpResponseEndMessage
  | WsOpenMessage
  | WsOpenAckMessage
  | WsCloseMessage
  | StreamAbortMessage
  | StreamErrorMessage;

export enum BinaryMessageType {
  HttpRequestBody = 1,
  HttpResponseBody = 2,
  WsText = 3,
  WsBinary = 4
}

export interface BinaryFrame {
  streamId: number;
  type: BinaryMessageType;
  payload: Buffer;
}

export interface TunnelServerOptions {
  host?: string;
  port: number;
  authToken?: string;
  registerPath?: string;
  heartbeatIntervalMs?: number;
  streamOpenTimeoutMs?: number;
}

export interface TunnelClientOptions {
  serverUrl: string;
  localPort: number;
  localHost?: string;
  requestedId?: string;
  authToken?: string;
  registerPath?: string;
  localProtocol?: "http" | "https";
  connectTimeoutMs?: number;
  autoReconnect?: boolean;
  reconnectDelayMs?: number;
  maxReconnectDelayMs?: number;
}

export interface TunnelClientRegisteredEvent {
  clientId: string;
}

export interface TunnelServerListeningAddress {
  address: string;
  family: string;
  port: number;
}

export interface LocalHttpRequestContext {
  method: string;
  path: string;
  query: string;
  headers: IncomingHttpHeaders;
}

export interface LocalHttpResponseContext {
  statusCode: number;
  statusMessage: string;
  headers: OutgoingHttpHeaders;
}
