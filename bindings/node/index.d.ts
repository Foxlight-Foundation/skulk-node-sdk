export interface AppSurfaceOptions {
  appId: string;
  title?: string;
  scheme?: "http" | "https";
  host: string;
  port: number;
  path?: string;
}

export interface SkulkNodeStartOptions {
  mode?: "embedded" | "sidecar";
  sidecarUrl?: string;
  namespace?: string;
  bootstrapPeers?: string[];
  zenohListen?: string[];
  zenohConnect?: string[];
  multicastScouting?: boolean;
  listenPort?: number;
  apiEndpoints?: string[];
  openaiProxy?: boolean;
  openaiProxyPort?: number;
  appSurface?: AppSurfaceOptions;
}

export interface ScopedCallerContext {
  app_id?: string | null;
  subject_id?: string | null;
  tenant_id?: string | null;
  session_id?: string | null;
}

export interface CapabilityDescriptor {
  id: string;
  version: string;
  title: string;
  description: string;
  input_schema: Record<string, unknown>;
  output_schema?: Record<string, unknown> | null;
  io_mode?: "unary" | "server_streaming" | "client_streaming" | "bidirectional";
  input_chunk_schema?: Record<string, unknown> | null;
  output_chunk_schema?: Record<string, unknown> | null;
  annotations?: Record<string, unknown> | null;
}

export interface CapabilityCall {
  call_id: string;
  capability_id: string;
  version: string;
  descriptor_revision: string;
  caller_node: string;
  target_node: string;
  timeout_seconds: number;
  payload: Record<string, unknown>;
  caller_context?: ScopedCallerContext;
}

export interface CapabilityError {
  code: string;
  message: string;
}

export interface CapabilityResult<T = Record<string, unknown>> {
  call_id: string;
  ok: boolean;
  result?: T | null;
  error?: CapabilityError | null;
}

export interface CallCapabilityOptions {
  targetNode: string;
  capabilityId: string;
  version: string;
  descriptorRevision: string;
  payload: Record<string, unknown>;
  timeoutSeconds?: number;
  callerContext?: ScopedCallerContext;
}

export interface PeerInfo {
  nodeId: string;
  supportsProviderRpc: boolean;
  apiBaseUrl: string | null;
  capabilities: string[];
}

export interface InlineMediaAttachment {
  kind?: "inline";
  mediaType: string;
  data: Uint8Array | Buffer;
  codec?: string | null;
  sampleRate?: number | null;
  channels?: number | null;
  timestampSeconds?: number | null;
  durationSeconds?: number | null;
}

export interface BlobMediaAttachment {
  kind: "blob";
  blob_id: string;
  byte_size: number;
  sha256: string;
  media_type: string;
}

export type StreamMediaAttachment = InlineMediaAttachment | BlobMediaAttachment;

export interface StreamChunkInput {
  payload?: Record<string, unknown> | null;
  media?: StreamMediaAttachment | null;
}

export interface CapabilityStreamFrame {
  callId: string;
  direction: "provider_to_caller" | "caller_to_provider";
  sequence: number;
  kind: "started" | "chunk" | "completed" | "failed" | "cancelled";
  synthetic: boolean;
  payload: Record<string, unknown> | null;
  media: StreamMediaAttachment | null;
  error: CapabilityError | null;
}

export class CapabilityStream implements AsyncIterable<CapabilityStreamFrame> {
  readonly openResult: CapabilityResult;
  readonly hasInput: boolean;
  nextFrame(): Promise<CapabilityStreamFrame | null>;
  [Symbol.asyncIterator](): AsyncGenerator<CapabilityStreamFrame, void, unknown>;
  sendChunk(chunk?: StreamChunkInput): Promise<void>;
  complete(): Promise<void>;
  cancel(): Promise<void>;
}

export class CapabilityStreamContext {
  readonly call: CapabilityCall;
  isCancelled(): boolean;
  nextInput(): Promise<CapabilityStreamFrame | null>;
  inputs(): AsyncGenerator<CapabilityStreamFrame, void, unknown>;
  sendChunk(chunk?: StreamChunkInput): Promise<void>;
}

export function descriptorRevision(descriptor: CapabilityDescriptor): string;

export class SkulkNode {
  static start(options?: SkulkNodeStartOptions): Promise<SkulkNode>;
  nodeId(): string;
  localOpenAiBaseUrl(): string | null;
  zenohListenAddresses(): Promise<string[]>;
  zenohPeerCount(): Promise<number>;
  peers(): Promise<PeerInfo[]>;
  registerCapability(
    descriptor: CapabilityDescriptor,
    handler: (call: CapabilityCall) => Promise<Record<string, unknown>> | Record<string, unknown>
  ): Promise<string>;
  registerStreamCapability(
    descriptor: CapabilityDescriptor,
    handler: (
      ctx: CapabilityStreamContext
    ) => Promise<Record<string, unknown> | null | void> | Record<string, unknown> | null | void
  ): Promise<string>;
  openStream(options: CallCapabilityOptions): Promise<CapabilityStream>;
  describePeer(targetNode: string): Promise<CapabilityDescriptor[]>;
  callCapability<T = Record<string, unknown>>(
    options: CallCapabilityOptions
  ): Promise<CapabilityResult<T>>;
  listModels(): Promise<Record<string, unknown>>;
  chatCompletions(body: Record<string, unknown>): Promise<Record<string, unknown>>;
  embeddings(body: Record<string, unknown>): Promise<Record<string, unknown>>;
  shutdown(): Promise<void>;
}
