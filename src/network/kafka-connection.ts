import { createConnection, isIP, type Socket } from 'node:net';
import { connect as connectTls, type ConnectionOptions as TlsConnectionOptions } from 'node:tls';
import { performance } from 'node:perf_hooks';
import { debuglog } from 'node:util';
import { KafkaProtocolError, KafkaTransportError } from '../errors.js';
import type { KafkaClientRequestObserver } from '../observability.js';
import { KafkaDecoder } from '../protocol/codec.js';
import { KafkaFrameDecoder,
  decodeResponseBody,
  encodeRequestFrame,
  type ResponseHeaderVersion } from '../protocol/frame.js';

export interface KafkaConnectionOptions {
  readonly host: string;
  readonly port: number;
  readonly brokerId?: number;
  readonly clientId: string;
  readonly connectionTimeoutMs: number;
  readonly requestTimeoutMs: number;
  readonly tlsServername?: string;
  readonly maxFrameBytes?: number;
  readonly tls?: KafkaTLSOptions;
  readonly onRequest?: KafkaClientRequestObserver;
}

export type KafkaTLSOptions = Omit<TlsConnectionOptions, 'host' | 'path' | 'port'>;

export interface KafkaRequestOptions {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly body: Uint8Array;
  readonly requestHeaderVersion: 0 | 1 | 2;
  readonly responseHeaderVersion: ResponseHeaderVersion;
  readonly minimumTimeoutMs?: number;
  readonly timeoutMs?: number;
  readonly deliveryDeadlineMs?: number;
  readonly signal?: AbortSignal;
}

interface PendingRequest {
  readonly correlationId: number;
  readonly responseHeaderVersion: ResponseHeaderVersion;
  readonly resolve: (response: KafkaResponse) => void;
  readonly reject: (error: unknown) => void;
  readonly timer: ReturnType<typeof setTimeout>;
  readonly signal: AbortSignal | undefined;
  abortListener: (() => void) | undefined;
}

export interface KafkaResponse {
  readonly correlationId: number;
  readonly body: Uint8Array;
}

const int32Max = 0x7fff_ffff;
const maxDiscardedResponses = 4_096;
const connectionRequestObserverDebug = debuglog('kafka:client-request');

export class KafkaConnection {
  private socket: Socket | undefined;
  private state: 'new' | 'connecting' | 'connected' | 'closed' = 'new';
  private correlationId = 1;
  private readonly pending = new Map<number, PendingRequest>();
  private readonly discardedResponses = new Set<number>();
  private readonly frameDecoder: KafkaFrameDecoder;
  private connectTimer: ReturnType<typeof setTimeout> | undefined;
  private connectResolve: (() => void) | undefined;
  private connectReject: ((error: Error) => void) | undefined;
  private saslReauthenticationHandler: (() => Promise<number>) | undefined;
  private saslReauthenticationDeadlineMs = 0;
  private saslReauthenticationTask: Promise<void> | undefined;

  constructor(private readonly options: KafkaConnectionOptions) {
    this.frameDecoder = new KafkaFrameDecoder(options.maxFrameBytes);
  }

  get connected(): boolean {
    return this.state === 'connected';
  }

  get host(): string {
    return this.options.host;
  }

  connect(): Promise<void> {
    if (this.state === 'connected') {
      return Promise.resolve();
    }
    if (this.state !== 'new') {
      return Promise.reject(new KafkaTransportError('Kafka connection cannot be reopened'));
    }
    this.state = 'connecting';
    const tlsServername = this.options.tls?.servername ?? this.options.tlsServername ??
      (isIP(this.options.host) === 0 ? this.options.host : undefined);
    const socket = this.options.tls
      ? connectTls({
        ...this.options.tls,
        host: this.options.host,
        port: this.options.port,
        ...(tlsServername === undefined ? {} : { servername: tlsServername }),
      })
      : createConnection({ host: this.options.host, port: this.options.port });
    socket.setNoDelay(true);
    socket.setKeepAlive(true);
    socket.on('data', (chunk) => this.onData(chunk));
    socket.on('error', (error) => this.fail(this.socketError(error)));
    socket.on('close', () => {
      if (this.state !== 'closed') {
        this.fail(new KafkaTransportError(
          `Kafka broker ${this.address()} closed the connection`,
        ));
      }
    });
    socket.once(this.options.tls ? 'secureConnect' : 'connect', () => {
      if (this.state !== 'connecting') {
        return;
      }
      this.clearConnectTimer();
      this.state = 'connected';
      this.connectResolve?.();
      this.connectResolve = undefined;
      this.connectReject = undefined;
    });
    this.socket = socket;
    return new Promise((resolve, reject) => {
      this.connectResolve = resolve;
      this.connectReject = reject;
      this.connectTimer = setTimeout(() => {
        this.fail(new KafkaTransportError(
          `Connection to Kafka broker ${this.address()} timed out`,
        ));
      }, this.options.connectionTimeoutMs);
    });
  }

  setSaslReauthenticationHandler(handler: () => Promise<number>, sessionLifetimeMs: number): void {
    if (typeof handler !== 'function' || !Number.isSafeInteger(sessionLifetimeMs) || sessionLifetimeMs < 0) {
      throw new KafkaProtocolError('Kafka SASL re-authentication handler and lifetime are invalid');
    }
    if (sessionLifetimeMs === 0) {
      this.saslReauthenticationHandler = undefined;
      this.saslReauthenticationDeadlineMs = 0;
      return;
    }
    this.saslReauthenticationHandler = handler;
    this.scheduleSaslReauthentication(sessionLifetimeMs);
  }

  request(options: KafkaRequestOptions): Promise<KafkaResponse> {
    const reauthentication = this.reauthenticateIfDue();
    return reauthentication === undefined
      ? this.requestAndObserve(options)
      : waitForAbort(reauthentication, options.signal).then(() => this.requestAndObserve(options));
  }

  requestAuthentication(options: KafkaRequestOptions): Promise<KafkaResponse> {
    return this.requestAndObserve(options);
  }

  private requestAndObserve(options: KafkaRequestOptions): Promise<KafkaResponse> {
    const onRequest = this.options.onRequest;
    if (!onRequest) {
      return this.requestRaw(options);
    }
    const startedAt = performance.now();
    let responseBodyBytes = 0;
    let succeeded = false;
    let failure: unknown;
    return this.requestRaw(options).then((response) => {
      responseBodyBytes = response.body.byteLength;
      succeeded = true;
      return response;
    }, (cause: unknown) => {
      failure = cause;
      throw cause;
    }).finally(() => {
      try {
        void Promise.resolve(onRequest({
          apiKey: options.apiKey,
          apiVersion: options.apiVersion,
          ...(this.options.brokerId === undefined ? {} : { brokerId: this.options.brokerId }),
          requestBodyBytes: options.body.byteLength,
          responseBodyBytes,
          durationMs: Math.max(0, performance.now() - startedAt),
          succeeded,
          ...(succeeded ? {} : { failure }),
        })).catch((cause: unknown) => {
          connectionRequestObserverDebug('request observer failed: %O', cause);
        });
      } catch (cause) {
        connectionRequestObserverDebug('request observer failed: %O', cause);
      }
    });
  }

  private requestRaw(options: KafkaRequestOptions): Promise<KafkaResponse> {
    if (!this.connected || !this.socket) {
      return Promise.reject(new KafkaTransportError('Kafka connection is not ready'));
    }
    const minimumTimeoutMs = options.minimumTimeoutMs ?? 0;
    if (!Number.isSafeInteger(minimumTimeoutMs) || minimumTimeoutMs < 0 || minimumTimeoutMs > int32Max) {
      return Promise.reject(new KafkaProtocolError('Kafka request minimum timeout must be a non-negative INT32'));
    }
    if (options.timeoutMs !== undefined &&
      (!Number.isSafeInteger(options.timeoutMs) || options.timeoutMs < 1 || options.timeoutMs > int32Max)) {
      return Promise.reject(new KafkaProtocolError('Kafka request timeout must be a positive INT32'));
    }
    if (options.signal?.aborted) {
      return Promise.reject(options.signal.reason ?? new KafkaTransportError('Kafka request aborted'));
    }
    const requestTimeoutMs = options.timeoutMs ?? Math.max(this.options.requestTimeoutMs, minimumTimeoutMs);
    const correlationId = this.nextCorrelationId();
    const frame = this.encodeRequestFrame(options, correlationId);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.fail(new KafkaTransportError(
          `Kafka API ${options.apiKey} request timed out at ${this.address()}`,
        ));
      }, requestTimeoutMs);
      const pending: PendingRequest = {
        correlationId,
        responseHeaderVersion: options.responseHeaderVersion,
        resolve,
        reject,
        timer,
        signal: options.signal,
        abortListener: undefined,
      };
      this.pending.set(correlationId, pending);
      if (pending.signal) {
        pending.abortListener = () => {
          this.pending.delete(correlationId);
          this.clearPendingRequest(pending);
          this.discardedResponses.add(correlationId);
          pending.reject(pending.signal?.reason ?? new KafkaTransportError('Kafka request aborted'));
          if (this.discardedResponses.size > maxDiscardedResponses) {
            this.fail(new KafkaTransportError('Kafka connection has too many discarded responses'));
          }
        };
        pending.signal.addEventListener('abort', pending.abortListener, { once: true });
        if (pending.signal.aborted) {
          pending.abortListener();
          this.discardedResponses.delete(correlationId);
          return;
        }
      }
      try {
        this.socket!.write(frame, (error) => {
          if (error) {
            this.fail(this.socketError(error));
          }
        });
      } catch (cause) {
        this.fail(this.socketError(cause));
      }
    });
  }

  send(options: KafkaRequestOptions): Promise<void> {
    const reauthentication = this.reauthenticateIfDue();
    return reauthentication === undefined
      ? this.sendRaw(options)
      : waitForAbort(reauthentication, options.signal).then(() => this.sendRaw(options));
  }

  private sendRaw(options: KafkaRequestOptions): Promise<void> {
    if (!this.connected || !this.socket) {
      return Promise.reject(new KafkaTransportError('Kafka connection is not ready'));
    }
    if (options.signal?.aborted) {
      return Promise.reject(options.signal.reason ?? new KafkaTransportError('Kafka request aborted'));
    }
    const correlationId = this.nextCorrelationId();
    const frame = this.encodeRequestFrame(options, correlationId);
    const socket = this.socket;
    return new Promise((resolve, reject) => {
      try {
        socket.write(frame, (cause) => {
          if (cause) {
            const error = this.socketError(cause);
            this.fail(error);
            reject(error);
            return;
          }
          resolve();
        });
      } catch (cause) {
        const error = this.socketError(cause);
        this.fail(error);
        reject(error);
      }
    });
  }

  private reauthenticateIfDue(): Promise<void> | undefined {
    if (this.saslReauthenticationTask) {
      return this.saslReauthenticationTask;
    }
    const handler = this.saslReauthenticationHandler;
    if (!handler || performance.now() < this.saslReauthenticationDeadlineMs) {
      return undefined;
    }
    const task = Promise.resolve().then(handler).then((sessionLifetimeMs) => {
      if (!Number.isSafeInteger(sessionLifetimeMs) || sessionLifetimeMs < 0) {
        throw new KafkaProtocolError('Kafka broker returned an invalid SASL session lifetime');
      }
      if (sessionLifetimeMs === 0) {
        this.saslReauthenticationHandler = undefined;
        this.saslReauthenticationDeadlineMs = 0;
      } else {
        this.scheduleSaslReauthentication(sessionLifetimeMs);
      }
    }).catch((cause: unknown) => {
      const error = cause instanceof Error
        ? cause
        : new KafkaTransportError('Kafka SASL re-authentication failed', { cause });
      this.fail(error);
      throw error;
    });
    this.saslReauthenticationTask = task;
    void task.then(() => {
      if (this.saslReauthenticationTask === task) {
        this.saslReauthenticationTask = undefined;
      }
    }, () => {
      if (this.saslReauthenticationTask === task) {
        this.saslReauthenticationTask = undefined;
      }
    });
    return task;
  }

  private scheduleSaslReauthentication(sessionLifetimeMs: number): void {
    const sessionFraction = 0.85 + Math.random() * 0.1;
    const delayMs = Math.max(1, Math.floor(sessionLifetimeMs * sessionFraction));
    this.saslReauthenticationDeadlineMs = performance.now() + delayMs;
  }

  close(): void {
    if (this.state === 'closed') {
      return;
    }
    const wasConnecting = this.state === 'connecting';
    this.state = 'closed';
    this.clearConnectTimer();
    if (wasConnecting) {
      const error = new KafkaTransportError('Kafka connection closed while connecting');
      this.connectReject?.(error);
      this.connectResolve = undefined;
      this.connectReject = undefined;
    }
    this.frameDecoder.reset();
    this.rejectPending(new KafkaTransportError('Kafka connection closed'));
    this.discardedResponses.clear();
    const socket = this.socket;
    this.socket = undefined;
    // Flush queued writes, but do not keep the process alive waiting for a peer FIN.
    if (wasConnecting) {
      socket?.destroy();
    } else {
      socket?.destroySoon();
    }
  }

  private onData(chunk: Uint8Array): void {
    try {
      for (const frame of this.frameDecoder.push(chunk)) {
        const correlationId = new KafkaDecoder(frame).readInt32();
        if (this.discardedResponses.delete(correlationId)) {
          continue;
        }
        const pending = this.pending.get(correlationId);
        if (!pending) {
          throw new KafkaProtocolError(
            `Kafka response has unknown correlation ID ${correlationId}`,
          );
        }
        const body = decodeResponseBody(
          frame,
          pending.correlationId,
          pending.responseHeaderVersion,
          { borrowBody: true },
        );
        this.pending.delete(correlationId);
        this.clearPendingRequest(pending);
        pending.resolve({ correlationId, body });
      }
    } catch (cause) {
      const error = cause instanceof Error
        ? cause
        : new KafkaProtocolError('Kafka response could not be decoded', { cause });
      this.fail(error);
    }
  }

  private fail(error: Error): void {
    if (this.state === 'closed') {
      return;
    }
    const wasConnecting = this.state === 'connecting';
    this.state = 'closed';
    this.clearConnectTimer();
    this.frameDecoder.reset();
    if (wasConnecting) {
      this.connectReject?.(error);
      this.connectResolve = undefined;
      this.connectReject = undefined;
    }
    this.rejectPending(error);
    this.discardedResponses.clear();
    this.socket?.destroy();
    this.socket = undefined;
  }

  private rejectPending(error: Error): void {
    for (const request of this.pending.values()) {
      this.clearPendingRequest(request);
      request.reject(error);
    }
    this.pending.clear();
  }

  private clearPendingRequest(request: PendingRequest): void {
    clearTimeout(request.timer);
    if (request.abortListener) {
      request.signal?.removeEventListener('abort', request.abortListener);
      request.abortListener = undefined;
    }
  }

  private nextCorrelationId(): number {
    const first = this.correlationId;
    do {
      const value = this.correlationId;
      this.correlationId = value === int32Max ? 1 : value + 1;
      if (!this.pending.has(value) && !this.discardedResponses.has(value)) {
        return value;
      }
    } while (this.correlationId !== first);
    throw new KafkaTransportError('Kafka connection has no available correlation IDs');
  }

  private encodeRequestFrame(options: KafkaRequestOptions, correlationId: number): Uint8Array {
    const frame = encodeRequestFrame({
      apiKey: options.apiKey,
      apiVersion: options.apiVersion,
      correlationId,
      clientId: this.options.clientId,
      headerVersion: options.requestHeaderVersion,
    }, options.body, this.options.maxFrameBytes);
    // Re-authentication and frame encoding can finish before a due timer runs.
    if (options.deliveryDeadlineMs !== undefined && Date.now() >= options.deliveryDeadlineMs) {
      throw new KafkaTransportError('Kafka request delivery deadline expired');
    }
    return frame;
  }

  private clearConnectTimer(): void {
    if (this.connectTimer !== undefined) {
      clearTimeout(this.connectTimer);
      this.connectTimer = undefined;
    }
  }

  private socketError(cause: unknown): KafkaTransportError {
    return new KafkaTransportError(`Kafka socket ${this.address()} failed`, { cause });
  }

  private address(): string {
    const host = this.options.host.includes(':')
      ? `[${this.options.host}]`
      : this.options.host;
    return `${host}:${this.options.port}`;
  }
}

function waitForAbort<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return operation;
  }
  if (signal.aborted) {
    void operation.catch(() => undefined);
    return Promise.reject(signal.reason ?? new KafkaTransportError('Kafka request aborted'));
  }
  return new Promise((resolve, reject) => {
    const onAbort = (): void => {
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new KafkaTransportError('Kafka request aborted'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then((value) => {
      signal.removeEventListener('abort', onAbort);
      resolve(value);
    }, (cause: unknown) => {
      signal.removeEventListener('abort', onAbort);
      reject(cause);
    });
  });
}
