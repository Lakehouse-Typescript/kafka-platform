import type { Socket } from 'node:net';
import { TLSSocket } from 'node:tls';
import { performance } from 'node:perf_hooks';
import { debuglog } from 'node:util';
import { KafkaFrameDecoder, requestHeaderVersionForApi, responseHeaderVersionForApi } from '../protocol/frame.js';
import {
  createKafkaSaslSession,
  type KafkaSaslMechanismName,
  type KafkaSaslSession,
} from './scram-authenticator.js';
import { offsetFetchApiKey } from '../protocol/consumer.js';
import { decodeProduceResponse, encodeProduceResponse } from '../protocol/produce.js';
import { decodeBrokerRequest, encodeBrokerResponse } from './protocol.js';
import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaClientTelemetryManager } from './client-telemetry-manager.js';
import type { KafkaShareFetchManager } from './share-fetch-manager.js';
import { bufferedRequestFrameOverheadBytes } from './resource-limits.js';

export interface KafkaRequestQuotaContext {
  throttleTimeMs: number;
  awaitedWaitMs: number;
  reserveResponseBytes?: (bytes: number) => Promise<void>;
  releaseResponseBytes?: (bytes: number) => void;
}

export type KafkaBrokerListener = 'broker' | 'controller';

export interface KafkaBrokerRequestEvent {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly correlationId: number;
  readonly clientId: string | null;
  readonly listener: KafkaBrokerListener;
  readonly listenerName: string;
  readonly requestBytes: number;
  readonly durationMs: number;
  readonly throttleTimeMs: number;
  readonly responseBytes: number;
  readonly succeeded: boolean;
  readonly failure?: unknown;
}

type KafkaBrokerRequest = ReturnType<typeof decodeBrokerRequest>;

interface KafkaBrokerConnectionInputState {
  readonly socket: Socket;
  readonly listener: KafkaBrokerListener;
  readonly listenerName: string;
  readonly connectionId: string;
  readonly address: string;
  readonly abortController: AbortController;
  readonly saslSession: KafkaSaslSession;
  readonly decoder: KafkaFrameDecoder;
  requestTail: Promise<void>;
  queuedRequests: number;
  connectionBufferedRequestBytes: number;
  queuedRequestBytes: number;
  readonly clearIncompleteFrameTimer: () => void;
  readonly scheduleIncompleteFrameTimer: () => void;
  readonly releaseUnqueuedRequestBytes: () => void;
  readonly refreshIdleTimeout: () => void;
}

interface KafkaBrokerRequestLabel {
  value: string;
}

interface KafkaBrokerRequestOutcome {
  responseBytes: number;
  succeeded: boolean;
}

type KafkaBrokerDispatch = (
  request: KafkaBrokerRequest,
  signal: AbortSignal,
  listener: KafkaBrokerListener,
  listenerName: string,
  clientHost: string,
  connectionId: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
) => Promise<Uint8Array | null>;

interface KafkaBrokerConnectionManagerOptions {
  readonly maxRequestBytes: number;
  readonly maxUnauthenticatedRequestBytes: number;
  readonly maxBufferedRequestBytes: number;
  readonly maxBufferedRequestBytesPerIp: number;
  readonly maxBufferedResponseBytes: number;
  readonly maxBufferedResponseBytesPerIp: number;
  readonly maxResponseBytes: number;
  readonly responseWriteTimeoutMs: number;
  readonly maxConnections: number;
  readonly maxConnectionsPerIp: number;
  readonly connectionsMaxIdleMs: number;
  readonly requestReceiveTimeoutMs: number;
  readonly saslMechanismsForListener: (
    listener: KafkaBrokerListener,
    listenerName: string,
  ) => readonly KafkaSaslMechanismName[];
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly clientTelemetryManager: KafkaClientTelemetryManager;
  readonly onRequest?: (event: KafkaBrokerRequestEvent) => void;
  readonly onRequestLog?: (event: KafkaBrokerRequestEvent) => void;
  readonly shouldLogRequest?: () => boolean;
  readonly canAcceptConnection: (listener: KafkaBrokerListener) => boolean;
  readonly isClosing: (listener: KafkaBrokerListener) => boolean;
  readonly applyTlsClientPrincipal: (
    socket: Socket,
    saslSession: KafkaSaslSession,
    listener: KafkaBrokerListener,
    listenerName: string,
  ) => Promise<boolean>;
  readonly getShareFetchManager: () => KafkaShareFetchManager | undefined;
  readonly dispatch: KafkaBrokerDispatch;
  readonly acceptWithQuota: (socket: Socket, listener: KafkaBrokerListener, listenerName: string) => Promise<void>;
}

const brokerRequestDebug = debuglog('kafka:broker-request');

function closeKafkaSaslSession(session: KafkaSaslSession): void {
  const context = session.gssapiContext;
  session.gssapiContext = undefined;
  session.gssapiPhase = undefined;
  if (context !== undefined) {
    void context.close().catch(() => undefined);
  }
}

interface KafkaResponseBudgetWaiter {
  readonly bytes: number;
  readonly address: string;
  readonly signal: AbortSignal;
  readonly resolve: () => void;
  readonly reject: (cause: Error) => void;
  readonly onAbort: () => void;
}

interface KafkaRequestBudgetWaiter {
  readonly bytes: number;
  readonly address: string;
  readonly signal: AbortSignal;
  readonly resolve: () => void;
  readonly reject: (cause: Error) => void;
  readonly onAbort: () => void;
  timeout: ReturnType<typeof setTimeout> | undefined;
}

export class KafkaBrokerConnectionManager {
  private readonly sockets = new Set<Socket>();
  private bufferedRequestBytesValue = 0;
  private bufferedResponseBytesValue = 0;
  private readonly requestBudgetWaiters: KafkaRequestBudgetWaiter[] = [];
  private readonly responseBudgetWaiters: KafkaResponseBudgetWaiter[] = [];
  private readonly bufferedRequestBytesByAddress = new Map<string, number>();
  private readonly bufferedResponseBytesByAddress = new Map<string, number>();
  readonly brokerSockets = new Set<Socket>();
  private readonly connectionAddresses = new WeakMap<Socket, string>();
  private readonly connectionsByIp = new Map<string, number>();
  readonly requestTasks = new Set<Promise<void>>();

  constructor(private readonly options: KafkaBrokerConnectionManagerOptions) {}

  accept(socket: Socket, listener: KafkaBrokerListener, listenerName: string): void {
    socket.pause();
    if (!this.reserveConnection(socket)) {
      socket.destroy();
      return;
    }
    socket.once('close', () => this.releaseConnection(socket));
    socket.on('timeout', () => socket.destroy());
    this.setConnectionIdleTimeout(socket, this.options.connectionsMaxIdleMs);
    const onPendingError = (): void => {
      this.releaseConnection(socket);
      socket.destroy();
    };
    socket.once('error', onPendingError);
    void this.options.acceptWithQuota(socket, listener, listenerName).then(
      () => socket.off('error', onPendingError),
      (cause: unknown) => {
        socket.off('error', onPendingError);
        brokerRequestDebug('connection setup failed: %O', cause);
        socket.destroy();
      },
    );
  }

  async acceptWithQuota(socket: Socket, listener: KafkaBrokerListener, listenerName: string): Promise<void> {
    if (socket.destroyed || this.options.isClosing(listener) || !this.options.canAcceptConnection(listener)) {
      socket.destroy();
      return;
    }
    if (!await this.options.clientQuotaManager.recordConnectionCreation(socket.remoteAddress ?? '')) {
      socket.destroy();
      return;
    }
    if (socket.destroyed || this.options.isClosing(listener) || !this.options.canAcceptConnection(listener)) {
      socket.destroy();
      return;
    }
    this.sockets.add(socket);
    if (listener === 'broker') {
      this.brokerSockets.add(socket);
    }
    socket.setNoDelay(true);
    const abortController = new AbortController();
    const address = this.connectionAddresses.get(socket) ?? this.connectionAddressKey(socket.remoteAddress ?? '');
    const connectionId = (socket.remoteAddress ?? '') + ':' + String(socket.remotePort ?? 0);
    const saslSession = createKafkaSaslSession(this.options.saslMechanismsForListener(listener, listenerName));
    saslSession.tlsEncrypted = socket instanceof TLSSocket;
    if (!await this.options.applyTlsClientPrincipal(socket, saslSession, listener, listenerName)) {
      socket.destroy();
      return;
    }
    const decoder = new KafkaFrameDecoder(() =>
      saslSession.required && !saslSession.authenticated
        ? this.options.maxUnauthenticatedRequestBytes
        : this.options.maxRequestBytes);
    let requestTail: Promise<void> = Promise.resolve();
    let queuedRequests = 0;
    let connectionBufferedRequestBytes = 0;
    let queuedRequestBytes = 0;
    const pendingInputChunks: Uint8Array[] = [];
    let processingInputChunks = false;
    let incompleteFrameTimer: ReturnType<typeof setTimeout> | undefined;
    const clearIncompleteFrameTimer = (): void => {
      if (incompleteFrameTimer !== undefined) {
        clearTimeout(incompleteFrameTimer);
        incompleteFrameTimer = undefined;
      }
    };
    const scheduleIncompleteFrameTimer = (): void => {
      if (!decoder.hasIncompleteFrame || this.options.requestReceiveTimeoutMs === 0) {
        clearIncompleteFrameTimer();
        return;
      }
      if (incompleteFrameTimer !== undefined) {
        return;
      }
      incompleteFrameTimer = setTimeout(() => {
        incompleteFrameTimer = undefined;
        brokerRequestDebug(
          'incomplete Kafka frame timed out after %d ms with %d bytes buffered',
          this.options.requestReceiveTimeoutMs,
          decoder.incompleteFrameBytes,
        );
        socket.destroy();
      }, this.options.requestReceiveTimeoutMs);
      incompleteFrameTimer.unref?.();
    };
    const releaseUnqueuedRequestBytes = (): void => {
      const bytes = connectionBufferedRequestBytes - queuedRequestBytes;
      if (bytes > 0) {
        connectionBufferedRequestBytes -= bytes;
        this.releaseBufferedRequestBytes(bytes, address);
      }
    };
    const refreshIdleTimeout = (): void => {
      this.setConnectionIdleTimeout(socket,
        queuedRequests === 0 ? this.options.connectionsMaxIdleMs : 0);
    };
    refreshIdleTimeout();
    const inputState: KafkaBrokerConnectionInputState = {
      socket,
      listener,
      listenerName,
      connectionId,
      address,
      abortController,
      saslSession,
      decoder,
      get requestTail() { return requestTail; },
      set requestTail(value: Promise<void>) { requestTail = value; },
      get queuedRequests() { return queuedRequests; },
      set queuedRequests(value: number) { queuedRequests = value; },
      get connectionBufferedRequestBytes() { return connectionBufferedRequestBytes; },
      set connectionBufferedRequestBytes(value: number) { connectionBufferedRequestBytes = value; },
      get queuedRequestBytes() { return queuedRequestBytes; },
      set queuedRequestBytes(value: number) { queuedRequestBytes = value; },
      clearIncompleteFrameTimer,
      scheduleIncompleteFrameTimer,
      releaseUnqueuedRequestBytes,
      refreshIdleTimeout,
    };
    const processPendingInputChunks = (): void => {
      if (processingInputChunks) {
        return;
      }
      processingInputChunks = true;
      void (async () => {
        while (pendingInputChunks.length > 0 && !socket.destroyed && !this.options.isClosing(listener)) {
          const chunk = pendingInputChunks.shift();
          if (chunk) {
            await this.processInputChunk(inputState, chunk);
          }
        }
      })().catch((cause: unknown) => {
        brokerRequestDebug('Kafka request buffer processing failed: %O', cause);
        socket.destroy();
      }).finally(() => {
        processingInputChunks = false;
        if (pendingInputChunks.length > 0 && !socket.destroyed && !this.options.isClosing(listener)) {
          processPendingInputChunks();
          return;
        }
        if (!socket.destroyed && !this.options.isClosing(listener)) {
          scheduleIncompleteFrameTimer();
          refreshIdleTimeout();
          socket.resume();
        }
      });
    };
    socket.on('data', (chunk) => {
      this.setConnectionIdleTimeout(socket, 0);
      if (this.options.isClosing(listener)) {
        socket.destroy();
        return;
      }
      socket.pause();
      pendingInputChunks.push(chunk);
      processPendingInputChunks();
    });
    socket.on('close', () => {
      clearIncompleteFrameTimer();
      pendingInputChunks.length = 0;
      releaseUnqueuedRequestBytes();
      abortController.abort();
      closeKafkaSaslSession(saslSession);
      this.releaseConnection(socket);
      void this.options.getShareFetchManager()?.connectionClosed(connectionId);
      this.options.clientTelemetryManager.onDisconnect(connectionId);
    });
    socket.on('error', () => {
      clearIncompleteFrameTimer();
      pendingInputChunks.length = 0;
      releaseUnqueuedRequestBytes();
      abortController.abort();
      closeKafkaSaslSession(saslSession);
      this.releaseConnection(socket);
      void this.options.getShareFetchManager()?.connectionClosed(connectionId);
      this.options.clientTelemetryManager.onDisconnect(connectionId);
    });
    socket.resume();
  }

  private async processInputChunk(state: KafkaBrokerConnectionInputState, chunk: Uint8Array): Promise<void> {
    if (state.socket.destroyed || state.abortController.signal.aborted || this.options.isClosing(state.listener)) {
      return;
    }
    const chunkReservation = chunk.byteLength * 2;
    if (chunkReservation > this.options.maxBufferedRequestBytes - state.connectionBufferedRequestBytes) {
      throw new Error('Kafka request exceeds the aggregate request buffer limit for one connection');
    }
    await this.reserveBufferedRequestBytes(
      chunkReservation,
      state.abortController.signal,
      this.options.requestReceiveTimeoutMs,
      state.address,
    );
    if (state.abortController.signal.aborted || state.socket.destroyed) {
      this.releaseBufferedRequestBytes(chunkReservation, state.address);
      return;
    }
    state.connectionBufferedRequestBytes += chunkReservation;
    const frames = this.decodeInputChunk(state, chunk);
    if (frames.length === 0) {
      state.scheduleIncompleteFrameTimer();
    } else {
      state.clearIncompleteFrameTimer();
    }
    const frameOverheadBytes = frames.length * bufferedRequestFrameOverheadBytes;
    if (!Number.isSafeInteger(frameOverheadBytes) ||
      frameOverheadBytes > this.options.maxBufferedRequestBytes - state.connectionBufferedRequestBytes) {
      throw new Error('Kafka request frames exceed the aggregate request buffer limit');
    }
    await this.reserveBufferedRequestBytes(
      frameOverheadBytes,
      state.abortController.signal,
      this.options.requestReceiveTimeoutMs,
      state.address,
    );
    if (state.abortController.signal.aborted || state.socket.destroyed) {
      this.releaseBufferedRequestBytes(frameOverheadBytes, state.address);
      return;
    }
    state.connectionBufferedRequestBytes += frameOverheadBytes;
    for (const frame of frames) {
      this.queueRequestFrame(state, frame);
    }
    if (frames.length > 0) {
      await state.requestTail;
    }
    if (!state.decoder.hasIncompleteFrame) {
      state.releaseUnqueuedRequestBytes();
    }
  }

  private decodeInputChunk(state: KafkaBrokerConnectionInputState, chunk: Uint8Array): Uint8Array[] {
    try {
      return state.decoder.push(chunk);
    } catch (cause) {
      brokerRequestDebug('request frame decode failed: %O', cause);
      state.clearIncompleteFrameTimer();
      state.releaseUnqueuedRequestBytes();
      throw cause;
    }
  }

  private queueRequestFrame(state: KafkaBrokerConnectionInputState, frame: Uint8Array): void {
    const frameReservation = (frame.byteLength + 4) * 2 + bufferedRequestFrameOverheadBytes;
    state.queuedRequestBytes += frameReservation;
    state.queuedRequests += 1;
    const requestLabel: KafkaBrokerRequestLabel = { value: 'Kafka request frame' };
    const requestTask = state.requestTail
      .then(() => this.processRequestFrame(state, frame, requestLabel))
      .catch((cause: unknown) => {
        brokerRequestDebug('%s failed: %O', requestLabel.value, cause);
        state.socket.destroy();
      });
    state.requestTail = requestTask;
    this.requestTasks.add(requestTask);
    const finishRequest = (): void => this.finishQueuedRequest(state, requestTask, frameReservation);
    void requestTask.then(finishRequest, finishRequest);
  }

  private finishQueuedRequest(
    state: KafkaBrokerConnectionInputState,
    requestTask: Promise<void>,
    frameReservation: number,
  ): void {
    this.requestTasks.delete(requestTask);
    state.queuedRequests -= 1;
    state.queuedRequestBytes -= frameReservation;
    state.connectionBufferedRequestBytes -= frameReservation;
    this.releaseBufferedRequestBytes(frameReservation, state.address);
    if (state.queuedRequests === 0 && !state.socket.destroyed && !this.options.isClosing(state.listener)) {
      state.refreshIdleTimeout();
    }
  }

  private async processRequestFrame(
    state: KafkaBrokerConnectionInputState,
    frame: Uint8Array,
    requestLabel: KafkaBrokerRequestLabel,
  ): Promise<void> {
    if (state.socket.destroyed || state.abortController.signal.aborted) {
      return;
    }
    this.logOffsetFetchFrame(frame, requestLabel);
    const request = decodeBrokerRequest(frame, { borrowBody: true });
    requestLabel.value = 'Kafka API ' + request.apiKey + ' v' + request.apiVersion;
    this.validateSaslReauthentication(state.saslSession, request.apiKey);
    this.logOffsetFetchRequest(request);
    const requestStartedAt = performance.now();
    let responseMemoryBytes = 0;
    const quotaContext: KafkaRequestQuotaContext = {
      throttleTimeMs: 0,
      awaitedWaitMs: 0,
      reserveResponseBytes: async (bytes) => {
        const waitStartedAt = performance.now();
        await this.reserveBufferedResponseBytes(bytes, state.abortController.signal, state.address);
        quotaContext.awaitedWaitMs += performance.now() - waitStartedAt;
        responseMemoryBytes += bytes;
      },
      releaseResponseBytes: (bytes) => {
        const releasedBytes = Math.min(responseMemoryBytes, Math.max(0, bytes));
        responseMemoryBytes -= releasedBytes;
        this.releaseBufferedResponseBytes(releasedBytes, state.address);
      },
    };
    const outcome: KafkaBrokerRequestOutcome = { responseBytes: 0, succeeded: false };
    let failure: unknown;
    try {
      await this.dispatchAndWriteRequestResponse(state, request, quotaContext, requestStartedAt, outcome);
    } catch (cause) {
      failure = cause;
      throw cause;
    } finally {
      this.releaseRequestResponseMemory(quotaContext, responseMemoryBytes);
      this.notifyRequestObserver(
        request, state.listener, state.listenerName, requestStartedAt, quotaContext, outcome, failure,
      );
    }
  }

  private logOffsetFetchFrame(frame: Uint8Array, requestLabel: KafkaBrokerRequestLabel): void {
    if (frame.byteLength < 4) {
      return;
    }
    const header = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
    const apiKey = header.getInt16(0);
    if (apiKey !== offsetFetchApiKey) {
      return;
    }
    const apiVersion = header.getInt16(2);
    const headerVersion = requestHeaderVersionForApi(apiKey, apiVersion);
    requestLabel.value = 'Kafka API ' + apiKey + ' v' + apiVersion + ' header v' + headerVersion;
    brokerRequestDebug(
      'OffsetFetch frame received: apiVersion=%d expectedHeaderVersion=%d frameBytes=%d',
      apiVersion,
      headerVersion,
      frame.byteLength,
    );
  }

  private validateSaslReauthentication(saslSession: KafkaSaslSession, apiKey: number): void {
    if (saslSession.reauthenticationDeadlineMs === undefined ||
      performance.now() < saslSession.reauthenticationDeadlineMs || apiKey === 17 || apiKey === 36) {
      return;
    }
    throw new Error('Kafka SASL session expired; re-authentication is required');
  }

  private logOffsetFetchRequest(request: KafkaBrokerRequest): void {
    if (request.apiKey !== offsetFetchApiKey) {
      return;
    }
    brokerRequestDebug(
      'OffsetFetch header decoded: apiVersion=%d headerVersion=%d clientId=%s bodyBytes=%d',
      request.apiVersion,
      requestHeaderVersionForApi(request.apiKey, request.apiVersion),
      request.clientId ?? '<null>',
      request.body.byteLength,
    );
  }

  private async dispatchAndWriteRequestResponse(
    state: KafkaBrokerConnectionInputState,
    request: KafkaBrokerRequest,
    quotaContext: KafkaRequestQuotaContext,
    requestStartedAt: number,
    outcome: KafkaBrokerRequestOutcome,
  ): Promise<void> {
    const body = await this.options.dispatch(
      request,
      state.abortController.signal,
      state.listener,
      state.listenerName,
      state.socket.remoteAddress ?? '',
      state.connectionId,
      state.saslSession,
      quotaContext,
    );
    this.refreshSaslReauthenticationDeadline(state.saslSession, request.apiKey);
    const requestThrottleTimeMs = this.options.clientQuotaManager.recordRequestTime(
      state.saslSession.principal,
      request.clientId,
      Math.max(0, performance.now() - requestStartedAt - quotaContext.awaitedWaitMs),
    );
    quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, requestThrottleTimeMs);
    const responseBody = body === null
      ? null
      : setResponseThrottleTime(request.apiKey, request.apiVersion, body, quotaContext.throttleTimeMs);
    outcome.succeeded = true;
    await waitForQuotaThrottle(quotaContext.throttleTimeMs, state.abortController.signal);
    if (responseBody === null || state.socket.destroyed) {
      return;
    }
    const responseFrame = encodeBrokerResponse(
      request.correlationId,
      responseBody,
      this.options.maxResponseBytes,
      responseHeaderVersionForApi(request.apiKey, request.apiVersion) === 1,
    );
    outcome.responseBytes = responseFrame.byteLength;
    await this.writeResponse(state.socket, responseFrame);
    if (state.saslSession.failed && !state.socket.destroyed) {
      state.socket.end();
    }
  }

  private refreshSaslReauthenticationDeadline(saslSession: KafkaSaslSession, apiKey: number): void {
    if (apiKey !== 36 || !saslSession.authenticated || saslSession.failed) {
      return;
    }
    saslSession.reauthenticationDeadlineMs = saslSession.sessionLifetimeMs > 0
      ? performance.now() + saslSession.sessionLifetimeMs
      : undefined;
  }

  private releaseRequestResponseMemory(
    quotaContext: KafkaRequestQuotaContext,
    responseMemoryBytes: number,
  ): void {
    if (responseMemoryBytes > 0) {
      quotaContext.releaseResponseBytes?.(responseMemoryBytes);
    }
  }

  private notifyRequestObserver(
    request: KafkaBrokerRequest,
    listener: KafkaBrokerListener,
    listenerName: string,
    requestStartedAt: number,
    quotaContext: KafkaRequestQuotaContext,
    outcome: KafkaBrokerRequestOutcome,
    failure: unknown,
  ): void {
    const shouldLogRequest = this.options.shouldLogRequest?.() ?? false;
    if (!this.options.onRequest && !shouldLogRequest) {
      return;
    }
    const event: KafkaBrokerRequestEvent = {
      apiKey: request.apiKey,
      apiVersion: request.apiVersion,
      correlationId: request.correlationId,
      clientId: request.clientId,
      listener,
      listenerName,
      requestBytes: request.body.byteLength,
      durationMs: Math.max(0, performance.now() - requestStartedAt - quotaContext.awaitedWaitMs),
      throttleTimeMs: quotaContext.throttleTimeMs,
      responseBytes: outcome.responseBytes,
      succeeded: outcome.succeeded,
      ...(failure === undefined ? {} : { failure }),
    };
    if (shouldLogRequest) {
      try {
        this.options.onRequestLog?.(event);
      } catch (cause) {
        brokerRequestDebug('request logger failed: %O', cause);
      }
    }
    if (!this.options.onRequest) {
      return;
    }
    try {
      void Promise.resolve(this.options.onRequest(event)).catch((cause: unknown) => {
        brokerRequestDebug('request observer failed: %O', cause);
      });
    } catch (cause) {
      brokerRequestDebug('request observer failed: %O', cause);
    }
  }

  closeConnections(): void {
    for (const socket of this.sockets) {
      this.releaseConnection(socket);
      socket.destroy();
    }
    this.sockets.clear();
  }

  private reserveConnection(socket: Socket): boolean {
    if (this.sockets.size >= this.options.maxConnections) {
      return false;
    }
    const address = this.connectionAddressKey(socket.remoteAddress ?? '');
    const currentForAddress = this.connectionsByIp.get(address) ?? 0;
    if (currentForAddress >= this.options.maxConnectionsPerIp) {
      return false;
    }
    this.sockets.add(socket);
    this.connectionAddresses.set(socket, address);
    this.connectionsByIp.set(address, currentForAddress + 1);
    return true;
  }

  private releaseConnection(socket: Socket): void {
    this.sockets.delete(socket);
    this.brokerSockets.delete(socket);
    const address = this.connectionAddresses.get(socket);
    if (address === undefined) {
      return;
    }
    this.connectionAddresses.delete(socket);
    const currentForAddress = this.connectionsByIp.get(address) ?? 0;
    if (currentForAddress <= 1) {
      this.connectionsByIp.delete(address);
    } else {
      this.connectionsByIp.set(address, currentForAddress - 1);
    }
  }

  private connectionAddressKey(remoteAddress: string): string {
    const mappedIpv4 = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/iu.exec(remoteAddress)?.[1];
    return (mappedIpv4 ?? remoteAddress) || '<unknown>';
  }

  private reserveBufferedRequestBytes(
    bytes: number,
    signal: AbortSignal,
    timeoutMs: number,
    address = '',
  ): Promise<void> {
    if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > this.options.maxBufferedRequestBytes) {
      return Promise.reject(new Error('Kafka request reservation exceeds the aggregate request buffer limit'));
    }
    if (bytes > this.options.maxBufferedRequestBytesPerIp) {
      return Promise.reject(new Error('Kafka request reservation exceeds the per-IP request buffer limit'));
    }
    if (bytes === 0) {
      return Promise.resolve();
    }
    if (signal.aborted) {
      return Promise.reject(new Error('Kafka request reservation was aborted'));
    }
    if (this.requestBudgetWaiters.length === 0 && this.canReserveRequestBytes(bytes, address)) {
      this.reserveRequestBytes(bytes, address);
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const rejectWaiter = (cause: Error): void => {
        const index = this.requestBudgetWaiters.indexOf(waiter);
        if (index < 0) {
          return;
        }
        this.requestBudgetWaiters.splice(index, 1);
        if (waiter.timeout !== undefined) {
          clearTimeout(waiter.timeout);
          waiter.timeout = undefined;
        }
        signal.removeEventListener('abort', waiter.onAbort);
        reject(cause);
        this.processRequestBudgetWaiters();
      };
      const onAbort = (): void => rejectWaiter(new Error('Kafka request reservation was aborted'));
      const waiter: KafkaRequestBudgetWaiter = {
        bytes,
        address,
        signal,
        resolve,
        reject,
        onAbort,
        timeout: undefined,
      };
      this.requestBudgetWaiters.push(waiter);
      signal.addEventListener('abort', onAbort, { once: true });
      if (timeoutMs > 0) {
        waiter.timeout = setTimeout(() => {
          rejectWaiter(new Error('Kafka request buffer wait timed out'));
        }, timeoutMs);
        waiter.timeout.unref?.();
      }
      if (signal.aborted) {
        onAbort();
      } else {
        this.processRequestBudgetWaiters();
      }
    });
  }

  private releaseBufferedRequestBytes(bytes: number, address = ''): void {
    const releasedBytes = Math.min(this.bufferedRequestBytesValue, Math.max(0, bytes));
    this.bufferedRequestBytesValue -= releasedBytes;
    this.releaseAddressBytes(this.bufferedRequestBytesByAddress, address, releasedBytes);
    this.processRequestBudgetWaiters();
  }

  private processRequestBudgetWaiters(): void {
    while (this.requestBudgetWaiters.length > 0) {
      const blockedAddresses = new Set<string>();
      let grantIndex = -1;
      for (let index = 0; index < this.requestBudgetWaiters.length; index += 1) {
        const waiter = this.requestBudgetWaiters[index];
        if (!waiter || blockedAddresses.has(waiter.address)) {
          continue;
        }
        if (waiter.bytes > this.options.maxBufferedRequestBytes - this.bufferedRequestBytesValue) {
          return;
        }
        if (waiter.bytes > this.options.maxBufferedRequestBytesPerIp -
          (this.bufferedRequestBytesByAddress.get(waiter.address) ?? 0)) {
          blockedAddresses.add(waiter.address);
          continue;
        }
        grantIndex = index;
        break;
      }
      if (grantIndex < 0) {
        return;
      }
      const [waiter] = this.requestBudgetWaiters.splice(grantIndex, 1);
      if (!waiter) {
        return;
      }
      if (waiter.timeout !== undefined) {
        clearTimeout(waiter.timeout);
        waiter.timeout = undefined;
      }
      waiter.signal.removeEventListener('abort', waiter.onAbort);
      this.reserveRequestBytes(waiter.bytes, waiter.address);
      waiter.resolve();
    }
  }

  private canReserveRequestBytes(bytes: number, address: string): boolean {
    return bytes <= this.options.maxBufferedRequestBytes - this.bufferedRequestBytesValue &&
      bytes <= this.options.maxBufferedRequestBytesPerIp - (this.bufferedRequestBytesByAddress.get(address) ?? 0);
  }

  private reserveRequestBytes(bytes: number, address: string): void {
    this.bufferedRequestBytesValue += bytes;
    this.bufferedRequestBytesByAddress.set(address, (this.bufferedRequestBytesByAddress.get(address) ?? 0) + bytes);
  }

  private reserveBufferedResponseBytes(bytes: number, signal: AbortSignal, address = ''): Promise<void> {
    if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > this.options.maxBufferedResponseBytes) {
      return Promise.reject(new Error('Kafka response reservation exceeds the aggregate response budget'));
    }
    if (bytes > this.options.maxBufferedResponseBytesPerIp) {
      return Promise.reject(new Error('Kafka response reservation exceeds the per-IP response buffer limit'));
    }
    if (bytes === 0) {
      return Promise.resolve();
    }
    if (signal.aborted) {
      return Promise.reject(new Error('Kafka response reservation was aborted'));
    }
    if (this.responseBudgetWaiters.length === 0 && this.canReserveResponseBytes(bytes, address)) {
      this.reserveResponseBytes(bytes, address);
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const rejectWaiter = (cause: Error): void => {
        const index = this.responseBudgetWaiters.indexOf(waiter);
        if (index < 0) {
          return;
        }
        this.responseBudgetWaiters.splice(index, 1);
        signal.removeEventListener('abort', waiter.onAbort);
        reject(cause);
        this.processResponseBudgetWaiters();
      };
      const onAbort = (): void => rejectWaiter(new Error('Kafka response reservation was aborted'));
      const waiter: KafkaResponseBudgetWaiter = { bytes, address, signal, resolve, reject, onAbort };
      this.responseBudgetWaiters.push(waiter);
      signal.addEventListener('abort', onAbort, { once: true });
      if (signal.aborted) {
        onAbort();
      } else {
        this.processResponseBudgetWaiters();
      }
    });
  }

  private releaseBufferedResponseBytes(bytes: number, address = ''): void {
    const releasedBytes = Math.min(this.bufferedResponseBytesValue, Math.max(0, bytes));
    this.bufferedResponseBytesValue -= releasedBytes;
    this.releaseAddressBytes(this.bufferedResponseBytesByAddress, address, releasedBytes);
    this.processResponseBudgetWaiters();
  }

  private processResponseBudgetWaiters(): void {
    while (this.responseBudgetWaiters.length > 0) {
      const blockedAddresses = new Set<string>();
      let grantIndex = -1;
      for (let index = 0; index < this.responseBudgetWaiters.length; index += 1) {
        const waiter = this.responseBudgetWaiters[index];
        if (!waiter || blockedAddresses.has(waiter.address)) {
          continue;
        }
        if (waiter.bytes > this.options.maxBufferedResponseBytes - this.bufferedResponseBytesValue) {
          return;
        }
        if (waiter.bytes > this.options.maxBufferedResponseBytesPerIp -
          (this.bufferedResponseBytesByAddress.get(waiter.address) ?? 0)) {
          blockedAddresses.add(waiter.address);
          continue;
        }
        grantIndex = index;
        break;
      }
      if (grantIndex < 0) {
        return;
      }
      const [waiter] = this.responseBudgetWaiters.splice(grantIndex, 1);
      if (!waiter) {
        return;
      }
      waiter.signal.removeEventListener('abort', waiter.onAbort);
      this.reserveResponseBytes(waiter.bytes, waiter.address);
      waiter.resolve();
    }
  }

  private canReserveResponseBytes(bytes: number, address: string): boolean {
    return bytes <= this.options.maxBufferedResponseBytes - this.bufferedResponseBytesValue &&
      bytes <= this.options.maxBufferedResponseBytesPerIp - (this.bufferedResponseBytesByAddress.get(address) ?? 0);
  }

  private reserveResponseBytes(bytes: number, address: string): void {
    this.bufferedResponseBytesValue += bytes;
    this.bufferedResponseBytesByAddress.set(address, (this.bufferedResponseBytesByAddress.get(address) ?? 0) + bytes);
  }

  private releaseAddressBytes(addressBytes: Map<string, number>, address: string, bytes: number): void {
    const currentBytes = addressBytes.get(address) ?? 0;
    if (currentBytes <= bytes) {
      addressBytes.delete(address);
    } else {
      addressBytes.set(address, currentBytes - bytes);
    }
  }

  private setConnectionIdleTimeout(socket: Socket, timeoutMs: number): void {
    socket.setTimeout?.(timeoutMs);
  }

  writeResponse(socket: Socket, frame: Uint8Array): Promise<void> {
    if (socket.destroyed) {
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      let settled = false;
      let timeout: ReturnType<typeof setTimeout> | undefined;
      const finish = (action: () => void): void => {
        if (settled) {
          return;
        }
        settled = true;
        if (timeout !== undefined) {
          clearTimeout(timeout);
        }
        socket.off('drain', onDrain);
        socket.off('error', onError);
        socket.off('close', onClose);
        action();
      };
      const onDrain = (): void => finish(resolve);
      const onError = (error: Error): void => finish(() => reject(error));
      const onClose = (): void => finish(resolve);
      const onTimeout = (): void => finish(() => {
        socket.destroy();
        reject(new Error('Kafka response write timed out'));
      });
      socket.once('drain', onDrain);
      socket.once('error', onError);
      socket.once('close', onClose);
      if (this.options.responseWriteTimeoutMs > 0) {
        timeout = setTimeout(onTimeout, this.options.responseWriteTimeoutMs);
      }
      try {
        if (socket.write(frame)) {
          finish(resolve);
        }
      } catch (cause) {
        finish(() => reject(cause));
      }
    });
  }
}

const alwaysThrottledResponseApiKeys = new Set([
  19, 37, 22, 23, 24, 25, 26, 28, 29, 30, 31, 33, 34, 35, 42, 43, 44, 45, 46, 48,
  49, 50, 51, 57, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 73, 75, 76, 77, 78, 79,
  80, 81, 82, 21,
]);
const throttledResponseMinimumVersion = new Map([
  [1, 1], [2, 2], [3, 3], [8, 3], [9, 3], [10, 1], [11, 2], [12, 1], [13, 1], [14, 1],
  [15, 1], [16, 1], [20, 1], [32, 1],
]);

function responseThrottleOffset(apiKey: number, apiVersion: number): number | null {
  if (apiKey === 47) {
    return 2;
  }
  if (alwaysThrottledResponseApiKeys.has(apiKey)) {
    return 0;
  }
  const minimumVersion = throttledResponseMinimumVersion.get(apiKey);
  return minimumVersion !== undefined && apiVersion >= minimumVersion ? 0 : null;
}

function setResponseThrottleTime(
  apiKey: number,
  apiVersion: number,
  body: Uint8Array,
  throttleTimeMs: number,
): Uint8Array {
  if (throttleTimeMs <= 0) {
    return body;
  }
  const throttle = Math.min(0x7fff_ffff, Math.max(0, Math.ceil(throttleTimeMs)));
  if (apiKey === 0) {
    if (apiVersion < 1) {
      return body;
    }
    const response = decodeProduceResponse(apiVersion, body);
    return encodeProduceResponse(apiVersion, { ...response, throttleTimeMs: throttle });
  }
  const offset = responseThrottleOffset(apiKey, apiVersion);
  if (offset === null || body.byteLength < offset + 4) {
    return body;
  }
  const response = Uint8Array.from(body);
  new DataView(response.buffer, response.byteOffset, response.byteLength).setInt32(
    offset,
    throttle,
    false,
  );
  return response;
}

function waitForQuotaThrottle(throttleTimeMs: number, signal: AbortSignal): Promise<void> {
  if (throttleTimeMs <= 0 || signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolvePromise) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
      resolvePromise();
    };
    const onAbort = (): void => finish();
    const timer = setTimeout(finish, Math.ceil(throttleTimeMs));
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) {
      finish();
    }
  });
}
