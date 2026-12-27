import { debuglog } from 'node:util';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import {
  brokerNotAvailable,
  duplicateBrokerRegistration,
  notController,
  requestTimedOut,
  staleBrokerEpoch,
} from '../protocol/error-codes.js';
import { kafka44FeatureCapabilities } from '../protocol/features.js';
import {
  brokerHeartbeatMaxVersion,
  brokerRegistrationMaxVersion,
  decodeBrokerHeartbeatResponse,
  encodeBrokerHeartbeatRequest,
  type KafkaBrokerHeartbeatRequest,
  type KafkaBrokerHeartbeatResponse,
  type KafkaBrokerRegistrationRequest,
} from '../protocol/broker-lifecycle.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaSASLOptions } from '../client/sasl.js';
import type { KafkaBrokerListenerEndpoint } from './server.js';
import type { KafkaRaftController } from '../raft/controller.js';
import { brokerHeartbeatRequestTimeoutMs, brokerSessionTimeoutMs } from '../raft/controller-helpers.js';
import { KafkaRaftPeerClient } from '../raft/peer-client.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { generateKafkaUuid } from '../storage/storage-format.js';

const brokerHeartbeatIntervalMs = 2_000;
const brokerLifecycleTimeoutMs = 30_000;
const brokerControlledShutdownTimeoutMs = 10_000;
const brokerStartupDebug = debuglog('kafka:broker-startup');

function isRetriableBrokerRegistrationError(errorCode: number): boolean {
  return errorCode === notController || errorCode === brokerNotAvailable ||
    errorCode === duplicateBrokerRegistration || errorCode === requestTimedOut;
}

export interface KafkaBrokerLifecycleAddress {
  readonly host: string;
  readonly port: number;
}

export interface KafkaBrokerLifecycleBroker extends KafkaBrokerLifecycleAddress {
  readonly nodeId: number;
  readonly rack?: string | null;
}

export interface KafkaControllerLifecycleEndpoint extends KafkaBrokerLifecycleAddress {
  readonly name: string;
}

export function getBrokerLifecycleEndpoints(
  controller: KafkaRaftController,
  logManager: KafkaLogManager,
): readonly KafkaControllerLifecycleEndpoint[] {
  const identity = logManager.storageIdentity;
  const endpoints: KafkaControllerLifecycleEndpoint[] = [];
  const seen = new Set<string>();
  const add = (endpoint: KafkaControllerLifecycleEndpoint | undefined): void => {
    if (!endpoint) {
      return;
    }
    const key = `${endpoint.host}\u0000${endpoint.port}`;
    if (!seen.has(key)) {
      seen.add(key);
      endpoints.push(endpoint);
    }
  };
  add(controller.leaderEndpoint);
  for (const endpoint of controller.bootstrapControllerEndpoints) {
    add(endpoint);
  }
  for (const voter of identity.controllerVoters) {
    const endpoint = voter.endpoints.find(({ name }) => name === identity.controllerEndpoint.name) ??
      voter.endpoints[0];
    add(endpoint);
  }
  return endpoints;
}

interface KafkaBrokerLifecycleContext {
  readonly nodeId: () => number;
  readonly address: () => KafkaBrokerLifecycleAddress | undefined;
  readonly brokers: () => readonly KafkaBrokerLifecycleBroker[];
  readonly listeners: () => readonly KafkaBrokerListenerEndpoint[];
  readonly controllerTls: () => KafkaTLSOptions | undefined;
  readonly controllerSasl: () => KafkaSASLOptions | undefined;
  readonly isClosing: () => boolean;
  readonly getControllerEndpoints: (
    controller: KafkaRaftController,
    logManager: KafkaLogManager,
  ) => readonly KafkaControllerLifecycleEndpoint[];
  readonly sendHeartbeat: (
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    wantFence?: boolean,
    wantShutDown?: boolean,
  ) => Promise<KafkaBrokerHeartbeatResponse | undefined>;
  readonly onFenced: (fenced: boolean, previous: boolean) => void;
}

export class KafkaBrokerLifecycleManager {
  private currentBrokerEpoch: bigint | undefined;
  private lastSuccessfulHeartbeatAt = 0;
  private heartbeatTask: Promise<void> | undefined;
  private heartbeatStopRequested = true;
  private heartbeatStopWake: (() => void) | undefined;
  private readyToUnfence = false;
  private fenced = true;

  constructor(private readonly context: KafkaBrokerLifecycleContext) {}

  get brokerEpochValue(): bigint | undefined { return this.currentBrokerEpoch; }
  set brokerEpochValue(value: bigint | undefined) { this.currentBrokerEpoch = value; }

  get brokerLastSuccessfulHeartbeatAt(): number { return this.lastSuccessfulHeartbeatAt; }
  set brokerLastSuccessfulHeartbeatAt(value: number) { this.lastSuccessfulHeartbeatAt = value; }

  get brokerHeartbeatTask(): Promise<void> | undefined { return this.heartbeatTask; }
  set brokerHeartbeatTask(value: Promise<void> | undefined) { this.heartbeatTask = value; }

  get brokerHeartbeatStopRequested(): boolean { return this.heartbeatStopRequested; }
  set brokerHeartbeatStopRequested(value: boolean) { this.heartbeatStopRequested = value; }

  get brokerHeartbeatStopWake(): (() => void) | undefined { return this.heartbeatStopWake; }
  set brokerHeartbeatStopWake(value: (() => void) | undefined) { this.heartbeatStopWake = value; }

  get brokerReadyToUnfence(): boolean { return this.readyToUnfence; }
  set brokerReadyToUnfence(value: boolean) { this.readyToUnfence = value; }

  get brokerFenced(): boolean { return this.fenced; }
  set brokerFenced(value: boolean) { this.setBrokerFenced(value); }

  reset(): void {
    this.heartbeatStopRequested = false;
    this.readyToUnfence = false;
    this.currentBrokerEpoch = undefined;
    this.lastSuccessfulHeartbeatAt = 0;
    this.setBrokerFenced(true);
  }

  brokerLifecycleEndpoints(
    controller: KafkaRaftController,
    logManager: KafkaLogManager,
  ): readonly KafkaControllerLifecycleEndpoint[] {
    return this.context.getControllerEndpoints(controller, logManager);
  }

  async registerBrokerWithController(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): Promise<{ readonly brokerEpoch: bigint }> {
    const address = this.context.address();
    if (!address) {
      throw new KafkaProtocolError('Kafka broker failed to acquire a listening address');
    }
    const nodeId = this.context.nodeId();
    const incarnationId = generateKafkaUuid();
    const localBroker = this.context.brokers().find((broker) => broker.nodeId === nodeId);
    const previousBrokerEpoch = logManager.getBrokerRegistration(nodeId)?.brokerEpoch ?? -1n;
    const request: KafkaBrokerRegistrationRequest = {
      brokerId: nodeId,
      clusterId: logManager.clusterId,
      incarnationId,
      listeners: this.context.listeners(),
      features: kafka44FeatureCapabilities,
      rack: localBroker?.rack ?? null,
      isMigratingZkBroker: false,
      logDirs: logManager.getLogDirectoryViews().map(({ directoryId }) => directoryId),
      previousBrokerEpoch,
    };
    const deadline = Date.now() + brokerLifecycleTimeoutMs;
    let lastError: unknown;
    while (!this.context.isClosing() && Date.now() < deadline) {
      for (const endpoint of this.brokerLifecycleEndpoints(controller, logManager)) {
        try {
          const tls = this.context.controllerTls();
          const sasl = this.context.controllerSasl();
          const response = await new KafkaRaftPeerClient({
            endpoint,
            requestTimeoutMs: 1_000,
            ...(tls === undefined ? {} : { tls }),
            ...(sasl === undefined ? {} : { sasl }),
          }).registerBroker(brokerRegistrationMaxVersion, request);
          if (response.errorCode === 0 && response.brokerEpoch >= 0n) {
            return { brokerEpoch: response.brokerEpoch };
          }
          brokerStartupDebug(
            'broker %d registration via %s:%d returned error %d',
            nodeId,
            endpoint.host,
            endpoint.port,
            response.errorCode,
          );
          if (isRetriableBrokerRegistrationError(response.errorCode)) {
            lastError = new KafkaBrokerError(response.errorCode,
              `Controller ${endpoint.host}:${endpoint.port} could not register broker ${nodeId}`);
            continue;
          }
          throw new KafkaBrokerError(response.errorCode,
            `Kafka controller rejected broker registration for broker ${nodeId}`);
        } catch (cause) {
          if (cause instanceof KafkaBrokerError && !isRetriableBrokerRegistrationError(cause.errorCode)) {
            throw cause;
          }
          lastError = cause;
          brokerStartupDebug(
            'broker %d registration via %s:%d failed: %O',
            nodeId,
            endpoint.host,
            endpoint.port,
            cause,
          );
        }
      }
      await new Promise((resolveDelay) => setTimeout(resolveDelay, 250));
    }
    throw new KafkaProtocolError(`Timed out waiting for broker ${nodeId} registration`, { cause: lastError });
  }

  async sendBrokerHeartbeat(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
    wantFence = !this.readyToUnfence,
    wantShutDown = false,
  ): Promise<KafkaBrokerHeartbeatResponse | undefined> {
    const brokerEpoch = this.currentBrokerEpoch;
    if (brokerEpoch === undefined) {
      return undefined;
    }
    const nodeId = this.context.nodeId();
    const request: KafkaBrokerHeartbeatRequest = {
      brokerId: nodeId,
      brokerEpoch,
      currentMetadataOffset: logManager.metadataLogHighWatermark,
      wantFence,
      wantShutDown,
      offlineLogDirs: [],
      cordonedLogDirs: null,
    };
    if (controller.isLeader) {
      const response = decodeBrokerHeartbeatResponse(await controller.handleBrokerHeartbeatRequest(
        brokerHeartbeatMaxVersion,
        encodeBrokerHeartbeatRequest(brokerHeartbeatMaxVersion, request),
        true,
      ));
      if (response.errorCode === 0) {
        return response;
      }
      if (response.errorCode !== notController && response.errorCode !== brokerNotAvailable) {
        throw new KafkaBrokerError(response.errorCode,
          `Kafka controller rejected broker heartbeat for broker ${nodeId}`);
      }
    }
    for (const endpoint of this.brokerLifecycleEndpoints(controller, logManager)) {
      try {
        const tls = this.context.controllerTls();
        const sasl = this.context.controllerSasl();
        const response = await new KafkaRaftPeerClient({
          endpoint,
          // Unfencing can require a metadata commit before the controller replies.
          requestTimeoutMs: this.readyToUnfence && this.fenced && !wantFence && !wantShutDown
            ? 35_000 : brokerHeartbeatRequestTimeoutMs,
          ...(tls === undefined ? {} : { tls }),
          ...(sasl === undefined ? {} : { sasl }),
        }).brokerHeartbeat(brokerHeartbeatMaxVersion, request);
        if (response.errorCode === 0) {
          return response;
        }
        if (response.errorCode === notController || response.errorCode === brokerNotAvailable) {
          continue;
        }
        throw new KafkaBrokerError(response.errorCode,
          `Kafka controller rejected broker heartbeat for broker ${nodeId}`);
      } catch (cause) {
        if (cause instanceof KafkaBrokerError && cause.errorCode !== notController &&
          cause.errorCode !== brokerNotAvailable) {
          throw cause;
        }
      }
    }
    return undefined;
  }

  async waitForBrokerUnfenced(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void> {
    this.readyToUnfence = true;
    const nodeId = this.context.nodeId();
    const deadline = Date.now() + brokerLifecycleTimeoutMs;
    let lastError: unknown;
    let lastHeartbeatState: string | undefined;
    const registrationOffset = logManager.getBrokerRegistrationRecordOffset(nodeId);
    while (!this.context.isClosing() && Date.now() < deadline) {
      try {
        const response = await this.context.sendHeartbeat(logManager, controller);
        const heartbeatState = response === undefined
          ? 'unavailable'
          : `fenced=${response.isFenced},caughtUp=${response.isCaughtUp}`;
        if (heartbeatState !== lastHeartbeatState) {
          brokerStartupDebug(
            'broker %d activation heartbeat state %s; metadata high watermark %s, registration offset %s',
            nodeId,
            heartbeatState,
            logManager.metadataLogHighWatermark.toString(),
            registrationOffset?.toString() ?? 'unavailable',
          );
          lastHeartbeatState = heartbeatState;
        }
        if (response) {
          this.lastSuccessfulHeartbeatAt = Date.now();
          if (!response.isFenced && response.isCaughtUp) {
            this.setBrokerFenced(false);
            return;
          }
        }
      } catch (cause) {
        lastError = cause;
        if (cause instanceof KafkaBrokerError && cause.errorCode === staleBrokerEpoch) {
          throw cause;
        }
      }
      await new Promise((resolveDelay) => setTimeout(resolveDelay, 250));
    }
    throw new KafkaProtocolError(`Timed out waiting for broker ${nodeId} to become active`, { cause: lastError });
  }

  startBrokerHeartbeats(logManager: KafkaLogManager, controller: KafkaRaftController): void {
    this.heartbeatStopRequested = false;
    const task = this.runBrokerHeartbeats(logManager, controller);
    this.heartbeatTask = task;
    void task.finally(() => {
      if (this.heartbeatTask === task) {
        this.heartbeatTask = undefined;
      }
    });
  }

  async runBrokerHeartbeats(logManager: KafkaLogManager, controller: KafkaRaftController): Promise<void> {
    while (!this.heartbeatStopRequested) {
      try {
        const response = await this.context.sendHeartbeat(logManager, controller);
        if (response) {
          this.lastSuccessfulHeartbeatAt = Date.now();
          this.setBrokerFenced(response.isFenced);
          if (response.shouldShutDown) {
            return;
          }
        } else if (Date.now() - this.lastSuccessfulHeartbeatAt >= brokerSessionTimeoutMs) {
          this.setBrokerFenced(true);
        }
      } catch (cause) {
        if (cause instanceof KafkaBrokerError && cause.errorCode === staleBrokerEpoch) {
          this.setBrokerFenced(true);
          return;
        }
        if (Date.now() - this.lastSuccessfulHeartbeatAt >= brokerSessionTimeoutMs) {
          this.setBrokerFenced(true);
        }
      }
      if (this.heartbeatStopRequested) {
        return;
      }
      await new Promise<void>((resolveDelay) => {
        const timer = setTimeout(() => {
          this.heartbeatStopWake = undefined;
          resolveDelay();
        }, brokerHeartbeatIntervalMs);
        this.heartbeatStopWake = () => {
          clearTimeout(timer);
          this.heartbeatStopWake = undefined;
          resolveDelay();
        };
      });
    }
  }

  async stopBrokerLifecycle(
    logManager: KafkaLogManager | undefined,
    controller: KafkaRaftController | undefined,
    controlledShutdownEnable: boolean,
    beginControlledShutdown?: () => void,
  ): Promise<void> {
    if (controlledShutdownEnable) {
      beginControlledShutdown?.();
    }
    await this.stopBrokerHeartbeats();
    if (controller && logManager && this.currentBrokerEpoch !== undefined) {
      if (controlledShutdownEnable && logManager.getConfiguredBrokerIds().length > 1) {
        await this.waitForControlledShutdown(logManager, controller);
      }
      await this.context.sendHeartbeat(logManager, controller, true, true).catch(() => undefined);
    }
    this.currentBrokerEpoch = undefined;
    this.setBrokerFenced(true);
  }

  private async waitForControlledShutdown(
    logManager: KafkaLogManager,
    controller: KafkaRaftController,
  ): Promise<void> {
    const nodeId = this.context.nodeId();
    const deadline = Date.now() + brokerControlledShutdownTimeoutMs;
    let waitingForController = false;
    while (Date.now() < deadline) {
      try {
        const response = await this.context.sendHeartbeat(logManager, controller, false, true);
        if (response) {
          this.lastSuccessfulHeartbeatAt = Date.now();
          if (response.shouldShutDown) {
            brokerStartupDebug('controller approved controlled shutdown for broker %d', nodeId);
            return;
          }
          if (!waitingForController) {
            brokerStartupDebug('broker %d is waiting for partition leadership to move', nodeId);
            waitingForController = true;
          }
        }
      } catch (cause) {
        if (cause instanceof KafkaBrokerError && cause.errorCode === staleBrokerEpoch) {
          this.setBrokerFenced(true);
          return;
        }
        brokerStartupDebug('controlled shutdown heartbeat for broker %d failed: %O', nodeId, cause);
      }
      const delayMs = Math.min(brokerHeartbeatIntervalMs, deadline - Date.now());
      if (delayMs > 0) {
        await new Promise<void>((resolveDelay) => setTimeout(resolveDelay, delayMs));
      }
    }
    brokerStartupDebug('controlled shutdown deadline reached for broker %d; continuing shutdown', nodeId);
  }

  async stopBrokerHeartbeats(): Promise<void> {
    this.heartbeatStopRequested = true;
    this.heartbeatStopWake?.();
    await this.heartbeatTask?.catch(() => undefined);
    this.heartbeatTask = undefined;
  }

  setBrokerFenced(fenced: boolean): void {
    const previous = this.fenced;
    this.fenced = fenced;
    if (previous !== fenced) {
      this.context.onFenced(fenced, previous);
    }
  }
}
