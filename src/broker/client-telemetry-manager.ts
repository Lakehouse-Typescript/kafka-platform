import {
  invalidRecord,
  invalidRequest,
  telemetryTooLarge,
  throttlingQuotaExceeded,
  unknownSubscriptionId,
  unsupportedCompressionType,
} from '../protocol/error-codes.js';
import { randomUUID } from 'node:crypto';
import { KafkaProtocolError } from '../errors.js';
import { RE2JS } from 're2js';
import {
  type KafkaGetTelemetrySubscriptionsRequest,
  type KafkaGetTelemetrySubscriptionsResponse,
  type KafkaPushTelemetryRequest,
  type KafkaPushTelemetryResponse,
} from '../protocol/telemetry.js';

const zeroUuid = 'AAAAAAAAAAAAAAAAAAAAAA';
const acceptedCompressionTypes = [4, 3, 1, 2] as const;
const clientMetricsDefaultIntervalMs = 300_000;
const clientMetricsMinimumIntervalMs = 100;
const clientMetricsMaximumIntervalMs = 3_600_000;
const clientMetricsDefaultMaxBytes = 1_048_576;
const clientMetricsCacheExpiryMs = 60_000;
const clientMetricsMaximumInstances = 16_384;
const clientMetricsExpirationSweepIntervalMs = 1_000;

export interface KafkaClientTelemetryClientContext {
  readonly clientInstanceId: string;
  readonly clientId: string | null;
  readonly clientSoftwareName: string | null;
  readonly clientSoftwareVersion: string | null;
  readonly clientAddress: string | null;
  readonly clientPort: number | null;
  readonly connectionId: string;
}

export interface KafkaClientTelemetryPush {
  readonly clientInstanceId: string;
  readonly subscriptionId: number;
  readonly compressionType: number;
  readonly metrics: Uint8Array;
  readonly terminating: boolean;
  readonly client: KafkaClientTelemetryClientContext;
}

export type KafkaClientTelemetryExporter = (push: KafkaClientTelemetryPush) => void | Promise<void>;

export interface KafkaClientTelemetryManagerOptions {
  readonly maxBytes?: number;
  readonly exporter?: KafkaClientTelemetryExporter;
}

export interface KafkaClientMetricsSubscription {
  readonly name: string;
  readonly configs: ReadonlyMap<string, string>;
}

interface ParsedSubscription {
  readonly name: string;
  readonly metrics: readonly string[];
  readonly intervalMs: number;
  readonly patterns: ReadonlyMap<string, {
    readonly source: string;
    readonly regex: ReturnType<typeof RE2JS.compile>;
  }>;
}

interface ClientInstance {
  readonly clientInstanceId: string;
  context: KafkaClientTelemetryClientContext;
  subscriptionsVersion: number;
  subscriptionId: number;
  requestedMetrics: readonly string[];
  pushIntervalMs: number;
  lastGetRequestAt: number;
  lastPushRequestAt: number;
  lastSeenAt: number;
  lastKnownError: number;
  terminating: boolean;
}

export class KafkaClientTelemetryManager {
  private readonly maxBytes: number;
  private readonly exporter: KafkaClientTelemetryExporter | undefined;
  private readonly instances = new Map<string, ClientInstance>();
  private readonly instanceIdsByConnection = new Map<string, Set<string>>();
  private subscriptions: readonly ParsedSubscription[] = [];
  private subscriptionsKey = '[]';
  private subscriptionsVersion = 0;
  private nextExpirationSweepAt = 0;

  constructor(options: KafkaClientTelemetryManagerOptions = {}) {
    this.maxBytes = options.maxBytes ?? clientMetricsDefaultMaxBytes;
    this.exporter = options.exporter;
    if (!Number.isSafeInteger(this.maxBytes) || this.maxBytes < 1 || this.maxBytes > 0x7fff_ffff) {
      throw new KafkaProtocolError('Client telemetry maximum size must be a positive INT32');
    }
  }

  get enabled(): boolean {
    return this.exporter !== undefined;
  }

  updateSubscriptions(subscriptions: readonly KafkaClientMetricsSubscription[]): void {
    const nextKey = JSON.stringify(subscriptions.map(({ name, configs }) => [name, ...configs]));
    if (nextKey === this.subscriptionsKey) {
      return;
    }
    const parsed = subscriptions.map(parseSubscription);
    this.subscriptionsKey = nextKey;
    this.subscriptions = parsed;
    this.subscriptionsVersion += 1;
  }

  getSubscriptions(request: KafkaGetTelemetrySubscriptionsRequest, context: KafkaClientTelemetryClientContext):
  KafkaGetTelemetrySubscriptionsResponse {
    const clientInstanceId = request.clientInstanceId === zeroUuid
      ? generateKafkaUuid()
      : request.clientInstanceId;
    const instance = this.clientInstance(clientInstanceId, { ...context, clientInstanceId });
    const now = Date.now();
    const errorCode = this.canUpdateGet(instance, now)
      ? 0
      : throttlingQuotaExceeded;
    if (errorCode === 0) {
      instance.lastGetRequestAt = now;
      instance.lastKnownError = 0;
    }
    this.expireInactiveInstances(now);
    return {
      throttleTimeMs: 0,
      errorCode,
      clientInstanceId,
      subscriptionId: instance.subscriptionId,
      acceptedCompressionTypes,
      pushIntervalMs: instance.pushIntervalMs,
      telemetryMaxBytes: this.maxBytes,
      deltaTemporality: true,
      requestedMetrics: instance.requestedMetrics,
    };
  }

  async pushTelemetry(
    request: KafkaPushTelemetryRequest,
    context: KafkaClientTelemetryClientContext,
  ): Promise<KafkaPushTelemetryResponse> {
    if (request.clientInstanceId === zeroUuid) {
      return { throttleTimeMs: 0, errorCode: invalidRequest };
    }
    const instance = this.clientInstance(request.clientInstanceId, context);
    const now = Date.now();
    let errorCode = 0;
    if (instance.terminating) {
      errorCode = invalidRequest;
    } else if (!this.canUpdatePush(instance, request.terminating, now)) {
      errorCode = throttlingQuotaExceeded;
    } else {
      instance.lastPushRequestAt = now;
      if (request.subscriptionId !== instance.subscriptionId) {
        errorCode = unknownSubscriptionId;
      } else if (!isSupportedCompressionType(request.compressionType)) {
        errorCode = unsupportedCompressionType;
      } else if (request.metrics.byteLength > this.maxBytes) {
        errorCode = telemetryTooLarge;
      } else if (request.metrics.byteLength > 0 && this.exporter) {
        try {
          await this.exporter({
            clientInstanceId: request.clientInstanceId,
            subscriptionId: request.subscriptionId,
            compressionType: request.compressionType,
            metrics: request.metrics,
            terminating: request.terminating,
            client: context,
          });
        } catch {
          errorCode = invalidRecord;
        }
      }
    }
    if (errorCode !== throttlingQuotaExceeded) {
      if (errorCode === 0) {
        instance.terminating = request.terminating;
      }
      instance.lastSeenAt = now;
      instance.lastKnownError = errorCode;
    }
    this.expireInactiveInstances(now);
    return { throttleTimeMs: 0, errorCode };
  }

  onDisconnect(connectionId: string): void {
    const clientInstanceIds = this.instanceIdsByConnection.get(connectionId);
    if (!clientInstanceIds) {
      return;
    }
    const clientInstanceIdSnapshot = Array.from(clientInstanceIds);
    for (const clientInstanceId of clientInstanceIdSnapshot) {
      this.removeClientInstance(clientInstanceId);
    }
  }

  private clientInstance(clientInstanceId: string, context: KafkaClientTelemetryClientContext): ClientInstance {
    const now = Date.now();
    let instance = this.instances.get(clientInstanceId);
    if (instance && instance.subscriptionsVersion < this.subscriptionsVersion) {
      instance = this.createClientInstance(clientInstanceId, context, instance);
      this.rememberClientInstance(clientInstanceId, instance);
    } else if (!instance) {
      instance = this.createClientInstance(clientInstanceId, context);
      this.rememberClientInstance(clientInstanceId, instance);
    } else {
      const previousConnectionId = instance.context.connectionId;
      instance.context = context;
      instance.lastSeenAt = now;
      this.rememberClientInstance(clientInstanceId, instance, previousConnectionId);
    }
    return instance;
  }

  private rememberClientInstance(
    clientInstanceId: string,
    instance: ClientInstance,
    previousConnectionId?: string,
  ): void {
    const previous = this.instances.get(clientInstanceId);
    const oldConnectionId = previousConnectionId ?? previous?.context.connectionId;
    if (oldConnectionId !== undefined && oldConnectionId !== instance.context.connectionId) {
      this.untrackConnectionInstance(oldConnectionId, clientInstanceId);
    }
    this.instances.delete(clientInstanceId);
    this.instances.set(clientInstanceId, instance);
    const clientInstanceIds = this.instanceIdsByConnection.get(instance.context.connectionId) ?? new Set<string>();
    clientInstanceIds.add(clientInstanceId);
    this.instanceIdsByConnection.set(instance.context.connectionId, clientInstanceIds);
    while (this.instances.size > clientMetricsMaximumInstances) {
      const oldestClientInstanceId = this.instances.keys().next().value;
      if (oldestClientInstanceId === undefined) {
        break;
      }
      this.removeClientInstance(oldestClientInstanceId);
    }
  }

  private removeClientInstance(clientInstanceId: string): void {
    const instance = this.instances.get(clientInstanceId);
    if (!instance) {
      return;
    }
    this.instances.delete(clientInstanceId);
    this.untrackConnectionInstance(instance.context.connectionId, clientInstanceId);
  }

  private untrackConnectionInstance(connectionId: string, clientInstanceId: string): void {
    const clientInstanceIds = this.instanceIdsByConnection.get(connectionId);
    if (!clientInstanceIds) {
      return;
    }
    clientInstanceIds.delete(clientInstanceId);
    if (clientInstanceIds.size === 0) {
      this.instanceIdsByConnection.delete(connectionId);
    }
  }

  private createClientInstance(
    clientInstanceId: string,
    context: KafkaClientTelemetryClientContext,
    previous?: ClientInstance,
  ): ClientInstance {
    const metrics = new Set<string>();
    let pushIntervalMs = clientMetricsDefaultIntervalMs;
    let allMetrics = false;
    for (const subscription of this.subscriptions) {
      if (!matchesSubscription(subscription, context)) {
        continue;
      }
      pushIntervalMs = Math.min(pushIntervalMs, subscription.intervalMs);
      if (subscription.metrics.includes('*')) {
        allMetrics = true;
        continue;
      }
      if (allMetrics) {
        continue;
      }
      for (const metric of subscription.metrics) {
        metrics.add(metric);
      }
    }
    if (allMetrics) {
      metrics.clear();
      metrics.add('*');
    }
    const requestedMetrics = [...metrics].sort((left, right) => left.localeCompare(right));
    return {
      clientInstanceId,
      context,
      subscriptionsVersion: this.subscriptionsVersion,
      subscriptionId: computeSubscriptionId(requestedMetrics, pushIntervalMs, clientInstanceId),
      requestedMetrics,
      pushIntervalMs,
      lastGetRequestAt: previous?.lastGetRequestAt ?? 0,
      lastPushRequestAt: previous?.lastPushRequestAt ?? 0,
      lastSeenAt: Date.now(),
      lastKnownError: previous?.lastKnownError ?? 0,
      terminating: previous?.terminating ?? false,
    };
  }

  private canUpdateGet(instance: ClientInstance, now: number): boolean {
    return now - Math.max(instance.lastGetRequestAt, instance.lastPushRequestAt) >= instance.pushIntervalMs ||
      instance.lastKnownError === unknownSubscriptionId ||
      instance.lastKnownError === unsupportedCompressionType;
  }

  private canUpdatePush(instance: ClientInstance, terminating: boolean, now: number): boolean {
    return instance.lastGetRequestAt > instance.lastPushRequestAt || terminating ||
      now - instance.lastPushRequestAt >= instance.pushIntervalMs;
  }

  private expireInactiveInstances(now: number): void {
    if (now < this.nextExpirationSweepAt) {
      return;
    }
    this.nextExpirationSweepAt = now + clientMetricsExpirationSweepIntervalMs;
    for (const [clientInstanceId, instance] of this.instances) {
      if (now - instance.lastSeenAt > Math.max(clientMetricsCacheExpiryMs, instance.pushIntervalMs * 3)) {
        this.removeClientInstance(clientInstanceId);
      }
    }
  }
}

export function validateKafkaClientMetricsSubscription(subscription: KafkaClientMetricsSubscription): void {
  if (subscription.name.length === 0) {
    throw new KafkaProtocolError('Client metrics subscription name must not be empty');
  }
  parseSubscription(subscription);
}

function parseSubscription(subscription: KafkaClientMetricsSubscription): ParsedSubscription {
  const allowedConfigNames = new Set(['metrics', 'interval.ms', 'match']);
  for (const name of subscription.configs.keys()) {
    if (!allowedConfigNames.has(name)) {
      throw new KafkaProtocolError(`Client metrics subscription ${subscription.name} has an unknown config ${name}`);
    }
  }
  const metricsValue = subscription.configs.get('metrics');
  let metrics: string[];
  if (metricsValue === undefined) {
    metrics = [];
  } else if (metricsValue.trim() === '') {
    metrics = ['*'];
  } else {
    metrics = metricsValue.split(',').map((metric) => metric.trim()).filter(Boolean);
  }
  const intervalText = subscription.configs.get('interval.ms');
  const intervalMs = intervalText === undefined ? clientMetricsDefaultIntervalMs : Number(intervalText);
  if ((intervalText !== undefined && !/^\d+$/u.test(intervalText)) || !Number.isSafeInteger(intervalMs) ||
    intervalMs < clientMetricsMinimumIntervalMs ||
    intervalMs > clientMetricsMaximumIntervalMs) {
    throw new KafkaProtocolError(`Client metrics subscription ${subscription.name} has an invalid interval.ms`);
  }
  const patterns = new Map<string, {
    readonly source: string;
    readonly regex: ReturnType<typeof RE2JS.compile>;
  }>();
  const allowedNames = new Set([
    'client_instance_id',
    'client_id',
    'client_software_name',
    'client_software_version',
    'client_source_address',
    'client_source_port',
  ]);
  for (const pattern of (subscription.configs.get('match') ?? '').split(',').filter(Boolean)) {
    const separator = pattern.indexOf('=');
    if (separator <= 0) {
      throw new KafkaProtocolError(`Client metrics subscription ${subscription.name} has an invalid match pattern`);
    }
    const key = pattern.slice(0, separator).trim();
    const source = pattern.slice(separator + 1).trim();
    if (!allowedNames.has(key)) {
      throw new KafkaProtocolError(`Client metrics subscription ${subscription.name} has an unsupported match field`);
    }
    try {
      patterns.set(key, { source, regex: RE2JS.compile(`^(?:${source})$`) });
    } catch (cause) {
      throw new KafkaProtocolError(`Client metrics subscription ${subscription.name} has an invalid match pattern`, {
        cause,
      });
    }
  }
  return { name: subscription.name, metrics, intervalMs, patterns };
}

function matchesSubscription(subscription: ParsedSubscription, context: KafkaClientTelemetryClientContext): boolean {
  const attributes = new Map<string, string | null>([
    ['client_instance_id', uuidToString(context.clientInstanceId)],
    ['client_id', context.clientId],
    ['client_software_name', context.clientSoftwareName],
    ['client_software_version', context.clientSoftwareVersion],
    ['client_source_address', context.clientAddress],
    ['client_source_port', context.clientPort === null ? null : String(context.clientPort)],
  ]);
  for (const [key, { regex }] of subscription.patterns) {
    const value = attributes.get(key);
    if (value === undefined || value === null || !regex.matches(value)) {
      return false;
    }
  }
  return true;
}

function isSupportedCompressionType(compressionType: number): boolean {
  return compressionType === 0 ||
    acceptedCompressionTypes.includes(compressionType as typeof acceptedCompressionTypes[number]);
}

function generateKafkaUuid(): string {
  const hex = randomUUID().replaceAll('-', '');
  return Buffer.from(hex, 'hex').toString('base64url');
}

function uuidToString(value: string): string {
  const bytes = Buffer.from(value, 'base64url');
  const hex = bytes.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function computeSubscriptionId(metrics: readonly string[], intervalMs: number, clientInstanceId: string): number {
  const bytes = Buffer.from(`${metrics.join(',')}${intervalMs}`, 'utf8');
  let crc = 0xffff_ffff;
  for (const byte of bytes) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit += 1) {
      crc = (crc >>> 1) ^ ((crc & 1) === 1 ? 0x82f6_3b78 : 0);
    }
  }
  const crc32c = (~crc) >>> 0;
  const uuidBytes = Buffer.from(clientInstanceId, 'base64url');
  let most = 0n;
  let least = 0n;
  for (let index = 0; index < 8; index += 1) {
    most = (most << 8n) | BigInt(uuidBytes[index] ?? 0);
    least = (least << 8n) | BigInt(uuidBytes[index + 8] ?? 0);
  }
  const uuidHash = Number(BigInt.asIntN(32, most ^ least ^ (most >> 32n) ^ (least >> 32n)));
  return (crc32c ^ uuidHash) | 0;
}
