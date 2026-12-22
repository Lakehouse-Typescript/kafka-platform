import { type KafkaApiVersion } from '../protocol/api-versions.js';
import { type KafkaMetadata } from '../protocol/metadata.js';
import { type KafkaCompressionCodec } from '../protocol/produce.js';
import { type KafkaCoordinator } from '../protocol/consumer.js';
import type { KafkaConnection, KafkaResponse, KafkaTLSOptions } from '../network/kafka-connection.js';
import { type KafkaClientRequestObserver, type KafkaLogHandler } from '../observability.js';
import type { KafkaAdminApi } from './kafka-admin-api.js';
import { type KafkaSASLOptions } from './sasl.js';
import type { KafkaBrokerAddress, KafkaBrokerConnection, KafkaClientConnectionRole, PendingBufferedProduceBatch, PendingIdempotentBatch } from './kafka-client-shared.js';

export abstract class KafkaClientBase {
  protected abstract requestTransactionCoordinator(
    transactionalId: string,
    apiKey: number,
    supportedVersions: { readonly minimum: number; readonly maximum: number },
    bodyForVersion: (apiVersion: number) => Uint8Array,
    coordinatorErrorCode: (body: Uint8Array, apiVersion: number) => number,
    deliveryDeadlineMs?: number,
    retryableResponseError?: (errorCode: number) => boolean,
  ): Promise<{ readonly response: KafkaResponse; readonly apiVersion: number }>;

  protected abstract addTransactionalPartition(
    topic: string,
    partition: number,
    deliveryDeadlineMs?: number,
  ): Promise<void>;

  protected state: 'new' | 'connecting' | 'connected' | 'closed' = 'new';

  protected connection!: KafkaConnection | undefined;

  protected connectionTask!: Promise<void> | undefined;

  protected controllerBootstrapConnection!: KafkaBrokerConnection | undefined;

  protected controllerBootstrapTask!: Promise<KafkaBrokerConnection> | undefined;

  protected apiVersionList: readonly KafkaApiVersion[] = [];

  protected metadataValue!: KafkaMetadata | undefined;

  protected brokers!: readonly KafkaBrokerAddress[];

  protected controllers!: readonly KafkaBrokerAddress[];

  protected clientId!: string;

  protected bootstrapResolveTimeoutMs!: number;

  protected onLog!: KafkaLogHandler | undefined;

  protected onRequest!: KafkaClientRequestObserver | undefined;

  /** @internal */
  protected onProducerQueueTime: (durationMs: number) => void = () => undefined;

  /** @internal */
  protected onProducerThrottleTime: (durationMs: number) => void = () => undefined;

  /** @internal */
  protected onConnectionCreation: (role: KafkaClientConnectionRole) => void = () => undefined;

  protected connectionTimeoutMs!: number;

  protected requestTimeoutMs!: number;

  protected deliveryTimeoutMs!: number;

  protected metadataRefreshIntervalMs!: number;

  /** @internal */
  getMetadataRefreshIntervalMs(): number {
    return this.metadataRefreshIntervalMs;
  }

  protected maxFrameBytes!: number;

  protected enableMetricsPush!: boolean;

  protected compression!: KafkaCompressionCodec;

  protected compressionGzipLevel!: number;

  protected compressionLz4Level!: number;

  protected compressionZstdLevel!: number;

  protected batchSizeBytes!: number;

  protected bufferMemoryBytes!: number;

  protected lingerMs!: number;

  protected idempotent!: boolean;

  protected idempotentExplicitlyEnabled!: boolean;

  protected transactionalId!: string | undefined;

  protected transactionTimeoutMs!: number;

  protected enable2Pc!: boolean;

  protected tlsOptions!: KafkaTLSOptions | undefined;

  protected saslOptions!: KafkaSASLOptions | undefined;

  protected nodeConnections = new Map<number, KafkaBrokerConnection>();

  protected pendingNodeConnections = new Map<number, Promise<KafkaBrokerConnection>>();

  protected scopedNodeConnections = new Map<object, Map<number, KafkaBrokerConnection>>();

  protected pendingScopedNodeConnections = new Map<object, Map<number, Promise<KafkaBrokerConnection>>>();

  protected openingNodeConnections = new Set<KafkaConnection>();

  protected metadataRefreshTimer!: ReturnType<typeof setInterval> | undefined;

  protected metadataRefreshTask!: Promise<void> | undefined;

  protected metadataRefreshFailureReported = false;

  protected metadataRequestsInFlight = 0;

  protected producerSequences = new Map<string, number>();

  protected pendingIdempotentBatches = new Map<string, PendingIdempotentBatch>();

  protected bufferedSendPreparations = new Set<Promise<void>>();

  protected pendingSends = new Set<Promise<void>>();

  protected pendingBufferedProduceBatches = new Map<string, PendingBufferedProduceBatch>();

  protected producerId!: bigint | undefined;

  protected producerEpoch = -1;

  protected idempotentSendTail: Promise<void> = Promise.resolve();

  protected transactionCoordinator!: KafkaCoordinator | undefined;

  protected transactionPartitions = new Set<string>();

  protected transactionActive = false;

  protected transactionPreparing = false;

  protected transactionEnding = false;

  protected transactionPrepared = false;

  protected transactionV2Enabled = false;

  protected transactionV2ForCurrentTransaction = false;

  protected transactionV2UpgradePending = false;

  protected transactionHasOperations = false;

  protected transactionProducerIdentity!: { readonly producerId: bigint; readonly producerEpoch: number } | undefined;

  protected transactionFailure!: Error | undefined;

  protected nextPartition = 0;

  /** @internal */
  protected adminApi!: KafkaAdminApi;
}
