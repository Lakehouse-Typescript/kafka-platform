import {
  concurrentTransactions,
  coordinatorNotAvailable,
  invalidProducerIdMapping,
  invalidRegularExpression,
  invalidRequest,
  invalidTransactionState,
  invalidTransactionTimeout,
  notCoordinator,
  producerFenced,
  requestTimedOut,
  transactionalIdAuthorizationFailed,
  transactionalIdNotFound,
  transactionAbortable,
  unsupportedVersion,
} from '../protocol/error-codes.js';
import { mkdir, readFile, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { RE2JS } from 're2js';
import { KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { decodeTransactionLogRecord, encodeTransactionLogKey, encodeTransactionLogValue,
  transactionStatePartition, type KafkaTransactionLogState, type KafkaTransactionPartition,
  type KafkaTransactionStatus } from '../protocol/transaction-state.js';
import { encodeRecordBatch, type KafkaProduceMessage } from '../protocol/produce.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import type {
  KafkaDescribeTransactionState,
  KafkaListTransactionsRequest,
  KafkaListTransactionsResponse,
  KafkaListedTransaction,
} from '../protocol/transaction-admin.js';
import type { KafkaLogManager } from './log-manager.js';
import type { KafkaPartitionLog } from './partition-log.js';
import type { KafkaProducerIdManager } from './producer-id-manager.js';
import {
  clientProducerIdentity,
  expectedProducerIdentity,
  isPreparingTransaction,
  partitionKey,
  sameProducerIdentity,
  validateProducer,
} from './transaction-manager-utils.js';

const stateFilename = 'transaction-state.json';
const transactionStateTopic = '__transaction_state';
const transactionStateTopicPartitions = 50;
const consumerOffsetsTopic = '__consumer_offsets';








const defaultMaxTransactionTimeoutMs = 900_000;
const maxTransactionTimeoutMs = 0x7fff_ffff;

const transactionStateWriteTimeoutMs = 30_000;

const transactionStateNames: Readonly<Record<KafkaTransactionStatus, string>> = {
  empty: 'Empty',
  ongoing: 'Ongoing',
  preparing_commit: 'PrepareCommit',
  preparing_abort: 'PrepareAbort',
  complete_commit: 'CompleteCommit',
  complete_abort: 'CompleteAbort',
};
const validTransactionStateNames = new Set([
  ...Object.values(transactionStateNames),
  'Dead',
  'PrepareEpochFence',
]);

type TransactionPartition = KafkaTransactionPartition;

interface TransactionState extends KafkaTransactionLogState {
  readonly previousProducerId: bigint;
  readonly nextProducerId: bigint;
  readonly nextProducerEpoch: number;
  readonly clientTransactionVersion: number;
  readonly lastOutcome: 'commit' | 'abort' | null;
}

interface PersistedTransactionState {
  readonly version: 1;
  readonly transactions: readonly {
    readonly transactionalId: string;
    readonly producerId: string;
    readonly producerEpoch: number;
    readonly previousProducerId?: string;
    readonly nextProducerId?: string;
    readonly nextProducerEpoch?: number;
    readonly clientTransactionVersion?: number;
    readonly transactionTimeoutMs: number;
    readonly transactionStartTimeMs: number | null;
    readonly status: KafkaTransactionStatus;
    readonly partitions: readonly TransactionPartition[];
    readonly lastOutcome: 'commit' | 'abort' | null;
    readonly lastUpdateTimeMs?: number;
  }[];
}

interface LoadedTransactionCoordinatorState {
  readonly transactions: Map<string, TransactionState>;
  readonly loadedStateOffsets: Map<number, bigint>;
  readonly loadedCoordinatorEpochs: Map<number, number>;
  readonly transactionStatePartitionById: Map<string, number>;
  stateTopicHasRecords: boolean;
}

export interface KafkaTransactionProducerIdentity {
  readonly errorCode: number;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly ongoingTxnProducerId?: bigint;
  readonly ongoingTxnProducerEpoch?: number;
}

function failedProducerIdentity(errorCode: number): KafkaTransactionProducerIdentity {
  return { errorCode, producerId: -1n, producerEpoch: -1 };
}

interface KafkaInitProducerIdOptions {
  readonly enable2Pc?: boolean;
  readonly keepPreparedTxn?: boolean;
  readonly expectedProducerId?: bigint;
  readonly expectedProducerEpoch?: number;
}

export interface KafkaTransactionManagerOptions {
  readonly brokerId?: number;
  readonly maxTransactionTimeoutMs?: number;
  readonly transaction2PcEnabled?: boolean;
  readonly writeTransactionMarkers: (request: KafkaTransactionMarkerDispatch) => Promise<void>;
}

export interface KafkaTransactionMarkerDispatch {
  readonly transactionalId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly committed: boolean;
  readonly coordinatorEpoch: number;
  readonly transactionVersion: number;
  readonly partitions: readonly KafkaTransactionPartition[];
}

export class KafkaTransactionManager {
  private transactions: Map<string, TransactionState>;
  private tail: Promise<void> = Promise.resolve();
  private expirationTimer: ReturnType<typeof setInterval> | undefined;
  private expirationCheckPending = false;
  private closed = false;
  private readonly loadedStateOffsets: Map<number, bigint>;
  private readonly loadedCoordinatorEpochs: Map<number, number>;
  private readonly transactionStatePartitionById: Map<string, number>;

  private constructor(
    private readonly logDirectory: string,
    private readonly logManager: KafkaLogManager,
    private readonly producerIdManager: KafkaProducerIdManager,
    transactions: Map<string, TransactionState>,
    loadedStateOffsets: Map<number, bigint>,
    loadedCoordinatorEpochs: Map<number, number>,
    transactionStatePartitionById: Map<string, number>,
    private readonly brokerId: number | undefined,
    private readonly maxTransactionTimeoutMs: number,
    private readonly transaction2PcEnabled: boolean,
    private readonly writeTransactionMarkers: (request: KafkaTransactionMarkerDispatch) => Promise<void>,
  ) {
    this.transactions = transactions;
    this.loadedStateOffsets = loadedStateOffsets;
    this.loadedCoordinatorEpochs = loadedCoordinatorEpochs;
    this.transactionStatePartitionById = transactionStatePartitionById;
  }

  static async open(
    logDirectory: string,
    logManager: KafkaLogManager,
    producerIdManager: KafkaProducerIdManager,
    isControllerLeader = true,
    options: KafkaTransactionManagerOptions,
  ): Promise<KafkaTransactionManager> {
    validateTransactionManagerOptions(options);
    const maxTransactionTimeoutMs = options.maxTransactionTimeoutMs ?? defaultMaxTransactionTimeoutMs;
    const transaction2PcEnabled = options.transaction2PcEnabled ?? false;
    await mkdir(logDirectory, { recursive: true });
    const localTopic = logManager.getTopic(transactionStateTopic);
    const statePartitions = localTopic ?? (isControllerLeader
      ? await logManager.ensureTopic(transactionStateTopic, transactionStateTopicPartitions)
      : []);
    const loadedState = await loadTransactionCoordinatorState(logManager, statePartitions);
    const manager = new KafkaTransactionManager(
      logDirectory,
      logManager,
      producerIdManager,
      loadedState.transactions,
      loadedState.loadedStateOffsets,
      loadedState.loadedCoordinatorEpochs,
      loadedState.transactionStatePartitionById,
      options.brokerId,
      maxTransactionTimeoutMs,
      transaction2PcEnabled,
      options.writeTransactionMarkers,
    );
    await manager.migrateLegacyStateIfNeeded(loadedState.stateTopicHasRecords, statePartitions.length);
    manager.scheduleExpirationChecks();
    return manager;
  }

  private async migrateLegacyStateIfNeeded(stateTopicHasRecords: boolean, statePartitionCount: number): Promise<void> {
    if (stateTopicHasRecords || statePartitionCount === 0) {
      return;
    }
    const legacyStates = await this.readLegacyStates();
    for (const state of legacyStates) {
      await this.replaceState(state.transactionalId, state);
    }
    if (legacyStates.length > 0) {
      await this.archiveLegacyState();
    }
  }

  private scheduleExpirationChecks(): void {
    this.expirationTimer = setInterval(() => {
      if (this.expirationCheckPending) {
        return;
      }
      this.expirationCheckPending = true;
      void this.enqueue(() => this.abortExpiredTransactions())
        .catch(() => undefined)
        .finally(() => {
          this.expirationCheckPending = false;
        });
    }, 1_000);
    this.expirationTimer.unref?.();
  }

  initProducerId(
    transactionalId: string,
    transactionTimeoutMs: number,
    options: KafkaInitProducerIdOptions = {},
  ): Promise<KafkaTransactionProducerIdentity> {
    return this.enqueue(() => this.initializeProducerId(transactionalId, transactionTimeoutMs, options));
  }

  private async initializeProducerId(
    transactionalId: string,
    transactionTimeoutMs: number,
    options: KafkaInitProducerIdOptions,
  ): Promise<KafkaTransactionProducerIdentity> {
    if (transactionalId.length === 0) {
      return failedProducerIdentity(invalidRequest);
    }
    try {
      await this.refreshCoordinatorState(transactionalId);
    } catch (cause) {
      return failedProducerIdentity(cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable);
    }
    const optionError = this.validateInitProducerIdOptions(transactionTimeoutMs, options);
    if (optionError !== 0) {
      return failedProducerIdentity(optionError);
    }
    const existing = this.transactions.get(transactionalId);
    const expectedIdentity = expectedProducerIdentity(options);
    if (existing && expectedIdentity && !sameProducerIdentity(expectedIdentity, clientProducerIdentity(existing))) {
      return failedProducerIdentity(producerFenced);
    }
    const preparedIdentity = await this.keepPreparedTransaction(transactionalId, existing, options);
    if (preparedIdentity) {
      return preparedIdentity;
    }
    if (options.keepPreparedTxn && isPreparingTransaction(existing)) {
      return failedProducerIdentity(concurrentTransactions);
    }
    await this.finishPreviousTransaction(existing);
    return this.createProducerIdentity(transactionalId, transactionTimeoutMs, options.enable2Pc ?? false);
  }

  private validateInitProducerIdOptions(
    transactionTimeoutMs: number,
    options: KafkaInitProducerIdOptions,
  ): number {
    if (options.enable2Pc && !this.transaction2PcEnabled) {
      return transactionalIdAuthorizationFailed;
    }
    if (options.keepPreparedTxn && expectedProducerIdentity(options) !== undefined) {
      return invalidRequest;
    }
    if (options.keepPreparedTxn && this.transactionVersionLevel() < 2) {
      return unsupportedVersion;
    }
    if (!options.enable2Pc && (!Number.isSafeInteger(transactionTimeoutMs) || transactionTimeoutMs < 1 ||
      transactionTimeoutMs > this.maxTransactionTimeoutMs)) {
      return invalidTransactionTimeout;
    }
    if ((options.expectedProducerId === undefined) !== (options.expectedProducerEpoch === undefined)) {
      return invalidRequest;
    }
    return 0;
  }

  private async keepPreparedTransaction(
    transactionalId: string,
    existing: TransactionState | undefined,
    options: KafkaInitProducerIdOptions,
  ): Promise<KafkaTransactionProducerIdentity | undefined> {
    if (!options.keepPreparedTxn || existing?.status !== 'ongoing') {
      return undefined;
    }
    if ((existing.transactionTimeoutMs === maxTransactionTimeoutMs) !== (options.enable2Pc ?? false)) {
      return failedProducerIdentity(invalidTransactionState);
    }
    const clientIdentity = clientProducerIdentity(existing);
    let nextProducerId = clientIdentity.producerId;
    let nextProducerEpoch = clientIdentity.producerEpoch + 1;
    if (clientIdentity.producerEpoch >= 0x7ffe) {
      nextProducerId = await this.producerIdManager.allocate();
      nextProducerEpoch = 0;
    }
    await this.replaceState(transactionalId, {
      ...existing,
      nextProducerId,
      nextProducerEpoch,
    });
    return {
      errorCode: 0,
      producerId: nextProducerId,
      producerEpoch: nextProducerEpoch,
      ongoingTxnProducerId: existing.producerId,
      ongoingTxnProducerEpoch: existing.producerEpoch,
    };
  }

  private async finishPreviousTransaction(existing: TransactionState | undefined): Promise<void> {
    if (!existing) {
      return;
    }
    if (existing.status === 'ongoing') {
      await this.finishTransaction(existing, false, this.transactionVersionLevel());
    } else if (isPreparingTransaction(existing)) {
      await this.finishTransaction(existing, existing.status === 'preparing_commit');
    }
  }

  private async createProducerIdentity(
    transactionalId: string,
    transactionTimeoutMs: number,
    enable2Pc: boolean,
  ): Promise<KafkaTransactionProducerIdentity> {
    const settled = this.transactions.get(transactionalId);
    let producerId = settled?.producerId ?? -1n;
    let producerEpoch = settled === undefined ? 0 : settled.producerEpoch + 1;
    if (settled === undefined || settled.producerEpoch >= 0x7ffe) {
      producerId = await this.producerIdManager.allocate();
      producerEpoch = 0;
    }
    const next: TransactionState = {
      transactionalId,
      producerId,
      producerEpoch,
      previousProducerId: settled?.producerId ?? -1n,
      nextProducerId: -1n,
      nextProducerEpoch: -1,
      clientTransactionVersion: 0,
      transactionTimeoutMs: enable2Pc ? maxTransactionTimeoutMs : transactionTimeoutMs,
      transactionStartTimeMs: null,
      status: 'empty',
      partitions: [],
      lastOutcome: null,
      lastUpdateTimeMs: Date.now(),
    };
    await this.replaceState(transactionalId, next);
    return { errorCode: 0, producerId, producerEpoch };
  }

  transactionCoordinatorError(transactionalId: string): number {
    try {
      this.assertStateTopicAvailable(transactionalId);
      return 0;
    } catch (cause) {
      return cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
    }
  }

  describeTransaction(transactionalId: string): KafkaDescribeTransactionState {
    const emptyResult: KafkaDescribeTransactionState = {
      errorCode: 0,
      transactionalId,
      transactionState: '',
      transactionTimeoutMs: 0,
      transactionStartTimeMs: -1n,
      producerId: -1n,
      producerEpoch: -1,
      topics: [],
    };
    if (transactionalId.length === 0) {
      return { ...emptyResult, errorCode: invalidRequest };
    }
    const coordinatorError = this.transactionCoordinatorError(transactionalId);
    if (coordinatorError !== 0) {
      return { ...emptyResult, errorCode: coordinatorError };
    }
    const state = this.transactions.get(transactionalId);
    if (!state) {
      return { ...emptyResult, errorCode: transactionalIdNotFound };
    }
    const groupedPartitions = new Map<string, number[]>();
    for (const partition of state.partitions) {
      const partitions = groupedPartitions.get(partition.topic) ?? [];
      partitions.push(partition.partition);
      groupedPartitions.set(partition.topic, partitions);
    }
    const topics = [...groupedPartitions]
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([name, partitions]) => ({ name, partitions: partitions.sort((left, right) => left - right) }));
    return {
      errorCode: 0,
      transactionalId,
      transactionState: transactionStateNames[state.status],
      transactionTimeoutMs: state.transactionTimeoutMs,
      transactionStartTimeMs: BigInt(state.transactionStartTimeMs ?? -1),
      producerId: state.producerId,
      producerEpoch: state.producerEpoch,
      topics,
    };
  }

  describeTransactionAsync(transactionalId: string): Promise<KafkaDescribeTransactionState> {
    return this.enqueue(async () => {
      if (transactionalId.length === 0) {
        return this.describeTransaction(transactionalId);
      }
      try {
        await this.refreshCoordinatorState(transactionalId);
      } catch (cause) {
        const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
        return {
          errorCode,
          transactionalId,
          transactionState: '',
          transactionTimeoutMs: 0,
          transactionStartTimeMs: -1n,
          producerId: -1n,
          producerEpoch: -1,
          topics: [],
        };
      }
      return this.describeTransaction(transactionalId);
    });
  }

  listTransactions(request: KafkaListTransactionsRequest): KafkaListTransactionsResponse {
    const partitions = this.logManager.getTopic(transactionStateTopic);
    if (!partitions || partitions.length === 0) {
      return {
        throttleTimeMs: 0,
        errorCode: coordinatorNotAvailable,
        unknownStateFilters: [],
        transactionStates: [],
      };
    }

    const stateFilters = request.stateFilters ?? [];
    const acceptedStateFilters = new Set(stateFilters.filter((state) => validTransactionStateNames.has(state)));
    const unknownStateFilters = [...new Set(stateFilters.filter((state) => !validTransactionStateNames.has(state)))];
    const producerIdFilters = new Set(request.producerIdFilters ?? []);
    const durationFilterMs = request.durationFilterMs ?? -1n;
    let transactionIdPattern: RE2JS | undefined;
    if (request.transactionalIdPattern) {
      try {
        transactionIdPattern = RE2JS.compile(request.transactionalIdPattern);
      } catch {
        return {
          throttleTimeMs: 0,
          errorCode: invalidRegularExpression,
          unknownStateFilters: [],
          transactionStates: [],
        };
      }
    }

    const now = BigInt(Date.now());
    const transactionStates: KafkaListedTransaction[] = [];
    for (const state of this.transactions.values()) {
      const partition = transactionStatePartition(state.transactionalId, partitions.length);
      if (this.brokerId !== undefined) {
        const leaderId = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partition]?.leaderId;
        if (leaderId !== this.brokerId) {
          continue;
        }
      }
      const stateName = transactionStateNames[state.status];
      if (producerIdFilters.size > 0 && !producerIdFilters.has(state.producerId)) {
        continue;
      }
      if (stateFilters.length > 0 && !acceptedStateFilters.has(stateName)) {
        continue;
      }
      if (durationFilterMs >= 0n && now - BigInt(state.transactionStartTimeMs ?? -1) <= durationFilterMs) {
        continue;
      }
      if (transactionIdPattern && !transactionIdPattern.testExact(state.transactionalId)) {
        continue;
      }
      transactionStates.push({
        transactionalId: state.transactionalId,
        producerId: state.producerId,
        transactionState: stateName,
      });
    }
    transactionStates.sort((left, right) => left.transactionalId.localeCompare(right.transactionalId));
    return { throttleTimeMs: 0, errorCode: 0, unknownStateFilters, transactionStates };
  }

  listTransactionsAsync(request: KafkaListTransactionsRequest): Promise<KafkaListTransactionsResponse> {
    return this.enqueue(async () => {
      const current = this.listTransactions(request);
      if (current.errorCode !== 0) {
        return current;
      }
      try {
        await this.refreshAllCoordinatorPartitions();
      } catch (cause) {
        return {
          ...current,
          errorCode: cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable,
          transactionStates: [],
        };
      }
      return this.listTransactions(request);
    });
  }

  validateTransactionalOffsetCommit(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
  ): Promise<number> {
    return this.enqueue(async () => {
      try {
        await this.refreshCoordinatorState(transactionalId);
      } catch (cause) {
        return cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      }
      const current = this.transactions.get(transactionalId);
      const identityError = validateProducer(current, producerId, producerEpoch);
      if (identityError !== 0 || !current) {
        return identityError;
      }
      if (current.nextProducerId !== -1n) {
        return producerFenced;
      }
      return current.status === 'ongoing' ? 0 : invalidTransactionState;
    });
  }

  addPartitions(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    partitions: readonly TransactionPartition[],
  ): Promise<number> {
    return this.enqueue(async () => {
      try {
        await this.refreshCoordinatorState(transactionalId);
      } catch (cause) {
        return cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
      }
      const current = this.transactions.get(transactionalId);
      if (!current) {
        return invalidProducerIdMapping;
      }
      if (current.nextProducerId !== -1n) {
        return producerFenced;
      }
      const identityError = validateProducer(current, producerId, producerEpoch);
      if (identityError !== 0) {
        return identityError;
      }
      if (current.status === 'preparing_commit' || current.status === 'preparing_abort') {
        return concurrentTransactions;
      }
      const nextPartitions = new Map(current.partitions.map((partition) => [partitionKey(partition), partition]));
      for (const partition of partitions) {
        nextPartitions.set(partitionKey(partition), partition);
      }
      if ((current.status === 'ongoing' || current.status === 'complete_commit' ||
        current.status === 'complete_abort' || current.status === 'empty') &&
        partitions.length === 0) {
        return 0;
      }
      if (current.status === 'ongoing' && nextPartitions.size === current.partitions.length) {
        return 0;
      }
      await this.replaceState(transactionalId, {
        ...current,
        status: 'ongoing',
        previousProducerId: current.producerId,
        nextProducerId: -1n,
        nextProducerEpoch: -1,
        clientTransactionVersion: 0,
        transactionStartTimeMs: current.status !== 'ongoing' && partitions.length > 0
          ? Date.now()
          : current.transactionStartTimeMs,
        partitions: [...nextPartitions.values()],
      });
      return 0;
    });
  }

  verifyPartitions(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    partitions: readonly TransactionPartition[],
    missingPartitionError = transactionAbortable,
  ): Promise<readonly number[]> {
    return this.enqueue(async () => {
      try {
        await this.refreshCoordinatorState(transactionalId);
      } catch (cause) {
        const errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
        return partitions.map(() => errorCode);
      }
      const current = this.transactions.get(transactionalId);
      if (!current) {
        return partitions.map(() => invalidProducerIdMapping);
      }
      if (current.nextProducerId !== -1n) {
        return partitions.map(() => producerFenced);
      }
      const identityError = validateProducer(current, producerId, producerEpoch);
      if (identityError !== 0) {
        return partitions.map(() => identityError);
      }
      if (current.status === 'preparing_commit' || current.status === 'preparing_abort') {
        return partitions.map(() => concurrentTransactions);
      }
      const currentPartitions = new Set(current.partitions.map(partitionKey));
      return partitions.map((partition) =>
        currentPartitions.has(partitionKey(partition)) ? 0 : missingPartitionError);
    });
  }

  addOffsetsToTransaction(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    groupOffsetPartition: number,
  ): Promise<number> {
    return this.addPartitions(transactionalId, producerId, producerEpoch, [{
      topic: consumerOffsetsTopic,
      partition: groupOffsetPartition,
    }]);
  }

  appendTransactional(
    transactionalId: string,
    topic: string,
    partition: number,
    recordSet: Uint8Array,
    leaderEpoch: number,
    ensureTransactionPartition?: (producerId: bigint, producerEpoch: number) => Promise<void>,
  ): Promise<bigint> {
    const append = async (): Promise<bigint> => {
      if (this.brokerId === undefined) {
        this.assertStateTopicAvailable(transactionalId);
      } else if (transactionalId.length === 0) {
        throw new KafkaProduceError(invalidTransactionState, 'Kafka transactional Produce ID is empty');
      }
      const batches = decodeRecordSetWithPosition(recordSet).batches;
      const producerId = batches[0]?.producerId;
      const producerEpoch = batches[0]?.producerEpoch;
      if (producerId === undefined || producerEpoch === undefined || batches.length === 0 ||
        batches.some((batch) => !batch.isTransactional || batch.isControlBatch ||
          batch.producerId !== producerId || batch.producerEpoch !== producerEpoch)) {
        throw new KafkaProduceError(invalidTransactionState,
          'Kafka transactional Produce batch metadata is invalid');
      }
      if (this.brokerId === undefined) {
        const current = this.transactions.get(transactionalId);
        const identityError = current && current.nextProducerId !== -1n
          ? producerFenced
          : validateProducer(current, producerId, producerEpoch);
        if (identityError !== 0 || current?.status !== 'ongoing' ||
          !current.partitions.some((entry) => entry.topic === topic && entry.partition === partition)) {
          throw new KafkaProduceError(identityError || invalidTransactionState,
            'Kafka transactional Produce request does not match an active transaction');
        }
      }
      const log = this.logManager.getTopic(topic)?.[partition];
      if (!log) {
        throw new KafkaProduceError(3, `Kafka topic ${topic} partition ${partition} does not exist`);
      }
      const offset = await log.appendTransactional(
        recordSet,
        producerId,
        producerEpoch,
        leaderEpoch,
        ensureTransactionPartition,
      );
      this.logManager.notifyRecordsAppended();
      return offset;
    };
    return this.brokerId !== undefined && ensureTransactionPartition
      ? append()
      : this.enqueue(append);
  }

  appendCoordinatorGeneratedTransactionalBatch(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
    messages: readonly KafkaProduceMessage[],
  ): Promise<bigint> {
    return this.enqueue(async () => {
      if (this.brokerId === undefined) {
        this.assertStateTopicAvailable(transactionalId);
        const current = this.transactions.get(transactionalId);
        const identityError = current && current.nextProducerId !== -1n
          ? producerFenced
          : validateProducer(current, producerId, producerEpoch);
        if (identityError !== 0 || current?.status !== 'ongoing' ||
          !current.partitions.some((entry) => entry.topic === topic && entry.partition === partition)) {
          throw new KafkaProduceError(identityError || invalidTransactionState,
            'Kafka transactional coordinator append does not match an active transaction');
        }
      } else if (transactionalId.length === 0) {
        throw new KafkaProduceError(invalidTransactionState, 'Kafka transactional Produce ID is empty');
      }
      const log = this.logManager.getTopic(topic)?.[partition];
      if (!log) {
        throw new KafkaProduceError(3, `Kafka topic ${topic} partition ${partition} does not exist`);
      }
      const leaderEpoch = this.logManager.getTopicPartitionMetadata(topic)[partition]?.leaderEpoch;
      if (leaderEpoch === undefined) {
        throw new KafkaProduceError(3, `Kafka topic ${topic} partition ${partition} has no leader metadata`);
      }
      const recordSet = encodeRecordBatch(messages, this.logManager.maxBatchBytes, {
        producerId,
        producerEpoch,
        baseSequence: -1,
        isTransactional: true,
        coordinatorGenerated: true,
      });
      const offset = await log.appendCoordinatorGeneratedTransactionalBatch(
        recordSet,
        producerId,
        producerEpoch,
        leaderEpoch,
      );
      this.logManager.notifyRecordsAppended();
      return offset;
    });
  }

  endTransaction(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    committed: boolean,
    apiVersion = 4,
  ): Promise<KafkaTransactionProducerIdentity> {
    return this.enqueue(() => this.endTransactionWithinQueue(
      transactionalId,
      producerId,
      producerEpoch,
      committed,
      apiVersion,
    ));
  }

  private async endTransactionWithinQueue(
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    committed: boolean,
    apiVersion: number,
  ): Promise<KafkaTransactionProducerIdentity> {
    try {
      await this.refreshCoordinatorState(transactionalId);
    } catch (cause) {
      return transactionIdentityError(cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable);
    }
    const current = this.transactions.get(transactionalId);
    if (!current) {
      return transactionIdentityError(invalidProducerIdMapping);
    }
    const plan = planEndTransaction(current, producerId, producerEpoch, committed, apiVersion >= 5);
    if (plan.kind === 'error') {
      return transactionIdentityError(plan.errorCode);
    }
    if (plan.kind === 'success') {
      return transactionIdentitySuccess(current);
    }
    try {
      await this.finishTransaction(current, committed, plan.clientTransactionVersion);
    } catch (cause) {
      if (cause instanceof KafkaProduceError) {
        return transactionIdentityError(cause.errorCode);
      }
      throw cause;
    }
    const completed = this.transactions.get(transactionalId);
    return completed ? transactionIdentitySuccess(completed) : transactionIdentityError(coordinatorNotAvailable);
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.expirationTimer !== undefined) {
      clearInterval(this.expirationTimer);
      this.expirationTimer = undefined;
    }
    await this.tail;
  }

  private async abortExpiredTransactions(): Promise<void> {
    const localCoordinatorPartitions = await this.refreshAllCoordinatorPartitions();
    const now = Date.now();
    const transactionsSnapshot = Array.from(this.transactions.values());
    for (const previous of transactionsSnapshot) {
      try {
        const partition = this.transactionStatePartitionById.get(previous.transactionalId);
        const transaction = this.transactions.get(previous.transactionalId);
        if (partition === undefined || !localCoordinatorPartitions.has(partition) || !transaction) {
          continue;
        }
        if (transaction.status === 'preparing_commit' || transaction.status === 'preparing_abort') {
          await this.finishTransaction(transaction, transaction.status === 'preparing_commit');
        } else if (transaction.status === 'ongoing' && transaction.transactionStartTimeMs !== null &&
          transaction.transactionTimeoutMs !== maxTransactionTimeoutMs &&
          now - transaction.transactionStartTimeMs >= transaction.transactionTimeoutMs) {
          await this.finishTransaction(transaction, false, this.transactionVersionLevel());
        }
      } catch (cause) {
        if (!(cause instanceof KafkaProduceError)) {
          throw cause;
        }
      }
    }
  }

  private async finishTransaction(
    transaction: TransactionState,
    committed: boolean,
    clientTransactionVersion = transaction.clientTransactionVersion,
  ): Promise<void> {
    const prepared = await this.prepareTransactionCompletion(transaction, committed, clientTransactionVersion);
    await this.writeTransactionMarkersForCompletion(prepared, committed);
    await this.persistTransactionCompletion(prepared, committed);
  }

  private async prepareTransactionCompletion(
    transaction: TransactionState,
    committed: boolean,
    clientTransactionVersion: number,
  ): Promise<TransactionState> {
    if (isPreparingTransaction(transaction)) {
      return transaction;
    }
    const clientIdentity = clientProducerIdentity(transaction);
    const clientEpochExhausted = clientTransactionVersion >= 2 && clientIdentity.producerEpoch >= 0x7ffe;
    const hasNextProducerEpoch = transaction.nextProducerId !== -1n;
    let nextProducerId = -1n;
    let nextProducerEpoch = -1;
    if (clientEpochExhausted) {
      nextProducerId = await this.producerIdManager.allocate();
      nextProducerEpoch = 0;
    } else if (hasNextProducerEpoch) {
      nextProducerId = clientIdentity.producerId;
      nextProducerEpoch = clientIdentity.producerEpoch + 1;
    }
    const prepared: TransactionState = {
      ...transaction,
      status: committed ? 'preparing_commit' : 'preparing_abort',
      producerEpoch: clientTransactionVersion >= 2 && transaction.producerEpoch < 0x7fff
        ? transaction.producerEpoch + 1
        : transaction.producerEpoch,
      previousProducerId: clientIdentity.producerId,
      nextProducerId,
      nextProducerEpoch,
      clientTransactionVersion,
      transactionStartTimeMs: transaction.transactionStartTimeMs ?? Date.now(),
    };
    await this.replaceState(transaction.transactionalId, prepared);
    return prepared;
  }

  private async writeTransactionMarkersForCompletion(
    prepared: TransactionState,
    committed: boolean,
  ): Promise<void> {
    if (prepared.partitions.length === 0) {
      return;
    }
    const statePartitions = this.logManager.getTopic(transactionStateTopic) ?? [];
    if (statePartitions.length === 0) {
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction state coordinator is not available');
    }
    const statePartition = transactionStatePartition(prepared.transactionalId, statePartitions.length);
    const coordinatorEpoch = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[statePartition]?.leaderEpoch;
    if (coordinatorEpoch === undefined) {
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction coordinator epoch is not available');
    }
    try {
      await this.writeTransactionMarkers({
        transactionalId: prepared.transactionalId,
        producerId: prepared.producerId,
        producerEpoch: prepared.producerEpoch,
        committed,
        coordinatorEpoch,
        transactionVersion: prepared.clientTransactionVersion,
        partitions: prepared.partitions,
      });
    } catch (cause) {
      if (cause instanceof KafkaProduceError) {
        throw cause;
      }
      throw new KafkaProduceError(coordinatorNotAvailable,
        'Kafka transaction markers could not be delivered', undefined, undefined);
    }
  }

  private async persistTransactionCompletion(prepared: TransactionState, committed: boolean): Promise<void> {
    const hasNextProducerEpoch = prepared.clientTransactionVersion >= 2 && prepared.nextProducerId !== -1n;
    const completedProducerId = hasNextProducerEpoch ? prepared.nextProducerId : prepared.producerId;
    let completedProducerEpoch = prepared.producerEpoch;
    if (hasNextProducerEpoch) {
      completedProducerEpoch = prepared.nextProducerEpoch === -1 ? 0 : prepared.nextProducerEpoch;
    }
    await this.replaceState(prepared.transactionalId, {
      ...prepared,
      producerId: completedProducerId,
      producerEpoch: completedProducerEpoch,
      previousProducerId: prepared.previousProducerId,
      nextProducerId: -1n,
      nextProducerEpoch: -1,
      status: committed ? 'complete_commit' : 'complete_abort',
      transactionStartTimeMs: null,
      partitions: [],
      lastOutcome: committed ? 'commit' : 'abort',
    });
  }

  private async replaceState(transactionalId: string, next: TransactionState): Promise<void> {
    const persisted: TransactionState = { ...next, lastUpdateTimeMs: Date.now() };
    const nextTransactions = new Map(this.transactions);
    nextTransactions.set(transactionalId, persisted);
    await this.persist(persisted);
    this.transactions = nextTransactions;
    this.transactionStatePartitionById.set(
      transactionalId,
      transactionStatePartition(transactionalId, (this.logManager.getTopic(transactionStateTopic) ?? []).length),
    );
  }

  private async persist(state: TransactionState): Promise<void> {
    const partitions = this.logManager.getTopic(transactionStateTopic) ?? [];
    if (partitions.length === 0) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka transaction state coordinator is not available');
    }
    const partition = transactionStatePartition(state.transactionalId, partitions.length);
    const log = partitions[partition];
    if (!log) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka transaction state partition is not available');
    }
    this.assertStateTopicAvailable(state.transactionalId);
    const coordinatorMetadata = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partition];
    if (!coordinatorMetadata || coordinatorMetadata.leaderEpoch === undefined) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka transaction state partition has no leader epoch');
    }
    await this.waitForStatePartitionHighWatermark(partition, log, coordinatorMetadata.leaderEpoch);
    const batch = encodeRecordBatch([{
      key: encodeTransactionLogKey(state.transactionalId),
      value: encodeTransactionLogValue(state),
      timestamp: state.lastUpdateTimeMs,
    }], this.logManager.maxBatchBytes, { partitionLeaderEpoch: coordinatorMetadata.leaderEpoch });
    let appendOffset: bigint;
    try {
      appendOffset = await log.append(batch, coordinatorMetadata.leaderEpoch);
      this.logManager.notifyRecordsAppended();
      const replicated = await this.logManager.waitForHighWatermark(
        log,
        appendOffset + 1n,
        transactionStateWriteTimeoutMs,
      );
      if (!replicated) {
        throw new KafkaProduceError(
          requestTimedOut,
          'Kafka transaction state was not replicated before the coordinator timeout',
        );
      }
    } catch (cause) {
      if (cause instanceof KafkaProduceError) {
        throw cause;
      }
      throw new KafkaProtocolError('Kafka transaction state could not be appended to __transaction_state', { cause });
    }
    const currentCoordinatorMetadata = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partition];
    if (this.brokerId !== undefined && (currentCoordinatorMetadata?.leaderId !== this.brokerId ||
      currentCoordinatorMetadata.leaderEpoch !== coordinatorMetadata.leaderEpoch)) {
      throw new KafkaProduceError(notCoordinator, 'Kafka transaction coordinator changed during state replication');
    }
    this.loadedStateOffsets.set(partition, appendOffset + 1n);
    if (this.brokerId !== undefined) {
      const coordinatorEpoch = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partition]?.leaderEpoch;
      if (coordinatorEpoch !== undefined) {
        this.loadedCoordinatorEpochs.set(partition, coordinatorEpoch);
      }
    }
    this.transactionStatePartitionById.set(state.transactionalId, partition);
  }

  private async readLegacyStates(): Promise<TransactionState[]> {
    const statePath = join(this.logDirectory, stateFilename);
    try {
      const parsed: unknown = JSON.parse(await readFile(statePath, 'utf8'));
      if (!isPersistedState(parsed, maxTransactionTimeoutMs)) {
        throw new KafkaProtocolError('Kafka legacy transaction state has invalid data');
      }
      return parsed.transactions.map((persisted) => ({
        ...persisted,
        producerId: BigInt(persisted.producerId),
        previousProducerId: persisted.previousProducerId === undefined ? -1n : BigInt(persisted.previousProducerId),
        nextProducerId: persisted.nextProducerId === undefined ? -1n : BigInt(persisted.nextProducerId),
        nextProducerEpoch: persisted.nextProducerEpoch ?? -1,
        clientTransactionVersion: persisted.clientTransactionVersion ?? 0,
        lastUpdateTimeMs: persisted.lastUpdateTimeMs ?? Date.now(),
      }));
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
        return [];
      }
      if (cause instanceof KafkaProtocolError) {
        throw cause;
      }
      throw new KafkaProtocolError('Kafka legacy transaction state could not be read', { cause });
    }
  }

  private async archiveLegacyState(): Promise<void> {
    const statePath = join(this.logDirectory, stateFilename);
    const archivePath = `${statePath}.migrated`;
    try {
      await readFile(archivePath);
      return;
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError('Kafka transaction state archive could not be checked', { cause });
      }
    }
    await rename(statePath, archivePath).catch((cause: unknown) => {
      if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw new KafkaProtocolError('Kafka legacy transaction state could not be archived', { cause });
      }
    });
  }

  private transactionVersionLevel(): number {
    return this.logManager.getFeatureLevel('transaction.version');
  }

  private assertStateTopicAvailable(transactionalId: string): void {
    if (transactionalId.length === 0) {
      throw new KafkaProduceError(invalidRequest, 'Kafka transactional ID must not be empty');
    }
    const partitions = this.logManager.getTopic(transactionStateTopic);
    if (!partitions || partitions.length === 0) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka transaction state coordinator is not available');
    }
    const partitionIndex = transactionStatePartition(transactionalId, partitions.length);
    if (!partitions[partitionIndex]) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka transaction state partition is not available');
    }
    if (this.brokerId === undefined) {
      return;
    }
    const metadata = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partitionIndex];
    if (!metadata || metadata.leaderId < 0 || metadata.leaderEpoch === undefined) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka transaction state partition has no leader');
    }
    if (metadata.leaderId !== this.brokerId) {
      throw new KafkaProduceError(notCoordinator, 'Kafka broker is not the transaction coordinator');
    }
  }

  private async refreshCoordinatorState(transactionalId: string): Promise<void> {
    this.assertStateTopicAvailable(transactionalId);
    if (this.brokerId === undefined) {
      return;
    }
    const partitions = this.logManager.getTopic(transactionStateTopic) ?? [];
    const partitionIndex = transactionStatePartition(transactionalId, partitions.length);
    await this.refreshCoordinatorPartition(partitionIndex);
  }

  private async refreshAllCoordinatorPartitions(): Promise<Set<number>> {
    const localCoordinatorPartitions = new Set<number>();
    if (this.brokerId === undefined) {
      return localCoordinatorPartitions;
    }
    const metadata = this.logManager.getTopicPartitionMetadata(transactionStateTopic);
    for (const partition of metadata) {
      if (partition.leaderId === this.brokerId) {
        await this.refreshCoordinatorPartition(partition.partition);
        localCoordinatorPartitions.add(partition.partition);
      }
    }
    return localCoordinatorPartitions;
  }

  private async waitForStatePartitionHighWatermark(
    partitionIndex: number,
    log: KafkaPartitionLog,
    leaderEpoch: number,
  ): Promise<void> {
    const deadline = Date.now() + transactionStateWriteTimeoutMs;
    while (true) {
      if (log.highWatermark > log.logEndOffset) {
        throw new KafkaProtocolError('Kafka transaction state high watermark is beyond the log end offset');
      }
      if (log.highWatermark >= log.logEndOffset) {
        break;
      }
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        throw new KafkaProduceError(
          requestTimedOut,
          'Kafka transaction state log did not replicate before the coordinator timeout',
        );
      }
      const targetOffset = log.logEndOffset;
      await this.logManager.waitForHighWatermark(log, targetOffset, remainingMs);
      const metadata = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partitionIndex];
      if (!metadata || metadata.leaderEpoch !== leaderEpoch ||
        (this.brokerId !== undefined && metadata.leaderId !== this.brokerId)) {
        throw new KafkaProduceError(notCoordinator, 'Kafka transaction coordinator changed during state recovery');
      }
    }
    const metadata = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partitionIndex];
    if (!metadata || metadata.leaderEpoch !== leaderEpoch ||
      (this.brokerId !== undefined && metadata.leaderId !== this.brokerId)) {
      throw new KafkaProduceError(notCoordinator, 'Kafka transaction coordinator changed during state recovery');
    }
  }

  private async refreshCoordinatorPartition(partitionIndex: number): Promise<void> {
    const partitions = this.logManager.getTopic(transactionStateTopic) ?? [];
    const log = partitions[partitionIndex];
    if (!log) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka transaction state partition is not available');
    }
    const metadata = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partitionIndex];
    if (!metadata || metadata.leaderEpoch === undefined) {
      throw new KafkaProduceError(coordinatorNotAvailable, 'Kafka transaction state partition has no leader epoch');
    }
    if (this.brokerId !== undefined && metadata.leaderId !== this.brokerId) {
      throw new KafkaProduceError(notCoordinator, 'Kafka broker is not the transaction coordinator');
    }
    await this.waitForStatePartitionHighWatermark(partitionIndex, log, metadata.leaderEpoch);
    const committedEndOffset = log.highWatermark;
    validateTransactionStateLogBounds(log, committedEndOffset);
    const offset = this.coordinatorPartitionReadOffset(partitionIndex, log, metadata.leaderEpoch, committedEndOffset);
    await this.readCoordinatorPartition(log, partitionIndex, partitions.length, offset, committedEndOffset);
    this.validateCoordinatorPartitionAfterRead(partitionIndex, log, metadata.leaderEpoch, committedEndOffset);
    this.loadedStateOffsets.set(partitionIndex, committedEndOffset);
    this.loadedCoordinatorEpochs.set(partitionIndex, metadata.leaderEpoch);
  }

  private coordinatorPartitionReadOffset(
    partitionIndex: number,
    log: KafkaPartitionLog,
    coordinatorEpoch: number,
    committedEndOffset: bigint,
  ): bigint {
    const previousOffset = this.loadedStateOffsets.get(partitionIndex);
    const previousEpoch = this.loadedCoordinatorEpochs.get(partitionIndex);
    const reload = previousOffset === undefined || previousEpoch !== coordinatorEpoch ||
      previousOffset < log.logStartOffset || previousOffset > committedEndOffset;
    if (reload) {
      this.clearCoordinatorPartitionTransactions(partitionIndex);
    }
    return reload ? log.logStartOffset : (previousOffset ?? log.logStartOffset);
  }

  private clearCoordinatorPartitionTransactions(partitionIndex: number): void {
    for (const [knownId, knownPartition] of this.transactionStatePartitionById) {
      if (knownPartition !== partitionIndex) {
        continue;
      }
      this.transactions.delete(knownId);
      this.transactionStatePartitionById.delete(knownId);
    }
  }

  private async readCoordinatorPartition(
    log: KafkaPartitionLog,
    partitionIndex: number,
    partitionCount: number,
    startOffset: bigint,
    committedEndOffset: bigint,
  ): Promise<void> {
    let offset = startOffset;
    while (offset < committedEndOffset) {
      const fetched = await log.fetch(offset, this.logManager.maxBatchBytes);
      if (!fetched.records) {
        throw new KafkaProtocolError('Kafka transaction state log ended before its high watermark');
      }
      const decoded = decodeRecordSetWithPosition(fetched.records);
      if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > committedEndOffset) {
        throw new KafkaProtocolError('Kafka transaction state log has an invalid offset sequence');
      }
      for (const record of decoded.records) {
        this.applyCoordinatorTransactionRecord(record.key, record.value, partitionIndex, partitionCount);
      }
      offset = decoded.nextOffset;
    }
  }

  private applyCoordinatorTransactionRecord(
    key: Uint8Array | null,
    value: Uint8Array | null,
    partitionIndex: number,
    partitionCount: number,
  ): void {
    if (key === null) {
      throw new KafkaProtocolError('Kafka transaction state log contains a null key');
    }
    const decodedRecord = decodeTransactionLogRecord(key, value);
    if (transactionStatePartition(decodedRecord.transactionalId, partitionCount) !== partitionIndex) {
      throw new KafkaProtocolError('Kafka transaction state record is stored in the wrong partition');
    }
    if (decodedRecord.state === null) {
      this.transactions.delete(decodedRecord.transactionalId);
      this.transactionStatePartitionById.delete(decodedRecord.transactionalId);
      return;
    }
    this.transactions.set(decodedRecord.transactionalId, normalizeRecoveredTransaction(decodedRecord.state));
    this.transactionStatePartitionById.set(decodedRecord.transactionalId, partitionIndex);
  }

  private validateCoordinatorPartitionAfterRead(
    partitionIndex: number,
    log: KafkaPartitionLog,
    coordinatorEpoch: number,
    committedEndOffset: bigint,
  ): void {
    const currentMetadata = this.logManager.getTopicPartitionMetadata(transactionStateTopic)[partitionIndex];
    if (!currentMetadata || currentMetadata.leaderEpoch !== coordinatorEpoch ||
      (this.brokerId !== undefined && currentMetadata.leaderId !== this.brokerId)) {
      throw new KafkaProduceError(notCoordinator, 'Kafka transaction coordinator changed during state recovery');
    }
    if (log.highWatermark < committedEndOffset) {
      throw new KafkaProduceError(requestTimedOut, 'Kafka transaction state high watermark changed during recovery');
    }
  }

  private enqueue<Value>(operation: () => Promise<Value>): Promise<Value> {
    const result = this.tail.then(async () => {
      if (this.closed) {
        throw new KafkaProtocolError('Kafka transaction manager is closed');
      }
      return operation();
    });
    this.tail = result.then(() => undefined, () => undefined);
    return result;
  }
}

function outcomeFor(status: KafkaTransactionStatus): 'commit' | 'abort' | null {
  if (status === 'complete_commit') {
    return 'commit';
  }
  if (status === 'complete_abort') {
    return 'abort';
  }
  return null;
}

function validateTransactionManagerOptions(options: KafkaTransactionManagerOptions): void {
  if (options.brokerId !== undefined &&
    (!Number.isSafeInteger(options.brokerId) || options.brokerId < 0 || options.brokerId > 0x7fff_ffff)) {
    throw new KafkaProtocolError('Kafka transaction coordinator broker ID must be a non-negative INT32');
  }
  const maxTransactionTimeoutMs = options.maxTransactionTimeoutMs ?? defaultMaxTransactionTimeoutMs;
  if (!Number.isSafeInteger(maxTransactionTimeoutMs) || maxTransactionTimeoutMs < 1 ||
    maxTransactionTimeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka maximum transaction timeout must be a positive INT32');
  }
}

async function loadTransactionCoordinatorState(
  logManager: KafkaLogManager,
  statePartitions: readonly (KafkaPartitionLog | undefined)[],
): Promise<LoadedTransactionCoordinatorState> {
  const loadedState: LoadedTransactionCoordinatorState = {
    transactions: new Map(),
    loadedStateOffsets: new Map(),
    loadedCoordinatorEpochs: new Map(),
    transactionStatePartitionById: new Map(),
    stateTopicHasRecords: false,
  };
  for (const [partitionIndex, partitionLog] of statePartitions.entries()) {
    await loadTransactionStatePartition(logManager, partitionLog, partitionIndex, loadedState);
  }
  return loadedState;
}

async function loadTransactionStatePartition(
  logManager: KafkaLogManager,
  partitionLog: KafkaPartitionLog | undefined,
  partitionIndex: number,
  loadedState: LoadedTransactionCoordinatorState,
): Promise<void> {
  if (!partitionLog) {
    return;
  }
  const committedEndOffset = partitionLog.highWatermark;
  if (committedEndOffset < partitionLog.logStartOffset || committedEndOffset > partitionLog.logEndOffset) {
    throw new KafkaProtocolError('Kafka transaction state high watermark is outside the log bounds');
  }
  let offset = partitionLog.logStartOffset;
  while (offset < committedEndOffset) {
    const fetched = await partitionLog.fetch(offset, logManager.maxBatchBytes);
    if (!fetched.records) {
      throw new KafkaProtocolError('Kafka transaction state log ended before its high watermark');
    }
    const decoded = decodeRecordSetWithPosition(fetched.records);
    if (decoded.nextOffset === null || decoded.nextOffset <= offset || decoded.nextOffset > committedEndOffset) {
      throw new KafkaProtocolError('Kafka transaction state log has an invalid offset sequence');
    }
    for (const record of decoded.records) {
      applyLoadedTransactionRecord(record.key, record.value, partitionIndex, loadedState);
    }
    offset = decoded.nextOffset;
  }
  loadedState.loadedStateOffsets.set(partitionIndex, committedEndOffset);
  const coordinatorEpoch = logManager.getTopicPartitionMetadata(transactionStateTopic)[partitionIndex]?.leaderEpoch;
  if (coordinatorEpoch !== undefined) {
    loadedState.loadedCoordinatorEpochs.set(partitionIndex, coordinatorEpoch);
  }
}

function applyLoadedTransactionRecord(
  key: Uint8Array | null,
  value: Uint8Array | null,
  partitionIndex: number,
  loadedState: LoadedTransactionCoordinatorState,
): void {
  if (key === null) {
    throw new KafkaProtocolError('Kafka transaction state log contains a null key');
  }
  loadedState.stateTopicHasRecords = true;
  const decodedRecord = decodeTransactionLogRecord(key, value);
  if (decodedRecord.state === null) {
    loadedState.transactions.delete(decodedRecord.transactionalId);
    loadedState.transactionStatePartitionById.delete(decodedRecord.transactionalId);
    return;
  }
  loadedState.transactions.set(decodedRecord.transactionalId, {
    ...normalizeRecoveredTransaction(decodedRecord.state),
  });
  loadedState.transactionStatePartitionById.set(decodedRecord.transactionalId, partitionIndex);
}

function normalizeRecoveredTransaction(state: KafkaTransactionLogState): TransactionState {
  return {
    ...state,
    previousProducerId: state.previousProducerId ?? -1n,
    nextProducerId: state.nextProducerId ?? -1n,
    nextProducerEpoch: state.nextProducerEpoch ?? -1,
    clientTransactionVersion: state.clientTransactionVersion ?? 0,
    lastOutcome: outcomeFor(state.status),
  };
}

function validateTransactionStateLogBounds(log: KafkaPartitionLog, committedEndOffset: bigint): void {
  if (committedEndOffset < log.logStartOffset || committedEndOffset > log.logEndOffset) {
    throw new KafkaProtocolError('Kafka transaction state high watermark is outside the log bounds');
  }
}

function transactionIdentitySuccess(state: TransactionState): KafkaTransactionProducerIdentity {
  return { errorCode: 0, producerId: state.producerId, producerEpoch: state.producerEpoch };
}

type EndTransactionPlan =
  | { readonly kind: 'error'; readonly errorCode: number }
  | { readonly kind: 'success' }
  | { readonly kind: 'finish'; readonly clientTransactionVersion: number | undefined };

function planEndTransaction(
  current: TransactionState,
  producerId: bigint,
  producerEpoch: number,
  committed: boolean,
  supportsEpochBump: boolean,
): EndTransactionPlan {
  if (isPreparedEpochBumpRetry(current, producerId, producerEpoch, supportsEpochBump)) {
    return (current.status === 'preparing_commit') === committed
      ? { kind: 'finish', clientTransactionVersion: undefined }
      : { kind: 'error', errorCode: invalidTransactionState };
  }
  const retryResult = completedEpochBumpRetry(current, producerId, producerEpoch, committed, supportsEpochBump);
  if (retryResult) {
    return retryResult;
  }
  const identityError = validateProducer(current, producerId, producerEpoch);
  if (identityError !== 0) {
    return { kind: 'error', errorCode: identityError };
  }
  const statusError = supportsEpochBump
    ? validateEpochBumpEndTransactionStatus(current, committed)
    : validateLegacyEndTransactionStatus(current, committed);
  if (statusError !== 0) {
    return { kind: 'error', errorCode: statusError };
  }
  return { kind: 'finish', clientTransactionVersion: supportsEpochBump ? 2 : 0 };
}

function isPreparedEpochBumpRetry(
  current: TransactionState,
  producerId: bigint,
  producerEpoch: number,
  supportsEpochBump: boolean,
): boolean {
  const isPreparing = current.status === 'preparing_commit' || current.status === 'preparing_abort';
  let expectedRetryEpoch = 0x7ffe;
  if (current.nextProducerId === -1n) {
    expectedRetryEpoch = current.producerEpoch - 1;
  } else if (current.nextProducerId === current.previousProducerId) {
    expectedRetryEpoch = current.nextProducerEpoch - 1;
  }
  const matchesPreparedIdentity = current.previousProducerId === producerId &&
    expectedRetryEpoch === producerEpoch;
  return supportsEpochBump && isPreparing && current.clientTransactionVersion >= 2 && matchesPreparedIdentity;
}

function completedEpochBumpRetry(
  current: TransactionState,
  producerId: bigint,
  producerEpoch: number,
  committed: boolean,
  supportsEpochBump: boolean,
): EndTransactionPlan | undefined {
  const isCompleted = current.status === 'complete_commit' || current.status === 'complete_abort';
  const retryOnEpochBump = supportsEpochBump && isCompleted && current.clientTransactionVersion >= 2 &&
    current.producerId === producerId && current.producerEpoch === producerEpoch + 1;
  const retryOnOverflow = supportsEpochBump && isCompleted && current.previousProducerId === producerId &&
    producerEpoch === 0x7ffe && current.producerId !== producerId && current.producerEpoch === 0;
  if (!retryOnEpochBump && !retryOnOverflow) {
    return undefined;
  }
  const matchesLastOutcome = committed
    ? current.status === 'complete_commit'
    : current.status === 'complete_abort';
  return matchesLastOutcome
    ? { kind: 'success' }
    : { kind: 'error', errorCode: invalidTransactionState };
}

function validateLegacyEndTransactionStatus(current: TransactionState, committed: boolean): number {
  if (current.status === 'complete_commit') {
    return committed ? 0 : invalidTransactionState;
  }
  if (current.status === 'complete_abort') {
    return committed ? invalidTransactionState : 0;
  }
  if (current.status === 'empty') {
    return invalidTransactionState;
  }
  if (current.status === 'preparing_commit' || current.status === 'preparing_abort') {
    return (current.status === 'preparing_commit') === committed ? 0 : concurrentTransactions;
  }
  return current.status === 'ongoing' ? 0 : invalidTransactionState;
}

function validateEpochBumpEndTransactionStatus(current: TransactionState, committed: boolean): number {
  if (current.status === 'preparing_commit' || current.status === 'preparing_abort') {
    return (current.status === 'preparing_commit') === committed
      ? concurrentTransactions
      : invalidTransactionState;
  }
  if (current.status === 'empty' && committed) {
    return invalidTransactionState;
  }
  if ((current.status === 'complete_commit' || current.status === 'complete_abort') && committed) {
    return invalidTransactionState;
  }
  const supportedState = current.status === 'ongoing' || current.status === 'empty' ||
    current.status === 'complete_commit' || current.status === 'complete_abort';
  return supportedState ? 0 : invalidTransactionState;
}

function transactionIdentityError(errorCode: number): KafkaTransactionProducerIdentity {
  return { errorCode, producerId: -1n, producerEpoch: -1 };
}

function isPersistedState(value: unknown, maximumTimeoutMs: number): value is PersistedTransactionState {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const record = value as Record<string, unknown>;
  if (record.version !== 1 || !Array.isArray(record.transactions)) {
    return false;
  }
  return record.transactions.every((transaction) => isPersistedTransaction(transaction, maximumTimeoutMs));
}

function isPersistedTransaction(value: unknown, maximumTimeoutMs: number): boolean {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const entry = value as Record<string, unknown>;
  return isValidPersistedTransactionIdentity(entry) && isValidPersistedTransactionEpoch(entry) &&
    isValidPersistedTransactionTimes(entry, maximumTimeoutMs) && isValidPersistedTransactionStatus(entry) &&
    isValidPersistedTransactionPartitions(entry.partitions);
}

function isValidPersistedTransactionIdentity(entry: Record<string, unknown>): boolean {
  return typeof entry.transactionalId === 'string' && entry.transactionalId.length > 0 &&
    isValidSerializedProducerId(entry.producerId) &&
    isValidOptionalSerializedProducerId(entry.previousProducerId) &&
    isValidOptionalSerializedProducerId(entry.nextProducerId);
}

function isValidPersistedTransactionEpoch(entry: Record<string, unknown>): boolean {
  return isIntegerInRange(entry.producerEpoch, 0, 0x7fff) &&
    (entry.nextProducerEpoch === undefined || isIntegerInRange(entry.nextProducerEpoch, -1, 0x7fff)) &&
    (entry.clientTransactionVersion === undefined || isIntegerInRange(entry.clientTransactionVersion, 0, 2));
}

function isValidPersistedTransactionTimes(entry: Record<string, unknown>, maximumTimeoutMs: number): boolean {
  const startTime = entry.transactionStartTimeMs;
  const validStartTime = startTime === null || isIntegerInRange(startTime, 0, Number.MAX_SAFE_INTEGER);
  const validUpdateTime = entry.lastUpdateTimeMs === undefined ||
    isIntegerInRange(entry.lastUpdateTimeMs, 0, Number.MAX_SAFE_INTEGER);
  return isIntegerInRange(entry.transactionTimeoutMs, 1, maximumTimeoutMs) &&
    validStartTime && validUpdateTime;
}

function isValidPersistedTransactionStatus(entry: Record<string, unknown>): boolean {
  const status = entry.status;
  const validStatus = status === 'empty' || status === 'ongoing' || status === 'preparing_commit' ||
    status === 'preparing_abort' || status === 'complete_commit' || status === 'complete_abort';
  const validOutcome = entry.lastOutcome === null || entry.lastOutcome === 'commit' || entry.lastOutcome === 'abort';
  return validStatus && isValidTransactionStartTime(status, entry.transactionStartTimeMs) && validOutcome;
}

function isValidPersistedTransactionPartitions(value: unknown): boolean {
  return Array.isArray(value) && value.every(isPersistedTransactionPartition);
}

function isPersistedTransactionPartition(value: unknown): boolean {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const partition = value as Record<string, unknown>;
  return typeof partition.topic === 'string' && partition.topic.length > 0 &&
    isIntegerInRange(partition.partition, 0, Number.MAX_SAFE_INTEGER);
}

function isValidSerializedProducerId(value: unknown): boolean {
  if (typeof value !== 'string' || !/^(0|[1-9][0-9]*)$/u.test(value)) {
    return false;
  }
  return BigInt(value) <= 0x7fff_ffff_ffff_ffffn;
}

function isValidOptionalSerializedProducerId(value: unknown): boolean {
  if (value === undefined) {
    return true;
  }
  if (typeof value !== 'string' || !/^-?(0|[1-9][0-9]*)$/u.test(value)) {
    return false;
  }
  const producerId = BigInt(value);
  return producerId >= -1n && producerId <= 0x7fff_ffff_ffff_ffffn;
}

function isIntegerInRange(value: unknown, minimum: number, maximum: number): boolean {
  return Number.isSafeInteger(value) && Number(value) >= minimum && Number(value) <= maximum;
}

function isValidTransactionStartTime(status: unknown, startTimeMs: unknown): boolean {
  if (status === 'ongoing' || status === 'preparing_commit' || status === 'preparing_abort') {
    return startTimeMs !== null;
  }
  return startTimeMs === null;
}
