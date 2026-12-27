import { randomUUID } from 'node:crypto';
import { appendArray } from '../utils/array.js';
import { compareOrderedScalars } from '../utils/comparison.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import type { KafkaBroker, KafkaMetadata } from '../protocol/metadata.js';
import {
  decodeShareAcknowledgeResponse,
  decodeShareFetchResponse,
  encodeShareAcknowledgeRequest,
  encodeShareFetchRequest,
  shareAcknowledgeApiKey,
  shareFetchApiKey,
  type KafkaShareAcknowledgementBatch,
  type KafkaShareAcknowledgeTopic,
  type KafkaShareAcknowledgeType,
  type KafkaShareFetchTopic,
  type KafkaShareForgottenTopic,
} from '../protocol/share.js';
import {
  fencedMemberEpoch,
  invalidShareSessionEpoch,
  kafkaErrorNames,
  shareSessionLimitReached,
  shareSessionNotFound,
  unknownMemberId,
} from '../protocol/error-codes.js';
import type { KafkaConsumerHeader, KafkaConsumerRecord } from './kafka-consumer-shared.js';
import type { KafkaClient } from './kafka-client.js';

export type KafkaShareAcknowledgement = 'accept' | 'release' | 'reject' | 'renew';
export type KafkaShareAcquireMode = 'batch_optimized' | 'record_limit';
export type KafkaShareAcknowledgementMode = 'explicit' | 'implicit';

export interface KafkaShareConsumerOptions {
  readonly groupId: string;
  readonly rackId?: string | null;
  readonly acknowledgementMode?: KafkaShareAcknowledgementMode;
  readonly shareAcquireMode?: KafkaShareAcquireMode;
  readonly maxWaitMs?: number;
  readonly minBytes?: number;
  readonly maxBytes?: number;
  readonly maxRecords?: number;
  readonly batchSize?: number;
  readonly maxPollIntervalMs?: number;
}

export interface KafkaShareConsumerPollOptions {
  readonly maxWaitMs?: number;
  readonly signal?: AbortSignal;
}

export interface KafkaShareConsumerRecord extends KafkaConsumerRecord {
  readonly deliveryCount: number;
}

interface SharePartitionRef {
  readonly topicId: string;
  readonly partition: number;
}

interface ShareSession {
  broker: KafkaBroker;
  epoch: number;
  readonly partitions: Map<string, SharePartitionRef>;
}

interface AssignedSharePartition extends SharePartitionRef {
  readonly topic: string;
  readonly broker: KafkaBroker;
}

interface ShareRecordState {
  readonly token: string;
  readonly brokerId: number;
  readonly topicId: string;
  readonly partition: number;
  readonly record: KafkaShareConsumerRecord;
}

interface PendingShareAcknowledgement extends ShareRecordState {
  readonly type: KafkaShareAcknowledgeType;
}

interface ShareBrokerAssignment {
  readonly broker: KafkaBroker;
  readonly partitions: readonly AssignedSharePartition[];
}

const acknowledgementIds: Readonly<Record<KafkaShareAcknowledgement, KafkaShareAcknowledgeType>> = {
  accept: 1,
  release: 2,
  reject: 3,
  renew: 4,
};

const shareFetchVersions = { minimum: 1, maximum: 2 } as const;
const shareAcknowledgeVersions = { minimum: 1, maximum: 2 } as const;
const initialShareSessionEpoch = 0;
const finalShareSessionEpoch = -1;
const defaultShareMaxWaitMs = 500;
const defaultShareMinBytes = 1;
const defaultShareMaxBytes = 50 * 1024 * 1024;
const defaultShareMaxRecords = 500;
const defaultShareMaxPollIntervalMs = 300_000;
const defaultShareAcquireMode: KafkaShareAcquireMode = 'batch_optimized';
const defaultShareAcknowledgementMode: KafkaShareAcknowledgementMode = 'implicit';

export class KafkaShareConsumer {
  private readonly groupId: string;
  private readonly rackId: string | null;
  private readonly acknowledgementMode: KafkaShareAcknowledgementMode;
  private readonly shareAcquireMode: KafkaShareAcquireMode;
  private readonly maxWaitMs: number;
  private readonly minBytes: number;
  private readonly maxBytes: number;
  private readonly maxRecords: number;
  private readonly batchSize: number;
  private readonly maxPollIntervalMs: number;
  private memberId: string = randomUUID();
  private memberEpoch = 0;
  private heartbeatIntervalMs = 3_000;
  private nextHeartbeatAt = 0;
  private subscribedTopics: readonly string[] = [];
  private subscriptionRevision = 0;
  private appliedSubscriptionRevision = -1;
  private assignment = new Map<string, readonly number[]>();
  private readonly topicNamesById = new Map<string, string>();
  private readonly sessions = new Map<number, ShareSession>();
  private readonly pendingAcknowledgements = new Map<string, PendingShareAcknowledgement>();
  private readonly recordStates = new WeakMap<KafkaShareConsumerRecord, ShareRecordState>();
  private readonly lastPollRecords = new Map<string, KafkaShareConsumerRecord>();
  private bufferedRecords: KafkaShareConsumerRecord[] = [];
  private iteratorBatch: { records: readonly KafkaShareConsumerRecord[]; next: number } | undefined;
  private fetchBrokerRotation = 0;
  private pollTail: Promise<void> = Promise.resolve();
  private activePoll: Promise<readonly KafkaShareConsumerRecord[]> | undefined;
  private activePollController: AbortController | undefined;
  private acknowledgementCommit: Promise<void> | undefined;
  private heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  private heartbeatInFlight: Promise<void> | undefined;
  private heartbeatQueue: Promise<void> = Promise.resolve();
  private membershipOperation: Promise<void> | undefined;
  private closeOperation: Promise<void> | undefined;
  private heartbeatError: unknown;
  private lastPollAt = Date.now();
  private currentAcquisitionLockTimeoutMs: number | undefined;
  private joined = false;
  private closing = false;
  private closed = false;

  constructor(private readonly client: KafkaClient, options: KafkaShareConsumerOptions) {
    if (!options.groupId || options.groupId.includes('\0')) {
      throw new KafkaProtocolError('Kafka share consumer group ID must not be empty or contain a null byte');
    }
    this.groupId = options.groupId;
    this.rackId = options.rackId ?? null;
    this.acknowledgementMode = options.acknowledgementMode ?? defaultShareAcknowledgementMode;
    if (this.acknowledgementMode !== 'explicit' && this.acknowledgementMode !== 'implicit') {
      throw new KafkaProtocolError('Kafka share acknowledgement mode must be explicit or implicit');
    }
    this.shareAcquireMode = options.shareAcquireMode ?? defaultShareAcquireMode;
    if (this.shareAcquireMode !== 'batch_optimized' && this.shareAcquireMode !== 'record_limit') {
      throw new KafkaProtocolError('Kafka share acquire mode must be batch_optimized or record_limit');
    }
    this.maxWaitMs = nonNegativeInt32(options.maxWaitMs ?? defaultShareMaxWaitMs, 'maxWaitMs');
    this.minBytes = nonNegativeInt32(options.minBytes ?? defaultShareMinBytes, 'minBytes');
    this.maxBytes = positiveInt32(options.maxBytes ?? defaultShareMaxBytes, 'maxBytes');
    this.maxRecords = positiveInt32(options.maxRecords ?? defaultShareMaxRecords, 'maxRecords');
    this.batchSize = nonNegativeInt32(options.batchSize ?? this.maxRecords, 'batchSize');
    this.maxPollIntervalMs = positiveInt32(
      options.maxPollIntervalMs ?? defaultShareMaxPollIntervalMs,
      'maxPollIntervalMs',
    );
  }

  subscribe(topics: readonly string[]): Promise<void> {
    this.assertOpen();
    if (!Array.isArray(topics) || topics.some((topic) =>
      typeof topic !== 'string' || topic.trim().length === 0 || topic.includes('\0'))) {
      throw new KafkaProtocolError('Kafka share consumer topic names must not be blank or contain a null byte');
    }
    const uniqueTopics = [...new Set(topics)];
    if (uniqueTopics.length !== topics.length) {
      throw new KafkaProtocolError('Kafka share consumer topic subscriptions must be unique');
    }
    if (uniqueTopics.length === 0) {
      return this.unsubscribe();
    }
    if (this.activePoll || this.acknowledgementCommit) {
      throw new KafkaTransportError('Wait for active Kafka share consumer work before changing subscriptions');
    }
    const applySubscription = () => this.applySubscription(uniqueTopics);
    if (this.membershipOperation) {
      const operation = this.membershipOperation.catch(() => undefined).then(() => {
        this.assertOpen();
        applySubscription();
      });
      return this.trackMembershipOperation(operation);
    }
    applySubscription();
    return Promise.resolve();
  }

  subscription(): readonly string[] {
    this.assertOpen();
    return [...this.subscribedTopics];
  }

  unsubscribe(): Promise<void> {
    this.assertOpen();
    if (this.membershipOperation) {
      const operation = this.membershipOperation.catch(() => undefined).then(() => this.performUnsubscribe());
      return this.trackMembershipOperation(operation);
    }
    return this.trackMembershipOperation(this.performUnsubscribe());
  }

  getAssignment(): readonly { readonly topic: string; readonly partition: number }[] {
    return [...this.assignment].flatMap(([topicId, partitions]) => {
      const topic = this.topicNamesById.get(topicId);
      return topic === undefined ? [] : partitions.map((partition) => ({ topic, partition }));
    });
  }

  clientInstanceId(timeoutMs?: number): Promise<string | null> {
    this.assertOpen();
    return this.client.telemetry.clientInstanceId(timeoutMs);
  }

  acquisitionLockTimeoutMs(): number | undefined {
    this.assertOpen();
    return this.currentAcquisitionLockTimeoutMs;
  }

  commitSync(): Promise<void> {
    this.assertOpen();
    if (this.membershipOperation) {
      throw new KafkaTransportError('A Kafka share consumer membership change is in progress');
    }
    if (this.activePoll) {
      throw new KafkaTransportError('Wait for the active Kafka share consumer poll before committing');
    }
    if (this.acknowledgementCommit) {
      return this.acknowledgementCommit;
    }
    const operation = this.commitAcknowledgements();
    this.acknowledgementCommit = operation;
    void operation.then(
      () => {
        if (this.acknowledgementCommit === operation) {this.acknowledgementCommit = undefined;}
      },
      () => {
        if (this.acknowledgementCommit === operation) {this.acknowledgementCommit = undefined;}
      },
    );
    return operation;
  }

  commitAsync(): Promise<void> {
    return this.commitSync();
  }

  poll(options: KafkaShareConsumerPollOptions = {}): Promise<readonly KafkaShareConsumerRecord[]> {
    return this.pollBatch(options, false);
  }

  private pollBatch(options: KafkaShareConsumerPollOptions, iterating: boolean): Promise<readonly KafkaShareConsumerRecord[]> {
    this.assertOpen();
    if (this.membershipOperation) {
      throw new KafkaTransportError('A Kafka share consumer membership change is in progress');
    }
    if (this.acknowledgementCommit) {
      throw new KafkaTransportError('A Kafka share acknowledgement commit is in progress');
    }
    if (this.activePoll) {
      throw new KafkaTransportError('A Kafka share consumer poll is already in progress');
    }
    if (this.acknowledgementMode === 'explicit' &&
      [...this.lastPollRecords.keys()].some((token) => !this.pendingAcknowledgements.has(token))) {
      throw new KafkaProtocolError('Acknowledge every record from the latest share poll before polling again');
    }
    if (options.maxWaitMs !== undefined) {
      nonNegativeInt32(options.maxWaitMs, 'maxWaitMs');
    }
    this.lastPollAt = Date.now();
    const operation = this.pollTail.then(() => this.pollOnce(options, iterating));
    this.pollTail = operation.then(() => undefined, () => undefined);
    this.activePoll = operation;
    void operation.then(
      () => {
        this.lastPollAt = Date.now();
        if (this.activePoll === operation) {this.activePoll = undefined;}
        this.scheduleHeartbeat(Math.max(0, this.nextHeartbeatAt - Date.now()));
      },
      () => {
        this.lastPollAt = Date.now();
        if (this.activePoll === operation) {this.activePoll = undefined;}
        this.scheduleHeartbeat(Math.max(0, this.nextHeartbeatAt - Date.now()));
      },
    );
    return operation;
  }

  acknowledge(record: KafkaShareConsumerRecord, type?: KafkaShareAcknowledgement): void;
  acknowledge(topic: string, partition: number, offset: bigint, type?: KafkaShareAcknowledgement): void;
  acknowledge(
    recordOrTopic: KafkaShareConsumerRecord | string,
    typeOrPartition?: KafkaShareAcknowledgement | number,
    offset?: bigint,
    coordinateType: KafkaShareAcknowledgement = 'accept',
  ): void {
    this.assertOpen();
    if (this.acknowledgementMode !== 'explicit') {
      throw new KafkaProtocolError('Set acknowledgementMode to explicit before acknowledging share records');
    }
    let record: KafkaShareConsumerRecord;
    let type: KafkaShareAcknowledgement;
    if (typeof recordOrTopic === 'string') {
      if (typeof typeOrPartition !== 'number' || !Number.isSafeInteger(typeOrPartition) ||
        typeOrPartition < 0 || typeof offset !== 'bigint' || offset < 0n) {
        throw new KafkaProtocolError('Kafka share acknowledgement requires a valid topic, partition, and offset');
      }
      const matchingRecord = [...this.lastPollRecords.values()].find((candidate) =>
        candidate.topic === recordOrTopic && candidate.partition === typeOrPartition && candidate.offset === offset);
      if (!matchingRecord) {
        throw new KafkaProtocolError('Kafka share acknowledgement must reference a record from the latest poll');
      }
      record = matchingRecord;
      type = coordinateType;
    } else {
      record = recordOrTopic;
      type = typeOrPartition === undefined ? 'accept' : typeOrPartition as KafkaShareAcknowledgement;
    }
    if (typeof type !== 'string' || !Object.hasOwn(acknowledgementIds, type)) {
      throw new KafkaProtocolError(`Unsupported Kafka share acknowledgement type: ${String(type)}`);
    }
    const state = this.recordStates.get(record);
    if (!state || this.lastPollRecords.get(state.token) !== record) {
      throw new KafkaProtocolError('Kafka share acknowledgement must reference a record from the latest poll');
    }
    this.pendingAcknowledgements.set(state.token, {
      ...state,
      type: acknowledgementIds[type],
    });
  }

  async *records(options: KafkaShareConsumerPollOptions = {}): AsyncGenerator<KafkaShareConsumerRecord> {
    while (!this.closed && !this.closing) {
      let polled: readonly KafkaShareConsumerRecord[];
      try {
        polled = await this.pollBatch(options, true);
      } catch (cause) {
        if (this.closed || this.closing) {
          return;
        }
        throw cause;
      }
      if (polled.length > 0) {
        yield polled[0]!;
      }
      while (this.iteratorBatch?.records === polled && !this.closed && !this.closing) {
        if (this.activePoll || this.membershipOperation || this.acknowledgementCommit) {
          throw new KafkaTransportError('Wait for active Kafka share consumer work before continuing iteration');
        }
        const record = polled[this.iteratorBatch.next++]!;
        if (this.iteratorBatch.next === polled.length) {
          this.iteratorBatch = undefined;
        }
        this.trackDeliveredRecord(record);
        yield record;
      }
    }
  }

  [Symbol.asyncIterator](): AsyncGenerator<KafkaShareConsumerRecord> {
    return this.records();
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    if (this.closeOperation) {
      return this.closeOperation;
    }
    if (this.closed) {
      return;
    }
    const operation = this.closeInternal();
    this.closeOperation = operation;
    try {
      await operation;
    } finally {
      if (this.closeOperation === operation) {
        this.closeOperation = undefined;
      }
    }
  }

  private async closeInternal(): Promise<void> {
    this.closing = true;
    if (this.heartbeatTimer !== undefined) {
      clearTimeout(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
    this.activePollController?.abort();
    await this.acknowledgementCommit?.catch(() => undefined);
    await this.membershipOperation?.catch(() => undefined);
    await this.pollTail;
    await this.heartbeatInFlight?.catch(() => undefined);
    let closeError: unknown;
    const finalAcknowledgements = this.pendingByBroker();
    const sessionBrokerIds = new Set([...this.sessions.keys(), ...finalAcknowledgements.keys()]);
    for (const brokerId of sessionBrokerIds) {
      const session = this.sessions.get(brokerId);
      if (!session || session.epoch === initialShareSessionEpoch) {
        this.sessions.delete(brokerId);
        continue;
      }
      try {
        await this.finishSession(session, finalAcknowledgements.get(brokerId) ?? []);
      } catch (cause) {
        if (!isShareSessionGone(cause)) {
          closeError ??= cause;
        }
      }
    }
    this.pendingAcknowledgements.clear();
    try {
      if (this.joined) {
        const response = await this.client.shareGroupHeartbeat({
          groupId: this.groupId,
          memberId: this.memberId,
          memberEpoch: finalShareSessionEpoch,
          rackId: this.rackId,
          subscribedTopicNames: null,
        });
        if (response.errorCode !== 0 && response.errorCode !== unknownMemberId &&
          response.errorCode !== fencedMemberEpoch) {
          throw brokerError(response.errorCode, 'Kafka share group leave failed', response.errorMessage);
        }
      }
    } catch (cause) {
      closeError ??= cause;
    } finally {
      this.closed = true;
      this.closing = false;
      this.lastPollRecords.clear();
      this.iteratorBatch = undefined;
      this.bufferedRecords = [];
      this.assignment.clear();
      this.topicNamesById.clear();
      this.sessions.clear();
    }
    if (closeError !== undefined) {
      throw closeError;
    }
  }

  private async pollOnce(options: KafkaShareConsumerPollOptions, iterating = false): Promise<readonly KafkaShareConsumerRecord[]> {
    this.assertOpen();
    if (this.subscribedTopics.length === 0) {
      throw new KafkaProtocolError('Subscribe to Kafka topics before polling a share group');
    }
    const controller = new AbortController();
    this.activePollController = controller;
    const signal = controller.signal;
    const externalSignal = options.signal;
    const abortFromExternalSignal = () => controller.abort(externalSignal?.reason);
    if (externalSignal?.aborted) {
      abortFromExternalSignal();
    } else {
      externalSignal?.addEventListener('abort', abortFromExternalSignal, { once: true });
    }
    try {
      throwIfAborted(signal);
      // A new poll takes over the unread part of a suspended iterator's acquisition.
      if (this.iteratorBatch) {
        const { records, next } = this.iteratorBatch;
        this.bufferedRecords = records.slice(next).concat(this.bufferedRecords);
        this.iteratorBatch = undefined;
      }
      await this.client.connectWithRole('consumer');
      await this.ensureHeartbeat();
      throwIfAborted(signal);
      let metadata = await this.client.fetchMetadata(this.subscribedTopics);
      throwIfAborted(signal);
      let brokerAssignments = this.resolveAssignment(metadata);
      const renewedRecords = await this.commitPreviousPoll(brokerAssignments, signal);
      throwIfAborted(signal);
      if (renewedRecords.length > 0) {
        this.bufferedRecords = renewedRecords.concat(this.bufferedRecords);
      }
      const activeBrokerIds = new Set(brokerAssignments.keys());
      for (const record of this.bufferedRecords) {
        const state = this.recordStates.get(record);
        if (state) {activeBrokerIds.add(state.brokerId);}
      }
      await this.closeInactiveSessions(activeBrokerIds);
      if (this.bufferedRecords.length > 0) {
        const bufferedLimit = this.shareAcquireMode === 'record_limit'
          ? this.maxRecords
          : this.bufferedRecords.length;
        return this.deliver(this.bufferedRecords.splice(0, bufferedLimit), iterating);
      }
      const requestWaitMs = options.maxWaitMs ?? this.maxWaitMs;
      const deadline = Date.now() + requestWaitMs;
      let assignmentsToFetch = this.assignmentsForFetch([...brokerAssignments.values()]);
      while (assignmentsToFetch.length === 0 && Date.now() < deadline) {
        const remainingMs = deadline - Date.now();
        await waitForSharePoll(Math.min(remainingMs, this.heartbeatIntervalMs), signal);
        throwIfAborted(signal);
        await this.ensureHeartbeat();
        metadata = await this.client.fetchMetadata(this.subscribedTopics);
        throwIfAborted(signal);
        brokerAssignments = this.resolveAssignment(metadata);
        assignmentsToFetch = this.assignmentsForFetch([...brokerAssignments.values()]);
      }
      if (assignmentsToFetch.length === 0) {
        return this.deliver([]);
      }
      const fetchResults = await Promise.allSettled(assignmentsToFetch.map((entry) =>
        this.fetchFromBroker(entry, metadata, requestWaitMs, signal)));
      const fetched = fetchResults.flatMap((result) =>
        result.status === 'fulfilled' ? result.value.records : []).sort(compareShareRecords);
      const fetchFailure = fetchResults.find((result) => result.status === 'rejected');
      const partitionError = fetchResults.flatMap((result) =>
        result.status === 'fulfilled' ? result.value.errors : [])[0];
      if (fetchFailure?.status === 'rejected') {
        if (fetched.length > 0) {
          this.bufferedRecords = this.bufferedRecords.concat(fetched);
        }
        throw fetchFailure.reason;
      }
      if (partitionError !== undefined) {
        if (fetched.length > 0) {
          this.bufferedRecords = this.bufferedRecords.concat(fetched);
        }
        throw partitionError;
      }
      const delivered = this.shareAcquireMode === 'record_limit'
        ? fetched.slice(0, this.maxRecords)
        : fetched;
      for (let index = delivered.length; index < fetched.length; index += 1) {
        this.bufferedRecords.push(fetched[index]!);
      }
      return this.deliver(delivered, iterating);
    } finally {
      externalSignal?.removeEventListener('abort', abortFromExternalSignal);
      if (this.activePollController === controller) {
        this.activePollController = undefined;
      }
    }
  }

  private applySubscription(topics: readonly string[]): void {
    if (topics.length !== this.subscribedTopics.length ||
      topics.some((topic, index) => topic !== this.subscribedTopics[index])) {
      this.subscribedTopics = [...topics];
      this.subscriptionRevision += 1;
    }
  }

  private trackMembershipOperation(operation: Promise<void>): Promise<void> {
    this.membershipOperation = operation;
    void operation.then(
      () => {
        if (this.membershipOperation !== operation) {return;}
        this.membershipOperation = undefined;
      },
      () => {
        if (this.membershipOperation !== operation) {return;}
        this.membershipOperation = undefined;
        if (this.joined) {this.scheduleHeartbeat();}
      },
    );
    return operation;
  }

  private async performUnsubscribe(): Promise<void> {
    this.assertOpen();
    if (this.heartbeatTimer !== undefined) {
      clearTimeout(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
    this.activePollController?.abort();
    await this.pollTail;
    await this.acknowledgementCommit?.catch(() => undefined);
    await this.heartbeatInFlight?.catch(() => undefined);
    if (this.heartbeatTimer !== undefined) {
      clearTimeout(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }

    let sessionError: unknown;
    const finalAcknowledgements = this.pendingByBroker();
    const sessionBrokerIds = new Set([...this.sessions.keys(), ...finalAcknowledgements.keys()]);
    for (const brokerId of sessionBrokerIds) {
      const session = this.sessions.get(brokerId);
      if (!session || session.epoch === initialShareSessionEpoch) {
        this.sessions.delete(brokerId);
        continue;
      }
      try {
        await this.finishSession(session, finalAcknowledgements.get(brokerId) ?? []);
      } catch (cause) {
        if (!isShareSessionGone(cause)) {
          sessionError ??= cause;
        }
      }
    }

    if (this.joined) {
      const response = await this.client.shareGroupHeartbeat({
        groupId: this.groupId,
        memberId: this.memberId,
        memberEpoch: finalShareSessionEpoch,
        rackId: this.rackId,
        subscribedTopicNames: null,
      });
      if (response.errorCode !== 0 && response.errorCode !== unknownMemberId &&
        response.errorCode !== fencedMemberEpoch) {
        throw brokerError(response.errorCode, 'Kafka share group leave failed', response.errorMessage);
      }
    }

    this.subscribedTopics = [];
    this.subscriptionRevision += 1;
    this.appliedSubscriptionRevision = -1;
    this.joined = false;
    this.memberId = randomUUID();
    this.memberEpoch = 0;
    this.nextHeartbeatAt = 0;
    this.heartbeatError = undefined;
    this.currentAcquisitionLockTimeoutMs = undefined;
    this.lastPollRecords.clear();
    this.iteratorBatch = undefined;
    this.bufferedRecords = [];
    this.assignment.clear();
    this.topicNamesById.clear();
    this.sessions.clear();
    this.pendingAcknowledgements.clear();

    if (sessionError !== undefined) {
      throw sessionError;
    }
  }

  private async commitAcknowledgements(): Promise<void> {
    if (this.lastPollRecords.size === 0 && this.pendingAcknowledgements.size === 0) {
      return;
    }
    await this.client.connectWithRole('consumer');
    await this.ensureHeartbeat();
    const metadata = await this.client.fetchMetadata(this.subscribedTopics);
    const brokerAssignments = this.resolveAssignment(metadata);
    const renewedRecords = await this.commitPreviousPoll(brokerAssignments, new AbortController().signal);
    if (renewedRecords.length > 0) {
      this.bufferedRecords = renewedRecords.concat(this.bufferedRecords);
    }
  }

  private async ensureHeartbeat(): Promise<void> {
    if (this.heartbeatError !== undefined) {
      const cause = this.heartbeatError;
      this.heartbeatError = undefined;
      throw cause;
    }
    if (this.heartbeatInFlight) {
      await this.heartbeatInFlight;
      if (this.appliedSubscriptionRevision !== this.subscriptionRevision || Date.now() >= this.nextHeartbeatAt) {
        await this.queueHeartbeat();
      }
      return;
    }
    if (!this.joined || this.appliedSubscriptionRevision !== this.subscriptionRevision ||
      Date.now() >= this.nextHeartbeatAt) {
      await this.queueHeartbeat();
    }
  }

  private queueHeartbeat(): Promise<void> {
    if (this.heartbeatInFlight) {
      return this.heartbeatInFlight;
    }
    const operation = this.heartbeatQueue.then(() => this.sendHeartbeat());
    this.heartbeatQueue = operation.then(() => undefined, () => undefined);
    this.heartbeatInFlight = operation;
    void operation.then(
      () => {
        if (this.heartbeatInFlight === operation) {this.heartbeatInFlight = undefined;}
        this.heartbeatError = undefined;
        this.scheduleHeartbeat();
      },
      (cause) => {
        if (this.heartbeatInFlight === operation) {this.heartbeatInFlight = undefined;}
        this.heartbeatError = cause;
        this.scheduleHeartbeat(Math.min(this.heartbeatIntervalMs, 1_000));
      },
    );
    return operation;
  }

  private async sendHeartbeat(): Promise<void> {
    const revision = this.subscriptionRevision;
    const topicNames = this.appliedSubscriptionRevision === revision
      ? null
      : [...this.subscribedTopics];
    let response = await this.client.shareGroupHeartbeat({
      groupId: this.groupId,
      memberId: this.memberId,
      memberEpoch: this.memberEpoch,
      rackId: this.rackId,
      subscribedTopicNames: topicNames,
    });
    if ((response.errorCode === unknownMemberId || response.errorCode === fencedMemberEpoch) && this.joined) {
      await this.closeFencedMembership();
      this.memberId = randomUUID();
      this.memberEpoch = 0;
      this.assignment.clear();
      this.joined = false;
      response = await this.client.shareGroupHeartbeat({
        groupId: this.groupId,
        memberId: this.memberId,
        memberEpoch: this.memberEpoch,
        rackId: this.rackId,
        subscribedTopicNames: [...this.subscribedTopics],
      });
    }
    if (response.errorCode !== 0) {
      throw brokerError(response.errorCode, 'Kafka share group heartbeat failed', response.errorMessage);
    }
    if (response.memberId !== null) {
      this.memberId = response.memberId;
    }
    this.memberEpoch = response.memberEpoch;
    if (response.assignment !== null) {
      this.assignment = new Map(response.assignment.map(({ topicId, partitions }) =>
        [topicId, [...partitions]] as const));
    }
    this.joined = true;
    if (this.appliedSubscriptionRevision === -1 || topicNames !== null) {
      if (revision === this.subscriptionRevision) {
        this.appliedSubscriptionRevision = revision;
      }
    }
    if (response.heartbeatIntervalMs > 0) {
      this.heartbeatIntervalMs = response.heartbeatIntervalMs;
    }
    this.nextHeartbeatAt = Date.now() + this.heartbeatIntervalMs;
  }

  private async closeFencedMembership(): Promise<void> {
    const pendingByBroker = this.pendingByBroker();
    for (const [brokerId, session] of this.sessions) {
      if (session.epoch === initialShareSessionEpoch) {continue;}
      try {
        await this.finishSession(session, pendingByBroker.get(brokerId) ?? []);
      } catch {}
    }
    this.sessions.clear();
    this.pendingAcknowledgements.clear();
    this.lastPollRecords.clear();
    this.iteratorBatch = undefined;
    this.bufferedRecords = [];
    this.assignment.clear();
  }

  private scheduleHeartbeat(delayMs = this.heartbeatIntervalMs): void {
    if (this.closed || this.closing || !this.joined || this.membershipOperation) {
      return;
    }
    if (this.heartbeatTimer !== undefined) {
      clearTimeout(this.heartbeatTimer);
    }
    const remainingPollMs = this.maxPollIntervalMs - (Date.now() - this.lastPollAt);
    const nextHeartbeatDelayMs = this.activePoll ? delayMs : Math.min(delayMs, remainingPollMs);
    this.heartbeatTimer = setTimeout(() => {
      this.heartbeatTimer = undefined;
      if (this.closed || this.closing || this.membershipOperation) {return;}
      if (this.activePoll) {
        void this.queueHeartbeat().catch(() => undefined);
        return;
      }
      if (Date.now() - this.lastPollAt >= this.maxPollIntervalMs) {
        void this.leaveAfterPollTimeout().catch((cause) => {
          this.heartbeatError = cause;
          this.scheduleHeartbeat(Math.min(this.heartbeatIntervalMs, 1_000));
        });
        return;
      }
      void this.queueHeartbeat().catch(() => undefined);
    }, Math.max(50, nextHeartbeatDelayMs));
    this.heartbeatTimer.unref?.();
  }

  private async leaveAfterPollTimeout(): Promise<void> {
    if (!this.joined || this.closed || this.closing) {return;}
    const memberId = this.memberId;
    await this.closeFencedMembership();
    const response = await this.client.shareGroupHeartbeat({
      groupId: this.groupId,
      memberId,
      memberEpoch: finalShareSessionEpoch,
      rackId: this.rackId,
      subscribedTopicNames: null,
    });
    if (response.errorCode !== 0 && response.errorCode !== unknownMemberId &&
      response.errorCode !== fencedMemberEpoch) {
      throw brokerError(response.errorCode, 'Kafka share consumer poll interval expired', response.errorMessage);
    }
    this.joined = false;
    this.memberId = randomUUID();
    this.memberEpoch = 0;
    this.appliedSubscriptionRevision = -1;
    this.nextHeartbeatAt = 0;
  }

  private resolveAssignment(metadata: KafkaMetadata): Map<number, ShareBrokerAssignment> {
    const topicsById = new Map(metadata.topics.flatMap((topic) =>
      topic.name !== null && topic.topicId !== undefined ? [[topic.topicId, topic] as const] : []));
    for (const [topicId, topic] of topicsById) {
      if (topic.name !== null) {this.topicNamesById.set(topicId, topic.name);}
    }
    const brokersById = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker] as const));
    const mutable = new Map<number, { broker: KafkaBroker; partitions: AssignedSharePartition[] }>();
    for (const [topicId, partitions] of this.assignment) {
      const topicMetadata = topicsById.get(topicId);
      if (!topicMetadata?.name) {
        throw new KafkaProtocolError(`Kafka metadata did not include share topic ID ${topicId}`);
      }
      for (const partition of partitions) {
        const partitionMetadata = topicMetadata.partitions.find((item) => item.partitionIndex === partition);
        if (!partitionMetadata || partitionMetadata.errorCode !== 0 || partitionMetadata.leaderId < 0) {
          throw new KafkaBrokerError(
            partitionMetadata?.errorCode ?? 5,
            `Kafka share topic ${topicMetadata.name} partition ${partition} has no available leader`,
            { topic: topicMetadata.name, partition },
          );
        }
        const broker = brokersById.get(partitionMetadata.leaderId);
        if (!broker) {
          throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
        }
        const entry = mutable.get(broker.nodeId) ?? { broker, partitions: [] };
        entry.partitions.push({ topic: topicMetadata.name, topicId, partition, broker });
        mutable.set(broker.nodeId, entry);
      }
    }
    return new Map([...mutable].map(([nodeId, entry]) => [nodeId, {
      broker: entry.broker,
      partitions: entry.partitions.sort(compareSharePartitions),
    }] as const));
  }

  private async commitPreviousPoll(
    assignments: ReadonlyMap<number, ShareBrokerAssignment>,
    signal: AbortSignal,
  ): Promise<KafkaShareConsumerRecord[]> {
    if (this.acknowledgementMode === 'explicit') {
      const unacknowledged = [...this.lastPollRecords.keys()].filter((token) =>
        !this.pendingAcknowledgements.has(token));
      if (unacknowledged.length > 0) {
        throw new KafkaProtocolError(
          'Acknowledge every record from the latest share poll before polling again',
        );
      }
    } else {
      for (const [token, record] of this.lastPollRecords) {
        if (!this.pendingAcknowledgements.has(token)) {
          const state = this.recordStates.get(record);
          if (state) {
            this.pendingAcknowledgements.set(token, { ...state, type: acknowledgementIds.accept });
          }
        }
      }
    }
    const byBroker = this.pendingByBroker();
    const renewed: KafkaShareConsumerRecord[] = [];
    const completedTokens = new Set<string>();
    let acknowledgementError: unknown;
    for (const [brokerId, acknowledgements] of byBroker) {
      try {
        const session = this.sessionFor(brokerId, assignments.get(brokerId)?.broker);
        const currentPartitions = assignments.get(brokerId)?.partitions.map(({ topicId, partition }) => ({
          topicId,
          partition,
        })) ?? [];
        if (session.epoch === initialShareSessionEpoch) {
          await this.openSession(session, unionSharePartitions(currentPartitions, acknowledgements), signal);
        }
        const result = await this.sendAcknowledgements(session, acknowledgements, signal);
        if (result.sessionError !== undefined) {
          session.epoch = initialShareSessionEpoch;
          session.partitions.clear();
          await this.openSession(session, unionSharePartitions(currentPartitions, acknowledgements), signal);
          const retried = await this.sendAcknowledgements(session, acknowledgements, signal);
          if (retried.sessionError !== undefined) {
            session.epoch = initialShareSessionEpoch;
            session.partitions.clear();
            throw brokerError(retried.sessionError, 'Kafka share acknowledgement session failed');
          }
          for (const token of retried.completedTokens) {completedTokens.add(token);}
          appendArray(renewed, retried.renewedRecords);
          if (retried.error !== undefined) {acknowledgementError ??= retried.error;}
          continue;
        }
        for (const token of result.completedTokens) {completedTokens.add(token);}
        appendArray(renewed, result.renewedRecords);
        if (result.error !== undefined) {acknowledgementError ??= result.error;}
      } catch (cause) {
        acknowledgementError ??= cause;
        if (signal.aborted) {break;}
      }
    }
    for (const token of completedTokens) {
      this.pendingAcknowledgements.delete(token);
      this.lastPollRecords.delete(token);
    }
    if (acknowledgementError !== undefined) {
      throw acknowledgementError;
    }
    this.lastPollRecords.clear();
    return renewed;
  }

  private async sendAcknowledgements(
    session: ShareSession,
    acknowledgements: readonly PendingShareAcknowledgement[],
    signal: AbortSignal,
  ): Promise<{
    readonly completedTokens: readonly string[];
    readonly renewedRecords: readonly KafkaShareConsumerRecord[];
    readonly sessionError?: number;
    readonly error?: Error;
  }> {
    const topics = acknowledgementTopics(acknowledgements);
    const { response, apiVersion } = await this.client.requestBrokerWithVersion(
      session.broker,
      shareAcknowledgeApiKey,
      shareAcknowledgeVersions,
      (version) => {
        if (version < 2 && acknowledgements.some(({ type }) => type === 4)) {
          throw new KafkaProtocolError('Kafka share record renewal requires ShareAcknowledge v2');
        }
        return encodeShareAcknowledgeRequest(version, {
          groupId: this.groupId,
          memberId: this.memberId,
          shareSessionEpoch: session.epoch,
          isRenewAck: hasRenewAcknowledgements(acknowledgements),
          topics,
        });
      },
      { connectionRole: 'consumer', signal },
    );
    const decoded = decodeShareAcknowledgeResponse(apiVersion, response.body);
    if (decoded.errorCode === shareSessionNotFound || decoded.errorCode === invalidShareSessionEpoch) {
      return {
        completedTokens: [],
        renewedRecords: [],
        sessionError: decoded.errorCode,
      };
    }
    if (decoded.errorCode !== 0) {
      throw brokerError(decoded.errorCode, 'Kafka share acknowledgement failed', decoded.errorMessage);
    }
    session.epoch = nextShareSessionEpoch(session.epoch);
    const completedTokens: string[] = [];
    const renewedRecords: KafkaShareConsumerRecord[] = [];
    let error: Error | undefined;
    for (const acknowledgement of acknowledgements) {
      const topic = decoded.responses.find(({ topicId }) => topicId === acknowledgement.topicId);
      const partition = topic?.partitions.find(({ partitionIndex }) =>
        partitionIndex === acknowledgement.partition);
      if (!partition) {
        error ??= new KafkaProtocolError(
          `ShareAcknowledge response omitted ${acknowledgement.topicId} partition ${acknowledgement.partition}`,
        );
        continue;
      }
      if (partition.errorCode !== 0) {
        error ??= brokerError(
          partition.errorCode,
          'Kafka share record acknowledgement failed',
          partition.errorMessage,
          acknowledgement.record.topic,
          acknowledgement.partition,
        );
      } else {
        completedTokens.push(acknowledgement.token);
        if (acknowledgement.type === 4) {renewedRecords.push(acknowledgement.record);}
      }
    }
    return { completedTokens, renewedRecords, ...(error === undefined ? {} : { error }) };
  }

  private async fetchFromBroker(
    assignment: ShareBrokerAssignment,
    metadata: KafkaMetadata,
    maxWaitMs: number,
    signal: AbortSignal,
  ): Promise<{ readonly records: KafkaShareConsumerRecord[]; readonly errors: readonly Error[] }> {
    const session = this.sessionFor(assignment.broker.nodeId, assignment.broker);
    const currentPartitions = assignment.partitions.map(({ topicId, partition }) => ({ topicId, partition }));
    const currentKeys = new Set(currentPartitions.map(({ topicId, partition }) => sharePartitionKey(topicId, partition)));
    const topics = fetchTopics(assignment.partitions);
    for (let attempt = 0; attempt < 2; attempt += 1) {
      const epoch = session.epoch;
      const forgotten = [...session.partitions.values()].filter(({ topicId, partition }) =>
        !currentKeys.has(sharePartitionKey(topicId, partition)));
      const forgottenTopicsData = forgottenTopics(forgotten);
      const { response, apiVersion } = await this.client.requestBrokerWithVersion(
        assignment.broker,
        shareFetchApiKey,
        shareFetchVersions,
        (version) => encodeShareFetchRequest(version, {
          groupId: this.groupId,
          memberId: this.memberId,
          shareSessionEpoch: epoch,
          maxWaitMs,
          minBytes: this.minBytes,
          maxBytes: this.maxBytes,
          maxRecords: this.maxRecords,
          batchSize: this.batchSize,
          shareAcquireMode: this.shareAcquireMode === 'record_limit' ? 1 : 0,
          isRenewAck: false,
          topics,
          forgottenTopicsData: forgottenTopicsData,
        }),
        { connectionRole: 'consumer', signal },
      );
      const decoded = decodeShareFetchResponse(apiVersion, response.body);
      if ((decoded.errorCode === shareSessionNotFound || decoded.errorCode === invalidShareSessionEpoch ||
        decoded.errorCode === shareSessionLimitReached) && attempt === 0) {
        session.epoch = initialShareSessionEpoch;
        session.partitions.clear();
        continue;
      }
      if (decoded.errorCode !== 0) {
        throw brokerError(decoded.errorCode, 'Kafka ShareFetch failed', decoded.errorMessage);
      }
      if (apiVersion >= 1 && decoded.acquisitionLockTimeoutMs > 0) {
        this.currentAcquisitionLockTimeoutMs = decoded.acquisitionLockTimeoutMs;
      }
      session.epoch = nextShareSessionEpoch(epoch);
      session.partitions.clear();
      for (const partition of currentPartitions) {
        session.partitions.set(sharePartitionKey(partition.topicId, partition.partition), partition);
      }
      return this.recordsFromFetch(assignment, decoded, metadata);
    }
    throw new KafkaTransportError('Kafka share fetch session could not be recovered');
  }

  private assignmentsForFetch(assignments: readonly ShareBrokerAssignment[]): readonly ShareBrokerAssignment[] {
    const ordered = [...assignments].sort((left, right) => left.broker.nodeId - right.broker.nodeId);
    if (this.shareAcquireMode !== 'record_limit' || ordered.length <= 1) {
      return ordered;
    }
    const rotation = this.fetchBrokerRotation % ordered.length;
    this.fetchBrokerRotation = (rotation + 1) % ordered.length;
    const selected = ordered[rotation];
    return selected === undefined ? [] : [selected];
  }

  private recordsFromFetch(
    assignment: ShareBrokerAssignment,
    response: ReturnType<typeof decodeShareFetchResponse>,
    metadata: KafkaMetadata,
  ): { readonly records: KafkaShareConsumerRecord[]; readonly errors: readonly Error[] } {
    const namesById = new Map(metadata.topics.flatMap((topic) =>
      topic.name !== null && topic.topicId !== undefined ? [[topic.topicId, topic.name] as const] : []));
    const assignedByKey = new Map(assignment.partitions.map((partition) => [
      sharePartitionKey(partition.topicId, partition.partition), partition,
    ] as const));
    const records: KafkaShareConsumerRecord[] = [];
    const errors: Error[] = [];
    for (const topicResponse of response.responses) {
      const topic = namesById.get(topicResponse.topicId);
      if (!topic) {
        errors.push(new KafkaProtocolError(`Kafka ShareFetch returned unknown topic ID ${topicResponse.topicId}`));
        continue;
      }
      for (const partitionResponse of topicResponse.partitions) {
        const key = sharePartitionKey(topicResponse.topicId, partitionResponse.partitionIndex);
        const assigned = assignedByKey.get(key);
        if (!assigned) {continue;}
        if (partitionResponse.errorCode !== 0) {
          errors.push(brokerError(
            partitionResponse.errorCode,
            'Kafka share partition fetch failed',
            partitionResponse.errorMessage,
            topic,
            partitionResponse.partitionIndex,
          ));
          continue;
        }
        if (partitionResponse.acknowledgeErrorCode !== 0) {
          errors.push(brokerError(
            partitionResponse.acknowledgeErrorCode,
            'Kafka share acknowledgement failed',
            partitionResponse.acknowledgeErrorMessage,
            topic,
            partitionResponse.partitionIndex,
          ));
          continue;
        }
        if (partitionResponse.records.byteLength === 0) {continue;}
        const decoded = decodeRecordSetWithPosition(partitionResponse.records);
        const acquired = partitionResponse.acquiredRecords;
        for (const record of decoded.records) {
          const acquisition = acquired.find(({ firstOffset, lastOffset }) =>
            record.offset >= firstOffset && record.offset <= lastOffset);
          if (!acquisition) {continue;}
          const batch = decoded.batches.find(({ baseOffset, lastOffsetDelta }) =>
            record.offset >= baseOffset && record.offset <= baseOffset + BigInt(lastOffsetDelta));
          const consumed: KafkaShareConsumerRecord = {
            topic,
            partition: partitionResponse.partitionIndex,
            offset: record.offset,
            leaderEpoch: batch?.leaderEpoch ?? -1,
            timestamp: record.timestamp,
            key: record.key,
            value: record.value,
            headers: record.headers as readonly KafkaConsumerHeader[],
            deliveryCount: acquisition.deliveryCount,
          };
          const token = shareRecordKey(assignment.broker.nodeId, topicResponse.topicId,
            partitionResponse.partitionIndex, record.offset);
          this.recordStates.set(consumed, {
            token,
            brokerId: assignment.broker.nodeId,
            topicId: topicResponse.topicId,
            partition: partitionResponse.partitionIndex,
            record: consumed,
          });
          records.push(consumed);
        }
      }
    }
    return { records, errors };
  }

  private deliver(records: readonly KafkaShareConsumerRecord[], iterating = false): readonly KafkaShareConsumerRecord[] {
    this.lastPollRecords.clear();
    if (iterating && records.length > 1) {
      this.iteratorBatch = { records, next: 1 };
      this.trackDeliveredRecord(records[0]!);
    } else {
      for (const record of records) {
        this.trackDeliveredRecord(record);
      }
    }
    return records;
  }

  private trackDeliveredRecord(record: KafkaShareConsumerRecord): void {
    const state = this.recordStates.get(record);
    if (state) {
      this.lastPollRecords.set(state.token, record);
    }
  }

  private pendingByBroker(): Map<number, PendingShareAcknowledgement[]> {
    const grouped = new Map<number, PendingShareAcknowledgement[]>();
    for (const acknowledgement of this.pendingAcknowledgements.values()) {
      const entries = grouped.get(acknowledgement.brokerId) ?? [];
      entries.push(acknowledgement);
      grouped.set(acknowledgement.brokerId, entries);
    }
    return grouped;
  }

  private sessionFor(brokerId: number, broker?: KafkaBroker): ShareSession {
    let session = this.sessions.get(brokerId);
    if (!session) {
      if (!broker) {
        throw new KafkaProtocolError(`Kafka share session has no broker address for node ${brokerId}`);
      }
      session = { broker, epoch: initialShareSessionEpoch, partitions: new Map() };
      this.sessions.set(brokerId, session);
    } else if (broker) {
      session.broker = broker;
    }
    return session;
  }

  private async openSession(
    session: ShareSession,
    partitions: readonly SharePartitionRef[],
    signal: AbortSignal,
  ): Promise<void> {
    const topics = fetchTopics(partitions.map((partition) => ({
      ...partition,
      topic: '',
      broker: session.broker,
    })));
    const { response, apiVersion } = await this.client.requestBrokerWithVersion(
      session.broker,
      shareFetchApiKey,
      shareFetchVersions,
      (version) => encodeShareFetchRequest(version, {
        groupId: this.groupId,
        memberId: this.memberId,
        shareSessionEpoch: initialShareSessionEpoch,
        maxWaitMs: 0,
        minBytes: 0,
        maxBytes: 0,
        maxRecords: 0,
        batchSize: this.batchSize,
        shareAcquireMode: this.shareAcquireMode === 'record_limit' ? 1 : 0,
        isRenewAck: false,
        topics,
        forgottenTopicsData: [],
      }),
      { connectionRole: 'consumer', signal },
    );
    const decoded = decodeShareFetchResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      throw brokerError(decoded.errorCode, 'Kafka share session initialization failed', decoded.errorMessage);
    }
    session.epoch = 1;
    session.partitions.clear();
    for (const partition of partitions) {
      session.partitions.set(sharePartitionKey(partition.topicId, partition.partition), partition);
    }
  }

  private async closeInactiveSessions(activeBrokerIds: ReadonlySet<number>): Promise<void> {
    for (const [brokerId, session] of this.sessions) {
      if (activeBrokerIds.has(brokerId)) {continue;}
      try {
        await this.finishSession(session, []);
      } catch (cause) {
        if (!isShareSessionGone(cause)) {throw cause;}
        this.sessions.delete(brokerId);
      }
    }
  }

  private async finishSession(
    session: ShareSession,
    acknowledgements: readonly PendingShareAcknowledgement[],
  ): Promise<void> {
    const topics = acknowledgementTopics(acknowledgements);
    const { response, apiVersion } = await this.client.requestBrokerWithVersion(
      session.broker,
      shareAcknowledgeApiKey,
      shareAcknowledgeVersions,
      (version) => {
        if (version < 2 && acknowledgements.some(({ type }) => type === 4)) {
          throw new KafkaProtocolError('Kafka share record renewal requires ShareAcknowledge v2');
        }
        return encodeShareAcknowledgeRequest(version, {
          groupId: this.groupId,
          memberId: this.memberId,
          shareSessionEpoch: finalShareSessionEpoch,
          isRenewAck: hasRenewAcknowledgements(acknowledgements),
          topics,
        });
      },
      { connectionRole: 'consumer' },
    );
    const decoded = decodeShareAcknowledgeResponse(apiVersion, response.body);
    if (decoded.errorCode !== 0) {
      throw brokerError(decoded.errorCode, 'Kafka share session close failed', decoded.errorMessage);
    }
    this.sessions.delete(session.broker.nodeId);
    for (const acknowledgement of acknowledgements) {
      this.pendingAcknowledgements.delete(acknowledgement.token);
      this.lastPollRecords.delete(acknowledgement.token);
    }
    const failure = decoded.responses.flatMap(({ topicId, partitions }) => partitions.map((partition) => ({
      topicId,
      partition: partition.partitionIndex,
      errorCode: partition.errorCode,
      errorMessage: partition.errorMessage,
    }))).find(({ errorCode }) => errorCode !== 0);
    if (failure) {
      throw brokerError(failure.errorCode, 'Kafka share acknowledgement failed during close', failure.errorMessage,
        failure.topicId, failure.partition);
    }
  }

  private assertOpen(): void {
    if (this.closed || this.closing) {
      throw new KafkaTransportError('Kafka share consumer is closed');
    }
  }
}

function fetchTopics(partitions: readonly (SharePartitionRef & { readonly topic?: string })[]): KafkaShareFetchTopic[] {
  const topics = new Map<string, Map<number, SharePartitionRef>>();
  for (const partition of partitions) {
    const topicPartitions = topics.get(partition.topicId) ?? new Map<number, SharePartitionRef>();
    topicPartitions.set(partition.partition, { topicId: partition.topicId, partition: partition.partition });
    topics.set(partition.topicId, topicPartitions);
  }
  return [...topics].map(([topicId, topicPartitions]) => ({
    topicId,
    partitions: [...topicPartitions.values()]
      .sort((left, right) => left.partition - right.partition)
      .map(({ partition }) => ({ partitionIndex: partition, acknowledgementBatches: [] })),
  }));
}

function forgottenTopics(partitions: readonly SharePartitionRef[]): KafkaShareForgottenTopic[] {
  const topics = new Map<string, Set<number>>();
  for (const partition of partitions) {
    const topicPartitions = topics.get(partition.topicId) ?? new Set<number>();
    topicPartitions.add(partition.partition);
    topics.set(partition.topicId, topicPartitions);
  }
  return [...topics].map(([topicId, topicPartitions]) => ({
    topicId,
    partitions: [...topicPartitions].sort((left, right) => left - right),
  }));
}

function acknowledgementTopics(
  acknowledgements: readonly PendingShareAcknowledgement[],
): KafkaShareAcknowledgeTopic[] {
  const byTopic = new Map<string, Map<number, PendingShareAcknowledgement[]>>();
  for (const acknowledgement of acknowledgements) {
    const byPartition = byTopic.get(acknowledgement.topicId) ?? new Map<number, PendingShareAcknowledgement[]>();
    const entries = byPartition.get(acknowledgement.partition) ?? [];
    entries.push(acknowledgement);
    byPartition.set(acknowledgement.partition, entries);
    byTopic.set(acknowledgement.topicId, byPartition);
  }
  return [...byTopic].map(([topicId, byPartition]) => ({
    topicId,
    partitions: [...byPartition].map(([partitionIndex, entries]) => ({
      partitionIndex,
      acknowledgementBatches: acknowledgementBatches(entries),
    })),
  }));
}

function acknowledgementBatches(
  acknowledgements: readonly PendingShareAcknowledgement[],
): KafkaShareAcknowledgementBatch[] {
  const sorted = [...acknowledgements].sort((left, right) =>
    compareOrderedScalars(left.record.offset, right.record.offset));
  const batches: KafkaShareAcknowledgementBatch[] = [];
  for (const acknowledgement of sorted) {
    const previous = batches.at(-1);
    if (previous && previous.lastOffset + 1n === acknowledgement.record.offset) {
      batches[batches.length - 1] = {
        ...previous,
        lastOffset: acknowledgement.record.offset,
        acknowledgeTypes: [...previous.acknowledgeTypes, acknowledgement.type],
      };
    } else {
      batches.push({
        firstOffset: acknowledgement.record.offset,
        lastOffset: acknowledgement.record.offset,
        acknowledgeTypes: [acknowledgement.type],
      });
    }
  }
  return batches;
}

function unionSharePartitions(
  partitions: readonly SharePartitionRef[],
  acknowledgements: readonly PendingShareAcknowledgement[],
): SharePartitionRef[] {
  const unique = new Map<string, SharePartitionRef>();
  for (const partition of partitions) {
    unique.set(sharePartitionKey(partition.topicId, partition.partition), partition);
  }
  for (const acknowledgement of acknowledgements) {
    const partition = { topicId: acknowledgement.topicId, partition: acknowledgement.partition };
    unique.set(sharePartitionKey(partition.topicId, partition.partition), partition);
  }
  return [...unique.values()];
}

function sharePartitionKey(topicId: string, partition: number): string {
  return `${topicId}\0${partition}`;
}

function shareRecordKey(brokerId: number, topicId: string, partition: number, offset: bigint): string {
  return `${brokerId}\0${topicId}\0${partition}\0${offset}`;
}

function hasRenewAcknowledgements(acknowledgements: readonly PendingShareAcknowledgement[]): boolean {
  return acknowledgements.some(({ type }) => type === acknowledgementIds.renew);
}

function nextShareSessionEpoch(epoch: number): number {
  return epoch === 0x7fff_ffff ? 1 : epoch + 1;
}

function positiveInt32(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a positive INT32`);
  }
  return value;
}

function nonNegativeInt32(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a non-negative INT32`);
  }
  return value;
}

function compareSharePartitions(left: AssignedSharePartition, right: AssignedSharePartition): number {
  return left.topic.localeCompare(right.topic) || left.partition - right.partition;
}

function compareShareRecords(left: KafkaShareConsumerRecord, right: KafkaShareConsumerRecord): number {
  return left.topic.localeCompare(right.topic) || left.partition - right.partition ||
    compareOrderedScalars(left.offset, right.offset);
}

function throwIfAborted(signal: AbortSignal): void {
  if (signal.aborted) {
    throw signal.reason instanceof Error ? signal.reason : new KafkaTransportError('Kafka share poll was aborted');
  }
}

function waitForSharePoll(milliseconds: number, signal: AbortSignal): Promise<void> {
  throwIfAborted(signal);
  if (milliseconds <= 0) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const cleanup = () => {
      if (timer !== undefined) {clearTimeout(timer);}
      signal.removeEventListener('abort', abort);
    };
    const abort = () => {
      cleanup();
      reject(signal.reason instanceof Error ? signal.reason : new KafkaTransportError('Kafka share poll was aborted'));
    };
    timer = setTimeout(() => {
      cleanup();
      resolve();
    }, milliseconds);
    signal.addEventListener('abort', abort, { once: true });
    if (signal.aborted) {abort();}
  });
}

function brokerError(errorCode: number, context: string, message: string | null = null,
  topic?: string, partition?: number): KafkaBrokerError {
  const errorName = kafkaErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
  const error = new KafkaBrokerError(errorCode, `${context}: ${message ?? errorName}`,
    { ...(topic === undefined ? {} : { topic }), ...(partition === undefined ? {} : { partition }) });
  return error;
}

function isShareSessionGone(cause: unknown): boolean {
  return cause instanceof KafkaBrokerError &&
    (cause.errorCode === shareSessionNotFound || cause.errorCode === invalidShareSessionEpoch);
}
