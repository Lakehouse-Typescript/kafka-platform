import { coordinatorLoadInProgress, coordinatorNotAvailable, fencedLeaderEpoch, kafkaStorageError, leaderNotAvailable, networkException, notCoordinator, notLeaderOrFollower, offsetNotAvailable, replicaNotAvailable, unknownLeaderEpoch, unknownTopicId } from '../protocol/error-codes.js';
import { KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';
import type { KafkaMetadata } from '../protocol/metadata.js';
import { type KafkaConsumerGroupTopicPartitions } from '../protocol/consumer-group.js';
import { type decodeFetchResponse, type KafkaConsumerSubscriptionDetails, type KafkaTopicPartitions } from '../protocol/consumer.js';
import { type decodeRecordSetWithPosition } from '../protocol/record-batch.js';

export const protocolName = 'range';

export const defaultSessionTimeoutMs = 45_000;

export const defaultHeartbeatIntervalMs = 3_000;

export const defaultConsumerMaxPollIntervalMs = 300_000;

export const defaultConsumerRebalanceTimeoutMs = defaultConsumerMaxPollIntervalMs;

export const defaultAutoCommitIntervalMs = 5_000;

export const defaultConsumerCloseTimeoutMs = 30_000;

export const defaultFetchMaxWaitMs = 500;

export const defaultFetchRetryTimeoutMs = 30_000;

export const defaultFetchMinBytes = 1;

export const defaultFetchMaxBytes = 50 * 1024 * 1024;

export const defaultPartitionFetchMaxBytes = 1024 * 1024;

export const defaultMaxPollRecords = 500;

export type KafkaConsumerPartitionAssignmentStrategy =
  | 'range'
  | 'roundrobin'
  | 'sticky'
  | 'cooperative-sticky';

export type KafkaAutoOffsetReset =
  | 'earliest'
  | 'latest'
  | 'none'
  | `by_duration:${string}`;

export type KafkaConsumerGroupMembershipOperation = 'DEFAULT' | 'LEAVE_GROUP' | 'REMAIN_IN_GROUP';

export interface KafkaConsumerCloseOptions {
  readonly timeoutMs?: number;
  readonly groupMembershipOperation?: KafkaConsumerGroupMembershipOperation;
}

const kafkaInt64Minimum = -(1n << 63n);
const kafkaInt64Maximum = (1n << 63n) - 1n;
const nanosecondsPerSecond = 1_000_000_000n;
const nanosecondsPerMillisecond = 1_000_000n;
const javaDurationPattern = /^([-+]?)P(?:([-+]?[0-9]+)D)?(T(?:([-+]?[0-9]+)H)?(?:([-+]?[0-9]+)M)?(?:([-+]?[0-9]+)(?:[.,]([0-9]{0,9}))?S)?)?$/i;

function checkedInt64(value: bigint, description: string): bigint {
  if (value < kafkaInt64Minimum || value > kafkaInt64Maximum) {
    throw new KafkaProtocolError(`autoOffsetReset duration exceeds ${description}`);
  }
  return value;
}

function parseDurationComponent(value: string | undefined, scale: bigint, unit: string): bigint {
  if (value === undefined) {
    return 0n;
  }
  const amount = BigInt(value);
  checkedInt64(amount, `the supported ${unit} range`);
  return checkedInt64(amount * scale, `the supported ${unit} range`);
}

function addDurationComponents(left: bigint, right: bigint): bigint {
  return checkedInt64(left + right, 'the supported duration range');
}

function floorDivide(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value % divisor < 0n ? quotient - 1n : quotient;
}

function parseKafkaDurationNanoseconds(value: string): bigint {
  if (value.length > 128) {
    throw new KafkaProtocolError('autoOffsetReset duration exceeds the supported ISO-8601 length');
  }
  const match = javaDurationPattern.exec(value);
  if (!match) {
    throw new KafkaProtocolError(
      'autoOffsetReset duration must use an ISO-8601 duration such as PT15M or P2DT3H',
    );
  }
  const [, sign, daysValue, timePart, hoursValue, minutesValue, secondsValue, fractionValue] = match;
  if (daysValue === undefined && hoursValue === undefined && minutesValue === undefined &&
    secondsValue === undefined) {
    throw new KafkaProtocolError('autoOffsetReset duration must include at least one time unit');
  }
  if (timePart !== undefined && hoursValue === undefined && minutesValue === undefined &&
    secondsValue === undefined) {
    throw new KafkaProtocolError('autoOffsetReset duration must include a time unit after T');
  }

  const days = parseDurationComponent(daysValue, 86_400n, 'day');
  const hours = parseDurationComponent(hoursValue, 3_600n, 'hour');
  const minutes = parseDurationComponent(minutesValue, 60n, 'minute');
  const seconds = parseDurationComponent(secondsValue, 1n, 'second');
  const wholeSeconds = addDurationComponents(days,
    addDurationComponents(hours, addDurationComponents(minutes, seconds)));
  const fractionDigits = fractionValue ?? '';
  const fraction = fractionDigits.length === 0 ? 0n :
    BigInt(fractionDigits.padEnd(9, '0')) * (secondsValue?.startsWith('-') ? -1n : 1n);
  let durationNanoseconds = wholeSeconds * nanosecondsPerSecond + fraction;
  checkedInt64(floorDivide(durationNanoseconds, nanosecondsPerSecond), 'the supported duration range');
  if (sign === '-') {
    durationNanoseconds = -durationNanoseconds;
  }
  checkedInt64(floorDivide(durationNanoseconds, nanosecondsPerSecond), 'the supported duration range');
  if (durationNanoseconds < 0n) {
    throw new KafkaProtocolError('autoOffsetReset by_duration does not accept a negative duration');
  }
  return durationNanoseconds;
}

export function validateKafkaAutoOffsetReset(value: unknown): KafkaAutoOffsetReset {
  if (value === 'earliest' || value === 'latest' || value === 'none') {
    return value;
  }
  if (typeof value === 'string' && value.startsWith('by_duration:')) {
    parseKafkaDurationNanoseconds(value.slice('by_duration:'.length));
    return value as KafkaAutoOffsetReset;
  }
  throw new KafkaProtocolError(
    'autoOffsetReset must be earliest, latest, none, or by_duration:<ISO-8601 duration>',
  );
}

export function kafkaAutoOffsetResetTimestamp(
  strategy: KafkaAutoOffsetReset,
  nowMilliseconds = BigInt(Date.now()),
): bigint {
  if (strategy === 'earliest') {
    return -2n;
  }
  if (strategy === 'latest') {
    return -1n;
  }
  if (strategy === 'none') {
    throw new KafkaProtocolError('autoOffsetReset none has no reset timestamp');
  }
  const durationNanoseconds = parseKafkaDurationNanoseconds(strategy.slice('by_duration:'.length));
  const targetNanoseconds = nowMilliseconds * nanosecondsPerMillisecond - durationNanoseconds;
  const timestamp = floorDivide(targetNanoseconds, nanosecondsPerMillisecond);
  return checkedInt64(timestamp, 'the Kafka timestamp range');
}

export const retriableFetchErrorCodes = new Set([
  leaderNotAvailable,
  notLeaderOrFollower,
  kafkaStorageError,
  networkException,
  offsetNotAvailable,
  replicaNotAvailable,
  fencedLeaderEpoch,
  unknownLeaderEpoch,
  unknownTopicId,
]);

export const coordinatorErrorCodes = new Set([
  coordinatorLoadInProgress,
  coordinatorNotAvailable,
  notCoordinator,
]);

export function isKafkaTransportFailure(cause: unknown): boolean {
  if (cause instanceof KafkaTransportError) {
    return true;
  }
  return cause instanceof AggregateError && cause.errors.length > 0 &&
    cause.errors.every(isKafkaTransportFailure);
}

export interface KafkaConsumerOptions {
  readonly groupId?: string;
  readonly groupProtocol?: 'classic' | 'consumer';
  readonly partitionAssignmentStrategy?: KafkaConsumerPartitionAssignmentStrategy;
  readonly partitionAssignmentStrategies?: readonly KafkaConsumerPartitionAssignmentStrategy[];
  readonly classicGroupAssignor?: KafkaConsumerClassicGroupAssignor;
  readonly rebalanceListener?: KafkaConsumerRebalanceListener;
  readonly groupInstanceId?: string;
  readonly rackId?: string;
  readonly groupRemoteAssignor?: string;
  readonly sessionTimeoutMs?: number;
  readonly rebalanceTimeoutMs?: number;
  readonly maxPollIntervalMs?: number;
  readonly heartbeatIntervalMs?: number;
  readonly fetchMaxWaitMs?: number;
  readonly fetchRetryTimeoutMs?: number;
  readonly fetchMinBytes?: number;
  readonly fetchMaxBytes?: number;
  readonly partitionFetchMaxBytes?: number;
  readonly maxPollRecords?: number;
  readonly autoOffsetReset?: KafkaAutoOffsetReset;
  readonly isolationLevel?: 'read_uncommitted' | 'read_committed';
  readonly enableAutoCommit?: boolean;
  readonly autoCommitIntervalMs?: number;
}

export interface KafkaConsumerClassicGroupAssignorMember {
  readonly memberId: string;
  readonly subscription: KafkaConsumerSubscriptionDetails;
}

export interface KafkaConsumerClassicGroupAssignment {
  readonly memberId: string;
  readonly topics: readonly KafkaTopicPartitions[];
  readonly userData?: Uint8Array | null;
}

export interface KafkaConsumerClassicGroupAssignorContext {
  readonly metadata: KafkaMetadata;
  readonly members: readonly KafkaConsumerClassicGroupAssignorMember[];
  readonly signal?: AbortSignal;
}

export interface KafkaConsumerClassicGroupAssignor {
  readonly name: string;
  readonly subscriptionUserData: () => Uint8Array | null;
  readonly assign: (
    context: KafkaConsumerClassicGroupAssignorContext,
  ) => Promise<readonly KafkaConsumerClassicGroupAssignment[]>;
}

export interface KafkaConsumerPollOptions {
  readonly signal?: AbortSignal;
  /** @internal */
  readonly timestampOrder?: boolean;
}

export interface KafkaConsumerMetadataOptions {
  readonly requestTimeoutMs?: number;
  readonly signal?: AbortSignal;
  readonly allowAutoTopicCreation?: boolean;
}

export type KafkaConsumerRebalanceCallback = (
  partitions: readonly KafkaConsumerPartition[],
) => void | Promise<void>;

export interface KafkaConsumerRebalanceListener {
  readonly onPartitionsRevoked?: KafkaConsumerRebalanceCallback;
  readonly onPartitionsAssigned?: KafkaConsumerRebalanceCallback;
  readonly onPartitionsLost?: KafkaConsumerRebalanceCallback;
}

export interface KafkaConsumerPartition {
  readonly topic: string;
  readonly partition: number;
}

export interface KafkaConsumerPartitionLag extends KafkaConsumerPartition {
  readonly position: bigint | null;
  readonly endOffset: bigint | null;
  readonly lag: bigint | null;
}

export interface KafkaConsumerMetrics {
  readonly rebalances: number;
  readonly recordsFetched: number;
  readonly recordsDelivered: number;
  readonly commitLatency: {
    readonly count: number;
    readonly failures: number;
    readonly totalMs: number;
    readonly averageMs: number | null;
    readonly maxMs: number;
  };
  readonly assignedPartitions: readonly KafkaConsumerPartition[];
  readonly fetchLag: readonly KafkaConsumerPartitionLag[];
}

export interface KafkaConsumerGroupMetadata {
  readonly groupId: string;
  readonly generationIdOrMemberEpoch: number;
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
}

export interface KafkaConsumerOffsetCommit extends KafkaConsumerPartition {
  readonly offset: bigint;
  readonly leaderEpoch?: number;
  readonly metadata?: string | null;
}

export interface KafkaConsumerOffset extends KafkaConsumerPartition {
  readonly offset: bigint;
}

export interface KafkaConsumerCommittedOffset extends KafkaConsumerPartition {
  readonly offset: bigint | null;
  readonly leaderEpoch: number | null;
  readonly metadata: string | null;
}

export interface KafkaConsumerOffsetTimestampQuery extends KafkaConsumerPartition {
  readonly timestamp: bigint;
}

export interface KafkaConsumerOffsetTimestamp extends KafkaConsumerPartition {
  readonly requestedTimestamp: bigint;
  readonly timestamp: bigint | null;
  readonly offset: bigint | null;
  readonly leaderEpoch: number | null;
}

export interface KafkaConsumerHeader {
  readonly key: string;
  readonly value: Uint8Array | null;
}

export interface KafkaConsumerRecord {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly leaderEpoch: number;
  readonly timestamp: bigint;
  readonly key: Uint8Array | null;
  readonly value: Uint8Array | null;
  readonly headers: readonly KafkaConsumerHeader[];
}

export interface AssignedFetchPartition {
  readonly topic: string;
  readonly partition: number;
  readonly fetchOffset: bigint;
  readonly currentLeaderId: number;
  readonly currentLeaderEpoch: number;
  readonly lastFetchedEpoch: number;
}

export type NamedKafkaMetadataTopic = KafkaMetadata['topics'][number] & { readonly name: string };

export interface KafkaConsumerBrokerFetchResult {
  readonly recordsByPartition: Map<string, KafkaConsumerRecord[]>;
  readonly nextOffsets: Map<string, bigint>;
  readonly nextLeaderEpochs: Map<string, number>;
  readonly resetPartitions: KafkaConsumerPartition[];
}

export type KafkaDecodedFetchResponse = ReturnType<typeof decodeFetchResponse>;

export type KafkaDecodedFetchPartitionResponse = KafkaDecodedFetchResponse['topics'][number]['partitions'][number];

export type KafkaDecodedRecordSet = ReturnType<typeof decodeRecordSetWithPosition>;

export type KafkaAbortedFetchTransaction = NonNullable<KafkaDecodedFetchPartitionResponse['abortedTransactions']>[number];

export interface KafkaConsumerFetchRecordCursor {
  nextAborted: number;
  nextRecord: number;
}

export function appendFetchedBatchRecords(
  requested: AssignedFetchPartition,
  batch: KafkaDecodedRecordSet['batches'][number],
  records: KafkaDecodedRecordSet['records'],
  pendingAborted: readonly KafkaAbortedFetchTransaction[],
  abortedProducerOffsets: Map<bigint, bigint>,
  cursor: KafkaConsumerFetchRecordCursor,
  isolationLevel: 'read_uncommitted' | 'read_committed',
  responseRecords: KafkaConsumerRecord[],
): void {
  while (cursor.nextAborted < pendingAborted.length) {
    const aborted = pendingAborted[cursor.nextAborted];
    if (!aborted || aborted.firstOffset > batch.baseOffset) {
      break;
    }
    abortedProducerOffsets.set(aborted.producerId, aborted.firstOffset);
    cursor.nextAborted += 1;
  }
  const batchEndOffset = batch.baseOffset + BigInt(batch.lastOffsetDelta) + 1n;
  const abortedFirstOffset = abortedProducerOffsets.get(batch.producerId);
  const isAborted = batch.isTransactional && abortedFirstOffset !== undefined &&
    batch.baseOffset >= abortedFirstOffset;
  if (batch.isControlBatch) {
    if (batch.controlRecordType === 0) {
      const firstOffset = abortedProducerOffsets.get(batch.producerId);
      if (firstOffset !== undefined && batch.baseOffset >= firstOffset) {
        abortedProducerOffsets.delete(batch.producerId);
      }
    }
    return;
  }
  if (isolationLevel === 'read_committed' && isAborted) {
    while (cursor.nextRecord < records.length) {
      const record = records[cursor.nextRecord];
      if (!record || record.offset >= batchEndOffset) {
        break;
      }
      cursor.nextRecord += 1;
    }
    return;
  }
  while (cursor.nextRecord < records.length) {
    const record = records[cursor.nextRecord];
    if (!record) {
      cursor.nextRecord += 1;
      continue;
    }
    if (record.offset < batch.baseOffset) {
      cursor.nextRecord += 1;
      continue;
    }
    if (record.offset >= batchEndOffset) {
      break;
    }
    cursor.nextRecord += 1;
    if (record.offset < requested.fetchOffset) {
      continue;
    }
    responseRecords.push({
      topic: requested.topic,
      partition: requested.partition,
      offset: record.offset,
      leaderEpoch: batch.leaderEpoch,
      timestamp: record.timestamp,
      key: record.key,
      value: record.value,
      headers: record.headers,
    });
  }
}

export function compareKafkaConsumerRecords(left: KafkaConsumerRecord, right: KafkaConsumerRecord): number {
  const topicOrder = left.topic.localeCompare(right.topic);
  if (topicOrder !== 0) {
    return topicOrder;
  }
  if (left.partition !== right.partition) {
    return left.partition - right.partition;
  }
  if (left.offset < right.offset) {
    return -1;
  }
  return left.offset > right.offset ? 1 : 0;
}

export function validateRebalanceListener(listener: KafkaConsumerRebalanceListener | undefined): void {
  if (listener !== undefined && (typeof listener !== 'object' || listener === null || Array.isArray(listener))) {
    throw new KafkaProtocolError('rebalanceListener must be an object');
  }
  if (listener === undefined) {
    return;
  }
  for (const event of ['onPartitionsRevoked', 'onPartitionsAssigned', 'onPartitionsLost'] as const) {
    const callback = listener[event];
    if (callback !== undefined && typeof callback !== 'function') {
      throw new KafkaProtocolError(`rebalanceListener.${event} must be a function`);
    }
  }
}

export function validateGroupProtocolOptions(options: KafkaConsumerOptions): 'classic' | 'consumer' {
  const groupProtocol = options.groupProtocol ?? 'classic';
  if (groupProtocol !== 'classic' && groupProtocol !== 'consumer') {
    throw new KafkaProtocolError('groupProtocol must be classic or consumer');
  }
  if (groupProtocol === 'consumer' &&
    (options.sessionTimeoutMs !== undefined || options.heartbeatIntervalMs !== undefined)) {
    throw new KafkaProtocolError(
      'sessionTimeoutMs and heartbeatIntervalMs are broker-controlled with groupProtocol consumer',
    );
  }
  return groupProtocol;
}

export function validateConsumerGroupIdentityOptions(
  options: KafkaConsumerOptions,
  groupProtocol: 'classic' | 'consumer',
): { readonly groupInstanceId: string | null; readonly rackId: string | null; readonly groupRemoteAssignor: string | null } {
  const groupInstanceId = optionalNonEmptyString(options.groupInstanceId, 'groupInstanceId');
  const rackId = optionalNonEmptyString(options.rackId, 'rackId');
  const groupRemoteAssignor = optionalNonEmptyString(options.groupRemoteAssignor, 'groupRemoteAssignor');
  if (groupProtocol === 'classic' && groupRemoteAssignor !== null) {
    throw new KafkaProtocolError('groupRemoteAssignor requires groupProtocol consumer');
  }
  return { groupInstanceId, rackId, groupRemoteAssignor };
}

export function validateConsumerTimingOptions(options: KafkaConsumerOptions) {
  const sessionTimeoutMs = positiveOption(options.sessionTimeoutMs ?? defaultSessionTimeoutMs, 'sessionTimeoutMs');
  const maxPollIntervalMs = positiveOption(
    options.maxPollIntervalMs ?? defaultConsumerMaxPollIntervalMs,
    'maxPollIntervalMs',
  );
  const rebalanceTimeoutMs = positiveOption(options.rebalanceTimeoutMs ?? maxPollIntervalMs, 'rebalanceTimeoutMs');
  const heartbeatIntervalMs = positiveOption(options.heartbeatIntervalMs ?? defaultHeartbeatIntervalMs,
    'heartbeatIntervalMs');
  if (heartbeatIntervalMs >= sessionTimeoutMs) {
    throw new KafkaProtocolError('heartbeatIntervalMs must be less than sessionTimeoutMs');
  }
  return {
    sessionTimeoutMs,
    rebalanceTimeoutMs,
    maxPollIntervalMs,
    heartbeatIntervalMs,
    joinGroupMinimumTimeoutMs: Math.min(0x7fff_ffff, rebalanceTimeoutMs + 5_000),
  };
}

export function validateConsumerFetchOptions(options: KafkaConsumerOptions) {
  return {
    fetchRetryTimeoutMs: nonNegativeOption(options.fetchRetryTimeoutMs ?? defaultFetchRetryTimeoutMs, 'fetchRetryTimeoutMs'),
    fetchMaxWaitMs: nonNegativeOption(options.fetchMaxWaitMs ?? defaultFetchMaxWaitMs, 'fetchMaxWaitMs'),
    fetchMinBytes: nonNegativeOption(options.fetchMinBytes ?? defaultFetchMinBytes, 'fetchMinBytes'),
    fetchMaxBytes: nonNegativeOption(options.fetchMaxBytes ?? defaultFetchMaxBytes, 'fetchMaxBytes'),
    partitionFetchMaxBytes: nonNegativeOption(
      options.partitionFetchMaxBytes ?? defaultPartitionFetchMaxBytes,
      'partitionFetchMaxBytes',
    ),
    maxPollRecords: positiveOption(options.maxPollRecords ?? defaultMaxPollRecords, 'maxPollRecords'),
  };
}

export function validateConsumerReadOptions(options: KafkaConsumerOptions) {
  const autoOffsetReset = validateKafkaAutoOffsetReset(options.autoOffsetReset ?? 'latest');
  const isolationLevel = options.isolationLevel ?? 'read_uncommitted';
  if (isolationLevel !== 'read_uncommitted' && isolationLevel !== 'read_committed') {
    throw new KafkaProtocolError('isolationLevel must be read_uncommitted or read_committed');
  }
  return {
    autoOffsetReset,
    isolationLevel,
    autoCommitIntervalMs: nonNegativeOption(
      options.autoCommitIntervalMs ?? defaultAutoCommitIntervalMs,
      'autoCommitIntervalMs',
    ),
  };
}

export function validateKafkaConsumerOptions(options: KafkaConsumerOptions) {
  const groupId = options.groupId;
  if (groupId !== undefined &&
    (typeof groupId !== 'string' || groupId.trim().length === 0)) {
    throw new KafkaProtocolError('Kafka consumer group ID must not be blank');
  }
  if (options.enableAutoCommit !== undefined && typeof options.enableAutoCommit !== 'boolean') {
    throw new KafkaProtocolError('enableAutoCommit must be a boolean');
  }
  const autoCommitEnabled = options.enableAutoCommit ?? groupId !== undefined;
  if (autoCommitEnabled && groupId === undefined) {
    throw new KafkaProtocolError('enableAutoCommit requires a groupId');
  }
  validateRebalanceListener(options.rebalanceListener);
  const groupProtocol = validateGroupProtocolOptions(options);
  const classicGroupAssignor = options.classicGroupAssignor;
  validateClassicGroupAssignor(options, groupId, groupProtocol);
  const hasSingleStrategy = options.partitionAssignmentStrategy !== undefined;
  const hasStrategyList = options.partitionAssignmentStrategies !== undefined;
  if (hasSingleStrategy && hasStrategyList) {
    throw new KafkaProtocolError(
      'Set partitionAssignmentStrategy or partitionAssignmentStrategies, not both',
    );
  }
  let partitionAssignmentStrategies: readonly KafkaConsumerPartitionAssignmentStrategy[];
  if (hasStrategyList) {
    partitionAssignmentStrategies = options.partitionAssignmentStrategies!;
  } else if (hasSingleStrategy) {
    partitionAssignmentStrategies = [options.partitionAssignmentStrategy!];
  } else if (classicGroupAssignor !== undefined) {
    partitionAssignmentStrategies = ['range'];
  } else if (groupProtocol === 'classic') {
    partitionAssignmentStrategies = ['range', 'cooperative-sticky'];
  } else {
    partitionAssignmentStrategies = ['range'];
  }
  if (!Array.isArray(partitionAssignmentStrategies) || partitionAssignmentStrategies.length === 0) {
    throw new KafkaProtocolError('partitionAssignmentStrategies must contain at least one strategy');
  }
  partitionAssignmentStrategies = [...partitionAssignmentStrategies];
  const validPartitionAssignmentStrategies = new Set<KafkaConsumerPartitionAssignmentStrategy>([
    'range',
    'roundrobin',
    'sticky',
    'cooperative-sticky',
  ]);
  const seenStrategies = new Set<KafkaConsumerPartitionAssignmentStrategy>();
  for (const strategy of partitionAssignmentStrategies) {
    if (!validPartitionAssignmentStrategies.has(strategy)) {
      throw new KafkaProtocolError(
        'partitionAssignmentStrategies accepts range, roundrobin, sticky, and cooperative-sticky',
      );
    }
    if (seenStrategies.has(strategy)) {
      throw new KafkaProtocolError(`partitionAssignmentStrategies repeats ${strategy}`);
    }
    seenStrategies.add(strategy);
  }
  if (groupProtocol !== 'classic' && seenStrategies.has('cooperative-sticky')) {
    throw new KafkaProtocolError('cooperative-sticky requires groupProtocol classic');
  }
  const partitionAssignmentStrategy = partitionAssignmentStrategies[0]!;
  const readOptions = validateConsumerReadOptions(options);
  return {
    groupId: groupId ?? '',
    hasGroupId: groupId !== undefined,
    groupProtocol,
    partitionAssignmentStrategy,
    partitionAssignmentStrategies,
    classicGroupAssignor,
    rebalanceListener: options.rebalanceListener,
    ...validateConsumerGroupIdentityOptions(options, groupProtocol),
    ...validateConsumerTimingOptions(options),
    ...validateConsumerFetchOptions(options),
    ...readOptions,
    autoCommitEnabled,
  };
}

function validateClassicGroupAssignor(
  options: KafkaConsumerOptions,
  groupId: string | undefined,
  groupProtocol: 'classic' | 'consumer',
): void {
  const assignor = options.classicGroupAssignor;
  if (assignor === undefined) {
    return;
  }
  if (groupProtocol !== 'classic' || groupId === undefined) {
    throw new KafkaProtocolError('A classic group assignor requires a classic consumer group');
  }
  if (typeof assignor.name !== 'string' || assignor.name.trim().length === 0 ||
    typeof assignor.subscriptionUserData !== 'function' || typeof assignor.assign !== 'function') {
    throw new KafkaProtocolError('A classic group assignor requires a name, subscription data encoder, and assignment function');
  }
  if (options.partitionAssignmentStrategy !== undefined ||
    options.partitionAssignmentStrategies !== undefined) {
    throw new KafkaProtocolError('A classic group assignor cannot be combined with partition assignment strategies');
  }
}

export function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) {
    throw signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted');
  }
}

export function waitForAbort<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) {
    return operation;
  }
  if (signal.aborted) {
    void operation.catch(() => undefined);
    return Promise.reject(signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted'));
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      signal.removeEventListener('abort', onAbort);
      reject(signal.reason ?? new KafkaTransportError('Kafka consumer operation aborted'));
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

export function positiveOption(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a positive INT32`);
  }
  return value;
}

export function optionalNonEmptyString(value: string | undefined, name: string): string | null {
  if (value === undefined) {
    return null;
  }
  if (value.length === 0) {
    throw new KafkaProtocolError(`${name} must not be empty`);
  }
  return value;
}

export function nonNegativeOption(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a non-negative INT32`);
  }
  return value;
}

export function partitionKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

export function validateConsumerPartitionKey(partition: KafkaConsumerPartition): string {
  if (typeof partition !== 'object' || partition === null || Array.isArray(partition) ||
    typeof partition.topic !== 'string' || partition.topic.trim().length === 0) {
    throw new KafkaProtocolError('Kafka consumer partition topic must not be blank');
  }
  if (!Number.isSafeInteger(partition.partition) || partition.partition < 0 ||
    partition.partition > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka consumer partition index must be a non-negative INT32');
  }
  return partitionKey(partition.topic, partition.partition);
}

export function partitionDifference(
  left: readonly KafkaConsumerPartition[],
  right: readonly KafkaConsumerPartition[],
): KafkaConsumerPartition[] {
  const rightKeys = new Set(right.map(({ topic, partition }) => partitionKey(topic, partition)));
  return left.filter(({ topic, partition }) => !rightKeys.has(partitionKey(topic, partition)));
}

export function groupAssignment(assignment: readonly KafkaConsumerPartition[]): KafkaTopicPartitions[] {
  const groups = new Map<string, number[]>();
  for (const partition of assignment) {
    const partitions = groups.get(partition.topic) ?? [];
    partitions.push(partition.partition);
    groups.set(partition.topic, partitions);
  }
  return [...groups.entries()].map(([topic, partitions]) => ({
    topic,
    partitions: partitions.sort((left, right) => left - right),
  }));
}

export function consumerGroupAssignmentsEqual(
  left: readonly KafkaConsumerGroupTopicPartitions[],
  right: readonly KafkaConsumerGroupTopicPartitions[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const normalize = (assignment: readonly KafkaConsumerGroupTopicPartitions[]) => assignment
    .map(({ topicId, partitions }) => ({
      topicId,
      partitions: [...partitions].sort((a, b) => a - b),
    }))
    .sort((a, b) => a.topicId.localeCompare(b.topicId));
  const normalizedLeft = normalize(left);
  const normalizedRight = normalize(right);
  return normalizedLeft.every((topic, index) => {
    const other = normalizedRight[index];
    return other !== undefined && topic.topicId === other.topicId &&
      topic.partitions.length === other.partitions.length &&
      topic.partitions.every((partition, partitionIndex) => partition === other.partitions[partitionIndex]);
  });
}

export function mergeConsumerGroupAssignments(
  assignments: readonly KafkaConsumerGroupTopicPartitions[],
): KafkaConsumerGroupTopicPartitions[] {
  const partitionsByTopic = new Map<string, Set<number>>();
  for (const { topicId, partitions } of assignments) {
    const topicPartitions = partitionsByTopic.get(topicId) ?? new Set<number>();
    for (const partition of partitions) {
      topicPartitions.add(partition);
    }
    partitionsByTopic.set(topicId, topicPartitions);
  }
  return [...partitionsByTopic.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([topicId, partitions]) => ({
      topicId,
      partitions: [...partitions].sort((left, right) => left - right),
    }));
}

export function deduplicateConsumerAssignments(
  assignments: readonly KafkaConsumerPartition[],
): KafkaConsumerPartition[] {
  const partitionsByTopic = new Map<string, Set<number>>();
  for (const { topic, partition } of assignments) {
    const topicPartitions = partitionsByTopic.get(topic) ?? new Set<number>();
    topicPartitions.add(partition);
    partitionsByTopic.set(topic, topicPartitions);
  }
  return [...partitionsByTopic.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .flatMap(([topic, partitions]) => [...partitions]
      .sort((left, right) => left - right)
      .map((partition) => ({ topic, partition })));
}

export function consumerAssignmentsEqual(
  left: readonly KafkaConsumerPartition[],
  right: readonly KafkaConsumerPartition[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const normalize = (assignment: readonly KafkaConsumerPartition[]) => assignment
    .map(({ topic, partition }) => ({ topic, partition }))
    .sort((a, b) => a.topic.localeCompare(b.topic) || a.partition - b.partition);
  const normalizedLeft = normalize(left);
  const normalizedRight = normalize(right);
  return normalizedLeft.every((partition, index) => {
    const other = normalizedRight[index];
    return other !== undefined && partition.topic === other.topic && partition.partition === other.partition;
  });
}

export function groupAssignedFetchPartitions(
  partitions: readonly AssignedFetchPartition[],
): Array<{ topic: string; partitions: AssignedFetchPartition[] }> {
  const groups = new Map<string, AssignedFetchPartition[]>();
  for (const partition of partitions) {
    const entries = groups.get(partition.topic) ?? [];
    entries.push(partition);
    groups.set(partition.topic, entries);
  }
  // The consumer schedules partitions in Fetch priority order within each topic.
  return [...groups.entries()].map(([topic, partitions]) => ({ topic, partitions }));
}

interface TopicRackAssignment {
  readonly enabled: boolean;
  readonly partitionRacks: ReadonlyMap<number, ReadonlySet<string>>;
}

function topicRackAssignment(
  metadata: KafkaMetadata,
  partitions: KafkaMetadata['topics'][number]['partitions'],
  consumers: readonly string[],
  memberRackIds: ReadonlyMap<string, string | null>,
): TopicRackAssignment {
  const brokerRacks = new Map(metadata.brokers.map(({ nodeId, rack }) => [nodeId, rack]));
  const partitionRacks = new Map(partitions.map((partition) => [
    partition.partitionIndex,
    new Set(partition.replicas.flatMap((brokerId) => {
      const rack = brokerRacks.get(brokerId);
      return rack === undefined || rack === null || rack.length === 0 ? [] : [rack];
    })),
  ]));
  const rackSets = [...partitionRacks.values()];
  const distinctRackSets = new Set(rackSets.map((racks) => [...racks].sort().join('\u0000')));
  const consumerRacks = consumers.flatMap((memberId) => {
    const rack = memberRackIds.get(memberId);
    return rack === undefined || rack === null ? [] : [rack];
  });
  const hasRackOverlap = rackSets.some((racks) => consumerRacks.some((rack) => racks.has(rack)));
  return {
    enabled: consumerRacks.length > 0 && hasRackOverlap && distinctRackSets.size > 1,
    partitionRacks,
  };
}

function rackMatchingMembers(
  rackIds: ReadonlyMap<string, string | null>,
  members: readonly string[],
  partitionRacks: ReadonlySet<string> | undefined,
): string[] {
  if (partitionRacks === undefined || partitionRacks.size === 0) {
    return [];
  }
  return members.filter((memberId) => {
    const rack = rackIds.get(memberId);
    return rack !== undefined && rack !== null && partitionRacks.has(rack);
  });
}

export function assignRangePartitions(
  metadata: KafkaMetadata,
  subscriptions: ReadonlyMap<string, readonly string[]>,
  memberRackIds?: ReadonlyMap<string, string | null>,
): Map<string, KafkaTopicPartitions[]> {
  const assignments = new Map<string, Map<string, number[]>>();
  for (const memberId of subscriptions.keys()) {
    assignments.set(memberId, new Map());
  }
  const subscribedTopics = [...new Set([...subscriptions.values()].flat())].sort();
  const rackAssignedTopics = memberRackIds === undefined
    ? new Set<string>()
    : assignRackAwareRangeGroups(metadata, subscriptions, memberRackIds, subscribedTopics, assignments);
  for (const topicName of subscribedTopics) {
    if (rackAssignedTopics.has(topicName)) {
      continue;
    }
    const consumers = [...subscriptions.entries()]
      .filter(([, topics]) => topics.includes(topicName))
      .map(([memberId]) => memberId)
      .sort();
    const topic = metadata.topics.find((candidate) =>
      candidate.name === topicName && candidate.errorCode === 0);
    if (!topic || topic.partitions.length === 0 || consumers.length === 0) {
      continue;
    }
    const partitions = topic.partitions
      .map(({ partitionIndex }) => partitionIndex)
      .sort((left, right) => left - right);
    const perConsumer = Math.floor(partitions.length / consumers.length);
    const remainder = partitions.length % consumers.length;
    let start = 0;
    consumers.forEach((memberId, index) => {
      const count = perConsumer + (index < remainder ? 1 : 0);
      const assigned = partitions.slice(start, start + count);
      start += count;
      if (assigned.length > 0) {
        assignments.get(memberId)?.set(topicName, assigned);
      }
    });
  }
  return new Map([...assignments.entries()].map(([memberId, topics]) => [
    memberId,
    [...topics.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([topic, partitions]) => ({
      topic,
      partitions,
    })),
  ]));
}

interface RangeTopicAssignment {
  readonly name: string;
  readonly consumers: readonly string[];
  readonly partitions: readonly number[];
  readonly rackAssignment: TopicRackAssignment;
}

interface RangeRackSlot {
  readonly partition: number;
  readonly index: number;
  readonly scores: ReadonlyMap<string, number>;
  readonly matchingMembers: readonly string[];
}

function assignRackAwareRangeGroups(
  metadata: KafkaMetadata,
  subscriptions: ReadonlyMap<string, readonly string[]>,
  memberRackIds: ReadonlyMap<string, string | null>,
  subscribedTopics: readonly string[],
  assignments: Map<string, Map<string, number[]>>,
): Set<string> {
  const topicGroups = buildRangeTopicGroups(metadata, subscriptions, memberRackIds, subscribedTopics);
  const assignedTopics = new Set<string>();
  for (const group of topicGroups.values()) {
    if (group.every(({ rackAssignment }) => !rackAssignment.enabled)) {
      continue;
    }
    const owners = assignRackAwareRangeGroup(group, memberRackIds);
    for (const topic of group) {
      assignedTopics.add(topic.name);
      for (const partition of topic.partitions) {
        const owner = owners.get(partition);
        if (owner === undefined) {
          continue;
        }
        const topicPartitions = assignments.get(owner)!.get(topic.name) ?? [];
        topicPartitions.push(partition);
        assignments.get(owner)!.set(topic.name, topicPartitions);
      }
    }
  }
  return assignedTopics;
}

function buildRangeTopicGroups(
  metadata: KafkaMetadata,
  subscriptions: ReadonlyMap<string, readonly string[]>,
  memberRackIds: ReadonlyMap<string, string | null>,
  subscribedTopics: readonly string[],
): Map<string, RangeTopicAssignment[]> {
  const groups = new Map<string, RangeTopicAssignment[]>();
  for (const name of subscribedTopics) {
    const consumers = [...subscriptions.entries()]
      .filter(([, topics]) => topics.includes(name))
      .map(([memberId]) => memberId)
      .sort();
    const topic = metadata.topics.find((candidate) => candidate.name === name && candidate.errorCode === 0);
    if (!topic || topic.partitions.length === 0 || consumers.length === 0) {
      continue;
    }
    const partitions = topic.partitions
      .map(({ partitionIndex }) => partitionIndex)
      .sort((left, right) => left - right);
    const groupKey = JSON.stringify([consumers, partitions]);
    const group = groups.get(groupKey) ?? [];
    group.push({
      name,
      consumers,
      partitions,
      rackAssignment: topicRackAssignment(metadata, topic.partitions, consumers, memberRackIds),
    });
    groups.set(groupKey, group);
  }
  return groups;
}

function assignRackAwareRangeGroup(
  group: readonly RangeTopicAssignment[],
  memberRackIds: ReadonlyMap<string, string | null>,
): Map<number, string> {
  const consumers = group[0]!.consumers;
  const partitions = group[0]!.partitions;
  const minimumQuota = Math.floor(partitions.length / consumers.length);
  const remainder = partitions.length % consumers.length;
  const remainingQuota = new Map(consumers.map((memberId, index) => [
    memberId,
    minimumQuota + (index < remainder ? 1 : 0),
  ]));
  const defaultOwners = partitions.map((_, index) =>
    consumers[rangeMemberIndex(index, partitions.length, consumers.length)]!,
  );
  const slots = buildRangeRackSlots(group, consumers, partitions, memberRackIds);
  const owners = new Map<number, string>();
  for (const slot of slots) {
    const available = slot.matchingMembers.filter((memberId) => remainingQuota.get(memberId)! > 0);
    if (available.length === 0) {
      continue;
    }
    const owner = chooseRangeRackOwner(available, slot.scores, defaultOwners[slot.index]!, remainingQuota);
    owners.set(slot.partition, owner);
    remainingQuota.set(owner, remainingQuota.get(owner)! - 1);
  }
  assignRemainingRangePartitions(partitions, defaultOwners, consumers, remainingQuota, owners);
  return owners;
}

function buildRangeRackSlots(
  group: readonly RangeTopicAssignment[],
  consumers: readonly string[],
  partitions: readonly number[],
  memberRackIds: ReadonlyMap<string, string | null>,
): RangeRackSlot[] {
  return partitions.flatMap((partition, index) => {
    const scores = new Map<string, number>();
    for (const memberId of consumers) {
      let score = 0;
      for (const topic of group) {
        const racks = topic.rackAssignment.partitionRacks.get(partition);
        const memberRack = memberRackIds.get(memberId);
        if (topic.rackAssignment.enabled && racks !== undefined && memberRack != null && racks.has(memberRack)) {
          score += 1;
        }
      }
      scores.set(memberId, score);
    }
    const matchingMembers = consumers.filter((memberId) => scores.get(memberId)! > 0);
    return matchingMembers.length === 0 ? [] : [{ partition, index, scores, matchingMembers }];
  }).sort((left, right) =>
    left.matchingMembers.length - right.matchingMembers.length || left.index - right.index ||
    left.partition - right.partition);
}

function chooseRangeRackOwner(
  members: readonly string[],
  scores: ReadonlyMap<string, number>,
  defaultOwner: string,
  remainingQuota: ReadonlyMap<string, number>,
): string {
  return [...members].sort((left, right) =>
    scores.get(right)! - scores.get(left)! ||
    Number(right === defaultOwner) - Number(left === defaultOwner) ||
    remainingQuota.get(right)! - remainingQuota.get(left)! ||
    left.localeCompare(right))[0]!;
}

function assignRemainingRangePartitions(
  partitions: readonly number[],
  defaultOwners: readonly string[],
  consumers: readonly string[],
  remainingQuota: Map<string, number>,
  owners: Map<number, string>,
): void {
  for (let index = 0; index < partitions.length; index += 1) {
    const partition = partitions[index]!;
    if (owners.has(partition)) {
      continue;
    }
    const defaultOwner = defaultOwners[index]!;
    const owner = remainingQuota.get(defaultOwner)! > 0
      ? defaultOwner
      : consumers.filter((memberId) => remainingQuota.get(memberId)! > 0)
        .sort((left, right) => remainingQuota.get(right)! - remainingQuota.get(left)! || left.localeCompare(right))[0];
    if (owner === undefined) {
      continue;
    }
    owners.set(partition, owner);
    remainingQuota.set(owner, remainingQuota.get(owner)! - 1);
  }
}

function rangeMemberIndex(partitionIndex: number, partitionCount: number, memberCount: number): number {
  const minimumQuota = Math.floor(partitionCount / memberCount);
  const remainder = partitionCount % memberCount;
  const largerQuotaPartitions = (minimumQuota + 1) * remainder;
  return partitionIndex < largerQuotaPartitions
    ? Math.floor(partitionIndex / (minimumQuota + 1))
    : remainder + Math.floor((partitionIndex - largerQuotaPartitions) / minimumQuota);
}

export function assignRoundRobinPartitions(
  metadata: KafkaMetadata,
  subscriptions: ReadonlyMap<string, readonly string[]>,
): Map<string, KafkaTopicPartitions[]> {
  const assignments = new Map<string, Map<string, number[]>>();
  const memberIds = [...subscriptions.keys()].sort();
  for (const memberId of memberIds) {
    assignments.set(memberId, new Map());
  }
  if (memberIds.length === 0) {
    return new Map();
  }
  const subscribedTopics = [...new Set([...subscriptions.values()].flat())].sort();
  let nextMemberIndex = 0;
  for (const topicName of subscribedTopics) {
    const topic = metadata.topics.find((candidate) =>
      candidate.name === topicName && candidate.errorCode === 0);
    if (!topic) {
      continue;
    }
    const partitions = topic.partitions
      .map(({ partitionIndex }) => partitionIndex)
      .sort((left, right) => left - right);
    for (const partition of partitions) {
      for (let checked = 0; checked < memberIds.length; checked += 1) {
        const memberId = memberIds[nextMemberIndex]!;
        nextMemberIndex = (nextMemberIndex + 1) % memberIds.length;
        if (!subscriptions.get(memberId)?.includes(topicName)) {
          continue;
        }
        const topics = assignments.get(memberId)!;
        const assigned = topics.get(topicName) ?? [];
        assigned.push(partition);
        topics.set(topicName, assigned);
        break;
      }
    }
  }
  return new Map([...assignments.entries()].map(([memberId, topics]) => [
    memberId,
    [...topics.entries()].sort(([left], [right]) => left.localeCompare(right)).map(([topic, partitions]) => ({
      topic,
      partitions,
    })),
  ]));
}

export interface KafkaStickyAssignorMemberData {
  readonly partitions: readonly KafkaConsumerPartition[];
  readonly generationId: number;
}

export function encodeStickyAssignorUserData(
  partitions: readonly KafkaConsumerPartition[],
  generationId: number,
): Uint8Array {
  if (!Number.isInteger(generationId) || generationId < -1 || generationId > 0x7fff_ffff) {
    throw new KafkaProtocolError('Sticky assignor generation ID must be a Kafka group generation');
  }
  const byTopic = new Map<string, number[]>();
  for (const { topic, partition } of partitions) {
    const values = byTopic.get(topic) ?? [];
    values.push(partition);
    byTopic.set(topic, values);
  }
  return new KafkaEncoder()
    .writeArray([...byTopic.entries()].sort(([left], [right]) => left.localeCompare(right)),
      ([topic, topicPartitions], output) => {
        output.writeString(topic)
          .writeArray([...new Set(topicPartitions)].sort((left, right) => left - right),
            (partition, partitionOutput) => partitionOutput.writeInt32(partition));
      })
    .writeInt32(generationId)
    .toUint8Array();
}

export function decodeStickyAssignorUserData(data: Uint8Array): KafkaStickyAssignorMemberData {
  try {
    return decodeStickyAssignorUserDataVersion(data, true);
  } catch {
    try {
      return decodeStickyAssignorUserDataVersion(data, false);
    } catch {
      return { partitions: [], generationId: -1 };
    }
  }
}

function decodeStickyAssignorUserDataVersion(
  data: Uint8Array,
  hasGeneration: boolean,
): KafkaStickyAssignorMemberData {
  const decoder = new KafkaDecoder(data);
  const topicPartitions = decoder.readArray((input) => {
    const topic = input.readString();
    const partitions = input.readArray((partition) => partition.readInt32());
    if (partitions === null || topic.length === 0 || partitions.some((partition) => partition < 0)) {
      throw new KafkaProtocolError('Sticky assignor user data contains invalid topic partitions');
    }
    return partitions.map((partition) => ({ topic, partition }));
  });
  if (topicPartitions === null) {
    throw new KafkaProtocolError('Sticky assignor user data has a null partition list');
  }
  const generationId = hasGeneration ? decoder.readInt32() : -1;
  decoder.expectEnd('sticky assignor user data');
  if (generationId < -1) {
    throw new KafkaProtocolError('Sticky assignor user data has an invalid generation ID');
  }
  return { partitions: topicPartitions.flat(), generationId };
}

export function assignStickyPartitions(
  metadata: KafkaMetadata,
  subscriptions: ReadonlyMap<string, readonly string[]>,
  previousAssignments: ReadonlyMap<string, KafkaStickyAssignorMemberData>,
  memberRackIds?: ReadonlyMap<string, string | null>,
): Map<string, KafkaTopicPartitions[]> {
  const memberIds = [...subscriptions.keys()].sort();
  const assignments = emptyStickyAssignments(memberIds);
  if (memberIds.length === 0) {
    return new Map();
  }

  const candidates = stickyAssignmentCandidates(metadata, subscriptions, memberIds, memberRackIds);
  const assignedPartitions = retainStickyAssignments(
    assignments,
    candidates,
    previousAssignments,
    memberIds,
  );
  assignMissingStickyPartitions(assignments, candidates, assignedPartitions);
  rebalanceStickyAssignments(assignments, subscriptions, memberIds, candidates);
  improveStickyRackAssignments(assignments, candidates);
  return serializeStickyAssignments(assignments, memberIds);
}

interface StickyAssignmentCandidates {
  readonly eligibleMembers: ReadonlyMap<string, readonly string[]>;
  readonly preferredMembers: ReadonlyMap<string, readonly string[]>;
  readonly partitions: ReadonlyMap<string, KafkaConsumerPartition>;
}

function emptyStickyAssignments(memberIds: readonly string[]): Map<string, Map<string, number[]>> {
  return new Map(memberIds.map((memberId) => [memberId, new Map<string, number[]>()]));
}

function stickyAssignmentCandidates(
  metadata: KafkaMetadata,
  subscriptions: ReadonlyMap<string, readonly string[]>,
  memberIds: readonly string[],
  memberRackIds: ReadonlyMap<string, string | null> = new Map(),
): StickyAssignmentCandidates {
  const topics = new Map(metadata.topics
    .filter((topic) => topic.errorCode === 0)
    .map((topic) => [topic.name, topic]));
  const eligibleMembers = new Map<string, readonly string[]>();
  const preferredMembers = new Map<string, readonly string[]>();
  const partitions = new Map<string, KafkaConsumerPartition>();
  const subscribedTopics = [...new Set([...subscriptions.values()].flat())].sort();
  for (const topicName of subscribedTopics) {
    const topic = topics.get(topicName);
    if (!topic) {
      continue;
    }
    const consumers = memberIds.filter((memberId) => subscriptions.get(memberId)?.includes(topicName));
    const rackAssignment = topicRackAssignment(metadata, topic.partitions, consumers, memberRackIds);
    for (const partition of topic.partitions.map(({ partitionIndex }) => partitionIndex)
      .sort((left, right) => left - right)) {
      const key = partitionKey(topicName, partition);
      partitions.set(key, { topic: topicName, partition });
      eligibleMembers.set(key, consumers);
      const localMembers = rackAssignment.enabled
        ? rackMatchingMembers(memberRackIds, consumers, rackAssignment.partitionRacks.get(partition))
        : [];
      preferredMembers.set(key, localMembers.length > 0 ? localMembers : consumers);
    }
  }
  return { eligibleMembers, preferredMembers, partitions };
}

function retainStickyAssignments(
  assignments: Map<string, Map<string, number[]>>,
  candidates: StickyAssignmentCandidates,
  previousAssignments: ReadonlyMap<string, KafkaStickyAssignorMemberData>,
  memberIds: readonly string[],
): Set<string> {
  const claims = new Map<string, Array<{ readonly memberId: string; readonly generationId: number }>>();
  for (const memberId of memberIds) {
    const previous = previousAssignments.get(memberId);
    if (!previous) {
      continue;
    }
    for (const partition of previous.partitions) {
      const key = partitionKey(partition.topic, partition.partition);
      if (!candidates.eligibleMembers.get(key)?.includes(memberId)) {
        continue;
      }
      if (!candidates.preferredMembers.get(key)?.includes(memberId)) {
        continue;
      }
      const owners = claims.get(key) ?? [];
      owners.push({ memberId, generationId: previous.generationId });
      claims.set(key, owners);
    }
  }

  const assignedPartitions = new Set<string>();
  for (const [key, owners] of claims) {
    const newestGeneration = owners.reduce((generation, owner) =>
      Math.max(generation, owner.generationId), -1);
    const newestOwners = owners.filter(({ generationId }) => generationId === newestGeneration);
    if (newestOwners.length === 1) {
      addStickyPartition(assignments, newestOwners[0]!.memberId, candidates.partitions.get(key)!);
      assignedPartitions.add(key);
    }
  }
  return assignedPartitions;
}

function assignMissingStickyPartitions(
  assignments: Map<string, Map<string, number[]>>,
  candidates: StickyAssignmentCandidates,
  assignedPartitions: ReadonlySet<string>,
): void {
  for (const [key, partition] of candidates.partitions) {
    if (assignedPartitions.has(key)) {
      continue;
    }
    const eligibleMembers = candidates.preferredMembers.get(key)!;
    const owner = eligibleMembers.reduce((leastLoaded, memberId) => {
      const candidateLoad = stickyAssignmentLoad(assignments.get(memberId)!);
      const leastLoadedCount = stickyAssignmentLoad(assignments.get(leastLoaded)!);
      return candidateLoad < leastLoadedCount ||
        (candidateLoad === leastLoadedCount && memberId.localeCompare(leastLoaded) < 0)
        ? memberId
        : leastLoaded;
    }, eligibleMembers[0]!);
    addStickyPartition(assignments, owner, partition);
  }
}

function rebalanceStickyAssignments(
  assignments: Map<string, Map<string, number[]>>,
  subscriptions: ReadonlyMap<string, readonly string[]>,
  memberIds: readonly string[],
  candidates: StickyAssignmentCandidates,
): void {
  while (moveStickyPartition(assignments, subscriptions, memberIds, candidates)) {
    // Each transfer reduces the squared difference in member assignment counts.
  }
}

function moveStickyPartition(
  assignments: Map<string, Map<string, number[]>>,
  subscriptions: ReadonlyMap<string, readonly string[]>,
  memberIds: readonly string[],
  candidates: StickyAssignmentCandidates,
): boolean {
  const donors = [...memberIds].sort((left, right) =>
    stickyAssignmentLoad(assignments.get(right)!) - stickyAssignmentLoad(assignments.get(left)!) ||
    left.localeCompare(right));
  const recipients = [...memberIds].sort((left, right) =>
    stickyAssignmentLoad(assignments.get(left)!) - stickyAssignmentLoad(assignments.get(right)!) ||
    left.localeCompare(right));
  for (const recipient of recipients) {
    for (const donor of donors) {
      if (!canMoveFromMember(assignments, donor, recipient)) {
        continue;
      }
      const partition = findMovableStickyPartition(assignments, subscriptions, donor, recipient, candidates);
      if (partition) {
        removeStickyPartition(assignments, donor, partition);
        addStickyPartition(assignments, recipient, partition);
        return true;
      }
    }
  }
  return false;
}

function canMoveFromMember(
  assignments: ReadonlyMap<string, Map<string, number[]>>,
  donor: string,
  recipient: string,
): boolean {
  return donor !== recipient &&
    stickyAssignmentLoad(assignments.get(donor)!) - stickyAssignmentLoad(assignments.get(recipient)!) >= 2;
}

function findMovableStickyPartition(
  assignments: ReadonlyMap<string, Map<string, number[]>>,
  subscriptions: ReadonlyMap<string, readonly string[]>,
  donor: string,
  recipient: string,
  candidates: StickyAssignmentCandidates,
): KafkaConsumerPartition | undefined {
  const recipientTopics = new Set(subscriptions.get(recipient) ?? []);
  const donorTopics = assignments.get(donor)!;
  let fallback: KafkaConsumerPartition | undefined;
  for (const [topic, topicPartitions] of [...donorTopics.entries()].sort(([left], [right]) =>
    left.localeCompare(right))) {
    if (!recipientTopics.has(topic)) {
      continue;
    }
    for (const partition of [...topicPartitions].sort((left, right) => left - right)) {
      const candidate = { topic, partition };
      const key = partitionKey(topic, partition);
      const preferredMembers = candidates.preferredMembers.get(key) ?? [];
      if (preferredMembers.includes(recipient)) {
        return candidate;
      }
      fallback ??= candidate;
    }
  }
  return fallback;
}

function improveStickyRackAssignments(
  assignments: Map<string, Map<string, number[]>>,
  candidates: StickyAssignmentCandidates,
): void {
  while (true) {
    const swap = findImprovingStickyRackSwap(assignments, candidates);
    if (swap === undefined) {
      return;
    }
    removeStickyPartition(assignments, swap.leftMember, swap.leftPartition);
    removeStickyPartition(assignments, swap.rightMember, swap.rightPartition);
    addStickyPartition(assignments, swap.leftMember, swap.rightPartition);
    addStickyPartition(assignments, swap.rightMember, swap.leftPartition);
  }
}

function findImprovingStickyRackSwap(
  assignments: ReadonlyMap<string, Map<string, number[]>>,
  candidates: StickyAssignmentCandidates,
): {
  readonly leftMember: string;
  readonly rightMember: string;
  readonly leftPartition: KafkaConsumerPartition;
  readonly rightPartition: KafkaConsumerPartition;
} | undefined {
  const mismatchedAssignments = indexStickyRackMismatchedAssignments(assignments, candidates);
  for (const [leftMember, byPreferredMember] of mismatchedAssignments) {
    for (const [rightMember, leftPartition] of byPreferredMember) {
      const rightPartition = mismatchedAssignments.get(rightMember)?.get(leftMember);
      if (rightPartition !== undefined) {
        return { leftMember, rightMember, leftPartition, rightPartition };
      }
    }
  }
  return undefined;
}

function indexStickyRackMismatchedAssignments(
  assignments: ReadonlyMap<string, Map<string, number[]>>,
  candidates: StickyAssignmentCandidates,
): Map<string, Map<string, KafkaConsumerPartition>> {
  const mismatchedAssignments = new Map<string, Map<string, KafkaConsumerPartition>>();
  for (const [owner, topicPartitions] of assignments) {
    for (const [topic, partitions] of topicPartitions) {
      for (const partition of partitions) {
        const candidate = { topic, partition };
        const preferredMembers = candidates.preferredMembers.get(partitionKey(topic, partition)) ?? [];
        if (preferredMembers.includes(owner)) {
          continue;
        }
        for (const preferredMember of preferredMembers.filter((memberId) => memberId !== owner)) {
          const byPreferredMember = mismatchedAssignments.get(owner) ?? new Map<string, KafkaConsumerPartition>();
          byPreferredMember.set(preferredMember, candidate);
          mismatchedAssignments.set(owner, byPreferredMember);
        }
      }
    }
  }
  return mismatchedAssignments;
}

function serializeStickyAssignments(
  assignments: ReadonlyMap<string, ReadonlyMap<string, readonly number[]>>,
  memberIds: readonly string[],
): Map<string, KafkaTopicPartitions[]> {
  return new Map(memberIds.map((memberId) => [
    memberId,
    [...assignments.get(memberId)!.entries()].sort(([left], [right]) => left.localeCompare(right)).map(
      ([topic, partitions]) => ({
        topic,
        partitions: [...partitions].sort((left, right) => left - right),
      }),
    ),
  ]));
}

function stickyAssignmentLoad(assignments: ReadonlyMap<string, readonly number[]>): number {
  let load = 0;
  for (const partitions of assignments.values()) {
    load += partitions.length;
  }
  return load;
}

function addStickyPartition(
  assignments: Map<string, Map<string, number[]>>,
  memberId: string,
  partition: KafkaConsumerPartition,
): void {
  const topics = assignments.get(memberId)!;
  const partitions = topics.get(partition.topic) ?? [];
  if (!partitions.includes(partition.partition)) {
    partitions.push(partition.partition);
    topics.set(partition.topic, partitions);
  }
}

function removeStickyPartition(
  assignments: Map<string, Map<string, number[]>>,
  memberId: string,
  partition: KafkaConsumerPartition,
): void {
  const topics = assignments.get(memberId)!;
  const partitions = topics.get(partition.topic);
  if (!partitions) {
    return;
  }
  const index = partitions.indexOf(partition.partition);
  if (index < 0) {
    return;
  }
  partitions.splice(index, 1);
  if (partitions.length === 0) {
    topics.delete(partition.topic);
  }
}
