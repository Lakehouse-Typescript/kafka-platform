import { KafkaProtocolError } from '../errors.js';
import type { KafkaRemoteLogSegmentScope } from './remote-log-storage.js';

export const kafkaRemoteLogSegmentStates = [
  'COPY_SEGMENT_STARTED',
  'COPY_SEGMENT_FINISHED',
  'DELETE_SEGMENT_STARTED',
  'DELETE_SEGMENT_FINISHED',
] as const;

export type KafkaRemoteLogSegmentState = typeof kafkaRemoteLogSegmentStates[number];

export interface KafkaRemoteLogSegmentLeaderEpoch {
  readonly epoch: number;
  readonly startOffset: bigint;
}

export interface KafkaRemoteLogSegmentMetadata {
  readonly clusterId: string;
  readonly topicId: string;
  readonly partition: number;
  readonly segmentId: string;
  readonly startOffset: bigint;
  /** Inclusive upper bound of the segment's offsets. */
  readonly endOffset: bigint;
  readonly maxTimestampMs: bigint;
  readonly brokerId: number;
  readonly eventTimestampMs: bigint;
  readonly segmentSizeBytes: number;
  readonly segmentLeaderEpochs: readonly KafkaRemoteLogSegmentLeaderEpoch[];
  readonly transactionIndexEmpty: boolean;
  readonly customMetadata?: Uint8Array;
  readonly state: KafkaRemoteLogSegmentState;
}

export interface KafkaRemoteLogSegmentMetadataUpdate {
  readonly clusterId: string;
  readonly topicId: string;
  readonly partition: number;
  readonly segmentId: string;
  readonly eventTimestampMs: bigint;
  readonly brokerId: number;
  readonly customMetadata?: Uint8Array | null;
  readonly state: Exclude<KafkaRemoteLogSegmentState, 'COPY_SEGMENT_STARTED'>;
}

/** Strongly consistent lifecycle and lookup contract for remote segment metadata. */
export interface KafkaRemoteLogMetadataManager {
  addRemoteLogSegmentMetadata(metadata: KafkaRemoteLogSegmentMetadata): Promise<void>;
  updateRemoteLogSegmentMetadata(update: KafkaRemoteLogSegmentMetadataUpdate): Promise<void>;
  getRemoteLogSegmentMetadata(
    scope: KafkaRemoteLogSegmentScope,
    leaderEpoch: number,
    offset: bigint,
  ): Promise<KafkaRemoteLogSegmentMetadata | undefined>;
  getRemoteLogSegmentMetadataById(
    identity: Pick<KafkaRemoteLogSegmentMetadata, 'clusterId' | 'topicId' | 'partition' | 'segmentId'>,
  ): Promise<KafkaRemoteLogSegmentMetadata | undefined>;
  listRemoteLogSegments(
    scope: KafkaRemoteLogSegmentScope,
    leaderEpoch?: number,
  ): Promise<readonly KafkaRemoteLogSegmentMetadata[]>;
  /** Returns whether metadata for this committed topic partition is ready for remote operations. */
  isReady(scope: KafkaRemoteLogSegmentScope): Promise<boolean>;
  /** Returns the segment matching an epoch and offset, including its transaction-index state. */
  nextSegmentWithTxnIndex(
    scope: KafkaRemoteLogSegmentScope,
    leaderEpoch: number,
    offset: bigint,
  ): Promise<KafkaRemoteLogSegmentMetadata | undefined>;
  /** Total bytes of committed remote segments containing this leader epoch. */
  remoteLogSize(scope: KafkaRemoteLogSegmentScope, leaderEpoch: number): Promise<bigint>;
  highestOffsetForEpoch(scope: KafkaRemoteLogSegmentScope, leaderEpoch: number): Promise<bigint | undefined>;
  close(): Promise<void>;
}

export function isKafkaRemoteLogSegmentState(value: unknown): value is KafkaRemoteLogSegmentState {
  return typeof value === 'string' && (kafkaRemoteLogSegmentStates as readonly string[]).includes(value);
}

function isKafkaRemoteLogSegmentUpdateState(
  value: unknown,
): value is Exclude<KafkaRemoteLogSegmentState, 'COPY_SEGMENT_STARTED'> {
  return value === 'COPY_SEGMENT_FINISHED' || value === 'DELETE_SEGMENT_STARTED' ||
    value === 'DELETE_SEGMENT_FINISHED';
}

export function isValidKafkaRemoteLogSegmentStateTransition(
  current: KafkaRemoteLogSegmentState,
  next: KafkaRemoteLogSegmentState,
): boolean {
  switch (current) {
    case 'COPY_SEGMENT_STARTED':
      return next === current || next === 'COPY_SEGMENT_FINISHED' || next === 'DELETE_SEGMENT_STARTED';
    case 'COPY_SEGMENT_FINISHED':
      return next === current || next === 'DELETE_SEGMENT_STARTED';
    case 'DELETE_SEGMENT_STARTED':
      return next === current || next === 'DELETE_SEGMENT_FINISHED';
    case 'DELETE_SEGMENT_FINISHED':
      return next === current;
    default:
      return false;
  }
}

function hasInvalidRemoteLogSegmentIdentity(metadata: KafkaRemoteLogSegmentMetadata): boolean {
  return !metadata || typeof metadata.clusterId !== 'string' || !isKafkaUuid(metadata.clusterId) ||
    typeof metadata.topicId !== 'string' || !isKafkaUuid(metadata.topicId) ||
    typeof metadata.segmentId !== 'string' || metadata.segmentId.length === 0 ||
    !isKafkaUuid(metadata.segmentId) || !Number.isSafeInteger(metadata.partition) ||
    metadata.partition < 0 || metadata.partition > 0x7fff_ffff || !isKafkaRemoteLogSegmentState(metadata.state);
}

function hasInvalidRemoteLogSegmentOffsets(metadata: KafkaRemoteLogSegmentMetadata): boolean {
  return typeof metadata.startOffset !== 'bigint' || typeof metadata.endOffset !== 'bigint' ||
    metadata.startOffset < 0n || metadata.endOffset < metadata.startOffset ||
    metadata.endOffset > 0x7fff_ffff_ffff_ffffn;
}

function hasInvalidRemoteLogSegmentTimestamps(metadata: KafkaRemoteLogSegmentMetadata): boolean {
  return typeof metadata.maxTimestampMs !== 'bigint' || metadata.maxTimestampMs < -1n ||
    metadata.maxTimestampMs > 0x7fff_ffff_ffff_ffffn ||
    typeof metadata.eventTimestampMs !== 'bigint' || metadata.eventTimestampMs < 0n ||
    metadata.eventTimestampMs > 0x7fff_ffff_ffff_ffffn;
}

function hasInvalidRemoteLogSegmentStorageFields(metadata: KafkaRemoteLogSegmentMetadata): boolean {
  return !Number.isSafeInteger(metadata.brokerId) || metadata.brokerId < 0 || metadata.brokerId > 0x7fff_ffff ||
    !Number.isSafeInteger(metadata.segmentSizeBytes) || metadata.segmentSizeBytes < 0 ||
    metadata.segmentSizeBytes > 0x7fff_ffff || typeof metadata.transactionIndexEmpty !== 'boolean' ||
    (metadata.customMetadata !== undefined && !(metadata.customMetadata instanceof Uint8Array));
}

function validateRemoteLogSegmentLeaderEpochs(metadata: KafkaRemoteLogSegmentMetadata): void {
  if (!Array.isArray(metadata.segmentLeaderEpochs)) {
    throw new KafkaProtocolError('Kafka remote log segment metadata is invalid');
  }
  if (metadata.segmentLeaderEpochs.length === 0) {
    throw new KafkaProtocolError('Kafka remote log segment metadata requires a leader epoch');
  }
  let previousEpoch = -1;
  let previousOffset = metadata.startOffset;
  for (const entry of metadata.segmentLeaderEpochs) {
    if (!entry || typeof entry !== 'object' || !Number.isSafeInteger(entry.epoch) ||
      entry.epoch < 0 || entry.epoch > 0x7fff_ffff ||
      entry.epoch <= previousEpoch || typeof entry.startOffset !== 'bigint' ||
      entry.startOffset < metadata.startOffset || entry.startOffset > metadata.endOffset ||
      entry.startOffset < previousOffset) {
      throw new KafkaProtocolError('Kafka remote log segment leader epoch metadata is invalid');
    }
    previousEpoch = entry.epoch;
    previousOffset = entry.startOffset;
  }
  if (metadata.segmentLeaderEpochs[0]?.startOffset !== metadata.startOffset) {
    throw new KafkaProtocolError('Kafka remote log segment leader epoch metadata must begin at the segment start');
  }
}

export function validateKafkaRemoteLogSegmentMetadata(metadata: KafkaRemoteLogSegmentMetadata): void {
  if (hasInvalidRemoteLogSegmentIdentity(metadata) || hasInvalidRemoteLogSegmentOffsets(metadata) ||
    hasInvalidRemoteLogSegmentTimestamps(metadata) || hasInvalidRemoteLogSegmentStorageFields(metadata)) {
    throw new KafkaProtocolError('Kafka remote log segment metadata is invalid');
  }
  validateRemoteLogSegmentLeaderEpochs(metadata);
}

export function validateKafkaRemoteLogSegmentMetadataUpdate(update: KafkaRemoteLogSegmentMetadataUpdate): void {
  if (!update || typeof update.clusterId !== 'string' || !isKafkaUuid(update.clusterId) ||
    typeof update.topicId !== 'string' || !isKafkaUuid(update.topicId) ||
    typeof update.segmentId !== 'string' || !isKafkaUuid(update.segmentId) ||
    !Number.isSafeInteger(update.partition) || update.partition < 0 || update.partition > 0x7fff_ffff ||
    typeof update.eventTimestampMs !== 'bigint' || update.eventTimestampMs < 0n ||
    update.eventTimestampMs > 0x7fff_ffff_ffff_ffffn ||
    !Number.isSafeInteger(update.brokerId) || update.brokerId < 0 || update.brokerId > 0x7fff_ffff ||
    !isKafkaRemoteLogSegmentUpdateState(update.state) ||
    (update.customMetadata !== undefined && update.customMetadata !== null &&
      !(update.customMetadata instanceof Uint8Array))) {
    throw new KafkaProtocolError('Kafka remote log segment metadata update is invalid');
  }
}

export function validateKafkaRemoteLogSegmentScope(scope: KafkaRemoteLogSegmentScope): void {
  if (!scope || typeof scope.clusterId !== 'string' || !isKafkaUuid(scope.clusterId) ||
    typeof scope.topicId !== 'string' || !isKafkaUuid(scope.topicId) ||
    !Number.isSafeInteger(scope.partition) || scope.partition < 0 || scope.partition > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka remote log segment scope is invalid');
  }
}

export function validateKafkaRemoteLogSegmentIdentity(
  identity: Pick<KafkaRemoteLogSegmentMetadata, 'clusterId' | 'topicId' | 'partition' | 'segmentId'>,
): void {
  validateKafkaRemoteLogSegmentScope(identity);
  if (typeof identity.segmentId !== 'string' || !isKafkaUuid(identity.segmentId)) {
    throw new KafkaProtocolError('Kafka remote log segment identity is invalid');
  }
}

function isKafkaUuid(value: string): boolean {
  const bytes = Buffer.from(value, 'base64url');
  return bytes.byteLength === 16 && bytes.toString('base64url') === value;
}

export function kafkaRemoteLogSegmentContainsOffsetForEpoch(
  metadata: KafkaRemoteLogSegmentMetadata,
  leaderEpoch: number,
  offset: bigint,
): boolean {
  if (metadata.state !== 'COPY_SEGMENT_FINISHED' || offset < metadata.startOffset || offset > metadata.endOffset) {
    return false;
  }
  for (let index = 0; index < metadata.segmentLeaderEpochs.length; index += 1) {
    const entry = metadata.segmentLeaderEpochs[index];
    if (!entry || entry.epoch !== leaderEpoch || offset < entry.startOffset) {
      continue;
    }
    const nextEpochStart = metadata.segmentLeaderEpochs[index + 1]?.startOffset;
    return nextEpochStart === undefined || offset < nextEpochStart;
  }
  return false;
}
