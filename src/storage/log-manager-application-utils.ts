import { KafkaProtocolError } from '../errors.js';
import type {
  KafkaMetadataRecord,
  KafkaPartitionChangeRecord,
  KafkaPartitionLogRuntimeConfig,
  KafkaPartitionRecord,
} from './log-manager-internal.js';
import type {
  KafkaRemoteLogSegmentMetadata,
  KafkaRemoteLogSegmentState,
} from './remote-log-metadata.js';
import type { KafkaRemoteLogSegmentScope } from './remote-log-storage.js';
import type {
  KafkaRemoteLogSegmentRecord,
} from '../protocol/metadata-record.js';

export function remoteLogSegmentKey(
  identity: Pick<KafkaRemoteLogSegmentMetadata, 'clusterId' | 'topicId' | 'partition' | 'segmentId'>,
): string {
  return `${identity.clusterId}\u0000${identity.topicId}\u0000${identity.partition}\u0000${identity.segmentId}`;
}

export function remoteLogPartitionKey(scope: KafkaRemoteLogSegmentScope): string {
  return `${scope.clusterId}\u0000${scope.topicId}\u0000${scope.partition}`;
}

export function sameRemoteSegmentVersion(
  metadata: KafkaRemoteLogSegmentMetadata,
  segment: {
    readonly baseOffset: bigint;
    readonly endOffset: bigint;
    readonly segmentSizeBytes: number;
    readonly customMetadata: Uint8Array;
  },
): boolean {
  return metadata.startOffset === segment.baseOffset && metadata.endOffset === segment.endOffset &&
    metadata.segmentSizeBytes === segment.segmentSizeBytes && metadata.customMetadata !== undefined &&
    Buffer.from(metadata.customMetadata).equals(Buffer.from(segment.customMetadata));
}

export function remoteSegmentRangeKey(startOffset: bigint, endOffset: bigint): string {
  return `${startOffset}:${endOffset}`;
}

export function remoteSegmentUploadEligible(
  segment: {
    readonly maxTimestampMs: bigint;
    readonly lastModifiedMs: bigint;
    readonly newerLogSizeBytes: bigint;
  },
  config: KafkaPartitionLogRuntimeConfig,
  nowMs: bigint,
): boolean {
  if (config.remoteCopyLagMs === 0n || config.remoteCopyLagBytes === 0n) {
    return true;
  }
  const timeLagMs = config.remoteCopyLagMs === -1n ? config.localRetentionMs : config.remoteCopyLagMs;
  const sizeLagBytes = config.remoteCopyLagBytes === -1n ? config.localRetentionBytes : config.remoteCopyLagBytes;
  const lastTimestampMs = segment.maxTimestampMs >= 0n
    ? segment.maxTimestampMs
    : segment.lastModifiedMs;
  const segmentAgeMs = nowMs - lastTimestampMs;
  const timeEligible = timeLagMs === 0n ||
    (timeLagMs > 0n && (segmentAgeMs < 0n || segmentAgeMs >= timeLagMs));
  const sizeEligible = sizeLagBytes >= 0n && segment.newerLogSizeBytes >= sizeLagBytes;
  return timeEligible || sizeEligible;
}

export function remoteSegmentRetentionDeleteCount(
  candidates: readonly KafkaRemoteLogSegmentMetadata[],
  log: {
    localLogSizeBytesNotInRemoteSegments(
      ranges: readonly { readonly baseOffset: bigint; readonly endOffset: bigint }[],
    ): bigint;
  },
  retentionMs: bigint,
  retentionBytes: bigint,
  now: bigint,
): number {
  let timeExpiredCount = 0;
  if (retentionMs >= 0n) {
    const timeThreshold = now - retentionMs;
    for (const segment of candidates) {
      if (segment.maxTimestampMs > timeThreshold) {
        break;
      }
      timeExpiredCount += 1;
    }
  }
  let sizeExpiredCount = 0;
  if (retentionBytes >= 0n) {
    const remoteRanges = candidates.map((segment) => ({
      baseOffset: segment.startOffset,
      endOffset: segment.endOffset,
    }));
    let excessBytes = log.localLogSizeBytesNotInRemoteSegments(remoteRanges) + candidates.reduce(
      (total, segment) => total + BigInt(segment.segmentSizeBytes),
      0n,
    ) - retentionBytes;
    for (const segment of candidates) {
      const segmentSize = BigInt(segment.segmentSizeBytes);
      if (excessBytes < segmentSize) {
        break;
      }
      excessBytes -= segmentSize;
      sizeExpiredCount += 1;
    }
  }
  return Math.max(timeExpiredCount, sizeExpiredCount);
}

export function cloneRemoteLogSegmentMetadata(
  metadata: KafkaRemoteLogSegmentMetadata,
): KafkaRemoteLogSegmentMetadata {
  return {
    ...metadata,
    segmentLeaderEpochs: metadata.segmentLeaderEpochs.map((entry) => ({ ...entry })),
    ...(metadata.customMetadata === undefined ? {} : { customMetadata: Uint8Array.from(metadata.customMetadata) }),
  };
}

export function remoteLogSegmentMetadataRecord(
  metadata: KafkaRemoteLogSegmentMetadata,
): KafkaRemoteLogSegmentRecord {
  return {
    type: 'remote-log-segment',
    ...cloneRemoteLogSegmentMetadata(metadata),
  };
}

export function remoteLogSegmentMetadataFromRecord(
  record: KafkaRemoteLogSegmentRecord,
): KafkaRemoteLogSegmentMetadata {
  return cloneRemoteLogSegmentMetadata({
    clusterId: record.clusterId,
    topicId: record.topicId,
    partition: record.partition,
    segmentId: record.segmentId,
    startOffset: record.startOffset,
    endOffset: record.endOffset,
    maxTimestampMs: record.maxTimestampMs,
    brokerId: record.brokerId,
    eventTimestampMs: record.eventTimestampMs,
    segmentSizeBytes: record.segmentSizeBytes,
    segmentLeaderEpochs: record.segmentLeaderEpochs,
    transactionIndexEmpty: record.transactionIndexEmpty,
    ...(record.customMetadata === undefined ? {} : { customMetadata: record.customMetadata }),
    state: record.state as KafkaRemoteLogSegmentState,
  });
}

export function sameRemoteLogSegmentContents(
  left: KafkaRemoteLogSegmentMetadata,
  right: KafkaRemoteLogSegmentMetadata,
): boolean {
  return left.clusterId === right.clusterId && left.topicId === right.topicId &&
    left.partition === right.partition && left.segmentId === right.segmentId &&
    left.startOffset === right.startOffset && left.endOffset === right.endOffset &&
    left.maxTimestampMs === right.maxTimestampMs && left.segmentSizeBytes === right.segmentSizeBytes &&
    left.transactionIndexEmpty === right.transactionIndexEmpty &&
    left.segmentLeaderEpochs.length === right.segmentLeaderEpochs.length &&
    left.segmentLeaderEpochs.every((entry, index) => entry.epoch === right.segmentLeaderEpochs[index]?.epoch &&
      entry.startOffset === right.segmentLeaderEpochs[index]?.startOffset);
}

export function* remoteLogSegmentMetadataSnapshotRecords(
  metadata: KafkaRemoteLogSegmentMetadata,
): Generator<KafkaMetadataRecord> {
  const initial: KafkaRemoteLogSegmentMetadata = { ...metadata, state: 'COPY_SEGMENT_STARTED' };
  yield remoteLogSegmentMetadataRecord(initial);
  const lifecycle: readonly Exclude<KafkaRemoteLogSegmentState, 'COPY_SEGMENT_STARTED'>[] = [
    'COPY_SEGMENT_FINISHED',
    'DELETE_SEGMENT_STARTED',
    'DELETE_SEGMENT_FINISHED',
  ];
  const finalStateIndex = lifecycle.indexOf(metadata.state as Exclude<KafkaRemoteLogSegmentState, 'COPY_SEGMENT_STARTED'>);
  for (let index = 0; index <= finalStateIndex; index += 1) {
    const state = lifecycle[index];
    if (!state) {
      continue;
    }
    yield {
      type: 'remote-log-segment-update',
      clusterId: metadata.clusterId,
      topicId: metadata.topicId,
      partition: metadata.partition,
      segmentId: metadata.segmentId,
      eventTimestampMs: metadata.eventTimestampMs,
      brokerId: metadata.brokerId,
      ...(metadata.customMetadata === undefined ? {} : { customMetadata: metadata.customMetadata }),
      state,
    };
  }
}

export function isNoPartitionChange(record: KafkaPartitionChangeRecord): boolean {
  return record.isr === null && record.leader === -2 &&
    (record.replicas === undefined || record.replicas === null) &&
    (record.directories === undefined || record.directories === null) &&
    (record.removingReplicas === undefined || record.removingReplicas === null) &&
    (record.addingReplicas === undefined || record.addingReplicas === null) &&
    (record.leaderRecoveryState === undefined || record.leaderRecoveryState === -1) &&
    (record.eligibleLeaderReplicas === undefined || record.eligibleLeaderReplicas === null) &&
    (record.lastKnownElr === undefined || record.lastKnownElr === null);
}

export function isValidReplicaList(values: readonly number[] | null): boolean {
  return values === null || (new Set(values).size === values.length &&
    values.every((replica) => Number.isSafeInteger(replica) && replica >= 0));
}

function hasValidReplicaSets(
  replicas: readonly number[],
  directories: readonly (string | null)[],
  isr: readonly number[],
  addingReplicas: readonly number[],
  removingReplicas: readonly number[],
): boolean {
  return new Set(replicas).size === replicas.length && replicas.length > 0 &&
    replicas.every((replica) => Number.isSafeInteger(replica) && replica >= 0) &&
    (directories.length === 0 || directories.length === replicas.length) &&
    new Set(isr).size === isr.length && isr.length <= replicas.length &&
    isr.every((replica) => replicas.includes(replica)) &&
    new Set(addingReplicas).size === addingReplicas.length &&
    addingReplicas.every((replica) => replicas.includes(replica)) &&
    new Set(removingReplicas).size === removingReplicas.length &&
    removingReplicas.every((replica) => replicas.includes(replica)) &&
    addingReplicas.every((replica) => !removingReplicas.includes(replica));
}

function hasValidLeaderAndEpoch(
  leader: number,
  isr: readonly number[],
  record: KafkaPartitionChangeRecord,
  current: KafkaPartitionRecord,
): boolean {
  return (leader === -1 || isr.includes(leader)) && leader >= -1 &&
    current.partitionEpoch !== 0x7fff_ffff &&
    (record.leader === -2 || current.leaderEpoch !== 0x7fff_ffff) &&
    (record.leaderRecoveryState === undefined || record.leaderRecoveryState === -1 ||
      record.leaderRecoveryState === 0 || record.leaderRecoveryState === 1);
}

export function createUpdatedPartitionRecord(
  record: KafkaPartitionChangeRecord,
  current: KafkaPartitionRecord,
  topicName: string,
): KafkaPartitionRecord {
  const isr = record.isr ?? current.isr;
  const leader = record.leader === -2 ? current.leader : record.leader;
  const replicas = record.replicas ?? current.replicas;
  const directories = record.directories ?? current.directories;
  const removingReplicas = record.removingReplicas ?? current.removingReplicas;
  const addingReplicas = record.addingReplicas ?? current.addingReplicas;
  const eligibleLeaderReplicas = record.eligibleLeaderReplicas ?? current.eligibleLeaderReplicas;
  const lastKnownElr = record.lastKnownElr ?? current.lastKnownElr;
  if (isNoPartitionChange(record) ||
    !hasValidReplicaSets(replicas, directories, isr, addingReplicas, removingReplicas) ||
    !isValidReplicaList(eligibleLeaderReplicas) || !isValidReplicaList(lastKnownElr) ||
    !hasValidLeaderAndEpoch(leader, isr, record, current)) {
    throw new KafkaProtocolError(`Kafka metadata log contains an invalid partition change for ${topicName}-${record.partitionId}`);
  }
  return {
    ...current,
    replicas,
    directories,
    isr,
    addingReplicas,
    removingReplicas,
    leader,
    eligibleLeaderReplicas,
    lastKnownElr,
    leaderRecoveryState: record.leaderRecoveryState === undefined || record.leaderRecoveryState === -1
      ? current.leaderRecoveryState
      : record.leaderRecoveryState,
    leaderEpoch: current.leaderEpoch + (record.leader === -2 ? 0 : 1),
    partitionEpoch: current.partitionEpoch + 1,
  };
}

export function isValidNewPartition(record: KafkaPartitionRecord): boolean {
  return record.replicas.length <= 1_000_000 && record.isr.length <= record.replicas.length &&
    (record.directories.length === 0 || record.directories.length === record.replicas.length) &&
    (record.leader === -1 || record.replicas.includes(record.leader)) &&
    record.replicas.every((replica) => Number.isSafeInteger(replica) && replica >= 0) &&
    record.isr.every((replica) => record.replicas.includes(replica));
}
