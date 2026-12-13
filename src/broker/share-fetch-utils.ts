import { KafkaProtocolError } from '../errors.js';
import { compareOrderedScalars } from '../utils/comparison.js';
import type { KafkaShareAcknowledgePartitionResponse, KafkaShareAcknowledgeResponse, KafkaShareAcknowledgeType, KafkaShareFetchPartitionResponse, KafkaShareFetchResponse } from '../protocol/share.js';
import type { KafkaShareStateRpcBatch } from '../protocol/share-state.js';
import type { KafkaSharePartitionIdentity } from './share-state-manager.js';

export const finalSessionEpoch = -1;

export interface ShareSessionPartition {
  readonly topicId: string;
  readonly partitionIndex: number;
  requiresUpdateInResponse: boolean;
}
export interface ShareRecordLock {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly deliveryCount: number;
  readonly memberId: string;
  expiresAt: number;
}
export interface AckOutcome {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly currentLeader: { readonly leaderId: number; readonly leaderEpoch: number };
}
export interface AcknowledgementRange {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly acknowledgeType: KafkaShareAcknowledgeType;
}
export interface LockedRange extends ShareRecordLock {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
}

export function shareSessionKey(groupId: string, memberId: string): string {
  return groupId + '\u0000' + memberId;
}

export function waitForGenerationChange(
  generation: number,
  currentGeneration: () => number,
  timeoutMs: number,
  signal: AbortSignal,
  waiters: Set<() => void>,
): Promise<void> {
  if (generation !== currentGeneration() || timeoutMs <= 0 || signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const finish = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      waiters.delete(finish);
      signal.removeEventListener('abort', finish);
      resolve();
    };
    waiters.add(finish);
    signal.addEventListener('abort', finish, { once: true });
    timer = setTimeout(finish, timeoutMs);
    if (generation !== currentGeneration() || signal.aborted) {
      finish();
    }
  });
}

export function notifyGenerationChange(waiters: Set<() => void>, generation: number): number {
  const nextGeneration = generation + 1;
  for (const waiter of waiters) {
    waiter();
  }
  waiters.clear();
  return nextGeneration;
}

export function computeShareNextOffset(
  startOffset: bigint,
  stateBatches: readonly KafkaShareStateRpcBatch[],
): bigint {
  let offset = startOffset;
  const batches = [...stateBatches].sort((left, right) =>
    compareOrderedScalars(left.firstOffset, right.firstOffset));
  for (const batch of batches) {
    if (batch.lastOffset < offset) {
      continue;
    }
    if (batch.firstOffset > offset || batch.deliveryState === 0) {
      return offset;
    }
    offset = batch.lastOffset + 1n;
  }
  return offset;
}

export function nextShareSessionEpoch(epoch: number): number {
  if (epoch < 0) {
    return finalSessionEpoch;
  }
  return epoch === 0x7fff_ffff ? 1 : epoch + 1;
}

export function sharePartitionKey(topicId: string, partitionIndex: number): string {
  return topicId + '\u0000' + partitionIndex;
}

export function runtimeKey(identity: KafkaSharePartitionIdentity): string {
  return identity.groupId + '\u0000' + identity.topicId + '\u0000' + identity.partition;
}

export function noLeader(): { readonly leaderId: number; readonly leaderEpoch: number } {
  return { leaderId: -1, leaderEpoch: -1 };
}

export function emptyPartition(
  partitionIndex: number,
  currentLeader: { readonly leaderId: number; readonly leaderEpoch: number },
  ack?: AckOutcome,
  errorCode = 0,
): KafkaShareFetchPartitionResponse {
  return {
    partitionIndex,
    errorCode,
    errorMessage: errorCode === 0 ? null : 'The share partition request failed.',
    acknowledgeErrorCode: ack?.errorCode ?? 0,
    acknowledgeErrorMessage: ack?.errorMessage ?? null,
    currentLeader,
    records: new Uint8Array(),
    acquiredRecords: [],
  };
}

export function splitRecordBatches(recordSet: Uint8Array): Uint8Array[] {
  const batches: Uint8Array[] = [];
  let offset = 0;
  while (offset < recordSet.byteLength) {
    if (recordSet.byteLength - offset < 12) {
      throw new KafkaProtocolError('Kafka share fetch received an incomplete record batch header');
    }
    const header = new DataView(recordSet.buffer, recordSet.byteOffset + offset, 12);
    const batchLength = header.getInt32(8, false);
    const totalLength = batchLength + 12;
    if (batchLength < 49 || totalLength > recordSet.byteLength - offset) {
      throw new KafkaProtocolError('Kafka share fetch received an incomplete record batch');
    }
    batches.push(recordSet.subarray(offset, offset + totalLength));
    offset += totalLength;
  }
  return batches;
}

export function nextShareRangeBoundary(
  offset: bigint,
  lastOffset: bigint,
  stateBatches: readonly KafkaShareStateRpcBatch[],
  locks: readonly ShareRecordLock[],
): bigint {
  let boundary = lastOffset + 1n;
  for (const range of [...stateBatches, ...locks]) {
    if (range.firstOffset <= offset && range.lastOffset >= offset) {
      const afterRange = range.lastOffset + 1n;
      if (afterRange < boundary) {
        boundary = afterRange;
      }
    } else if (range.firstOffset > offset && range.firstOffset < boundary) {
      boundary = range.firstOffset;
    }
  }
  return boundary;
}

export function archiveUnavailableOffsets(
  firstOffset: bigint,
  lastOffset: bigint,
  locks: readonly ShareRecordLock[],
  deliveryCount: number,
): KafkaShareStateRpcBatch[] {
  if (firstOffset > lastOffset) {
    return [];
  }
  const archived: KafkaShareStateRpcBatch[] = [];
  let offset = firstOffset;
  const overlappingLocks = [...locks]
    .filter((lock) => lock.lastOffset >= firstOffset && lock.firstOffset <= lastOffset)
    .sort((left, right) => compareOrderedScalars(left.firstOffset, right.firstOffset));
  for (const lock of overlappingLocks) {
    if (lock.lastOffset < offset) {
      continue;
    }
    if (lock.firstOffset > offset) {
      archived.push({
        firstOffset: offset,
        lastOffset: lock.firstOffset - 1n,
        deliveryState: 4,
        deliveryCount,
      });
    }
    offset = lock.lastOffset + 1n;
    if (offset > lastOffset) {
      return archived;
    }
  }
  if (offset <= lastOffset) {
    archived.push({ firstOffset: offset, lastOffset, deliveryState: 4, deliveryCount });
  }
  return archived;
}

export function groupAcquiredRanges(
  ranges: readonly KafkaShareFetchPartitionResponse['acquiredRecords'][number][],
  batchBaseOffsets: readonly bigint[],
  recordLimitMode: boolean,
  batchSize: number,
): KafkaShareFetchPartitionResponse['acquiredRecords'] {
  const merged: KafkaShareFetchPartitionResponse['acquiredRecords'][number][] = [];
  for (const range of ranges) {
    const previous = merged.at(-1);
    if (previous && previous.lastOffset + 1n === range.firstOffset &&
      previous.deliveryCount === range.deliveryCount) {
      merged[merged.length - 1] = { ...previous, lastOffset: range.lastOffset };
    } else {
      merged.push({ ...range });
    }
  }
  const result: KafkaShareFetchPartitionResponse['acquiredRecords'][number][] = [];
  for (const range of merged) {
    const rangeCount = range.lastOffset - range.firstOffset + 1n;
    if (recordLimitMode || batchSize <= 0 || rangeCount <= BigInt(batchSize)) {
      result.push(range);
      continue;
    }
    let firstOffset = range.firstOffset;
    for (const batchBaseOffset of batchBaseOffsets) {
      if (batchBaseOffset <= firstOffset || batchBaseOffset > range.lastOffset) {
        continue;
      }
      if (batchBaseOffset - firstOffset >= BigInt(batchSize)) {
        result.push({ ...range, firstOffset, lastOffset: batchBaseOffset - 1n });
        firstOffset = batchBaseOffset;
      }
    }
    result.push({ ...range, firstOffset });
  }
  return result;
}

export function acknowledgementRanges(
  firstOffset: bigint,
  lastOffset: bigint,
  acknowledgeTypes: readonly KafkaShareAcknowledgeType[],
): AcknowledgementRange[] {
  if (acknowledgeTypes.length === 1) {
    const acknowledgeType = acknowledgeTypes[0];
    return acknowledgeType === undefined
      ? []
      : [{ firstOffset, lastOffset, acknowledgeType }];
  }
  const ranges: AcknowledgementRange[] = [];
  let rangeFirstOffset = firstOffset;
  let rangeType = acknowledgeTypes[0];
  for (let index = 1; index <= acknowledgeTypes.length; index += 1) {
    const nextType = acknowledgeTypes[index];
    if (nextType === rangeType) {
      continue;
    }
    if (rangeType === undefined) {
      return [];
    }
    ranges.push({
      firstOffset: rangeFirstOffset,
      lastOffset: firstOffset + BigInt(index) - 1n,
      acknowledgeType: rangeType,
    });
    rangeFirstOffset = firstOffset + BigInt(index);
    rangeType = nextType;
  }
  return ranges;
}

export function findLockedRanges(
  locks: readonly ShareRecordLock[],
  memberId: string,
  firstOffset: bigint,
  lastOffset: bigint,
): LockedRange[] | undefined {
  const overlapping = locks
    .filter((lock) => lock.lastOffset >= firstOffset && lock.firstOffset <= lastOffset)
    .sort((left, right) => compareOrderedScalars(left.firstOffset, right.firstOffset));
  const ranges: LockedRange[] = [];
  let nextOffset = firstOffset;
  for (const lock of overlapping) {
    if (lock.lastOffset < nextOffset) {
      continue;
    }
    if (lock.firstOffset > nextOffset || lock.memberId !== memberId) {
      return undefined;
    }
    const rangeLastOffset = lock.lastOffset < lastOffset ? lock.lastOffset : lastOffset;
    ranges.push({ ...lock, firstOffset: nextOffset, lastOffset: rangeLastOffset });
    nextOffset = rangeLastOffset + 1n;
    if (nextOffset > lastOffset) {
      return ranges;
    }
  }
  return undefined;
}

export function rewriteLockRange(
  locks: readonly ShareRecordLock[],
  memberId: string,
  firstOffset: bigint,
  lastOffset: bigint,
  expiresAt: number | undefined,
): ShareRecordLock[] {
  const result: ShareRecordLock[] = [];
  for (const lock of locks) {
    if (lock.memberId !== memberId || lock.lastOffset < firstOffset || lock.firstOffset > lastOffset) {
      result.push(lock);
      continue;
    }
    const changedFirstOffset = lock.firstOffset < firstOffset ? firstOffset : lock.firstOffset;
    const changedLastOffset = lock.lastOffset > lastOffset ? lastOffset : lock.lastOffset;
    if (lock.firstOffset < changedFirstOffset) {
      result.push({ ...lock, lastOffset: changedFirstOffset - 1n });
    }
    if (expiresAt !== undefined) {
      result.push({ ...lock, firstOffset: changedFirstOffset, lastOffset: changedLastOffset, expiresAt });
    }
    if (changedLastOffset < lock.lastOffset) {
      result.push({ ...lock, firstOffset: changedLastOffset + 1n });
    }
  }
  return result;
}

export function replaceStateRange(
  batches: readonly KafkaShareStateRpcBatch[],
  firstOffset: bigint,
  lastOffset: bigint,
  deliveryState: 0 | 2 | 3 | 4,
  deliveryCount: number,
): KafkaShareStateRpcBatch[] {
  const result: KafkaShareStateRpcBatch[] = [];
  let inserted = false;
  for (const batch of batches) {
    if (batch.lastOffset < firstOffset) {
      result.push(batch);
      continue;
    }
    if (batch.firstOffset > lastOffset) {
      if (!inserted) {
        result.push({ firstOffset, lastOffset, deliveryState, deliveryCount });
        inserted = true;
      }
      result.push(batch);
      continue;
    }
    if (batch.firstOffset < firstOffset) {
      result.push({ ...batch, lastOffset: firstOffset - 1n });
    }
    if (!inserted) {
      result.push({ firstOffset, lastOffset, deliveryState, deliveryCount });
      inserted = true;
    }
    if (batch.lastOffset > lastOffset) {
      result.push({ ...batch, firstOffset: lastOffset + 1n });
    }
  }
  if (!inserted) {
    result.push({ firstOffset, lastOffset, deliveryState, deliveryCount });
  }
  return coalesceStateBatches(result);
}

export function coalesceStateBatches(
  batches: readonly KafkaShareStateRpcBatch[],
): KafkaShareStateRpcBatch[] {
  const sorted = [...batches].sort((left, right) =>
    compareOrderedScalars(left.firstOffset, right.firstOffset));
  const result: KafkaShareStateRpcBatch[] = [];
  for (const batch of sorted) {
    const previous = result.at(-1);
    if (previous && previous.lastOffset + 1n === batch.firstOffset &&
      previous.deliveryState === batch.deliveryState && previous.deliveryCount === batch.deliveryCount) {
      result[result.length - 1] = { ...previous, lastOffset: batch.lastOffset };
    } else {
      result.push({ ...batch });
    }
  }
  return result;
}

export function mergeLocalStateBatches(
  existing: readonly KafkaShareStateRpcBatch[],
  updates: readonly KafkaShareStateRpcBatch[],
  startOffset: bigint,
): KafkaShareStateRpcBatch[] {
  let result = [...existing];
  for (const update of updates) {
    result = replaceStateRange(
      result,
      update.firstOffset,
      update.lastOffset,
      update.deliveryState,
      update.deliveryCount,
    );
  }
  return result.filter((batch) => startOffset < 0n || batch.lastOffset >= startOffset);
}

export function advanceShareStartOffset(
  currentStartOffset: bigint,
  batches: readonly KafkaShareStateRpcBatch[],
): bigint {
  let startOffset = currentStartOffset;
  const sorted = [...batches].sort((left, right) =>
    compareOrderedScalars(left.firstOffset, right.firstOffset));
  for (const batch of sorted) {
    if (batch.lastOffset < startOffset) {
      continue;
    }
    if (batch.firstOffset > startOffset || (batch.deliveryState !== 2 && batch.deliveryState !== 4)) {
      return startOffset;
    }
    startOffset = batch.lastOffset + 1n;
  }
  return startOffset;
}

export function stateBatchesFromOffset(
  batches: readonly KafkaShareStateRpcBatch[],
  startOffset: bigint,
): KafkaShareStateRpcBatch[] {
  return batches.flatMap((batch) => {
    if (batch.lastOffset < startOffset) {
      return [];
    }
    return [batch.firstOffset < startOffset ? { ...batch, firstOffset: startOffset } : batch];
  });
}

export function completedOffsetCount(
  batches: readonly KafkaShareStateRpcBatch[],
  startOffset: bigint,
): number {
  const total = batches.reduce((count, batch) => {
    if (batch.deliveryState !== 2 && batch.deliveryState !== 4) {
      return count;
    }
    const first = startOffset > batch.firstOffset ? startOffset : batch.firstOffset;
    return first > batch.lastOffset
      ? count
      : Math.min(0x7fff_ffff, count + Number(batch.lastOffset - first + 1n));
  }, 0);
  return total;
}

export function groupFetchResponses(
  sessionPartitions: ReadonlyMap<string, ShareSessionPartition>,
  responses: ReadonlyMap<string, KafkaShareFetchPartitionResponse>,
): KafkaShareFetchResponse['responses'] {
  const topics = new Map<string, Map<number, KafkaShareFetchPartitionResponse>>();
  for (const [key, partition] of responses) {
    const sessionPartition = sessionPartitions.get(key);
    if (!sessionPartition) {
      continue;
    }
    const entries = topics.get(sessionPartition.topicId) ?? new Map();
    entries.set(partition.partitionIndex, partition);
    topics.set(sessionPartition.topicId, entries);
  }
  return [...topics].map(([topicId, entries]) => ({
    topicId,
    partitions: [...entries.values()],
  }));
}

export function mergeFetchPartitionResponses(
  prior: KafkaShareFetchPartitionResponse,
  next: KafkaShareFetchPartitionResponse,
): KafkaShareFetchPartitionResponse {
  return {
    ...next,
    errorCode: prior.errorCode || next.errorCode,
    errorMessage: prior.errorCode !== 0 ? prior.errorMessage : next.errorMessage,
    acknowledgeErrorCode: prior.acknowledgeErrorCode || next.acknowledgeErrorCode,
    acknowledgeErrorMessage: prior.acknowledgeErrorCode !== 0
      ? prior.acknowledgeErrorMessage
      : next.acknowledgeErrorMessage,
    records: concatBytes(prior.records, next.records),
    acquiredRecords: [...prior.acquiredRecords, ...next.acquiredRecords],
  };
}

export function concatBytes(left: Uint8Array, right: Uint8Array): Uint8Array {
  if (left.byteLength === 0) {
    return right;
  }
  if (right.byteLength === 0) {
    return left;
  }
  const result = new Uint8Array(left.byteLength + right.byteLength);
  result.set(left, 0);
  result.set(right, left.byteLength);
  return result;
}

export function concatByteArrays(parts: readonly Uint8Array[]): Uint8Array {
  const result = new Uint8Array(parts.reduce((total, part) => total + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}

export function responseBytes(responses: ReadonlyMap<string, KafkaShareFetchPartitionResponse>): number {
  return [...responses.values()].reduce((total, response) => total + response.records.byteLength, 0);
}

export function groupAcknowledgeResponses(
  results: readonly { readonly topicId: string; readonly outcome: AckOutcome }[],
): KafkaShareAcknowledgeResponse['responses'] {
  const topics = new Map<string, Map<number, KafkaShareAcknowledgePartitionResponse>>();
  for (const { topicId, outcome } of results) {
    const partitions = topics.get(topicId) ?? new Map();
    partitions.set(outcome.partitionIndex, {
      partitionIndex: outcome.partitionIndex,
      errorCode: outcome.errorCode,
      errorMessage: outcome.errorMessage,
      currentLeader: outcome.currentLeader,
    });
    topics.set(topicId, partitions);
  }
  return [...topics].map(([topicId, partitions]) => ({
    topicId,
    partitions: [...partitions.values()],
  }));
}
