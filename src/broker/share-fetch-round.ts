import type {
  KafkaShareFetchPartitionResponse,
  KafkaShareFetchRequest,
} from '../protocol/share.js';
import {
  emptyPartition,
  responseBytes,
  sharePartitionKey,
  type AckOutcome,
  type ShareSessionPartition,
} from './share-fetch-utils.js';

export function remainingFetchRecords(
  maxRecords: number,
  prior: KafkaShareFetchPartitionResponse | undefined,
  responses?: Iterable<KafkaShareFetchPartitionResponse>,
): number {
  if (maxRecords === 0x7fff_ffff) {
    return maxRecords;
  }
  let remaining = maxRecords;
  for (const response of responses ?? (prior === undefined ? [] : [prior])) {
    for (const record of response.acquiredRecords) {
      const count = record.lastOffset - record.firstOffset + 1n;
      if (count >= BigInt(remaining)) {
        return 0;
      }
      remaining -= Number(count);
    }
  }
  return remaining;
}

export function addAcknowledgementToFetchResponse(
  response: KafkaShareFetchPartitionResponse,
  acknowledgement: AckOutcome | undefined,
  prior: KafkaShareFetchPartitionResponse | undefined,
): KafkaShareFetchPartitionResponse {
  return {
    ...response,
    acknowledgeErrorCode: acknowledgement?.errorCode ?? prior?.acknowledgeErrorCode ?? 0,
    acknowledgeErrorMessage: acknowledgement?.errorMessage ?? prior?.acknowledgeErrorMessage ?? null,
  };
}

export function shouldWaitForFetchBytes(
  request: KafkaShareFetchRequest,
  signal: AbortSignal,
  deadline: number,
  responses: ReadonlyMap<string, KafkaShareFetchPartitionResponse>,
): boolean {
  if (signal.aborted || request.minBytes === 0 || Date.now() >= deadline ||
    responseBytes(responses) >= request.minBytes) {
    return false;
  }
  return ![...responses.values()].every((response) => response.errorCode !== 0);
}

export function collectFetchResponseUpdates(
  sessionPartitions: ReadonlyMap<string, ShareSessionPartition>,
  responses: ReadonlyMap<string, KafkaShareFetchPartitionResponse>,
): Map<string, KafkaShareFetchPartitionResponse> {
  const updates = new Map<string, KafkaShareFetchPartitionResponse>();
  for (const [key, partition] of sessionPartitions) {
    const response = responses.get(key);
    if (!response || (!partition.requiresUpdateInResponse && response.errorCode === 0 &&
      response.records.byteLength === 0)) {
      continue;
    }
    updates.set(key, response);
    partition.requiresUpdateInResponse = response.errorCode !== 0;
  }
  return updates;
}

export function addAcknowledgementResponses(
  request: KafkaShareFetchRequest,
  acknowledgeResults: ReadonlyMap<string, AckOutcome>,
  responses: ReadonlyMap<string, KafkaShareFetchPartitionResponse>,
  responsePartitions: Map<string, ShareSessionPartition>,
  responseUpdates: Map<string, KafkaShareFetchPartitionResponse>,
): void {
  for (const topic of request.topics) {
    for (const partition of topic.partitions) {
      if (partition.acknowledgementBatches.length === 0) {
        continue;
      }
      addAcknowledgementResponse(
        topic.topicId,
        partition.partitionIndex,
        acknowledgeResults,
        responses,
        responsePartitions,
        responseUpdates,
      );
    }
  }
}

function addAcknowledgementResponse(
  topicId: string,
  partitionIndex: number,
  acknowledgeResults: ReadonlyMap<string, AckOutcome>,
  responses: ReadonlyMap<string, KafkaShareFetchPartitionResponse>,
  responsePartitions: Map<string, ShareSessionPartition>,
  responseUpdates: Map<string, KafkaShareFetchPartitionResponse>,
): void {
  const key = sharePartitionKey(topicId, partitionIndex);
  const acknowledgement = acknowledgeResults.get(key);
  if (!acknowledgement) {
    return;
  }
  const prior = responseUpdates.get(key) ?? responses.get(key);
  responseUpdates.set(key, prior
    ? {
      ...prior,
      acknowledgeErrorCode: acknowledgement.errorCode,
      acknowledgeErrorMessage: acknowledgement.errorMessage,
    }
    : emptyPartition(partitionIndex, acknowledgement.currentLeader, acknowledgement));
  if (responsePartitions.has(key)) {
    return;
  }
  responsePartitions.set(key, {
    topicId,
    partitionIndex,
    requiresUpdateInResponse: true,
  });
}
