import { performance } from 'node:perf_hooks';
import { KafkaProtocolError } from '../errors.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import {
  fencedLeaderEpoch,
  fetchSessionIdNotFound,
  kafkaStorageError,
  leaderNotAvailable,
  messageTooLarge,
  notLeaderOrFollower,
  offsetMovedToTieredStorage,
  offsetOutOfRange,
  rebootstrapRequired,
  topicAuthorizationFailed,
  unknownLeaderEpoch,
  unknownTopicId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import {
  decodeFetchRequest,
  encodeFetchResponse,
  type KafkaFetchResponsePartition,
  type KafkaFetchResponseTopic,
} from '../protocol/fetch.js';
import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaFetchedBatches, KafkaPartitionLog } from '../storage/partition-log.js';
import { compareOrderedScalars } from '../utils/comparison.js';

export interface KafkaFetchApiHandlerContext {
  readonly nodeId: () => number;
  readonly maxResponseBytes: () => number;
  readonly clusterResourceName: string;
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly brokerMetadata: () => readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
    readonly rack?: string | null;
  }[];
  readonly replicaSelector: () => 'leader' | 'rack-aware';
  readonly canServePreferredReadReplica: (
    topic: string,
    partition: number,
    replicaId: number,
    fetchOffset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    logManager: KafkaLogManager,
  ) => boolean;
  readonly hasCurrentMetadataLeader: () => boolean;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly requireLogManager: () => KafkaLogManager;
  readonly fetchResponseDataBytesLimit: () => number;
  readonly fetchResponseReservationBytes: () => number;
  readonly recordFollowerFetch: (
    topic: string,
    partition: number,
    replicaId: number,
    replicaEpoch: bigint,
    fetchOffset: bigint,
    logStartOffset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ) => Promise<void>;
}

type KafkaFetchPartitionInput = ReturnType<typeof decodeFetchRequest>['topics'][number]['partitions'][number];

interface KafkaFetchPartitionProcessing {
  readonly context: KafkaFetchApiHandlerContext;
  readonly apiVersion: number;
  readonly request: ReturnType<typeof decodeFetchRequest>;
  readonly principal: string;
  readonly clientHost: string;
  readonly replicaFetch: boolean;
  readonly replicaFetchAuthorized: boolean;
  readonly controllerAvailable: boolean;
  readonly logManager: KafkaLogManager;
  readonly topicName: string | null;
  readonly metadata: KafkaTopicPartitionMetadata | undefined;
  readonly partitionLog: KafkaPartitionLog | undefined;
  readonly brokerRacks: ReadonlyMap<number, string | null | undefined>;
  readonly requested: KafkaFetchPartitionInput;
  readonly totalBytes: number;
  readonly responseDataBytesLimit: number;
}

interface KafkaFetchPartitionOutcome {
  readonly response: KafkaFetchResponsePartition;
  readonly bytes: number;
  readonly shouldRespondImmediately: boolean;
  readonly hasLeaderEndpoint: boolean;
}

type KafkaFetchPartitionRecordsResult = KafkaFetchedBatches | KafkaFetchPartitionOutcome;

function fetchPartitionErrorCode(processing: KafkaFetchPartitionProcessing): number {
  const { context, principal, clientHost, replicaFetch, replicaFetchAuthorized, topicName, metadata, requested } = processing;
  if (replicaFetch && !replicaFetchAuthorized) {
    return topicAuthorizationFailed;
  }
  if (topicName === null) {
    return unknownTopicId;
  }
  if (!replicaFetch && !context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    topicName,
    kafkaAclOperations.read,
  )) {
    return topicAuthorizationFailed;
  }
  if (!processing.controllerAvailable) {
    return notLeaderOrFollower;
  }
  if (!metadata) {
    return unknownTopicOrPartition;
  }
  if (requested.currentLeaderEpoch >= 0 && requested.currentLeaderEpoch < metadata.leaderEpoch) {
    return fencedLeaderEpoch;
  }
  if (requested.currentLeaderEpoch > metadata.leaderEpoch) {
    return unknownLeaderEpoch;
  }
  if (metadata.leaderId < 0) {
    return leaderNotAvailable;
  }
  if ((replicaFetch && metadata.leaderId !== context.nodeId()) ||
    !metadata.replicas.includes(context.nodeId())) {
    return notLeaderOrFollower;
  }
  return processing.partitionLog ? 0 : kafkaStorageError;
}

function failedFetchPartition(
  processing: KafkaFetchPartitionProcessing,
  errorCode: number,
): KafkaFetchPartitionOutcome {
  const { apiVersion, requested, metadata } = processing;
  const includeCurrentLeader = apiVersion >= 16 && metadata !== undefined &&
    (errorCode === notLeaderOrFollower || errorCode === fencedLeaderEpoch);
  const responseErrorCode = apiVersion <= 5 && errorCode === kafkaStorageError
    ? notLeaderOrFollower
    : errorCode;
  return {
    response: {
      partitionIndex: requested.partitionIndex,
      errorCode: responseErrorCode,
      highWatermark: 0n,
      lastStableOffset: -1n,
      logStartOffset: -1n,
      abortedTransactions: null,
      preferredReadReplica: -1,
      records: null,
      ...(includeCurrentLeader && metadata
        ? { currentLeader: { leaderId: metadata.leaderId, leaderEpoch: metadata.leaderEpoch } }
        : {}),
    },
    bytes: 0,
    shouldRespondImmediately: true,
    hasLeaderEndpoint: includeCurrentLeader && metadata !== undefined && metadata.leaderId >= 0,
  };
}

async function fetchPartitionOutcome(
  processing: KafkaFetchPartitionProcessing,
): Promise<KafkaFetchPartitionOutcome> {
  const { context, apiVersion, request, replicaFetch, logManager, topicName, metadata, partitionLog, requested } = processing;
  const partitionErrorCode = fetchPartitionErrorCode(processing);
  if (partitionErrorCode !== 0) {
    return failedFetchPartition(processing, partitionErrorCode);
  }
  if (topicName === null || metadata === undefined || partitionLog === undefined) {
    return failedFetchPartition(processing, unknownTopicOrPartition);
  }
  if (replicaFetch && (!metadata.replicas.includes(request.replicaId) || request.replicaId === context.nodeId())) {
    return {
      response: {
        partitionIndex: requested.partitionIndex,
        errorCode: notLeaderOrFollower,
        highWatermark: partitionLog.highWatermark,
        lastStableOffset: partitionLog.lastStableOffset,
        logStartOffset: partitionLog.logStartOffset,
        abortedTransactions: null,
        preferredReadReplica: -1,
        records: null,
      },
      bytes: 0,
      shouldRespondImmediately: true,
      hasLeaderEndpoint: false,
    };
  }
  if (requested.fetchOffset > partitionLog.logEndOffset || requested.fetchOffset < partitionLog.logStartOffset) {
    return {
      response: {
        partitionIndex: requested.partitionIndex,
        errorCode: offsetOutOfRange,
        highWatermark: partitionLog.highWatermark,
        lastStableOffset: partitionLog.lastStableOffset,
        logStartOffset: partitionLog.logStartOffset,
        abortedTransactions: null,
        preferredReadReplica: -1,
        records: null,
      },
      bytes: 0,
      shouldRespondImmediately: true,
      hasLeaderEndpoint: false,
    };
  }
  const divergingEpoch = apiVersion >= 12 && requested.lastFetchedEpoch >= 0
    ? partitionLog.validateOffsetAndEpoch(requested.fetchOffset, requested.lastFetchedEpoch)
    : undefined;
  if (divergingEpoch) {
    return {
      response: {
        partitionIndex: requested.partitionIndex,
        errorCode: 0,
        highWatermark: partitionLog.highWatermark,
        lastStableOffset: partitionLog.lastStableOffset,
        logStartOffset: partitionLog.logStartOffset,
        abortedTransactions: null,
        preferredReadReplica: -1,
        records: null,
        divergingEpoch,
      },
      bytes: 0,
      shouldRespondImmediately: true,
      hasLeaderEndpoint: false,
    };
  }
  if (replicaFetch) {
    await context.recordFollowerFetch(
      topicName,
      requested.partitionIndex,
      request.replicaId,
      request.replicaEpoch,
      requested.fetchOffset,
      requested.logStartOffset,
      metadata,
      partitionLog,
      logManager,
    );
  }
  const preferredReplica = !replicaFetch && apiVersion >= 11
    ? preferredReadReplica(processing, topicName, metadata)
    : -1;
  if (preferredReplica >= 0) {
    return {
      response: {
        partitionIndex: requested.partitionIndex,
        errorCode: 0,
        highWatermark: partitionLog.highWatermark,
        lastStableOffset: partitionLog.lastStableOffset,
        logStartOffset: partitionLog.logStartOffset,
        abortedTransactions: null,
        preferredReadReplica: preferredReplica,
        records: new Uint8Array(0),
      },
      bytes: 0,
      shouldRespondImmediately: true,
      hasLeaderEndpoint: false,
    };
  }
  let result;
  try {
    result = await fetchPartitionRecords(processing, partitionLog);
  } catch {
    return {
      response: {
        partitionIndex: requested.partitionIndex,
        errorCode: kafkaStorageError,
        highWatermark: partitionLog.highWatermark,
        lastStableOffset: partitionLog.lastStableOffset,
        logStartOffset: partitionLog.logStartOffset,
        abortedTransactions: null,
        preferredReadReplica: -1,
        records: null,
      },
      bytes: 0,
      shouldRespondImmediately: true,
      hasLeaderEndpoint: false,
    };
  }
  if ('response' in result) {
    return result;
  }
  if ('oversizedBatch' in result && result.oversizedBatch) {
    return {
      response: {
        partitionIndex: requested.partitionIndex,
        errorCode: messageTooLarge,
        highWatermark: partitionLog.highWatermark,
        lastStableOffset: partitionLog.lastStableOffset,
        logStartOffset: partitionLog.logStartOffset,
        abortedTransactions: null,
        preferredReadReplica: -1,
        records: null,
      },
      bytes: 0,
      shouldRespondImmediately: true,
      hasLeaderEndpoint: false,
    };
  }
  return {
    response: {
      partitionIndex: requested.partitionIndex,
      errorCode: 0,
      highWatermark: result.highWatermark,
      lastStableOffset: result.lastStableOffset,
      logStartOffset: result.logStartOffset,
      abortedTransactions: result.abortedTransactions,
      preferredReadReplica: -1,
      records: result.records ?? new Uint8Array(0),
    },
    bytes: result.records?.byteLength ?? 0,
    shouldRespondImmediately: false,
    hasLeaderEndpoint: false,
  };
}

function preferredReadReplica(
  processing: KafkaFetchPartitionProcessing,
  topicName: string,
  metadata: KafkaTopicPartitionMetadata,
): number {
  const { context, request, brokerRacks, requested, logManager } = processing;
  const clientRack = request.rackId;
  if (context.nodeId() !== metadata.leaderId || context.replicaSelector() !== 'rack-aware' ||
    clientRack.length === 0) {
    return -1;
  }
  if (brokerRacks.get(metadata.leaderId) === clientRack) {
    return -1;
  }
  return metadata.isr.find((replicaId) => replicaId !== metadata.leaderId &&
    brokerRacks.get(replicaId) === clientRack && context.canServePreferredReadReplica(
      topicName, requested.partitionIndex, replicaId, requested.fetchOffset, metadata, logManager,
    )) ?? -1;
}

async function fetchPartitionRecords(
  processing: KafkaFetchPartitionProcessing,
  partitionLog: KafkaPartitionLog,
): Promise<KafkaFetchPartitionRecordsResult> {
  const { apiVersion, request, replicaFetch, requested, totalBytes, responseDataBytesLimit } = processing;
  const remainingMaxBytes = Math.max(
    0,
    Math.min(request.maxBytes, responseDataBytesLimit) - totalBytes,
  );
  if (totalBytes > 0 && remainingMaxBytes === 0) {
    const abortedTransactions = request.isolationLevel === 1 ? [] : null;
    return {
      records: null,
      highWatermark: partitionLog.highWatermark,
      lastStableOffset: partitionLog.lastStableOffset,
      logStartOffset: partitionLog.logStartOffset,
      abortedTransactions,
    };
  }
  if (requested.fetchOffset < partitionLog.localLogStartOffset) {
    const remote = await processing.logManager.fetchRemotePartition(
      processing.topicName!,
      requested.partitionIndex,
      {
        offset: requested.fetchOffset,
        maxOffset: replicaFetch ? partitionLog.logEndOffset : partitionLog.highWatermark,
        maxBytes: Math.min(requested.maxBytes, remainingMaxBytes),
        allowOversizedFirstBatch: totalBytes === 0,
        isolationLevel: request.isolationLevel,
        maxFirstBatchBytes: responseDataBytesLimit,
        log: partitionLog,
      },
    );
    if (!remote) {
      if (replicaFetch) {
        return {
          response: {
            partitionIndex: requested.partitionIndex,
            errorCode: apiVersion >= 14 ? offsetMovedToTieredStorage : offsetOutOfRange,
            highWatermark: partitionLog.highWatermark,
            lastStableOffset: partitionLog.lastStableOffset,
            logStartOffset: partitionLog.localLogStartOffset,
            abortedTransactions: null,
            preferredReadReplica: -1,
            records: null,
          },
          bytes: 0,
          shouldRespondImmediately: true,
          hasLeaderEndpoint: false,
        };
      }
      throw new KafkaProtocolError('Kafka remote storage is not available for the requested offset');
    }
    if (remote.oversizedBatch || remote.nextOffset < partitionLog.localLogStartOffset) {
      return remote;
    }
    const remoteBytes = remote.records?.byteLength ?? 0;
    const local = await partitionLog.fetch(
      remote.nextOffset,
      Math.max(0, Math.min(requested.maxBytes, remainingMaxBytes) - remoteBytes),
      totalBytes === 0 && remote.records === null,
      request.isolationLevel,
      replicaFetch ? partitionLog.logEndOffset : partitionLog.highWatermark,
      responseDataBytesLimit,
    );
    if (local.oversizedBatch) {
      return local;
    }
    const records = [remote.records, local.records].filter((value): value is Uint8Array => value !== null);
    const abortedTransactions = request.isolationLevel === 1
      ? [...new Map([...(remote.abortedTransactions ?? []), ...(local.abortedTransactions ?? [])]
        .map((transaction) => [
          `${transaction.producerId}:${transaction.firstOffset}:${transaction.markerOffset}`,
          transaction,
        ])).values()].sort((left, right) =>
        compareOrderedScalars(left.markerOffset, right.markerOffset) ||
        compareOrderedScalars(left.producerId, right.producerId) ||
        compareOrderedScalars(left.firstOffset, right.firstOffset))
      : null;
    return {
      records: records.length === 0 ? null : Buffer.concat(records.map((value) => Buffer.from(value))),
      highWatermark: local.highWatermark,
      lastStableOffset: local.lastStableOffset,
      logStartOffset: local.logStartOffset,
      abortedTransactions,
    };
  }
  return partitionLog.fetch(
    requested.fetchOffset,
    Math.min(requested.maxBytes, remainingMaxBytes),
    totalBytes === 0,
    request.isolationLevel,
    replicaFetch ? partitionLog.logEndOffset : partitionLog.highWatermark,
    responseDataBytesLimit,
  );
}

export async function fetchApiResponse(
  context: KafkaFetchApiHandlerContext,
  body: Uint8Array,
  signal: AbortSignal,
  apiVersion: number,
  principal: string,
  clientHost: string,
  clientId: string | null,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null> {
  const logManager = context.requireLogManager();
  const request = decodeFetchRequest(apiVersion, body);
  if (request.clusterId !== null && request.clusterId !== logManager.clusterId) {
    return encodeFetchResponse(apiVersion, [], { errorCode: rebootstrapRequired });
  }
  if (request.sessionId !== 0) {
    return encodeFetchResponse(apiVersion, [], { errorCode: fetchSessionIdNotFound });
  }
  const replicaFetch = request.replicaId >= 0;
  const brokerMetadata = context.brokerMetadata();
  const brokerRacks = new Map(brokerMetadata.map(({ nodeId, rack }) => [nodeId, rack]));
  const replicaFetchAuthorized = !replicaFetch || context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.clusterAction,
  );
  const responseDataBytesLimit = context.fetchResponseDataBytesLimit();
  const responseReservationBytes = context.fetchResponseReservationBytes();
  const startedAt = Date.now();
  while (true) {
    if (signal.aborted) {
      return null;
    }
    await quotaContext.reserveResponseBytes?.(responseReservationBytes);
    const generation = logManager.dataGeneration;
    const topics: KafkaFetchResponseTopic[] = [];
    let totalBytes = 0;
    let shouldRespondImmediately = false;
    let hasLeaderEndpoint = false;
    const controllerAvailable = context.hasCurrentMetadataLeader();
    for (const topic of request.topics) {
      const topicName = topic.topicId === undefined ? topic.name : logManager.getTopicName(topic.topicId) ?? null;
      const topicLogs = topicName === null ? undefined : logManager.getTopic(topicName);
      const topicMetadata = topicName === null ? [] : logManager.getTopicPartitionMetadata(topicName);
      const partitions: KafkaFetchResponsePartition[] = [];
      for (const requested of topic.partitions) {
        const outcome = await fetchPartitionOutcome({
          context,
          apiVersion,
          request,
          principal,
          clientHost,
          replicaFetch,
          replicaFetchAuthorized,
          controllerAvailable,
          logManager,
          topicName,
          metadata: topicMetadata[requested.partitionIndex],
          partitionLog: topicLogs?.[requested.partitionIndex],
          brokerRacks,
          requested,
          totalBytes,
          responseDataBytesLimit,
        });
        partitions.push(outcome.response);
        totalBytes += outcome.bytes;
        shouldRespondImmediately ||= outcome.shouldRespondImmediately;
        hasLeaderEndpoint ||= outcome.hasLeaderEndpoint;
      }
      topics.push({
        name: topicName,
        ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
        partitions,
      });
    }
    const remainingWaitMs = request.maxWaitMs - (Date.now() - startedAt);
    if (totalBytes >= request.minBytes || remainingWaitMs <= 0 || shouldRespondImmediately) {
      if (!replicaFetch) {
        quotaContext.throttleTimeMs = Math.max(
          quotaContext.throttleTimeMs,
          context.clientQuotaManager.recordConsumerBytes(principal, clientId, totalBytes),
        );
      }
      return encodeFetchResponse(apiVersion, topics, {
        throttleTimeMs: quotaContext.throttleTimeMs,
        ...(apiVersion >= 16 && hasLeaderEndpoint ? { nodeEndpoints: brokerMetadata } : {}),
      });
    }
    const waitStartedAt = performance.now();
    quotaContext.releaseResponseBytes?.(responseReservationBytes);
    topics.length = 0;
    try {
      await logManager.waitForDataAfter(generation, remainingWaitMs, signal);
    } finally {
      quotaContext.awaitedWaitMs += performance.now() - waitStartedAt;
    }
  }
}
