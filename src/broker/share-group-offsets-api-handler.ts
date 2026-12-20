import {
  coordinatorNotAvailable,
  groupAuthorizationFailed,
  invalidGroupId,
  kafkaErrorMessage,
  kafkaStorageError,
  leaderNotAvailable,
  topicAuthorizationFailed,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { KafkaTransportError } from '../errors.js';
import {
  decodeAlterShareGroupOffsetsRequest,
  decodeDeleteShareGroupOffsetsRequest,
  encodeAlterShareGroupOffsetsResponse,
  encodeDeleteShareGroupOffsetsResponse,
  type KafkaAlterShareGroupOffsetsRequest,
  type KafkaAlterShareGroupOffsetsResponse,
  type KafkaDeleteShareGroupOffsetsRequest,
  type KafkaDeleteShareGroupOffsetsResponse,
  encodeDescribeShareGroupOffsetsResponse,
  type KafkaDescribeShareGroupOffsetsRequestGroup,
  type KafkaDescribeShareGroupOffsetsResponseGroup,
  type KafkaDescribeShareGroupOffsetsResponsePartition,
  type KafkaDescribeShareGroupOffsetsResponseTopic
} from '../protocol/share-offsets.js';
import {
  decodeListOffsetsResponse,
  encodeListOffsetsRequest,
  listOffsetsEarliestTimestamp,
  listOffsetsLatestTimestamp,
  listOffsetsApiKey,
} from '../protocol/list-offsets.js';
import {
  kafkaAclOperations,
  kafkaAclResourceTypes,
} from './acl-authorizer.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaShareStateSummaryRequest, KafkaShareStateSummaryResponse } from '../protocol/share-state.js';

const latestOffsetRetryMaxAttempts = 5;
const latestOffsetRetryBaseDelayMs = 1_000;
const latestOffsetRetryMaxDelayMs = 30_000;

export interface KafkaShareGroupPartitionOffsetRequest {
  readonly topicName: string;
  readonly partitionIndex: number;
}

export interface KafkaShareGroupPartitionOffsetResult {
  readonly errorCode: number;
  readonly offset: bigint;
}

export interface KafkaShareGroupOffsetsApiContext {
  readonly zeroTopicId: string;
  readonly logManager: KafkaLogManager;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly shareGroupInitializedPartitions: (groupId: string) => readonly {
    readonly topicId: string;
    readonly partitions: readonly number[];
  }[];
  readonly readStateSummary: (
    groupId: string,
    topics: KafkaShareStateSummaryRequest['topics'],
  ) => Promise<KafkaShareStateSummaryResponse>;
  readonly latestShareGroupPartitionOffsets: (
    requests: readonly KafkaShareGroupPartitionOffsetRequest[],
    listenerName?: string,
  ) => Promise<ReadonlyMap<string, KafkaShareGroupPartitionOffsetResult>>;
}

export interface KafkaShareGroupOffsetMutationContext {
  readonly zeroTopicId: string;
  readonly requireLogManager: () => KafkaLogManager;
  readonly isAuthorized: KafkaShareGroupOffsetsApiContext['isAuthorized'];
  readonly alterShareGroupOffsets: (
    request: KafkaAlterShareGroupOffsetsRequest,
  ) => Promise<KafkaAlterShareGroupOffsetsResponse>;
  readonly deleteShareGroupOffsets: (
    request: KafkaDeleteShareGroupOffsetsRequest,
  ) => Promise<KafkaDeleteShareGroupOffsetsResponse>;
}

interface DescribeShareGroupOffsetsTopicPlan {
  readonly topicName: string;
  readonly topicId: string;
  readonly partitionIndexes: readonly number[];
  readonly authorized: boolean;
  readonly topicExists: boolean;
  readonly validPartitions: readonly { readonly partitionIndex: number; readonly leaderEpoch: number }[];
  readonly invalidPartitions: ReadonlyMap<number, KafkaDescribeShareGroupOffsetsResponsePartition>;
}

export interface KafkaShareOffsetBroker {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaLatestShareGroupPartitionOffsetsContext {
  readonly zeroTopicId: string;
  readonly nodeId: number;
  readonly logManager: KafkaLogManager;
  readonly brokerAddresses: () => readonly KafkaShareOffsetBroker[];
  readonly forwardBrokerRequest: (
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    broker: KafkaShareOffsetBroker,
  ) => Promise<Uint8Array>;
}

export function shareOffsetIdentityKey(topicId: string, partitionIndex: number): string {
  return topicId + '\u0000' + String(partitionIndex);
}

export async function alterShareGroupOffsetsApiResponse(
  context: KafkaShareGroupOffsetMutationContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const request = decodeAlterShareGroupOffsetsRequest(apiVersion, body);
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.group,
    request.groupId,
    kafkaAclOperations.read,
  )) {
    return encodeAlterShareGroupOffsetsResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: groupAuthorizationFailed,
      errorMessage: 'Group authorization failed.',
      responses: [],
    });
  }

  const logManager = context.requireLogManager();
  const mergedResponses = new Map<string, {
    readonly topicName: string;
    readonly topicId: string;
    readonly partitions: KafkaAlterShareGroupOffsetsResponse['responses'][number]['partitions'][number][];
  }>();
  const appendResponse = (topic: KafkaAlterShareGroupOffsetsResponse['responses'][number]): void => {
    const existing = mergedResponses.get(topic.topicName);
    if (existing) {
      existing.partitions.push(...topic.partitions);
      return;
    }
    mergedResponses.set(topic.topicName, {
      topicName: topic.topicName,
      topicId: topic.topicId,
      partitions: [...topic.partitions],
    });
  };
  const authorizedTopics = [] as typeof request.topics[number][];
  for (const topic of request.topics) {
    const topicId = logManager.getTopicId(topic.topicName) ?? context.zeroTopicId;
    let topicErrorCode = unknownTopicOrPartition;
    if (!context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      topic.topicName,
      kafkaAclOperations.read,
    )) {
      topicErrorCode = topicAuthorizationFailed;
    } else if (topicId !== context.zeroTopicId) {
      topicErrorCode = 0;
    }
    if (topicErrorCode !== 0) {
      appendResponse({
        topicName: topic.topicName,
        topicId,
        partitions: topic.partitions.map((partition) => ({
          partitionIndex: partition.partitionIndex,
          errorCode: topicErrorCode,
          errorMessage: kafkaErrorMessage(topicErrorCode),
        })),
      });
    } else {
      authorizedTopics.push(topic);
    }
  }

  const response = await context.alterShareGroupOffsets({
    groupId: request.groupId,
    topics: authorizedTopics,
  });
  if (response.errorCode !== 0) {
    return encodeAlterShareGroupOffsetsResponse(apiVersion, {
      ...response,
      errorMessage: response.errorMessage ?? kafkaErrorMessage(response.errorCode),
      responses: [],
    });
  }
  const coordinatorResponses = new Set(response.responses.map((topic) => topic.topicName));
  for (const topic of response.responses) {
    appendResponse(topic);
  }
  for (const topic of authorizedTopics) {
    if (coordinatorResponses.has(topic.topicName)) {
      continue;
    }
    appendResponse({
      topicName: topic.topicName,
      topicId: logManager.getTopicId(topic.topicName) ?? context.zeroTopicId,
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partitionIndex,
        errorCode: coordinatorNotAvailable,
        errorMessage: null,
      })),
    });
  }
  return encodeAlterShareGroupOffsetsResponse(apiVersion, { ...response, responses: [...mergedResponses.values()] });
}

export async function deleteShareGroupOffsetsApiResponse(
  context: KafkaShareGroupOffsetMutationContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Promise<Uint8Array> {
  const request = decodeDeleteShareGroupOffsetsRequest(apiVersion, body);
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.group,
    request.groupId,
    kafkaAclOperations.delete,
  )) {
    return encodeDeleteShareGroupOffsetsResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: groupAuthorizationFailed,
      errorMessage: 'Group authorization failed.',
      responses: [],
    });
  }

  const logManager = context.requireLogManager();
  const unauthorized = new Map<string, KafkaDeleteShareGroupOffsetsResponse['responses'][number]>();
  const authorizedTopics = [] as typeof request.topics[number][];
  for (const topic of request.topics) {
    if (!context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      topic.topicName,
      kafkaAclOperations.read,
    )) {
      unauthorized.set(topic.topicName, {
        topicName: topic.topicName,
        topicId: context.zeroTopicId,
        errorCode: topicAuthorizationFailed,
        errorMessage: kafkaErrorMessage(topicAuthorizationFailed),
      });
    } else {
      authorizedTopics.push(topic);
    }
  }

  const response = await context.deleteShareGroupOffsets({
    groupId: request.groupId,
    topics: authorizedTopics,
  });
  if (response.errorCode !== 0) {
    return encodeDeleteShareGroupOffsetsResponse(apiVersion, {
      ...response,
      errorMessage: response.errorMessage ?? kafkaErrorMessage(response.errorCode),
      responses: [],
    });
  }
  const unauthorizedResponses = request.topics.flatMap((topic) => {
    const topicResponse = unauthorized.get(topic.topicName);
    return topicResponse === undefined ? [] : [topicResponse];
  });
  const coordinatorResponses = new Set(response.responses.map((topic) => topic.topicName));
  const missingResponses = authorizedTopics.filter((topic) => !coordinatorResponses.has(topic.topicName)).map((topic) => ({
      topicName: topic.topicName,
      topicId: logManager.getTopicId(topic.topicName) ?? context.zeroTopicId,
      errorCode: coordinatorNotAvailable,
      errorMessage: null,
  }));
  const responses = [...unauthorizedResponses, ...response.responses, ...missingResponses];
  return encodeDeleteShareGroupOffsetsResponse(apiVersion, { ...response, responses });
}

export async function describeShareGroupOffsetsApiResponse(
  context: KafkaShareGroupOffsetsApiContext,
  apiVersion: number,
  groups: readonly KafkaDescribeShareGroupOffsetsRequestGroup[],
  principal: string,
  clientHost: string,
  listenerName?: string,
): Promise<Uint8Array> {
  const { logManager } = context;
  const responseGroups = await Promise.all(groups.map(async (group): Promise<KafkaDescribeShareGroupOffsetsResponseGroup> => {
    if (group.groupId.length === 0) {
      return {
        groupId: group.groupId,
        topics: [],
        errorCode: invalidGroupId,
        errorMessage: kafkaErrorMessage(invalidGroupId),
      };
    }
    if (!context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.group,
      group.groupId,
      kafkaAclOperations.describe,
    )) {
      return {
        groupId: group.groupId,
        topics: [],
        errorCode: groupAuthorizationFailed,
        errorMessage: null,
      };
    }

    const requestedTopics = group.topics === null
      ? context.shareGroupInitializedPartitions(group.groupId)
        .flatMap((topic) => {
          const topicName = logManager.getTopicName(topic.topicId);
          return topicName === undefined
            ? []
            : [{ topicName, topicId: topic.topicId, partitionIndexes: topic.partitions }];
        })
      : group.topics.map((topic) => ({
        topicName: topic.topicName,
        topicId: logManager.getTopicId(topic.topicName) ?? context.zeroTopicId,
        partitionIndexes: topic.partitions.map((partition) => partition.partitionIndex),
      }));

    const plans: DescribeShareGroupOffsetsTopicPlan[] = requestedTopics.map((topic) => {
      const authorized = context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.topicName,
        kafkaAclOperations.describe,
      );
      const topicExists = topic.topicId !== context.zeroTopicId;
      const metadata = topicExists ? logManager.getTopicPartitionMetadata(topic.topicName) : [];
      const validPartitions: { partitionIndex: number; leaderEpoch: number }[] = [];
      const invalidPartitions = new Map<number, KafkaDescribeShareGroupOffsetsResponsePartition>();
      if (authorized && topicExists) {
        for (const partitionIndex of topic.partitionIndexes) {
          const partitionMetadata = metadata[partitionIndex];
          if (!partitionMetadata || partitionIndex < 0) {
            invalidPartitions.set(partitionIndex, {
              partitionIndex,
              startOffset: -1n,
              leaderEpoch: 0,
              errorCode: unknownTopicOrPartition,
              errorMessage: null,
              ...(apiVersion >= 1 ? { lag: -1n } : {}),
            });
            continue;
          }
          validPartitions.push({ partitionIndex, leaderEpoch: partitionMetadata.leaderEpoch });
        }
      }
      return {
        topicName: topic.topicName,
        topicId: topic.topicId,
        partitionIndexes: topic.partitionIndexes,
        authorized,
        topicExists,
        validPartitions,
        invalidPartitions,
      };
    });

    const summaryTopics = plans.flatMap((plan) => plan.authorized && plan.topicExists && plan.validPartitions.length > 0
      ? [{
        topicId: plan.topicId,
        partitions: plan.validPartitions.map(({ partitionIndex, leaderEpoch }) => ({
          partition: partitionIndex,
          leaderEpoch,
        })),
      }]
      : []);
    const summary = summaryTopics.length === 0
      ? { results: [] }
      : await context.readStateSummary(group.groupId, summaryTopics);
    const summaryByIdentity = new Map<string, KafkaShareStateSummaryResponse['results'][number]['partitions'][number]>();
    for (const topic of summary.results) {
      for (const partition of topic.partitions) {
        summaryByIdentity.set(shareOffsetIdentityKey(topic.topicId, partition.partition), partition);
      }
    }

    const latestOffsetRequests: KafkaShareGroupPartitionOffsetRequest[] = [];
    if (apiVersion >= 1) {
      for (const topic of summary.results) {
        const topicName = logManager.getTopicName(topic.topicId);
        if (!topicName) {
          continue;
        }
        for (const partition of topic.partitions) {
          if (partition.errorCode === 0 && partition.startOffset !== -1n &&
            partition.deliveryCompleteCount !== -1) {
            latestOffsetRequests.push({
              topicName,
              partitionIndex: partition.partition,
            });
          }
        }
      }
    }
    const latestOffsets = apiVersion >= 1
      ? await context.latestShareGroupPartitionOffsets(latestOffsetRequests, listenerName)
      : new Map<string, KafkaShareGroupPartitionOffsetResult>();

    const responseTopics: KafkaDescribeShareGroupOffsetsResponseTopic[] = plans
      .filter((plan) => group.topics !== null || plan.authorized)
      .map((plan) => ({
        topicName: plan.topicName,
        topicId: plan.authorized ? plan.topicId : context.zeroTopicId,
        partitions: plan.partitionIndexes.map((partitionIndex) => describeShareGroupOffsetPartition(
          apiVersion, plan, partitionIndex, summaryByIdentity, latestOffsets,
        )),
      }));
    return { groupId: group.groupId, topics: responseTopics, errorCode: 0, errorMessage: null };
  }));
  return encodeDescribeShareGroupOffsetsResponse(apiVersion, { throttleTimeMs: 0, groups: responseGroups });
}

function describeShareGroupOffsetPartition(
  apiVersion: number,
  plan: DescribeShareGroupOffsetsTopicPlan,
  partitionIndex: number,
  summaryByIdentity: ReadonlyMap<
    string,
    KafkaShareStateSummaryResponse['results'][number]['partitions'][number]
  >,
  latestOffsets: ReadonlyMap<string, KafkaShareGroupPartitionOffsetResult>,
): KafkaDescribeShareGroupOffsetsResponsePartition {
  if (!plan.authorized) {
    return {
      partitionIndex,
      startOffset: -1n,
      leaderEpoch: 0,
      errorCode: topicAuthorizationFailed,
      errorMessage: kafkaErrorMessage(topicAuthorizationFailed),
      ...(apiVersion >= 1 ? { lag: -1n } : {}),
    };
  }
  if (!plan.topicExists) {
    return {
      partitionIndex,
      startOffset: -1n,
      leaderEpoch: 0,
      errorCode: 0,
      errorMessage: null,
      ...(apiVersion >= 1 ? { lag: -1n } : {}),
    };
  }
  const invalid = plan.invalidPartitions.get(partitionIndex);
  if (invalid) {
    return invalid;
  }
  const state = summaryByIdentity.get(shareOffsetIdentityKey(plan.topicId, partitionIndex));
  if (!state) {
    return {
      partitionIndex,
      startOffset: -1n,
      leaderEpoch: 0,
      errorCode: coordinatorNotAvailable,
      errorMessage: null,
      ...(apiVersion >= 1 ? { lag: -1n } : {}),
    };
  }
  if (state.errorCode !== 0) {
    return {
      partitionIndex,
      startOffset: -1n,
      leaderEpoch: 0,
      errorCode: state.errorCode,
      errorMessage: state.errorMessage,
      ...(apiVersion >= 1 ? { lag: -1n } : {}),
    };
  }
  if (apiVersion < 1 || state.startOffset === -1n || state.deliveryCompleteCount === -1) {
    return {
      partitionIndex,
      startOffset: state.startOffset,
      leaderEpoch: state.leaderEpoch,
      errorCode: 0,
      errorMessage: null,
      ...(apiVersion >= 1 ? { lag: -1n } : {}),
    };
  }
  return describeShareGroupOffsetLag(plan, partitionIndex, state, latestOffsets);
}

function describeShareGroupOffsetLag(
  plan: DescribeShareGroupOffsetsTopicPlan,
  partitionIndex: number,
  state: KafkaShareStateSummaryResponse['results'][number]['partitions'][number],
  latestOffsets: ReadonlyMap<string, KafkaShareGroupPartitionOffsetResult>,
): KafkaDescribeShareGroupOffsetsResponsePartition {
  const latest = latestOffsets.get(shareOffsetIdentityKey(plan.topicId, partitionIndex));
  if (!latest || latest.errorCode !== 0) {
    const errorCode = latest?.errorCode ?? coordinatorNotAvailable;
    return {
      partitionIndex,
      startOffset: 0n,
      leaderEpoch: 0,
      errorCode,
      errorMessage: kafkaErrorMessage(errorCode),
      lag: -1n,
    };
  }
  return {
    partitionIndex,
    startOffset: state.startOffset,
    leaderEpoch: state.leaderEpoch,
    errorCode: 0,
    errorMessage: null,
    lag: latest.offset - state.startOffset - BigInt(state.deliveryCompleteCount),
  };
}

export async function latestShareGroupPartitionOffsets(
  context: KafkaLatestShareGroupPartitionOffsetsContext,
  requests: readonly KafkaShareGroupPartitionOffsetRequest[],
  timestamp = listOffsetsLatestTimestamp,
): Promise<Map<string, KafkaShareGroupPartitionOffsetResult>> {
  const { logManager } = context;
  const results = new Map<string, KafkaShareGroupPartitionOffsetResult>();
  const remote = new Map<number, {
    readonly broker: KafkaShareOffsetBroker;
    readonly topics: Map<string, { partitionIndex: number }[]>;
  }>();
  for (const request of requests) {
    const key = shareOffsetIdentityKey(logManager.getTopicId(request.topicName) ?? context.zeroTopicId, request.partitionIndex);
    const metadata = logManager.getTopicPartitionMetadata(request.topicName)[request.partitionIndex];
    if (!metadata) {
      results.set(key, { errorCode: unknownTopicOrPartition, offset: -1n });
      continue;
    }
    if (metadata.leaderId < 0) {
      results.set(key, { errorCode: leaderNotAvailable, offset: -1n });
      continue;
    }
    if (metadata.leaderId === context.nodeId) {
      const log = logManager.getTopic(request.topicName)?.[request.partitionIndex];
      if (!log) {
        results.set(key, { errorCode: kafkaStorageError, offset: -1n });
      } else if (timestamp === listOffsetsLatestTimestamp) {
        results.set(key, { errorCode: 0, offset: log.highWatermark });
      } else if (timestamp === listOffsetsEarliestTimestamp) {
        results.set(key, { errorCode: 0, offset: log.logStartOffset });
      } else {
        const match = await log.findOffsetByTimestamp(timestamp, log.highWatermark);
        results.set(key, { errorCode: 0, offset: match?.offset ?? log.highWatermark });
      }
      continue;
    }
    const broker = context.brokerAddresses().find((candidate) => candidate.nodeId === metadata.leaderId);
    if (!broker) {
      results.set(key, { errorCode: coordinatorNotAvailable, offset: -1n });
      continue;
    }
    let target = remote.get(broker.nodeId);
    if (!target) {
      target = { broker, topics: new Map() };
      remote.set(broker.nodeId, target);
    }
    const partitions = target.topics.get(request.topicName) ?? [];
    partitions.push({ partitionIndex: request.partitionIndex });
    target.topics.set(request.topicName, partitions);
  }
  await Promise.all([...remote.values()].map(async ({ broker, topics }) => {
    const requested = [...topics].flatMap(([topicName, partitions]) => partitions.map((partition) => ({
      topicName,
      partitionIndex: partition.partitionIndex,
    })));
    try {
      const body = encodeListOffsetsRequest(6, {
        replicaId: -1,
        isolationLevel: 0,
        topics: [...topics].map(([name, partitions]) => ({
          name,
          partitions: partitions.map((partition) => ({
            partitionIndex: partition.partitionIndex,
            timestamp,
          })),
        })),
      });
      let responseBody: Uint8Array;
      let retryAttempt = 0;
      while (true) {
        try {
          responseBody = await context.forwardBrokerRequest(listOffsetsApiKey, 6, body, broker);
          break;
        } catch (cause) {
          if (!(cause instanceof KafkaTransportError) || retryAttempt >= latestOffsetRetryMaxAttempts) {
            throw cause;
          }
          const delayMs = Math.min(latestOffsetRetryBaseDelayMs * (2 ** retryAttempt), latestOffsetRetryMaxDelayMs);
          retryAttempt += 1;
          await new Promise<void>((resolve) => setTimeout(resolve, delayMs));
        }
      }
      const response = decodeListOffsetsResponse(6, responseBody);
      for (const topic of response.topics) {
        const topicId = logManager.getTopicId(topic.name) ?? context.zeroTopicId;
        for (const partition of topic.partitions) {
          results.set(shareOffsetIdentityKey(topicId, partition.partitionIndex), {
            errorCode: partition.errorCode,
            offset: partition.offset,
          });
        }
      }
      for (const item of requested) {
        const key = shareOffsetIdentityKey(logManager.getTopicId(item.topicName) ?? context.zeroTopicId, item.partitionIndex);
        if (!results.has(key)) {
          results.set(key, { errorCode: coordinatorNotAvailable, offset: -1n });
        }
      }
    } catch {
      for (const item of requested) {
        results.set(shareOffsetIdentityKey(
          logManager.getTopicId(item.topicName) ?? context.zeroTopicId,
          item.partitionIndex,
        ), { errorCode: coordinatorNotAvailable, offset: -1n });
      }
    }
  }));
  if (timestamp >= 0n) {
    const unmatched = requests.filter((request) => {
      const key = shareOffsetIdentityKey(logManager.getTopicId(request.topicName) ?? context.zeroTopicId, request.partitionIndex);
      const result = results.get(key);
      return result?.errorCode === 0 && result.offset < 0n;
    });
    if (unmatched.length > 0) {
      const latest = await latestShareGroupPartitionOffsets(context, unmatched);
      for (const [key, result] of latest) {
        results.set(key, result);
      }
    }
  }
  return results;
}
