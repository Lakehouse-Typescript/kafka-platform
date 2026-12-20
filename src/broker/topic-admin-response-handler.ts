import { KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../errors.js';
import {
  invalidReplicaAssignment,
  invalidConfig,
  invalidPartitions,
  invalidReplicationFactor,
  invalidRequest,
  invalidTopic,
  kafkaStorageError,
  leaderNotAvailable,
  notController,
  notLeaderOrFollower,
  offsetOutOfRange,
  policyViolation,
  requestTimedOut,
  throttlingQuotaExceeded,
  topicAuthorizationFailed,
  topicAlreadyExists,
  unknownTopicId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import {
  decodeCreatePartitionsRequest,
  decodeCreateTopicsRequest,
  decodeDeleteTopicsRequest,
  decodeDeleteRecordsRequest,
  encodeCreatePartitionsResponse,
  encodeCreateTopicsResponse,
  encodeDeleteTopicsResponse,
  encodeDeleteRecordsResponse,
  type KafkaCreateTopicsTopic,
  type KafkaDeleteTopicsEntry,
} from './protocol.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { validateRemoteStorageTopicConfig, validateTopicConfigs } from './config-api-handler.js';
import { isKafkaTopicName } from '../utils/topic-name.js';
import { maxPartitionsPerRequest } from './resource-limits.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type {
  KafkaLogManager,
  KafkaTopicDeletionResult,
  KafkaTopicPartitionMetadata,
} from '../storage/log-manager.js';
import type { KafkaRaftController } from '../raft/controller.js';
import type { KafkaClientQuotaManager } from './client-quota-manager.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';

interface KafkaTopicAdminResponseHandlerContext {
  readonly clusterResourceName: string;
  readonly defaultPartitions: () => number;
  readonly defaultReplicationFactor: () => number;
  readonly brokers: () => readonly { readonly nodeId: number }[];
  readonly nodeId: () => number;
  readonly isValidTopicName: (name: string) => boolean;
  readonly isInternalTopic: (name: string) => boolean;
  readonly clientQuotaManager: KafkaClientQuotaManager;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireController: () => KafkaRaftController;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly logStartOffsetLowWatermark: (
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ) => bigint;
  readonly waitForLogStartOffset: (
    topic: string,
    partition: number,
    offset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    deadline: number,
    signal: AbortSignal,
  ) => Promise<boolean>;
}

interface TopicCreationPlan {
  readonly topicId?: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly partitionCount: number;
  readonly replicationFactor: number;
  readonly assignments?: readonly (readonly number[])[];
  readonly topicConfigs: Map<string, string>;
}

interface TopicCreationResult {
  readonly topicId?: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

interface DeleteTopicPlan extends TopicCreationResult {
  readonly name: string | null;
  readonly duplicateKey?: string;
  readonly expectedTopicId?: string;
}

const zeroTopicId = Buffer.alloc(16).toString('base64url');

export class KafkaTopicAdminResponseHandler {
  constructor(private readonly context: KafkaTopicAdminResponseHandlerContext) {}

  private get clusterResourceName(): string {
    return this.context.clusterResourceName;
  }

  private get defaultPartitions(): number {
    return this.context.defaultPartitions();
  }

  private get defaultReplicationFactor(): number {
    return this.context.defaultReplicationFactor();
  }

  private get brokers(): readonly { readonly nodeId: number }[] {
    return this.context.brokers();
  }

  private get nodeId(): number {
    return this.context.nodeId();
  }

  private isValidTopicName(name: string): boolean {
    return this.context.isValidTopicName(name);
  }

  private isInternalTopic(name: string): boolean {
    return this.context.isInternalTopic(name);
  }

  private get clientQuotaManager(): KafkaClientQuotaManager {
    return this.context.clientQuotaManager;
  }

  private requireLogManager(): KafkaLogManager {
    return this.context.requireLogManager();
  }

  private requireController(): KafkaRaftController {
    return this.context.requireController();
  }

  private isAuthorized(
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ): boolean {
    return this.context.isAuthorized(principal, clientHost, resourceType, resourceName, operation);
  }

  private logStartOffsetLowWatermark(
    topic: string,
    partition: number,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
  ): bigint {
    return this.context.logStartOffsetLowWatermark(topic, partition, metadata, partitionLog, logManager);
  }

  private waitForLogStartOffset(
    topic: string,
    partition: number,
    offset: bigint,
    metadata: KafkaTopicPartitionMetadata,
    partitionLog: KafkaPartitionLog,
    logManager: KafkaLogManager,
    deadline: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    return this.context.waitForLogStartOffset(
      topic,
      partition,
      offset,
      metadata,
      partitionLog,
      logManager,
      deadline,
      signal,
    );
  }

  async createTopicsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const request = decodeCreateTopicsRequest(apiVersion, body);
    if (!this.requireController().isLeader) {
      return encodeCreateTopicsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        errorCode: notController,
        errorMessage: 'This node is not the active Kafka controller.',
        numPartitions: topic.numPartitions,
        replicationFactor: topic.replicationFactor,
      })));
    }
    const requestedPartitions = requestedTopicPartitionCount(request.topics, this.defaultPartitions);
    if (requestedPartitions > maxPartitionsPerRequest) {
      return encodeCreateTopicsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        errorCode: policyViolation,
        errorMessage: 'The request exceeds the maximum of 10,000 total partitions.',
        numPartitions: topic.numPartitions,
        replicationFactor: topic.replicationFactor,
      })), quotaContext.throttleTimeMs);
    }
    const deadline = Date.now() + request.timeoutMs;
    const topics = [];
    const seenNames = new Set<string>();
    const brokers = this.brokers;
    for (const topic of request.topics) {
      const canCreateTopic = this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        this.clusterResourceName,
        kafkaAclOperations.create,
      ) || this.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.name,
        kafkaAclOperations.create,
      );
      const plan = planTopicCreation(
        topic,
        seenNames,
        canCreateTopic,
        isKafkaTopicName(topic.name),
        logManager.getTopic(topic.name) !== undefined,
        this.defaultPartitions,
        this.defaultReplicationFactor,
        brokers,
        logManager.remoteLogStorageProvider !== undefined,
        logManager.getTopicDefaultConfigValues(topic.name),
      );
      const result = plan.errorCode === 0 && !request.validateOnly
        ? await this.applyTopicCreation(topic, plan, apiVersion, principal, clientId, deadline, quotaContext)
        : plan;
      const response = {
        name: topic.name,
        ...(result.topicId === undefined ? {} : { topicId: result.topicId }),
        errorCode: result.errorCode,
        errorMessage: result.errorMessage,
        numPartitions: plan.partitionCount,
        replicationFactor: plan.replicationFactor,
      };
      if (apiVersion < 5 || result.errorCode !== 0) {
        topics.push(response);
        continue;
      }
      if (!this.isAuthorized(
        principal, clientHost, kafkaAclResourceTypes.topic, topic.name, kafkaAclOperations.describeConfigs,
      )) {
        topics.push({
          ...response,
          numPartitions: -1,
          replicationFactor: -1,
          topicConfigErrorCode: topicAuthorizationFailed,
        });
        continue;
      }
      const configs = new Map(logManager.getTopicDefaultConfigValues(topic.name));
      for (const [name, value] of plan.topicConfigs) {
        configs.set(name, value);
      }
      topics.push({
        ...response,
        configs: [...configs].sort(([left], [right]) => Number(left > right) - Number(left < right))
          .map(([name, value]) => ({
            name,
            value,
            readOnly: false,
            configSource: plan.topicConfigs.has(name) ? 1 : logManager.getTopicConfigSource(topic.name, name),
            isSensitive: false,
          })),
      });
    }
    return encodeCreateTopicsResponse(apiVersion, topics, quotaContext.throttleTimeMs);
  }

  private async applyTopicCreation(
    topic: KafkaCreateTopicsTopic,
    plan: TopicCreationPlan,
    apiVersion: number,
    principal: string,
    clientId: string | null,
    deadline: number,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<TopicCreationResult> {
    const quotaResult = this.clientQuotaManager.recordControllerMutation(
      principal,
      clientId,
      plan.partitionCount,
      apiVersion >= 6,
    );
    quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
    if (quotaResult.exceeded) {
      return {
        errorCode: throttlingQuotaExceeded,
        errorMessage: 'The controller mutation quota has been exceeded.',
      };
    }
    try {
      const result = await this.requireLogManager().createTopicIfAbsent(
        topic.name,
        plan.partitionCount,
        Math.max(0, deadline - Date.now()),
        plan.replicationFactor,
        plan.assignments,
        plan.topicConfigs,
      );
      if (!result.committed) {
        return {
          errorCode: requestTimedOut,
          errorMessage: `Timed out waiting for metadata for topic '${topic.name}' to commit.`,
        };
      }
      if (!result.created) {
        return { errorCode: topicAlreadyExists, errorMessage: `Topic '${topic.name}' already exists.` };
      }
      const topicId = this.requireLogManager().getTopicId(topic.name);
      return {
        ...(topicId === undefined ? {} : { topicId }),
        errorCode: 0,
        errorMessage: null,
      };
    } catch (cause) {
      if (cause instanceof KafkaMetadataCommitTimeoutError) {
        return {
          errorCode: requestTimedOut,
          errorMessage: `Timed out waiting for metadata for topic '${topic.name}' to commit.`,
        };
      }
      if (cause instanceof KafkaProtocolError && cause.message.includes('topic name')) {
        return { errorCode: invalidTopic, errorMessage: cause.message };
      }
      return {
        errorCode: kafkaStorageError,
        errorMessage: cause instanceof Error ? cause.message : 'Kafka topic creation failed.',
      };
    }
  }

  async deleteTopicsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const request = decodeDeleteTopicsRequest(apiVersion, body);
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeDeleteTopicsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        ...(topic.topicId ? { topicId: topic.topicId } : {}),
        errorCode: notController,
        errorMessage: 'This node is not the active Kafka controller.',
      })));
    }
    const deadline = Date.now() + request.timeoutMs;
    const seen = new Set<string>();
    const results = [];
    for (const topic of request.topics) {
      const plan = this.prepareDeleteTopic(topic, apiVersion, seen, principal, clientHost, logManager);
      const result = plan.errorCode === 0
        ? await this.applyDeleteTopic(topic, plan, apiVersion, principal, clientId, deadline, quotaContext, logManager)
        : plan;
      results.push({
        name: plan.name,
        ...(topic.topicId ? { topicId: topic.topicId } : {}),
        errorCode: result.errorCode,
        errorMessage: result.errorMessage,
      });
    }
    return encodeDeleteTopicsResponse(apiVersion, results, quotaContext.throttleTimeMs);
  }

  private prepareDeleteTopic(
    topic: KafkaDeleteTopicsEntry,
    apiVersion: number,
    seen: Set<string>,
    principal: string,
    clientHost: string,
    logManager: KafkaLogManager,
  ): DeleteTopicPlan {
    const identity = resolveDeleteTopicIdentity(topic, apiVersion, logManager, (name) => this.isValidTopicName(name));
    if (identity.errorCode !== 0) {
      return identity;
    }
    if (identity.duplicateKey !== undefined && seen.has(identity.duplicateKey)) {
      return { ...identity, errorCode: invalidRequest, errorMessage: 'A topic appears more than once in this request.' };
    }
    if (identity.duplicateKey !== undefined) {
      seen.add(identity.duplicateKey);
    }
    if (identity.name !== null && !this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      identity.name,
      kafkaAclOperations.delete,
    )) {
      return {
        ...identity,
        errorCode: topicAuthorizationFailed,
        errorMessage: `The authenticated principal is not authorized to delete topic '${identity.name}'.`,
      };
    }
    if (identity.name !== null && identity.expectedTopicId !== undefined &&
      logManager.getTopicId(identity.name) !== identity.expectedTopicId) {
      return {
        ...identity,
        errorCode: unknownTopicId,
        errorMessage: `Topic ID '${topic.topicId ?? ''}' does not identify topic '${identity.name}'.`,
      };
    }
    return identity;
  }

  private async applyDeleteTopic(
    topic: KafkaDeleteTopicsEntry,
    plan: DeleteTopicPlan,
    apiVersion: number,
    principal: string,
    clientId: string | null,
    deadline: number,
    quotaContext: KafkaRequestQuotaContext,
    logManager: KafkaLogManager,
  ): Promise<TopicCreationResult> {
    const partitionCount = logManager.getTopicPartitionMetadata(plan.name ?? '').length;
    if (partitionCount > 0) {
      const quotaResult = this.clientQuotaManager.recordControllerMutation(
        principal,
        clientId,
        partitionCount,
        apiVersion >= 5,
      );
      quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
      if (quotaResult.exceeded) {
        return { errorCode: throttlingQuotaExceeded, errorMessage: 'The controller mutation quota has been exceeded.' };
      }
    }
    try {
      const result = await logManager.deleteTopic(
        plan.name,
        Math.max(0, deadline - Date.now()),
        plan.expectedTopicId,
      );
      return mapDeleteTopicResult(result, plan.name, topic.topicId);
    } catch (cause) {
      if (cause instanceof KafkaProtocolError && cause.message.includes('topic name')) {
        return { errorCode: invalidTopic, errorMessage: cause.message };
      }
      return {
        errorCode: kafkaStorageError,
        errorMessage: cause instanceof Error ? cause.message : 'Kafka topic deletion failed.',
      };
    }
  }

  async deleteRecordsResponse(
    apiVersion: number,
    body: Uint8Array,
    signal: AbortSignal,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array | null> {
    const logManager = this.requireLogManager();
    const request = decodeDeleteRecordsRequest(apiVersion, body);
    const deadline = Date.now() + request.timeoutMs;
    const topics = await Promise.all(request.topics.map(async (topic) => ({
      name: topic.name,
      partitions: await Promise.all(topic.partitions.map(async (requested) => {
        const metadata = logManager.getTopicPartitionMetadata(topic.name)[requested.partition];
        const partitionLog = logManager.getTopic(topic.name)?.[requested.partition];
        if (!this.isValidTopicName(topic.name) || this.isInternalTopic(topic.name)) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: invalidTopic };
        }
        if (!this.isAuthorized(
          principal,
          clientHost,
          kafkaAclResourceTypes.topic,
          topic.name,
          kafkaAclOperations.delete,
        )) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: topicAuthorizationFailed };
        }
        if (!metadata || !partitionLog) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: unknownTopicOrPartition };
        }
        if (metadata.leaderId < 0) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: leaderNotAvailable };
        }
        if (metadata.leaderId !== this.nodeId) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: notLeaderOrFollower };
        }
        const offset = requested.offset === -1n ? partitionLog.highWatermark : requested.offset;
        if (offset > partitionLog.highWatermark) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: offsetOutOfRange };
        }
        const targetOffset = offset > partitionLog.logStartOffset ? offset : partitionLog.logStartOffset;
        try {
          await partitionLog.advanceLogStartOffset(targetOffset);
        } catch {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: kafkaStorageError };
        }
        logManager.notifyRecordsAppended();
        const replicated = await this.waitForLogStartOffset(
          topic.name,
          requested.partition,
          offset,
          metadata,
          partitionLog,
          logManager,
          deadline,
          signal,
        );
        if (signal.aborted) {
          return { partition: requested.partition, lowWatermark: -1n, errorCode: requestTimedOut };
        }
        const currentMetadata = logManager.getTopicPartitionMetadata(topic.name)[requested.partition] ?? metadata;
        return {
          partition: requested.partition,
          lowWatermark: this.logStartOffsetLowWatermark(
            topic.name,
            requested.partition,
            currentMetadata,
            partitionLog,
            logManager,
          ),
          errorCode: replicated ? 0 : requestTimedOut,
        };
      })),
    })));
    if (signal.aborted) {
      return null;
    }
    return encodeDeleteRecordsResponse(apiVersion, topics);
  }

  async createPartitionsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    clientId: string | null,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array> {
    const logManager = this.requireLogManager();
    const request = decodeCreatePartitionsRequest(apiVersion, body);
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeCreatePartitionsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        errorCode: notController,
        errorMessage: 'This node is not the active Kafka controller.',
      })));
    }

    const totalAdditionalPartitions = countAdditionalPartitions(request.topics, logManager);
    if (totalAdditionalPartitions > maxPartitionsPerRequest) {
      return encodeCreatePartitionsResponse(apiVersion, request.topics.map((topic) => ({
        name: topic.name,
        errorCode: policyViolation,
        errorMessage: 'The request exceeds the maximum of 10,000 additional partitions.',
      })));
    }

    const deadline = Date.now() + request.timeoutMs;
    const seenNames = new Set<string>();
    const topics = [];
    for (const topic of request.topics) {
      const plan = this.prepareCreatePartitionsTopic(topic, seenNames, principal, clientHost, logManager);
      const result = plan.errorCode === 0
        ? await this.applyCreatePartitionsTopic(
          topic, plan.currentCount, request.validateOnly, apiVersion, principal, clientId,
          deadline, quotaContext, logManager,
        )
        : plan;
      topics.push({ name: topic.name, errorCode: result.errorCode, errorMessage: result.errorMessage });
    }
    return encodeCreatePartitionsResponse(apiVersion, topics, quotaContext.throttleTimeMs);
  }

  private prepareCreatePartitionsTopic(
    topic: ReturnType<typeof decodeCreatePartitionsRequest>['topics'][number],
    seenNames: Set<string>,
    principal: string,
    clientHost: string,
    logManager: KafkaLogManager,
  ): CreatePartitionsPlan {
    if (!this.isValidTopicName(topic.name)) {
      return { currentCount: 0, errorCode: invalidTopic, errorMessage: `Topic name '${topic.name}' is invalid.` };
    }
    if (seenNames.has(topic.name)) {
      return {
        currentCount: 0,
        errorCode: invalidRequest,
        errorMessage: `Topic '${topic.name}' appears more than once in this request.`,
      };
    }
    if (!this.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      topic.name,
      kafkaAclOperations.alter,
    )) {
      return {
        currentCount: 0,
        errorCode: topicAuthorizationFailed,
        errorMessage: `The authenticated principal is not authorized to alter topic '${topic.name}'.`,
      };
    }
    seenNames.add(topic.name);
    const currentCount = logManager.getTopicPartitionMetadata(topic.name).length;
    if (currentCount === 0) {
      return { currentCount, errorCode: unknownTopicOrPartition, errorMessage: `Topic '${topic.name}' does not exist.` };
    }
    if (!Number.isSafeInteger(topic.count) || topic.count < 1 || topic.count > 0x7fff_ffff ||
      topic.count <= currentCount) {
      return {
        currentCount,
        errorCode: invalidPartitions,
        errorMessage: `The requested partition count must increase the current count of ${currentCount}.`,
      };
    }
    if (topic.assignments !== null && topic.assignments.length !== topic.count - currentCount) {
      return {
        currentCount,
        errorCode: invalidReplicaAssignment,
        errorMessage: `Partition assignments must specify ${topic.count - currentCount} additional partitions.`,
      };
    }
    return { currentCount, errorCode: 0, errorMessage: null };
  }

  private async applyCreatePartitionsTopic(
    topic: ReturnType<typeof decodeCreatePartitionsRequest>['topics'][number],
    currentCount: number,
    validateOnly: boolean,
    apiVersion: number,
    principal: string,
    clientId: string | null,
    deadline: number,
    quotaContext: KafkaRequestQuotaContext,
    logManager: KafkaLogManager,
  ): Promise<TopicCreationResult> {
    const quotaResult = validateOnly
      ? { exceeded: false, throttleTimeMs: 0 }
      : this.clientQuotaManager.recordControllerMutation(
        principal, clientId, topic.count - currentCount, apiVersion >= 3,
      );
    quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
    if (quotaResult.exceeded) {
      return { errorCode: throttlingQuotaExceeded, errorMessage: 'The controller mutation quota has been exceeded.' };
    }
    try {
      const result = await logManager.createPartitions(
        topic.name,
        topic.count,
        Math.max(0, deadline - Date.now()),
        topic.assignments?.map((assignment) => assignment.brokerIds) ?? null,
        validateOnly,
      );
      return mapCreatePartitionsResult(result, topic.name);
    } catch (cause) {
      if (cause instanceof KafkaProtocolError && cause.message.includes('topic name')) {
        return { errorCode: invalidTopic, errorMessage: cause.message };
      }
      return {
        errorCode: kafkaStorageError,
        errorMessage: cause instanceof Error ? cause.message : 'Kafka partition creation failed.',
      };
    }
  }

}

interface CreatePartitionsPlan {
  readonly currentCount: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

function requestedTopicPartitionCount(
  topics: readonly KafkaCreateTopicsTopic[],
  defaultPartitions: number,
): number {
  let total = 0;
  for (const topic of topics) {
    let partitionCount = topic.numPartitions;
    if (topic.assignments.length > 0) {
      partitionCount = topic.assignments.length;
    } else if (topic.numPartitions === -1) {
      partitionCount = defaultPartitions;
    }
    if (!Number.isSafeInteger(partitionCount) || partitionCount < 1) {
      continue;
    }
    total = Math.min(maxPartitionsPerRequest + 1, total + partitionCount);
  }
  return total;
}

function countAdditionalPartitions(
  topics: ReturnType<typeof decodeCreatePartitionsRequest>['topics'],
  logManager: KafkaLogManager,
): number {
  let total = 0;
  for (const topic of topics) {
    const currentCount = logManager.getTopicPartitionMetadata(topic.name).length;
    if (currentCount > 0 && topic.count > currentCount) {
      total += topic.count - currentCount;
    }
  }
  return total;
}

function mapCreatePartitionsResult(
  result: Awaited<ReturnType<KafkaLogManager['createPartitions']>>,
  topicName: string,
): TopicCreationResult {
  switch (result.status) {
    case 'missing':
      return { errorCode: unknownTopicOrPartition, errorMessage: `Topic '${topicName}' does not exist.` };
    case 'invalid-count':
      return {
        errorCode: invalidPartitions,
        errorMessage: `The requested partition count must increase the current count of ${result.currentCount}.`,
      };
    case 'invalid-assignment':
      return { errorCode: invalidReplicaAssignment, errorMessage: result.message };
    case 'too-many':
      return {
        errorCode: policyViolation,
        errorMessage: 'The request exceeds the maximum of 10,000 additional partitions.',
      };
    case 'timeout':
      return {
        errorCode: requestTimedOut,
        errorMessage: `Timed out waiting for partitions for topic '${topicName}' to commit.`,
      };
    case 'expanded':
    case 'validated':
      return { errorCode: 0, errorMessage: null };
  }
}

function resolveDeleteTopicIdentity(
  topic: KafkaDeleteTopicsEntry,
  apiVersion: number,
  logManager: KafkaLogManager,
  isValidTopicName: (name: string) => boolean,
): DeleteTopicPlan {
  let name = topic.name;
  let duplicateKey: string | undefined;
  let expectedTopicId: string | undefined;
  if (apiVersion >= 6) {
    if (!topic.topicId || topic.topicId === zeroTopicId) {
      if (name === null) {
        return {
          name,
          errorCode: invalidRequest,
          errorMessage: 'A topic name or non-zero topic ID is required in DeleteTopics v6.',
        };
      }
      if (!isValidTopicName(name)) {
        return { name, errorCode: invalidTopic, errorMessage: 'The topic name is invalid.' };
      }
      duplicateKey = name;
    } else {
      expectedTopicId = topic.topicId;
      duplicateKey = topic.topicId;
      name = logManager.getTopicName(topic.topicId) ?? name;
    }
  } else {
    if (name === null || !isValidTopicName(name)) {
      return { name, errorCode: invalidTopic, errorMessage: 'The topic name is invalid.' };
    }
    duplicateKey = name;
  }
  return {
    name,
    ...(duplicateKey === undefined ? {} : { duplicateKey }),
    ...(expectedTopicId === undefined ? {} : { expectedTopicId }),
    errorCode: 0,
    errorMessage: null,
  };
}

function mapDeleteTopicResult(
  result: KafkaTopicDeletionResult,
  name: string | null,
  topicId: string | undefined,
): TopicCreationResult {
  switch (result.status) {
    case 'missing':
      return { errorCode: unknownTopicOrPartition, errorMessage: `Topic '${name ?? ''}' does not exist.` };
    case 'unknown-topic-id':
      return { errorCode: unknownTopicId, errorMessage: `Topic ID '${topicId ?? ''}' does not exist.` };
    case 'timeout':
      return { errorCode: requestTimedOut, errorMessage: `Timed out waiting for topic '${name ?? ''}' to be deleted.` };
    case 'deleted':
      return { errorCode: 0, errorMessage: null };
  }
}

function planTopicCreation(
  topic: KafkaCreateTopicsTopic,
  seenNames: Set<string>,
  canCreateTopic: boolean,
  validTopicName: boolean,
  topicExists: boolean,
  defaultPartitions: number,
  defaultReplicationFactor: number,
  brokers: readonly { readonly nodeId: number }[],
  remoteStorageAvailable: boolean,
  defaultTopicConfigs: ReadonlyMap<string, string>,
): TopicCreationPlan {
  const configResult = validateTopicConfigs(topic.configs);
  const effectiveTopicConfigs = new Map(defaultTopicConfigs);
  for (const [name, value] of configResult.values) {
    effectiveTopicConfigs.set(name, value);
  }
  const remoteStorageConfigError = configResult.error
    ? null
    : validateRemoteStorageTopicConfig(effectiveTopicConfigs, remoteStorageAvailable);
  const identityFailure = getTopicCreationIdentityFailure(
    topic,
    seenNames,
    canCreateTopic,
    validTopicName,
    topicExists,
    configResult.error ?? remoteStorageConfigError,
  );
  seenNames.add(topic.name);
  if (identityFailure) {
    return {
      ...identityFailure,
      partitionCount: -1,
      replicationFactor: -1,
      topicConfigs: new Map(),
    };
  }
  const layout = resolveTopicCreationLayout(topic, defaultPartitions, defaultReplicationFactor, brokers);
  return {
    errorCode: layout.errorCode ?? 0,
    errorMessage: layout.errorMessage ?? null,
    partitionCount: layout.partitionCount,
    replicationFactor: layout.replicationFactor,
    ...(layout.assignments === undefined ? {} : { assignments: layout.assignments }),
    topicConfigs: configResult.values,
  };
}

function getTopicCreationIdentityFailure(
  topic: KafkaCreateTopicsTopic,
  seenNames: ReadonlySet<string>,
  canCreateTopic: boolean,
  validTopicName: boolean,
  topicExists: boolean,
  configError: string | null,
): Pick<TopicCreationPlan, 'errorCode' | 'errorMessage'> | undefined {
  if (!validTopicName) {
    return { errorCode: invalidTopic, errorMessage: `Topic name '${topic.name}' is invalid.` };
  }
  if (!canCreateTopic) {
    return {
      errorCode: topicAuthorizationFailed,
      errorMessage: `The authenticated principal is not authorized to create topic '${topic.name}'.`,
    };
  }
  if (seenNames.has(topic.name)) {
    return { errorCode: topicAlreadyExists, errorMessage: `Topic '${topic.name}' appears more than once in this request.` };
  }
  if (topicExists) {
    return { errorCode: topicAlreadyExists, errorMessage: `Topic '${topic.name}' already exists.` };
  }
  if (configError) {
    return { errorCode: invalidConfig, errorMessage: configError };
  }
  return undefined;
}

interface TopicCreationLayout {
  readonly partitionCount: number;
  readonly replicationFactor: number;
  readonly assignments?: readonly (readonly number[])[];
  readonly errorCode?: number;
  readonly errorMessage?: string;
}

function resolveTopicCreationLayout(
  topic: KafkaCreateTopicsTopic,
  defaultPartitions: number,
  defaultReplicationFactor: number,
  brokers: readonly { readonly nodeId: number }[],
): TopicCreationLayout {
  if (topic.assignments.length > 0) {
    const partitionCount = topic.assignments.length;
    const replicationFactor = topic.assignments[0]?.brokerIds.length ?? 0;
    const assignments = buildTopicAssignments(topic, partitionCount, replicationFactor, brokers);
    if (assignments === null) {
      return {
        partitionCount,
        replicationFactor,
        errorCode: invalidReplicaAssignment,
        errorMessage: 'Partition assignments must be contiguous and use configured brokers.',
      };
    }
    return {
      partitionCount,
      replicationFactor,
      assignments,
    };
  }
  return resolveDefaultTopicCreationLayout(topic, defaultPartitions, defaultReplicationFactor, brokers.length);
}

function buildTopicAssignments(
  topic: KafkaCreateTopicsTopic,
  partitionCount: number,
  assignmentReplicationFactor: number,
  brokers: readonly { readonly nodeId: number }[],
): readonly (readonly number[])[] | null {
  const assignedPartitions = new Map<number, readonly number[]>();
  for (const assignment of topic.assignments) {
    if (assignedPartitions.has(assignment.partitionIndex) ||
      !isValidTopicAssignment(assignment, partitionCount, assignmentReplicationFactor, brokers)) {
      return null;
    }
    assignedPartitions.set(assignment.partitionIndex, assignment.brokerIds);
  }
  const assignments: (readonly number[])[] = [];
  for (let partition = 0; partition < partitionCount; partition += 1) {
    const brokers = assignedPartitions.get(partition);
    if (!brokers) {
      return null;
    }
    assignments.push(brokers);
  }
  if ((topic.replicationFactor !== -1 && topic.replicationFactor !== assignmentReplicationFactor) ||
    (topic.numPartitions !== -1 && topic.numPartitions !== partitionCount)) {
    return null;
  }
  return assignments;
}

function isValidTopicAssignment(
  assignment: KafkaCreateTopicsTopic['assignments'][number],
  partitionCount: number,
  replicationFactor: number,
  brokers: readonly { readonly nodeId: number }[],
): boolean {
  return Number.isSafeInteger(assignment.partitionIndex) && assignment.partitionIndex >= 0 &&
    assignment.partitionIndex < partitionCount && assignment.brokerIds.length === replicationFactor &&
    replicationFactor >= 1 && replicationFactor <= brokers.length &&
    new Set(assignment.brokerIds).size === assignment.brokerIds.length &&
    assignment.brokerIds.every((brokerId) => brokers.some((broker) => broker.nodeId === brokerId));
}

function resolveDefaultTopicCreationLayout(
  topic: KafkaCreateTopicsTopic,
  defaultPartitions: number,
  defaultReplicationFactor: number,
  brokerCount: number,
): TopicCreationLayout {
  const partitionCount = topic.numPartitions === -1 ? defaultPartitions : topic.numPartitions;
  const replicationFactor = topic.replicationFactor === -1 ? defaultReplicationFactor : topic.replicationFactor;
  let errorCode: number | undefined;
  let errorMessage: string | undefined;
  if (!Number.isSafeInteger(partitionCount) || partitionCount < 1 || partitionCount > 0x7fff_ffff) {
    errorCode = invalidPartitions;
    errorMessage = 'Topic partition count must be a positive INT32.';
  }
  if (replicationFactor < 1 || replicationFactor > brokerCount) {
    errorCode = invalidReplicationFactor;
    errorMessage = 'Topic replication factor must fit the configured broker set.';
  }
  return {
    partitionCount,
    replicationFactor,
    ...(errorCode === undefined ? {} : { errorCode }),
    ...(errorMessage === undefined ? {} : { errorMessage }),
  };
}
