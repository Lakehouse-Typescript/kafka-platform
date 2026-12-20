import { KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../errors.js';
import {
  invalidTopic,
  leaderNotAvailable,
  topicAuthorizationFailed,
  unknownTopicId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import {
  decodeMetadataRequest,
  encodeMetadataResponse,
  type BrokerTopicMetadata,
  type KafkaMetadataRequest,
} from './protocol.js';
import type { KafkaMetadataTopicQuery } from '../protocol/metadata.js';
import type { KafkaRaftController } from '../raft/controller.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { isKafkaTopicName } from '../utils/topic-name.js';

interface KafkaMetadataApiHandlerContext {
  readonly autoCreateTopics: boolean;
  readonly clusterResourceName: string;
  readonly defaultPartitions: number;
  readonly internalTopicNames: ReadonlySet<string>;
  readonly zeroTopicId: string;
  readonly brokerMetadata: () => readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
    readonly rack?: string | null;
  }[];
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly recordControllerMutation: (
    principal: string,
    clientId: string | null,
    partitionMutations: number,
  ) => { readonly throttleTimeMs: number };
  readonly requireController: () => KafkaRaftController;
  readonly requireLogManager: () => KafkaLogManager;
}

export async function metadataApiResponse(
  context: KafkaMetadataApiHandlerContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
  clientId: string | null,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array> {
  const logManager = context.requireLogManager();
  const request = decodeMetadataRequest(apiVersion, body);
  const topicQueries = buildMetadataTopicQueries(context, apiVersion, request, logManager);
  const topics: BrokerTopicMetadata[] = [];
  for (const query of topicQueries) {
    const metadata = await buildMetadataTopic(
      context,
      logManager,
      apiVersion,
      request,
      query,
      principal,
      clientHost,
      clientId,
      quotaContext,
    );
    if (metadata) {
      topics.push(metadata);
    }
  }
  return encodeMetadataResponse(
    apiVersion,
    context.brokerMetadata(),
    topics,
    context.requireController().leaderId,
    logManager.clusterId,
    -0x8000_0000,
    quotaContext.throttleTimeMs,
  );
}

function buildMetadataTopicQueries(
  context: KafkaMetadataApiHandlerContext,
  apiVersion: number,
  request: KafkaMetadataRequest,
  logManager: KafkaLogManager,
): readonly KafkaMetadataTopicQuery[] {
  const requestedTopics = request.topics;
  const nameQueries: readonly KafkaMetadataTopicQuery[] = requestedTopics ??
    logManager.listTopics().map(({ name }) => ({ name }));
  const requestedTopicIds = apiVersion >= 10
    ? [...new Set(nameQueries
      .map(({ topicId }) => topicId)
      .filter((topicId): topicId is string => topicId !== undefined && topicId !== context.zeroTopicId))]
    : [];
  const idLookups = requestedTopicIds.length > 0;
  if (apiVersion < 12 && idLookups) {
    throw new KafkaProtocolError(`Metadata API version ${apiVersion} does not support topic ID lookups`);
  }
  if (requestedTopics !== null && nameQueries.some(({ name }) => name === null) && !idLookups) {
    throw new KafkaProtocolError(`Metadata API version ${apiVersion} requires a topic name for name lookups`);
  }
  return idLookups
    ? requestedTopicIds.map((topicId) => ({ topicId, name: logManager.getTopicName(topicId) ?? null }))
    : (() => {
      const seenNames = new Set<string>();
      return nameQueries.filter((topic): topic is { readonly name: string; readonly topicId?: string } => {
        if (topic.name === null || seenNames.has(topic.name)) {
          return false;
        }
        seenNames.add(topic.name);
        return true;
      });
    })();
}

async function buildMetadataTopic(
  context: KafkaMetadataApiHandlerContext,
  logManager: KafkaLogManager,
  apiVersion: number,
  request: KafkaMetadataRequest,
  query: KafkaMetadataTopicQuery,
  principal: string,
  clientHost: string,
  clientId: string | null,
  quotaContext: KafkaRequestQuotaContext,
): Promise<BrokerTopicMetadata | null> {
  if (query.topicId !== undefined && query.name === null) {
    return { name: null, topicId: query.topicId, errorCode: unknownTopicId, partitions: [] };
  }
  const name = query.name;
  if (name === null) {
    return null;
  }
  if (!isMetadataTopicDescribeAuthorized(context, principal, clientHost, name)) {
    return request.topics === null ? null : {
      name,
      ...(query.topicId === undefined ? {} : { topicId: query.topicId }),
      errorCode: topicAuthorizationFailed,
      partitions: [],
    };
  }
  let topicExists = logManager.getTopicId(name) !== undefined;
  if (!topicExists && !isKafkaTopicName(name)) {
    return {
      name,
      ...(apiVersion >= 10 ? { topicId: context.zeroTopicId } : {}),
      errorCode: invalidTopic,
      partitions: [],
    };
  }
  const shouldAutoCreate = shouldAutoCreateMetadataTopic(context, request, query);
  const canCreateTopic = isMetadataTopicCreateAuthorized(context, principal, clientHost, name);
  if (shouldAutoCreate && !topicExists && !canCreateTopic) {
    return {
      name,
      ...(apiVersion >= 10 ? { topicId: context.zeroTopicId } : {}),
      errorCode: topicAuthorizationFailed,
      partitions: [],
    };
  }
  if (shouldAutoCreate && !topicExists) {
    topicExists = await autoCreateMetadataTopic(
      context, logManager, principal, clientId, quotaContext, name, topicExists,
    );
  }
  return {
    name,
    ...(apiVersion >= 10 ? { topicId: logManager.getTopicId(name) ?? context.zeroTopicId } : {}),
    errorCode: topicExists ? 0 : unknownTopicOrPartition,
    isInternal: context.internalTopicNames.has(name),
    partitions: logManager.getTopicPartitionMetadata(name).map((partition) => ({
      ...partition,
      errorCode: partition.leaderId < 0 ? leaderNotAvailable : 0,
    })),
  };
}

function isMetadataTopicDescribeAuthorized(
  context: KafkaMetadataApiHandlerContext,
  principal: string,
  clientHost: string,
  topicName: string,
): boolean {
  return context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    topicName,
    kafkaAclOperations.describe,
  );
}

function shouldAutoCreateMetadataTopic(
  context: KafkaMetadataApiHandlerContext,
  request: KafkaMetadataRequest,
  query: KafkaMetadataTopicQuery,
): boolean {
  const usesTopicIdLookup = query.topicId !== undefined && query.topicId !== context.zeroTopicId;
  return !usesTopicIdLookup && request.topics !== null && request.allowAutoTopicCreation &&
    context.autoCreateTopics && context.requireController().isLeader;
}

function isMetadataTopicCreateAuthorized(
  context: KafkaMetadataApiHandlerContext,
  principal: string,
  clientHost: string,
  topicName: string,
): boolean {
  return context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.create,
  ) || context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.topic,
    topicName,
    kafkaAclOperations.create,
  );
}

async function autoCreateMetadataTopic(
  context: KafkaMetadataApiHandlerContext,
  logManager: KafkaLogManager,
  principal: string,
  clientId: string | null,
  quotaContext: KafkaRequestQuotaContext,
  topicName: string,
  topicExists: boolean,
): Promise<boolean> {
  if (!topicExists) {
    const quotaResult = context.recordControllerMutation(principal, clientId, context.defaultPartitions);
    quotaContext.throttleTimeMs = Math.max(quotaContext.throttleTimeMs, quotaResult.throttleTimeMs);
  }
  try {
    await logManager.ensureTopic(topicName, context.defaultPartitions);
    return logManager.getTopicId(topicName) !== undefined;
  } catch (cause) {
    if (!(cause instanceof KafkaMetadataCommitTimeoutError)) {
      throw cause;
    }
    return topicExists;
  }
}
