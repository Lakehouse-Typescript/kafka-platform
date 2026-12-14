import { debuglog } from 'node:util';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import {
  invalidProducerEpoch,
  invalidTransactionState,
  operationNotAttempted,
  producerFenced,
  transactionAbortable,
  unknownServerError,
} from '../protocol/error-codes.js';
import {
  decodeInitProducerIdRequest,
  encodeInitProducerIdResponse,
  initProducerIdApiKey,
  initProducerIdApiMaxVersion,
  initProducerIdApiMinVersion,
} from '../protocol/producer-id.js';
import {
  decodeDescribeTransactionsRequest,
  decodeListTransactionsRequest,
  describeTransactionsApiKey,
  describeTransactionsMaxVersion,
  describeTransactionsMinVersion,
  encodeDescribeTransactionsResponse,
  encodeListTransactionsResponse,
  listTransactionsApiKey,
  listTransactionsMaxVersion,
  listTransactionsMinVersion,
} from '../protocol/transaction-admin.js';
import {
  addOffsetsToTxnApiKey,
  addOffsetsToTxnApiMaxVersion,
  addPartitionsToTxnApiKey,
  addPartitionsToTxnApiMaxVersion,
  decodeAddOffsetsToTxnRequest,
  decodeAddPartitionsToTxnRequest,
  decodeEndTxnRequest,
  decodeTxnOffsetCommitRequest,
  decodeWriteTxnMarkersRequest,
  encodeAddOffsetsToTxnResponse,
  encodeAddPartitionsToTxnResponse,
  encodeEndTxnResponse,
  encodeTxnOffsetCommitResult,
  encodeWriteTxnMarkersResponse,
  endTxnApiKey,
  endTxnApiMaxVersion,
  txnOffsetCommitApiKey,
  txnOffsetCommitApiMaxVersion,
  writeTxnMarkersApiKey,
  writeTxnMarkersApiMaxVersion,
  type KafkaWriteTxnMarkersMarker,
  type KafkaWriteTxnMarkersResultTopic,
  type KafkaTxnOffsetCommitPartitionV0,
} from '../protocol/transaction.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';
import type { decodeBrokerRequest } from './protocol.js';
import type { KafkaProducerIdManager } from '../storage/producer-id-manager.js';
import type { KafkaTransactionManager } from '../storage/transaction-manager.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaSaslSession } from './scram-authenticator.js';

const producerIdDebug = debuglog('kafka:producer-id');

export interface KafkaTransactionApiContext {
  readonly internalTopicNames: ReadonlySet<string>;
  readonly errors: {
    readonly clusterAuthorizationFailed: number;
    readonly clusterResourceName: string;
    readonly coordinatorNotAvailable: number;
    readonly groupAuthorizationFailed: number;
    readonly leaderNotAvailable: number;
    readonly requestTimedOut: number;
    readonly topicAuthorizationFailed: number;
    readonly transactionalIdAuthorizationFailed: number;
    readonly unknownTopicId: number;
    readonly unknownTopicOrPartition: number;
  };
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly isAuthorizedByResourceType: (
    principal: string,
    clientHost: string,
    resourceType: number,
    operation: number,
  ) => boolean;
  readonly requireGroupCoordinator: () => KafkaGroupCoordinator;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireProducerIdManager: () => KafkaProducerIdManager;
  readonly requireTransactionManager: () => KafkaTransactionManager;
  readonly ensureTransactionPartition: (
    transactionalId: string,
    producerId: bigint,
    producerEpoch: number,
    topic: string,
    partition: number,
  ) => Promise<number>;
  readonly appendTransactionMarkerPartitions: (
    logManager: KafkaLogManager,
    marker: KafkaWriteTxnMarkersMarker,
    signal: AbortSignal,
  ) => Promise<readonly KafkaWriteTxnMarkersResultTopic[]>;
}

type KafkaAddPartitionsTopicResult = {
  readonly partitions: Array<{ readonly partitionIndex: number; errorCode: number }>;
};

function setSuccessfulAddPartitionErrors(
  topics: readonly KafkaAddPartitionsTopicResult[],
  errorCodes: readonly number[],
  defaultErrorCode: number,
): void {
  let errorIndex = 0;
  for (const topic of topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode === 0) {
        partition.errorCode = errorCodes[errorIndex++] ?? defaultErrorCode;
      }
    }
  }
}

function setSuccessfulAddPartitionError(
  topics: readonly KafkaAddPartitionsTopicResult[],
  errorCode: number,
): void {
  for (const topic of topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode === 0) {
        partition.errorCode = errorCode;
      }
    }
  }
}

type KafkaTransactionApiRequest = ReturnType<typeof decodeBrokerRequest>;

interface KafkaTransactionApiDispatchInput {
  readonly context: KafkaTransactionApiContext;
  readonly request: KafkaTransactionApiRequest;
  readonly signal: AbortSignal;
  readonly listener: 'broker' | 'controller';
  readonly clientHost: string;
  readonly saslSession: KafkaSaslSession;
}

type KafkaTransactionApiHandler = (input: KafkaTransactionApiDispatchInput) => Promise<Uint8Array | null>;

type KafkaTxnOffsetCommitRequest = ReturnType<typeof decodeTxnOffsetCommitRequest>;

interface KafkaTxnOffsetCommitResolvedTopic {
  readonly requestTopic: KafkaTxnOffsetCommitRequest['topics'][number];
  readonly topicId: string | undefined;
  readonly name: string | null;
}

interface KafkaTxnOffsetCommitPreflight {
  readonly logManager: KafkaLogManager;
  readonly resolvedTopics: KafkaTxnOffsetCommitResolvedTopic[];
  readonly routeErrors: Array<Array<number | undefined>>;
  readonly authorizedTopics: Array<{
    readonly name: string;
    readonly topicId?: string;
    readonly partitions: KafkaTxnOffsetCommitPartitionV0[];
  }>;
  readonly authorizedTopicIndexes: number[];
}

function txnOffsetCommitTopicIdentity(
  apiVersion: number,
  topic: KafkaTxnOffsetCommitRequest['topics'][number],
): { readonly name: string } | { readonly topicId: string } {
  if (apiVersion >= 6 && 'topicId' in topic) {
    return { topicId: topic.topicId };
  }
  if (apiVersion < 6 && 'name' in topic) {
    return { name: topic.name };
  }
  throw new KafkaProtocolError('TxnOffsetCommit topic identity does not match its API version');
}

function txnOffsetCommitAuthorizationFailure(
  context: KafkaTransactionApiContext,
  request: KafkaTransactionApiRequest,
  commitRequest: KafkaTxnOffsetCommitRequest,
  clientHost: string,
  saslSession: KafkaSaslSession,
): Uint8Array | undefined {
  const encodeFailure = (errorCode: number): Uint8Array => encodeTxnOffsetCommitResult(
    request.apiVersion,
    commitRequest.topics.map((topic) => ({
      ...txnOffsetCommitTopicIdentity(request.apiVersion, topic),
      partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode })),
    })),
  );
  if (!context.isAuthorized(
    saslSession.principal,
    clientHost,
    kafkaAclResourceTypes.transactionalId,
    commitRequest.transactionalId,
    kafkaAclOperations.write,
  )) {
    return encodeFailure(context.errors.transactionalIdAuthorizationFailed);
  }
  if (!context.isAuthorized(
    saslSession.principal,
    clientHost,
    kafkaAclResourceTypes.group,
    commitRequest.groupId,
    kafkaAclOperations.read,
  )) {
    return encodeFailure(context.errors.groupAuthorizationFailed);
  }
  return undefined;
}

function prepareTxnOffsetCommit(
  context: KafkaTransactionApiContext,
  commitRequest: KafkaTxnOffsetCommitRequest,
  clientHost: string,
  saslSession: KafkaSaslSession,
): KafkaTxnOffsetCommitPreflight {
  const logManager = context.requireLogManager();
  const resolvedTopics = commitRequest.topics.map((topic) => ({
    requestTopic: topic,
    topicId: 'topicId' in topic ? topic.topicId : logManager.getTopicId(topic.name),
    name: 'name' in topic ? topic.name : logManager.getTopicName(topic.topicId) ?? null,
  }));
  const topicAuthorization = new Map(resolvedTopics.flatMap(({ name }) => name === null
    ? []
    : [[name, context.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      name,
      kafkaAclOperations.read,
    )] as const]));
  const routeErrors = resolvedTopics.map(({ requestTopic }) =>
    new Array<number | undefined>(requestTopic.partitions.length));
  const authorizedTopics: KafkaTxnOffsetCommitPreflight['authorizedTopics'] = [];
  const authorizedTopicIndexes: number[] = [];
  resolvedTopics.forEach(({ requestTopic, topicId, name }, topicIndex) => {
    if (name === null) {
      return;
    }
    if (!topicAuthorization.get(name)) {
      routeErrors[topicIndex] = requestTopic.partitions.map(() => context.errors.topicAuthorizationFailed);
      return;
    }
    if (topicId === undefined) {
      routeErrors[topicIndex] = requestTopic.partitions.map(() => context.errors.unknownTopicOrPartition);
      return;
    }
    const knownPartitions = logManager.getTopicPartitionMetadata(name);
    const validPartitions: KafkaTxnOffsetCommitPartitionV0[] = [];
    requestTopic.partitions.forEach((partition, partitionPosition) => {
      if (knownPartitions.some(({ partition: knownPartition }) => knownPartition === partition.partitionIndex)) {
        validPartitions.push(partition);
        return;
      }
      const errors = routeErrors[topicIndex];
      if (errors) {
        errors[partitionPosition] = context.errors.unknownTopicOrPartition;
      }
    });
    if (validPartitions.length > 0) {
      authorizedTopicIndexes.push(topicIndex);
      authorizedTopics.push({
        name,
        ...(topicId === undefined ? {} : { topicId }),
        partitions: validPartitions,
      });
    }
  });
  return { logManager, resolvedTopics, routeErrors, authorizedTopics, authorizedTopicIndexes };
}

async function commitTxnOffsetCommit(
  context: KafkaTransactionApiContext,
  request: KafkaTransactionApiRequest,
  commitRequest: KafkaTxnOffsetCommitRequest,
  preflight: KafkaTxnOffsetCommitPreflight,
): Promise<Awaited<ReturnType<KafkaGroupCoordinator['commitTransactionalOffsets']>>> {
  const { logManager, authorizedTopics } = preflight;
  let transactionalPartitionError = 0;
  if (commitRequest.groupId.length > 0 && request.apiVersion >= 5 &&
    logManager.getFeatureLevel('transaction.version') >= 2 &&
    authorizedTopics.some((topic) => topic.partitions.length > 0)) {
    const groupOffsetPartition = context.requireGroupCoordinator().partitionForGroup(commitRequest.groupId);
    transactionalPartitionError = await context.ensureTransactionPartition(
      commitRequest.transactionalId,
      commitRequest.producerId,
      commitRequest.producerEpoch,
      '__consumer_offsets',
      groupOffsetPartition,
    );
  }
  if (authorizedTopics.length === 0) {
    return [];
  }
  if (transactionalPartitionError !== 0) {
    return authorizedTopics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex,
        errorCode: transactionalPartitionError })),
    }));
  }
  return context.requireGroupCoordinator().commitTransactionalOffsets(
    { ...commitRequest, apiVersion: request.apiVersion, topics: authorizedTopics },
    context.requireTransactionManager(),
  );
}

function buildTxnOffsetCommitResponseTopics(
  context: KafkaTransactionApiContext,
  apiVersion: number,
  preflight: KafkaTxnOffsetCommitPreflight,
  committedTopics: Awaited<ReturnType<KafkaGroupCoordinator['commitTransactionalOffsets']>>,
): Parameters<typeof encodeTxnOffsetCommitResult>[1] {
  const committedByRequest = new Map(preflight.authorizedTopicIndexes.map((topicIndex, committedIndex) => [
    topicIndex,
    committedTopics[committedIndex],
  ]));
  return preflight.resolvedTopics.map(({ requestTopic, name }, topicIndex) => {
    const identity = txnOffsetCommitTopicIdentity(apiVersion, requestTopic);
    if (name === null) {
      return {
        ...identity,
        partitions: requestTopic.partitions.map(({ partitionIndex }) => ({
          partitionIndex,
          errorCode: context.errors.unknownTopicId,
        })),
      };
    }
    const committed = committedByRequest.get(topicIndex);
    return {
      ...identity,
      partitions: requestTopic.partitions.map(({ partitionIndex }, partitionPosition) => {
        const preflightError = preflight.routeErrors[topicIndex]?.[partitionPosition];
        if (preflightError !== undefined) {
          return { partitionIndex, errorCode: preflightError };
        }
        return committed?.partitions.find((partition) => partition.partitionIndex === partitionIndex) ?? {
          partitionIndex,
          errorCode: context.errors.coordinatorNotAvailable,
        };
      }),
    };
  });
}

const transactionApiHandlers: ReadonlyMap<number, KafkaTransactionApiHandler> = new Map([
  [describeTransactionsApiKey, async (input) => {
    const { context, request, clientHost, saslSession } = input;

    if (request.apiVersion < describeTransactionsMinVersion ||
      request.apiVersion > describeTransactionsMaxVersion) {
      throw new KafkaProtocolError(`DescribeTransactions API version ${request.apiVersion} is not supported`);
    }
    const describeRequest = decodeDescribeTransactionsRequest(request.body);
    const transactionManager = context.requireTransactionManager();
    const transactionStates = await Promise.all(describeRequest.transactionalIds.map(async (transactionalId) => {
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.transactionalId,
        transactionalId,
        kafkaAclOperations.describe,
      )) {
        return {
          errorCode: context.errors.transactionalIdAuthorizationFailed,
          transactionalId,
          transactionState: '',
          transactionTimeoutMs: 0,
          transactionStartTimeMs: -1n,
          producerId: -1n,
          producerEpoch: -1,
          topics: [],
        };
      }
      const state = await transactionManager.describeTransactionAsync(transactionalId);
      return {
        ...state,
        topics: state.topics.filter((topic) => context.isAuthorized(
          saslSession.principal,
          clientHost,
          kafkaAclResourceTypes.topic,
          topic.name,
          kafkaAclOperations.describe,
        )),
      };
    }));
    return encodeDescribeTransactionsResponse({ throttleTimeMs: 0, transactionStates });
  }],
  [listTransactionsApiKey, async (input) => {
    const { context, request, clientHost, saslSession } = input;

    if (request.apiVersion < listTransactionsMinVersion || request.apiVersion > listTransactionsMaxVersion) {
      throw new KafkaProtocolError(`ListTransactions API version ${request.apiVersion} is not supported`);
    }
    const listRequest = decodeListTransactionsRequest(request.apiVersion, request.body);
    const result = await context.requireTransactionManager().listTransactionsAsync(listRequest);
    if (result.errorCode !== 0) {
      return encodeListTransactionsResponse(result);
    }
    return encodeListTransactionsResponse({
      ...result,
      transactionStates: result.transactionStates.filter((state) => context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.transactionalId,
        state.transactionalId,
        kafkaAclOperations.describe,
      )),
    });
  }],
  [initProducerIdApiKey, async (input) => {
    const { context, request, clientHost, saslSession } = input;

    if (request.apiVersion < initProducerIdApiMinVersion || request.apiVersion > initProducerIdApiMaxVersion) {
      throw new KafkaProtocolError(`InitProducerId API version ${request.apiVersion} is not supported`);
    }
    const initRequest = decodeInitProducerIdRequest(request.apiVersion, request.body);
    producerIdDebug(
      'InitProducerId v%d received; transactional ID present=%s',
      request.apiVersion,
      initRequest.transactionalId !== null,
    );
    const encodeInitResponse = (response: {
      readonly errorCode: number;
      readonly producerId: bigint;
      readonly producerEpoch: number;
      readonly ongoingTxnProducerId?: bigint;
      readonly ongoingTxnProducerEpoch?: number;
    }): Uint8Array => encodeInitProducerIdResponse(request.apiVersion, {
      throttleTimeMs: 0,
      ...response,
    });
    if (initRequest.transactionalId !== null) {
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.transactionalId,
        initRequest.transactionalId,
        kafkaAclOperations.write,
      )) {
        return encodeInitResponse({
          errorCode: context.errors.transactionalIdAuthorizationFailed,
          producerId: -1n,
          producerEpoch: -1,
        });
      }
      if (initRequest.enable2Pc && !context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.transactionalId,
        initRequest.transactionalId,
        kafkaAclOperations.twoPhaseCommit,
      )) {
        return encodeInitResponse({
          errorCode: context.errors.transactionalIdAuthorizationFailed,
          producerId: -1n,
          producerEpoch: -1,
        });
      }
      let result: Awaited<ReturnType<KafkaTransactionManager['initProducerId']>>;
      try {
        result = await context.requireTransactionManager().initProducerId(
          initRequest.transactionalId,
          initRequest.transactionTimeoutMs,
          {
            enable2Pc: initRequest.enable2Pc ?? false,
            keepPreparedTxn: initRequest.keepPreparedTxn ?? false,
            ...(initRequest.producerId === -1n ? {} : {
              expectedProducerId: initRequest.producerId,
              expectedProducerEpoch: initRequest.producerEpoch,
            }),
          },
        );
      } catch {
        return encodeInitResponse({
          errorCode: context.errors.requestTimedOut,
          producerId: -1n,
          producerEpoch: -1,
        });
      }
      return encodeInitResponse({
        errorCode: request.apiVersion < 4 && result.errorCode === producerFenced
          ? invalidProducerEpoch
          : result.errorCode,
        producerId: result.producerId,
        producerEpoch: result.producerEpoch,
        ...(result.ongoingTxnProducerId === undefined || result.ongoingTxnProducerEpoch === undefined ? {} : {
          ongoingTxnProducerId: result.ongoingTxnProducerId,
          ongoingTxnProducerEpoch: result.ongoingTxnProducerEpoch,
        }),
      });
    }
    if (!context.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      context.errors.clusterResourceName,
      kafkaAclOperations.idempotentWrite,
    ) && !context.isAuthorizedByResourceType(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      kafkaAclOperations.write,
    )) {
      return encodeInitResponse({
        errorCode: context.errors.clusterAuthorizationFailed,
        producerId: -1n,
        producerEpoch: -1,
      });
    }
    let producerId: bigint;
    try {
      producerIdDebug('InitProducerId v%d requesting a producer ID without a transactional ID', request.apiVersion);
      producerId = await context.requireProducerIdManager().allocate();
    } catch (cause) {
      producerIdDebug(
        'InitProducerId v%d without a transactional ID failed: %O',
        request.apiVersion,
        cause,
      );
      let errorCode = unknownServerError;
      if (cause instanceof KafkaBrokerError) {
        errorCode = cause.errorCode;
      } else if (cause instanceof KafkaTransportError) {
        errorCode = context.errors.requestTimedOut;
      }
      return encodeInitResponse({
        errorCode,
        producerId: -1n,
        producerEpoch: -1,
      });
    }
    producerIdDebug(
      'InitProducerId v%d without a transactional ID allocated producer ID %s',
      request.apiVersion,
      producerId,
    );
    return encodeInitResponse({
      errorCode: 0,
      producerId,
      producerEpoch: 0,
    });
  }],
  [addPartitionsToTxnApiKey, async (input) => {
    const { context, request, clientHost, saslSession } = input;

    if (request.apiVersion < 0 || request.apiVersion > addPartitionsToTxnApiMaxVersion) {
      throw new KafkaProtocolError(`AddPartitionsToTxn API version ${request.apiVersion} is not supported`);
    }
    const addRequest = decodeAddPartitionsToTxnRequest(request.apiVersion, request.body);
    const encodeAddPartitionsResponse = (
      results: Parameters<typeof encodeAddPartitionsToTxnResponse>[1],
      errorCode = 0,
    ) => encodeAddPartitionsToTxnResponse(request.apiVersion, results, 0, errorCode);
    const logManager = context.requireLogManager();
    if ('transactions' in addRequest) {
      const clusterAuthorized = context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.errors.clusterResourceName,
        kafkaAclOperations.clusterAction,
      );
      if (!clusterAuthorized) {
        return encodeAddPartitionsResponse([], context.errors.clusterAuthorizationFailed);
      }

      const results = await Promise.all(addRequest.transactions.map(async (transaction) => {
        const validPartitions: Array<{ topic: string; partition: number }> = [];
        let preflightFailed = false;
        const topicResults = transaction.topics.map((topic) => ({
          name: topic.name,
          partitions: topic.partitions.map((partitionIndex) => {
            if (!logManager.getTopicPartitionMetadata(topic.name)[partitionIndex]) {
              preflightFailed = true;
              return { partitionIndex, errorCode: context.errors.unknownTopicOrPartition };
            }
            validPartitions.push({ topic: topic.name, partition: partitionIndex });
            return { partitionIndex, errorCode: 0 };
          }),
        }));

        if (preflightFailed) {
          setSuccessfulAddPartitionError(topicResults, operationNotAttempted);
        } else if (transaction.verifyOnly) {
          const partitionErrors = await context.requireTransactionManager().verifyPartitions(
            transaction.transactionalId,
            transaction.producerId,
            transaction.producerEpoch,
            validPartitions,
            request.apiVersion >= 5 ? transactionAbortable : invalidTransactionState,
          );
          setSuccessfulAddPartitionErrors(topicResults, partitionErrors, context.errors.unknownTopicOrPartition);
        } else {
          const transactionError = await context.requireTransactionManager().addPartitions(
            transaction.transactionalId,
            transaction.producerId,
            transaction.producerEpoch,
            validPartitions,
          );
          if (transactionError !== 0) {
            setSuccessfulAddPartitionError(topicResults, transactionError);
          }
        }

        return { transactionalId: transaction.transactionalId, topics: topicResults };
      }));
      return encodeAddPartitionsResponse(results);
    }

    const transactionalIdAuthorized = context.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.transactionalId,
      addRequest.transactionalId,
      kafkaAclOperations.write,
    );
    if (!transactionalIdAuthorized) {
      return encodeAddPartitionsResponse(addRequest.topics.map((topic) => ({
        name: topic.name,
        partitions: topic.partitions.map((partitionIndex) => ({
          partitionIndex,
          errorCode: context.errors.transactionalIdAuthorizationFailed,
        })),
      })));
    }
    const topicAuthorization = new Map<string, boolean>();
    for (const topic of addRequest.topics) {
      if (!topicAuthorization.has(topic.name)) {
        const authorized = context.internalTopicNames.has(topic.name) || context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topic.name,
            kafkaAclOperations.write,
        );
        topicAuthorization.set(topic.name, authorized);
      }
    }
    const validPartitions: Array<{ topic: string; partition: number }> = [];
    let preflightFailed = false;
    const responses = addRequest.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partitionIndex) => {
        if (!topicAuthorization.get(topic.name)) {
          preflightFailed = true;
          return { partitionIndex, errorCode: context.errors.topicAuthorizationFailed };
        }
        const metadata = logManager.getTopicPartitionMetadata(topic.name)[partitionIndex];
        if (!metadata) {
          preflightFailed = true;
          return {
            partitionIndex,
            errorCode: context.errors.unknownTopicOrPartition,
          };
        }
        validPartitions.push({ topic: topic.name, partition: partitionIndex });
        return { partitionIndex, errorCode: 0 };
      }),
    }));
    if (preflightFailed) {
      for (const topic of responses) {
        for (const partition of topic.partitions) {
          if (partition.errorCode === 0) {
            (partition as { partitionIndex: number; errorCode: number }).errorCode = operationNotAttempted;
          }
        }
      }
      return encodeAddPartitionsResponse(responses);
    }
    const transactionError = await context.requireTransactionManager().addPartitions(
      addRequest.transactionalId,
      addRequest.producerId,
      addRequest.producerEpoch,
      validPartitions,
    );
    if (transactionError !== 0) {
      const mappedTransactionError = request.apiVersion < 2 && transactionError === producerFenced
        ? invalidProducerEpoch
        : transactionError;
      for (const topic of responses) {
        for (const partition of topic.partitions) {
          if (partition.errorCode === 0) {
            (partition as { partitionIndex: number; errorCode: number }).errorCode = mappedTransactionError;
          }
        }
      }
    }
    return encodeAddPartitionsResponse(responses);
  }],
  [addOffsetsToTxnApiKey, async (input) => {
    const { context, request, clientHost, saslSession } = input;

    if (request.apiVersion < 0 || request.apiVersion > addOffsetsToTxnApiMaxVersion) {
      throw new KafkaProtocolError(`AddOffsetsToTxn API version ${request.apiVersion} is not supported`);
    }
    const addRequest = decodeAddOffsetsToTxnRequest(request.apiVersion, request.body);
    const groupCoordinator = context.requireGroupCoordinator();
    let errorCode: number | undefined;
    if (!context.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.transactionalId,
      addRequest.transactionalId,
      kafkaAclOperations.write,
    )) {
      errorCode = context.errors.transactionalIdAuthorizationFailed;
    } else if (!context.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.group,
      addRequest.groupId,
      kafkaAclOperations.read,
    )) {
      errorCode = context.errors.groupAuthorizationFailed;
    }
    if (errorCode !== undefined) {
      return encodeAddOffsetsToTxnResponse(request.apiVersion, errorCode);
    }
    const groupOffsetPartition = groupCoordinator.partitionForGroup(addRequest.groupId);
    const resultErrorCode = await context.requireTransactionManager().addOffsetsToTransaction(
      addRequest.transactionalId,
      addRequest.producerId,
      addRequest.producerEpoch,
      groupOffsetPartition,
    );
    return encodeAddOffsetsToTxnResponse(
      request.apiVersion,
      request.apiVersion < 2 && resultErrorCode === producerFenced ? invalidProducerEpoch : resultErrorCode,
    );
  }],
  [endTxnApiKey, async (input) => {
    const { context, request, clientHost, saslSession } = input;

    if (request.apiVersion < 0 || request.apiVersion > endTxnApiMaxVersion) {
      throw new KafkaProtocolError(`EndTxn API version ${request.apiVersion} is not supported`);
    }
    const endRequest = decodeEndTxnRequest(request.apiVersion, request.body);
    if (!context.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.transactionalId,
      endRequest.transactionalId,
      kafkaAclOperations.write,
    )) {
      return encodeEndTxnResponse(request.apiVersion, context.errors.transactionalIdAuthorizationFailed);
    }
    const result = await context.requireTransactionManager().endTransaction(
      endRequest.transactionalId,
      endRequest.producerId,
      endRequest.producerEpoch,
      endRequest.committed,
      request.apiVersion,
    );
    return encodeEndTxnResponse(request.apiVersion,
      request.apiVersion < 2 && result.errorCode === producerFenced ? invalidProducerEpoch : result.errorCode,
      0,
      result.producerId,
      result.producerEpoch);
  }],
  [writeTxnMarkersApiKey, async (input) => {
    const { context, request, signal, listener, clientHost, saslSession } = input;

    if (listener !== 'broker') {
      throw new KafkaProtocolError('WriteTxnMarkers is only supported on the broker listener');
    }
    if (request.apiVersion < 1 || request.apiVersion > writeTxnMarkersApiMaxVersion) {
      throw new KafkaProtocolError(`WriteTxnMarkers API version ${request.apiVersion} is not supported`);
    }
    const markerRequest = decodeWriteTxnMarkersRequest(request.apiVersion, request.body);
    const authorized = context.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      context.errors.clusterResourceName,
      kafkaAclOperations.alter,
    ) || context.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      context.errors.clusterResourceName,
      kafkaAclOperations.clusterAction,
    );
    const markers = await Promise.all(markerRequest.markers.map(async (marker) => ({
      producerId: marker.producerId,
      topics: authorized
        ? await context.appendTransactionMarkerPartitions(context.requireLogManager(), marker, signal)
        : marker.topics.map((topic) => ({
          name: topic.name,
          partitions: topic.partitions.map((partitionIndex) => ({
            partitionIndex,
            errorCode: context.errors.clusterAuthorizationFailed,
          })),
        })),
    })));
    return encodeWriteTxnMarkersResponse(request.apiVersion, { markers });
  }],
  [txnOffsetCommitApiKey, async (input) => {
    const { context, request, clientHost, saslSession } = input;
    if (request.apiVersion < 0 || request.apiVersion > txnOffsetCommitApiMaxVersion) {
      throw new KafkaProtocolError(`TxnOffsetCommit API version ${request.apiVersion} is not supported`);
    }
    const commitRequest = decodeTxnOffsetCommitRequest(request.apiVersion, request.body);
    const authorizationFailure = txnOffsetCommitAuthorizationFailure(
      context,
      request,
      commitRequest,
      clientHost,
      saslSession,
    );
    if (authorizationFailure !== undefined) {
      return authorizationFailure;
    }
    const preflight = prepareTxnOffsetCommit(context, commitRequest, clientHost, saslSession);
    const committedTopics = await commitTxnOffsetCommit(context, request, commitRequest, preflight);
    let responseTopics = buildTxnOffsetCommitResponseTopics(context, request.apiVersion, preflight, committedTopics);
    if (request.apiVersion < 2) {
      responseTopics = responseTopics.map((topic) => ({
        ...topic,
        partitions: topic.partitions.map((partition) => ({
          ...partition,
          errorCode: partition.errorCode === producerFenced ? invalidProducerEpoch : partition.errorCode,
        })),
      }));
    }
    return encodeTxnOffsetCommitResult(request.apiVersion, responseTopics);
  }],
]);

export async function dispatchTransactionApiRequest(
  context: KafkaTransactionApiContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  listener: 'broker' | 'controller',
  clientHost: string,
  saslSession: KafkaSaslSession,
): Promise<Uint8Array | null> {
  const input = { context, request, signal, listener, clientHost, saslSession };
  const handler = transactionApiHandlers.get(request.apiKey);
  if (handler === undefined) {
    throw new KafkaProtocolError('Kafka transaction API handler did not match the request');
  }
  return handler(input);
}
