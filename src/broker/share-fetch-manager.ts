import { debuglog } from 'node:util';
import {
  coordinatorNotAvailable,
  invalidRecordState,
  invalidRequest,
  invalidShareSessionEpoch,
  leaderNotAvailable,
  messageTooLarge,
  notLeaderOrFollower,
  shareSessionLimitReached,
  shareSessionNotFound,
  topicAuthorizationFailed,
  unknownTopicId,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { KafkaProtocolError } from '../errors.js';
import { appendArray } from '../utils/array.js';
import { compareOrderedScalars } from '../utils/comparison.js';
import { decodeRecordSetWithPosition } from '../protocol/record-batch.js';
import type {
  KafkaShareAcknowledgeRequest,
  KafkaShareAcknowledgeResponse,
  KafkaShareAcknowledgeType,
  KafkaShareFetchPartitionResponse,
  KafkaShareFetchRequest,
  KafkaShareFetchResponse,
  KafkaShareNodeEndpoint,
} from '../protocol/share.js';
import type { KafkaShareStateRpcBatch } from '../protocol/share-state.js';
import type { KafkaLogManager, KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaShareCoordinatorAddress, KafkaSharePartitionIdentity } from './share-state-manager.js';
import { type KafkaShareDeadLetterQueue, type KafkaShareDeadLetterQueueEntry } from './share-dead-letter-queue.js';
import { type KafkaShareStateClient } from './share-state-client.js';
import {
  acknowledgementRanges,
  advanceShareStartOffset,
  archiveUnavailableOffsets,
  coalesceStateBatches,
  completedOffsetCount,
  computeShareNextOffset,
  concatByteArrays,
  emptyPartition,
  findLockedRanges,
  finalSessionEpoch,
  groupAcknowledgeResponses,
  groupAcquiredRanges,
  groupFetchResponses,
  mergeFetchPartitionResponses,
  mergeLocalStateBatches,
  nextShareRangeBoundary,
  nextShareSessionEpoch,
  noLeader,
  notifyGenerationChange,
  responseBytes,
  rewriteLockRange,
  runtimeKey,
  sharePartitionKey,
  shareSessionKey,
  splitRecordBatches,
  stateBatchesFromOffset,
  waitForGenerationChange,
  type AckOutcome,
  type LockedRange,
  type ShareSessionPartition,
} from './share-fetch-utils.js';
import {
  addAcknowledgementResponses,
  addAcknowledgementToFetchResponse,
  collectFetchResponseUpdates,
  remainingFetchRecords,
  shouldWaitForFetchBytes,
} from './share-fetch-round.js';
import type {
  AcknowledgementChanges,
  FetchPartitionLocation,
  FetchPartitionRecords,
  FetchPartitionRuntime,
  FetchRangeState,
  KafkaShareFetchResponseBudget,
  PartitionOutcome,
  PendingShareFetchAcquisition,
  ShareFetchRoundContext,
  SharePartitionLookup,
  SharePartitionRuntime,
  ShareSession,
} from './share-fetch-models.js';









const initialSessionEpoch = 0;
const defaultAcquisitionLockTimeoutMs = 30_000;
const defaultDeliveryCountLimit = 5;
const defaultMaximumInFlightRecords = 2_000;
const defaultMaximumShareSessions = 2_000;
const shareFetchDebug = debuglog('kafka:share-dlq');
const clientRejectMessage = 'Offset rejected by client.';
const deliveryCountExceededMessage = 'Offset delivery count exceeded the threshold.';



export class KafkaShareFetchManager {
  private readonly sessions = new Map<string, ShareSession>();
  private readonly partitions = new Map<string, SharePartitionRuntime>();
  private readonly partitionKeysByGroup = new Map<string, Set<string>>();
  private readonly partitionTails = new Map<string, Promise<void>>();
  private readonly deadLetterQueueTasks = new Set<Promise<void>>();
  private readonly deadLetterQueueTaskKeys = new Set<string>();
  private readonly shareStateWaiters = new Set<() => void>();
  private shareStateGeneration = 0;

  constructor(
    private readonly nodeId: number,
    private readonly logManager: KafkaLogManager,
    private readonly stateClient: () => KafkaShareStateClient,
    private readonly brokers: (listenerName?: string) => readonly KafkaShareCoordinatorAddress[],
    private readonly recordLockDurationMs = defaultAcquisitionLockTimeoutMs,
    private readonly deliveryCountLimit = defaultDeliveryCountLimit,
    private readonly maximumInFlightRecords = defaultMaximumInFlightRecords,
    private readonly deadLetterQueue?: KafkaShareDeadLetterQueue,
    private readonly maxSessions = defaultMaximumShareSessions,
  ) {}

  async fetch(
    apiVersion: number,
    request: KafkaShareFetchRequest,
    connectionId: string,
    signal: AbortSignal,
    isTopicAuthorized: (topicId: string) => boolean = () => true,
    responseBudget?: KafkaShareFetchResponseBudget,
    listenerName?: string,
  ): Promise<KafkaShareFetchResponse | null> {
    const requestError = this.validateFetchRequest(apiVersion, request);
    if (requestError !== 0) {
      return this.emptyFetchResponse(apiVersion, requestError);
    }
    const groupId = request.groupId;
    const memberId = request.memberId;
    if (groupId === null || memberId === null) {
      return this.emptyFetchResponse(apiVersion, invalidRequest);
    }
    const hasAcknowledgements = request.topics.some((topic) =>
      topic.partitions.some((partition) => partition.acknowledgementBatches.length > 0));
    const sessionResult = await this.updateFetchSession(groupId, memberId, connectionId, request, hasAcknowledgements);
    if (sessionResult.errorCode !== 0) {
      return this.emptyFetchResponse(
        apiVersion,
        sessionResult.errorCode,
      );
    }
    const session = sessionResult.session;
    if (!session) {
      return this.emptyFetchResponse(apiVersion, 0);
    }

    const acknowledgeResults = await this.acknowledgeFetchPartitions(
      apiVersion,
      request,
      groupId,
      memberId,
      isTopicAuthorized,
    );

    if (sessionResult.isFinal) {
      return this.buildFinalAcknowledgementResponse(request, session, acknowledgeResults, listenerName);
    }

    const context: ShareFetchRoundContext = {
      request,
      groupId,
      memberId,
      signal,
      session,
      isTopicAuthorized,
      acknowledgeResults,
      responseBudget,
      state: { responses: new Map(), responseReservationHeld: false },
    };
    await this.fetchOneRound(context);
    this.releaseEmptyFetchReservation(context);
    await this.waitForMinimumFetchBytes(context);
    if (signal.aborted) {
      return null;
    }
    if (session.epoch !== nextShareSessionEpoch(request.shareSessionEpoch)) {
      return this.emptyFetchResponse(apiVersion, invalidShareSessionEpoch);
    }
    return this.buildFetchResponse(request, session, acknowledgeResults, context.state.responses, listenerName);
  }

  private async acknowledgeFetchPartitions(
    apiVersion: number,
    request: KafkaShareFetchRequest,
    groupId: string,
    memberId: string,
    isTopicAuthorized: (topicId: string) => boolean,
  ): Promise<Map<string, AckOutcome>> {
    const results = new Map<string, AckOutcome>();
    for (const topic of request.topics) {
      for (const partition of topic.partitions) {
        if (partition.acknowledgementBatches.length === 0) {
          continue;
        }
        const key = sharePartitionKey(topic.topicId, partition.partitionIndex);
        const result = isTopicAuthorized(topic.topicId)
          ? await this.acknowledgePartition(
            { groupId, topicId: topic.topicId, partition: partition.partitionIndex },
            memberId,
            partition.acknowledgementBatches,
            apiVersion,
            false,
          )
          : {
            partitionIndex: partition.partitionIndex,
            errorCode: topicAuthorizationFailed,
            errorMessage: null,
            currentLeader: noLeader(),
          };
        results.set(key, result);
      }
    }
    return results;
  }

  private async buildFinalAcknowledgementResponse(
    request: KafkaShareFetchRequest,
    session: ShareSession,
    acknowledgeResults: ReadonlyMap<string, AckOutcome>,
    listenerName?: string,
  ): Promise<KafkaShareFetchResponse> {
    await this.releaseSession(session);
    const finalPartitions = new Map<string, ShareSessionPartition>();
    const finalResponses = new Map<string, KafkaShareFetchPartitionResponse>();
    for (const topic of request.topics) {
      for (const partition of topic.partitions) {
        const key = sharePartitionKey(topic.topicId, partition.partitionIndex);
        const acknowledgement = acknowledgeResults.get(key);
        if (partition.acknowledgementBatches.length === 0 || !acknowledgement) {
          continue;
        }
        finalPartitions.set(key, {
          topicId: topic.topicId,
          partitionIndex: partition.partitionIndex,
          requiresUpdateInResponse: true,
        });
        finalResponses.set(key, emptyPartition(
          partition.partitionIndex,
          acknowledgement.currentLeader,
          acknowledgement,
        ));
      }
    }
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      acquisitionLockTimeoutMs: this.recordLockDurationMs,
      responses: groupFetchResponses(finalPartitions, finalResponses),
      nodeEndpoints: this.nodeEndpoints(finalResponses.values(), listenerName),
    };
  }

  private async fetchOneRound(context: ShareFetchRoundContext): Promise<void> {
    for (const partition of context.session.partitions.values()) {
      if (context.signal.aborted) {
        return;
      }
      await this.fetchSessionPartition(context, partition);
    }
  }

  private async fetchSessionPartition(
    context: ShareFetchRoundContext,
    partition: ShareSessionPartition,
  ): Promise<void> {
    const key = sharePartitionKey(partition.topicId, partition.partitionIndex);
    const { responses } = context.state;
    const prior = responses.get(key);
    if (!context.isTopicAuthorized(partition.topicId)) {
      responses.set(key, emptyPartition(
        partition.partitionIndex,
        noLeader(),
        context.acknowledgeResults.get(key),
        topicAuthorizationFailed,
      ));
      return;
    }
    if (prior && prior.errorCode !== 0) {
      return;
    }
    const ack = context.acknowledgeResults.get(key);
    const remainingBytes = Math.max(0, context.request.maxBytes - responseBytes(responses));
    if (context.request.isRenewAck === true || context.request.maxRecords === 0 || remainingBytes === 0) {
      this.setEmptySessionPartitionResponse(context, partition, prior, ack);
      return;
    }
    const remainingRecords = remainingFetchRecords(
      context.request.maxRecords,
      prior,
      responses.values(),
    );
    if (remainingRecords === 0) {
      if (!prior) {
        this.setEmptySessionPartitionResponse(context, partition, prior, ack);
      }
      return;
    }
    await this.reserveFetchResponse(context);
    const outcome = await this.fetchPartition(
      { groupId: context.groupId, topicId: partition.topicId, partition: partition.partitionIndex },
      context.memberId,
      remainingBytes,
      remainingRecords,
      context.request.batchSize,
      context.request.shareAcquireMode ?? 0,
      context.responseBudget?.maxFirstBatchBytes,
    );
    const response = addAcknowledgementToFetchResponse(outcome.response, ack, prior);
    responses.set(key, prior ? mergeFetchPartitionResponses(prior, response) : response);
  }

  private setEmptySessionPartitionResponse(
    context: ShareFetchRoundContext,
    partition: ShareSessionPartition,
    prior: KafkaShareFetchPartitionResponse | undefined,
    acknowledgement: AckOutcome | undefined,
  ): void {
    const metadata = this.partitionMetadata(partition.topicId, partition.partitionIndex);
    const currentLeader = metadata ? this.currentLeader(metadata) : noLeader();
    const response = emptyPartition(partition.partitionIndex, currentLeader, acknowledgement);
    context.state.responses.set(
      sharePartitionKey(partition.topicId, partition.partitionIndex),
      prior ? mergeFetchPartitionResponses(prior, response) : response,
    );
  }

  private async reserveFetchResponse(context: ShareFetchRoundContext): Promise<void> {
    if (!context.responseBudget || context.state.responseReservationHeld) {
      return;
    }
    await context.responseBudget.reserve();
    context.state.responseReservationHeld = true;
  }

  private releaseEmptyFetchReservation(context: ShareFetchRoundContext): void {
    if (responseBytes(context.state.responses) !== 0 || !context.state.responseReservationHeld) {
      return;
    }
    context.responseBudget?.release();
    context.state.responseReservationHeld = false;
  }

  private async waitForMinimumFetchBytes(context: ShareFetchRoundContext): Promise<void> {
    const { request, session, signal, state } = context;
    const deadline = Date.now() + request.maxWaitMs;
    let logGeneration = this.logManager.dataGeneration;
    let shareStateGeneration = this.shareStateGeneration;
    while (shouldWaitForFetchBytes(request, signal, deadline, state.responses)) {
      const remainingWaitMs = deadline - Date.now();
      const nextLockExpiry = this.nextLockExpiry(session);
      const lockWaitMs = nextLockExpiry === undefined
        ? remainingWaitMs
        : Math.max(1, nextLockExpiry - Date.now());
      await this.waitForFetchChange(
        logGeneration,
        shareStateGeneration,
        Math.min(remainingWaitMs, lockWaitMs),
        signal,
      );
      if (signal.aborted || Date.now() >= deadline) {
        break;
      }
      logGeneration = this.logManager.dataGeneration;
      shareStateGeneration = this.shareStateGeneration;
      await this.fetchOneRound(context);
      this.releaseEmptyFetchReservation(context);
    }
  }

  private buildFetchResponse(
    request: KafkaShareFetchRequest,
    session: ShareSession,
    acknowledgeResults: ReadonlyMap<string, AckOutcome>,
    responses: ReadonlyMap<string, KafkaShareFetchPartitionResponse>,
    listenerName?: string,
  ): KafkaShareFetchResponse {
    const responsePartitions = new Map(session.partitions);
    const responseUpdates = collectFetchResponseUpdates(session.partitions, responses);
    addAcknowledgementResponses(request, acknowledgeResults, responses, responsePartitions, responseUpdates);
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      acquisitionLockTimeoutMs: this.recordLockDurationMs,
      responses: groupFetchResponses(responsePartitions, responseUpdates),
      nodeEndpoints: this.nodeEndpoints(responseUpdates.values(), listenerName),
    };
  }

  async acknowledge(
    apiVersion: number,
    request: KafkaShareAcknowledgeRequest,
    isTopicAuthorized: (topicId: string) => boolean = () => true,
    listenerName?: string,
  ): Promise<KafkaShareAcknowledgeResponse> {
    if (request.groupId === null || request.groupId.length === 0 ||
      request.memberId === null || request.memberId.length === 0 || request.memberId.length > 36) {
      return this.emptyAcknowledgeResponse(invalidRequest);
    }
    const sessionResult = this.updateAcknowledgeSession(request.groupId, request.memberId, request.shareSessionEpoch);
    if (sessionResult.errorCode !== 0 || !sessionResult.session) {
      return this.emptyAcknowledgeResponse(sessionResult.errorCode);
    }
    const results: Array<{ readonly topicId: string; readonly outcome: AckOutcome }> = [];
    for (const topic of request.topics) {
      for (const partition of topic.partitions) {
        results.push({
          topicId: topic.topicId,
          outcome: isTopicAuthorized(topic.topicId)
            ? await this.acknowledgePartition(
              { groupId: request.groupId, topicId: topic.topicId, partition: partition.partitionIndex },
              request.memberId,
              partition.acknowledgementBatches,
              apiVersion,
              request.isRenewAck ?? false,
            )
            : {
              partitionIndex: partition.partitionIndex,
              errorCode: topicAuthorizationFailed,
              errorMessage: null,
              currentLeader: noLeader(),
            },
        });
      }
    }
    if (request.shareSessionEpoch === finalSessionEpoch) {
      await this.releaseSession(sessionResult.session);
    }
    return {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      acquisitionLockTimeoutMs: this.recordLockDurationMs,
      responses: groupAcknowledgeResponses(results),
      nodeEndpoints: this.nodeEndpointsFromLeaders(
        results.map(({ outcome }) => outcome.currentLeader),
        listenerName,
      ),
    };
  }

  async connectionClosed(connectionId: string): Promise<void> {
    const sessions = [...this.sessions.values()].filter((session) => session.connectionId === connectionId);
    await Promise.all(sessions.map(async (session) => this.releaseSession(session).catch(() => undefined)));
  }

  async close(): Promise<void> {
    const sessions = [...this.sessions.values()];
    await Promise.all(sessions.map(async (session) => this.releaseSession(session).catch(() => undefined)));
    await Promise.allSettled(this.deadLetterQueueTasks);
    await this.deadLetterQueue?.close();
  }

  private validateFetchRequest(apiVersion: number, request: KafkaShareFetchRequest): number {
    if (apiVersion < 1 || apiVersion > 2 || request.groupId === null || request.groupId.length === 0 ||
      request.memberId === null || request.memberId.length === 0 || request.memberId.length > 36 || request.maxWaitMs < 0 ||
      request.minBytes < 0 || request.maxBytes < 0 || request.maxRecords < 0 || request.batchSize < 0) {
      return invalidRequest;
    }
    if (apiVersion >= 2 && request.shareAcquireMode !== undefined &&
      request.shareAcquireMode !== 0 && request.shareAcquireMode !== 1) {
      return invalidRequest;
    }
    if (apiVersion >= 2 && request.isRenewAck) {
      if (request.maxBytes !== 0 || request.minBytes !== 0 || request.maxRecords !== 0 || request.maxWaitMs !== 0) {
        return invalidRequest;
      }
      if (request.topics.some((topic) => topic.partitions.some((partition) =>
        partition.acknowledgementBatches.some((batch) =>
          batch.acknowledgeTypes.some((type) => type !== 4))))) {
        return invalidRequest;
      }
    }
    return 0;
  }

  private async updateFetchSession(
    groupId: string,
    memberId: string,
    connectionId: string,
    request: KafkaShareFetchRequest,
    hasAcknowledgements: boolean,
  ): Promise<{ readonly errorCode: number; readonly session?: ShareSession; readonly isFinal?: boolean }> {
    const key = shareSessionKey(groupId, memberId);
    if (request.shareSessionEpoch === initialSessionEpoch) {
      if (hasAcknowledgements) {
        return { errorCode: invalidRequest };
      }
      const session: ShareSession = {
        groupId,
        memberId,
        connectionId,
        partitions: new Map(),
        epoch: 1,
      };
      if (!this.updateSessionPartitions(session, request.topics, request.forgottenTopicsData)) {
        return { errorCode: invalidRequest };
      }
      const previous = this.sessions.get(key);
      if (!previous && this.sessions.size >= this.maxSessions) {
        return { errorCode: shareSessionLimitReached };
      }
      if (previous) {
        const releaseError = await this.releaseSessionPartitions(previous, [...previous.partitions.values()]);
        if (releaseError !== 0) {
          return { errorCode: releaseError };
        }
      }
      this.sessions.set(key, session);
      return { errorCode: 0, session };
    }
    const session = this.sessions.get(key);
    if (!session) {
      return { errorCode: shareSessionNotFound };
    }
    if (request.shareSessionEpoch === finalSessionEpoch) {
      return { errorCode: 0, session, isFinal: true };
    }
    if (session.epoch !== request.shareSessionEpoch) {
      return { errorCode: invalidShareSessionEpoch };
    }
    const previousPartitions = new Map(session.partitions);
    if (!this.updateSessionPartitions(session, request.topics, request.forgottenTopicsData)) {
      return { errorCode: invalidRequest };
    }
    const forgottenPartitions = [...previousPartitions]
      .filter(([partitionKey]) => !session.partitions.has(partitionKey))
      .map(([, partition]) => partition);
    const releaseError = await this.releaseSessionPartitions(session, forgottenPartitions);
    if (releaseError !== 0) {
      session.partitions.clear();
      for (const [partitionKey, partition] of previousPartitions) {
        session.partitions.set(partitionKey, partition);
      }
      return { errorCode: releaseError };
    }
    session.epoch = nextShareSessionEpoch(session.epoch);
    return { errorCode: 0, session };
  }

  private updateAcknowledgeSession(
    groupId: string,
    memberId: string,
    epoch: number,
  ): { readonly errorCode: number; readonly session?: ShareSession } {
    if (epoch === initialSessionEpoch) {
      return { errorCode: invalidShareSessionEpoch };
    }
    const session = this.sessions.get(shareSessionKey(groupId, memberId));
    if (!session) {
      return { errorCode: shareSessionNotFound };
    }
    if (epoch !== finalSessionEpoch) {
      if (session.epoch !== epoch) {
        return { errorCode: invalidShareSessionEpoch };
      }
      session.epoch = nextShareSessionEpoch(session.epoch);
    }
    return { errorCode: 0, session };
  }

  private updateSessionPartitions(
    session: ShareSession,
    topics: KafkaShareFetchRequest['topics'],
    forgottenTopics: KafkaShareFetchRequest['forgottenTopicsData'],
  ): boolean {
    const seen = new Set<string>();
    for (const topic of topics) {
      for (const partition of topic.partitions) {
        const key = sharePartitionKey(topic.topicId, partition.partitionIndex);
        if (partition.partitionIndex < 0 || seen.has(key)) {
          return false;
        }
        seen.add(key);
      }
    }
    if (forgottenTopics.some(({ partitions }) => partitions.some((index) => !Number.isSafeInteger(index) || index < 0))) {
      return false;
    }
    for (const topic of topics) {
      for (const partition of topic.partitions) {
        const key = sharePartitionKey(topic.topicId, partition.partitionIndex);
        session.partitions.set(key, {
          topicId: topic.topicId,
          partitionIndex: partition.partitionIndex,
          requiresUpdateInResponse: true,
        });
      }
    }
    for (const topic of forgottenTopics) {
      for (const partitionIndex of topic.partitions) {
        session.partitions.delete(sharePartitionKey(topic.topicId, partitionIndex));
      }
    }
    return true;
  }

  private async fetchPartition(
    identity: KafkaSharePartitionIdentity,
    memberId: string,
    maxBytes: number,
    maxRecords: number,
    batchSize: number,
    shareAcquireMode: number,
    maxFirstBatchBytes = Number.MAX_SAFE_INTEGER,
  ): Promise<PartitionOutcome> {
    return this.enqueue(runtimeKey(identity), () => this.fetchPartitionInQueue(
      identity,
      memberId,
      maxBytes,
      maxRecords,
      batchSize,
      shareAcquireMode,
      maxFirstBatchBytes,
    ));
  }

  private async fetchPartitionInQueue(
    identity: KafkaSharePartitionIdentity,
    memberId: string,
    maxBytes: number,
    maxRecords: number,
    batchSize: number,
    shareAcquireMode: number,
    maxFirstBatchBytes: number,
  ): Promise<PartitionOutcome> {
    const location = this.resolveFetchPartitionLocation(identity);
    if ('response' in location) {
      return location;
    }
    const runtimeResult = await this.prepareFetchRuntime(identity, location, maxRecords, maxBytes);
    if ('response' in runtimeResult) {
      return runtimeResult;
    }
    const records = await this.fetchPartitionRecords(
      identity,
      memberId,
      batchSize,
      shareAcquireMode,
      maxBytes,
      maxFirstBatchBytes,
      location,
      runtimeResult,
    );
    if ('response' in records) {
      return records;
    }
    return this.processFetchedPartition(records);
  }

  private resolveFetchPartitionLocation(
    identity: KafkaSharePartitionIdentity,
  ): FetchPartitionLocation | PartitionOutcome {
    const lookup = this.lookupPartition(identity.topicId, identity.partition);
    if (!lookup) {
      const unknownId = this.logManager.getTopicName(identity.topicId) === undefined;
      return this.partitionFetchError(
        identity.partition,
        unknownId ? unknownTopicId : unknownTopicOrPartition,
      );
    }
    const leader = this.currentLeader(lookup.metadata);
    if (lookup.metadata.leaderId < 0 || lookup.metadata.leaderEpoch === undefined ||
      lookup.metadata.leaderEpoch < 0) {
      return this.partitionFetchError(identity.partition, leaderNotAvailable, leader);
    }
    if (lookup.metadata.leaderId !== this.nodeId) {
      return this.partitionFetchError(identity.partition, notLeaderOrFollower, leader);
    }
    return { lookup, leader };
  }

  private async prepareFetchRuntime(
    identity: KafkaSharePartitionIdentity,
    location: FetchPartitionLocation,
    maxRecords: number,
    maxBytes: number,
  ): Promise<FetchPartitionRuntime | PartitionOutcome> {
    const runtimeResult = await this.loadPartition(identity, location.lookup);
    if (runtimeResult.errorCode !== 0 || !runtimeResult.runtime) {
      return this.partitionFetchError(identity.partition, runtimeResult.errorCode, location.leader);
    }
    const runtime = runtimeResult.runtime;
    this.resumeArchiving(runtime, location.lookup);
    const expirationError = await this.expireLocks(runtime);
    if (expirationError !== 0) {
      return this.partitionFetchError(identity.partition, expirationError, location.leader);
    }
    if (maxRecords <= 0 || maxBytes <= 0) {
      return this.emptyPartitionFetch(identity.partition, location.leader);
    }
    const staleError = await this.archiveStaleFetchOffsets(runtime, location.lookup.log.logStartOffset);
    if (staleError !== 0) {
      return this.partitionFetchError(identity.partition, staleError, location.leader);
    }
    const inFlightRecordCount = runtime.locks.reduce((total, lock) =>
      total + Number(lock.lastOffset - lock.firstOffset + 1n), 0);
    const acquisitionLimit = Math.min(
      maxRecords,
      Math.max(0, this.maximumInFlightRecords - inFlightRecordCount),
    );
    if (acquisitionLimit === 0) {
      return this.emptyPartitionFetch(identity.partition, location.leader);
    }
    const nextOffset = this.nextAvailableOffset(runtime) ?? runtime.nextOffset;
    if (nextOffset < location.lookup.log.logStartOffset) {
      runtime.nextOffset = location.lookup.log.logStartOffset;
    }
    return {
      runtime,
      acquisitionLimit,
      fetchOffset: nextOffset > location.lookup.log.logStartOffset
        ? nextOffset
        : location.lookup.log.logStartOffset,
    };
  }

  private async archiveStaleFetchOffsets(
    runtime: SharePartitionRuntime,
    logStartOffset: bigint,
  ): Promise<number> {
    if (runtime.startOffset >= logStartOffset) {
      return 0;
    }
    const staleOffsets = archiveUnavailableOffsets(
      runtime.startOffset,
      logStartOffset - 1n,
      runtime.locks,
      this.deliveryCountLimit,
    );
    if (staleOffsets.length === 0) {
      return 0;
    }
    return this.persistState(runtime, staleOffsets);
  }

  private async fetchPartitionRecords(
    identity: KafkaSharePartitionIdentity,
    memberId: string,
    batchSize: number,
    shareAcquireMode: number,
    maxBytes: number,
    maxFirstBatchBytes: number,
    location: FetchPartitionLocation,
    runtime: FetchPartitionRuntime,
  ): Promise<FetchPartitionRecords | PartitionOutcome> {
    const fetched = await location.lookup.log.fetch(
      runtime.fetchOffset,
      Math.max(1, maxBytes),
      true,
      1,
      location.lookup.log.highWatermark,
      maxFirstBatchBytes,
    );
    if (fetched.oversizedBatch) {
      return this.partitionFetchError(identity.partition, messageTooLarge, location.leader);
    }
    if (!fetched.records || fetched.records.byteLength === 0) {
      return this.emptyPartitionFetch(identity.partition, location.leader);
    }
    const decoded = decodeRecordSetWithPosition(fetched.records, { includeControlRecords: true });
    const recordBatchBytes = splitRecordBatches(fetched.records);
    if (decoded.batches.length === 0) {
      return this.emptyPartitionFetch(identity.partition, location.leader);
    }
    if (decoded.batches.length !== recordBatchBytes.length) {
      throw new KafkaProtocolError('Kafka share fetch record batch metadata does not match its payload');
    }
    return {
      ...location,
      ...runtime,
      identity,
      memberId,
      batchSize,
      recordLimitMode: shareAcquireMode === 1,
      fetched,
      decoded,
      recordBatchBytes,
    };
  }

  private processFetchedPartition(records: FetchPartitionRecords): Promise<PartitionOutcome> {
    const pending: PendingShareFetchAcquisition = {
      pendingLocks: [],
      pendingAcquisitionRanges: [],
      archiving: [],
      archived: [],
      acquiredBatchIndices: new Set(),
      acquiredCount: 0,
      scanOffset: records.fetchOffset,
      expectedOffset: records.fetchOffset,
    };
    for (let batchIndex = 0; batchIndex < records.decoded.batches.length; batchIndex += 1) {
      this.scanFetchedBatch(records, pending, batchIndex);
      if (records.recordLimitMode && this.hasReachedAcquisitionLimit(records, pending)) {
        break;
      }
    }
    return this.persistFetchAcquisition(records, pending);
  }

  private scanFetchedBatch(
    records: FetchPartitionRecords,
    pending: PendingShareFetchAcquisition,
    batchIndex: number,
  ): void {
    const batch = records.decoded.batches[batchIndex];
    if (!batch) {
      return;
    }
    const batchEndOffset = batch.baseOffset + BigInt(batch.lastOffsetDelta);
    this.archiveMissingFetchOffsets(records, pending, batch.baseOffset);
    pending.expectedOffset = batchEndOffset + 1n > pending.expectedOffset
      ? batchEndOffset + 1n
      : pending.expectedOffset;
    const batchStartOffset = [batch.baseOffset, records.fetchOffset, records.runtime.startOffset]
      .reduce((maximum, offset) => offset > maximum ? offset : maximum);
    if (batchEndOffset < batchStartOffset) {
      pending.scanOffset = batchEndOffset + 1n > pending.scanOffset
        ? batchEndOffset + 1n
        : pending.scanOffset;
      return;
    }
    if (this.hasReachedAcquisitionLimit(records, pending)) {
      pending.scanOffset = batchStartOffset;
      return;
    }
    if (this.shouldArchiveFetchBatch(records, batch)) {
      pending.archived.push({
        firstOffset: batchStartOffset,
        lastOffset: batchEndOffset,
        deliveryState: 4,
        deliveryCount: this.deliveryCountLimit,
      });
      pending.scanOffset = batchEndOffset + 1n > pending.scanOffset
        ? batchEndOffset + 1n
        : pending.scanOffset;
      return;
    }
    const endOffset = this.scanFetchedBatchRanges(records, pending, batchIndex, batchStartOffset, batchEndOffset);
    pending.scanOffset = endOffset > pending.scanOffset ? endOffset : pending.scanOffset;
  }

  private archiveMissingFetchOffsets(
    records: FetchPartitionRecords,
    pending: PendingShareFetchAcquisition,
    batchBaseOffset: bigint,
  ): void {
    if (batchBaseOffset <= pending.expectedOffset) {
      return;
    }
    appendArray(pending.archived, archiveUnavailableOffsets(
      pending.expectedOffset,
      batchBaseOffset - 1n,
      records.runtime.locks,
      this.deliveryCountLimit,
    ));
  }

  private shouldArchiveFetchBatch(
    records: FetchPartitionRecords,
    batch: FetchPartitionRecords['decoded']['batches'][number],
  ): boolean {
    if (batch.isControlBatch || batch.recordCount === 0) {
      return true;
    }
    return batch.isTransactional && records.fetched.abortedTransactions?.some((transaction) =>
      transaction.producerId === batch.producerId && batch.baseOffset >= transaction.firstOffset &&
      batch.baseOffset < transaction.markerOffset) === true;
  }

  private scanFetchedBatchRanges(
    records: FetchPartitionRecords,
    pending: PendingShareFetchAcquisition,
    batchIndex: number,
    batchStartOffset: bigint,
    batchEndOffset: bigint,
  ): bigint {
    let offset = batchStartOffset;
    while (offset <= batchEndOffset) {
      const state = this.fetchRangeState(records.runtime, offset, batchEndOffset);
      if (state.locked || state.completed) {
        offset = state.boundary;
        continue;
      }
      if (this.hasReachedAcquisitionLimit(records, pending)) {
        return offset;
      }
      const deliveryCount = (state.deliveryCount ?? 0) + 1;
      if (deliveryCount > this.deliveryCountLimit) {
        const useDeadLetterQueue = this.deadLetterQueue?.isEnabledForGroup(records.runtime.identity.groupId) === true;
        pending[useDeadLetterQueue ? 'archiving' : 'archived'].push({
          firstOffset: offset,
          lastOffset: state.endOffset,
          deliveryState: useDeadLetterQueue ? 3 : 4,
          deliveryCount: this.deliveryCountLimit,
        });
        offset = state.boundary;
        continue;
      }
      offset = this.addFetchedRecordLock(records, pending, batchIndex, offset, state, deliveryCount);
    }
    return offset;
  }

  private fetchRangeState(
    runtime: SharePartitionRuntime,
    offset: bigint,
    batchEndOffset: bigint,
  ): FetchRangeState {
    const lock = runtime.locks.find((range) => range.firstOffset <= offset && range.lastOffset >= offset);
    const state = runtime.stateBatches.find((range) => range.firstOffset <= offset && range.lastOffset >= offset);
    const boundary = nextShareRangeBoundary(offset, batchEndOffset, runtime.stateBatches, runtime.locks);
    return {
      locked: lock !== undefined,
      completed: state !== undefined && state.deliveryState !== 0,
      boundary,
      endOffset: boundary - 1n,
      deliveryCount: state?.deliveryCount,
    };
  }

  private addFetchedRecordLock(
    records: FetchPartitionRecords,
    pending: PendingShareFetchAcquisition,
    batchIndex: number,
    firstOffset: bigint,
    state: FetchRangeState,
    deliveryCount: number,
  ): bigint {
    const availableCount = Number(state.endOffset - firstOffset + 1n);
    const maxRangeCount = records.recordLimitMode
      ? Math.min(records.acquisitionLimit - pending.acquiredCount, availableCount)
      : availableCount;
    const acquiredEnd = firstOffset + BigInt(maxRangeCount) - 1n;
    const selectedEnd = acquiredEnd < state.endOffset ? acquiredEnd : state.endOffset;
    pending.pendingLocks.push({
      firstOffset,
      lastOffset: selectedEnd,
      deliveryCount,
      memberId: records.memberId,
      expiresAt: Date.now() + this.recordLockDurationMs,
    });
    pending.pendingAcquisitionRanges.push({ firstOffset, lastOffset: selectedEnd, deliveryCount });
    pending.acquiredBatchIndices.add(batchIndex);
    pending.acquiredCount += maxRangeCount;
    return selectedEnd + 1n;
  }

  private hasReachedAcquisitionLimit(
    records: FetchPartitionRecords,
    pending: PendingShareFetchAcquisition,
  ): boolean {
    return pending.acquiredCount >= records.acquisitionLimit;
  }

  private async persistFetchAcquisition(
    records: FetchPartitionRecords,
    pending: PendingShareFetchAcquisition,
  ): Promise<PartitionOutcome> {
    const archiving = coalesceStateBatches(pending.archiving);
    if (archiving.length > 0) {
      const writeResult = await this.persistState(records.runtime, archiving);
      if (writeResult !== 0) {
        return this.partitionFetchError(records.identity.partition, writeResult, records.leader);
      }
    }
    if (pending.archived.length > 0) {
      const writeResult = await this.persistState(records.runtime, coalesceStateBatches(pending.archived));
      if (writeResult !== 0) {
        return this.partitionFetchError(records.identity.partition, writeResult, records.leader);
      }
    }
    appendArray(records.runtime.locks, pending.pendingLocks);
    for (const batch of pending.archiving) {
      this.scheduleDeadLetterQueueWrite(records.runtime, records.lookup, batch, deliveryCountExceededMessage);
    }
    if (pending.scanOffset > records.runtime.nextOffset) {
      records.runtime.nextOffset = pending.scanOffset;
    }
    const selectedBatches = [...pending.acquiredBatchIndices]
      .sort((left, right) => left - right)
      .map((index) => records.recordBatchBytes[index] ?? new Uint8Array());
    const response = {
      ...emptyPartition(records.identity.partition, records.leader),
      records: concatByteArrays(selectedBatches),
      acquiredRecords: groupAcquiredRanges(
        pending.pendingAcquisitionRanges,
        records.decoded.batches.map((batch) => batch.baseOffset),
        records.recordLimitMode,
        records.batchSize,
      ),
    };
    return { response, acquiredCount: pending.acquiredCount };
  }

  private partitionFetchError(
    partition: number,
    errorCode: number,
    leader = noLeader(),
  ): PartitionOutcome {
    return { response: emptyPartition(partition, leader, undefined, errorCode), acquiredCount: 0 };
  }

  private emptyPartitionFetch(
    partition: number,
    leader = noLeader(),
  ): PartitionOutcome {
    return { response: emptyPartition(partition, leader), acquiredCount: 0 };
  }

  private async acknowledgePartition(
    identity: KafkaSharePartitionIdentity,
    memberId: string,
    batches: readonly {
      readonly firstOffset: bigint;
      readonly lastOffset: bigint;
      readonly acknowledgeTypes: readonly KafkaShareAcknowledgeType[];
    }[],
    apiVersion: number,
    isRenewAck: boolean,
  ): Promise<AckOutcome> {
    const lookup = this.lookupPartition(identity.topicId, identity.partition);
    if (!lookup) {
      return {
        partitionIndex: identity.partition,
        errorCode: this.logManager.getTopicName(identity.topicId) === undefined
          ? unknownTopicId
          : unknownTopicOrPartition,
        errorMessage: null,
        currentLeader: noLeader(),
      };
    }
    const currentLeader = this.currentLeader(lookup.metadata);
    if (lookup.metadata.leaderId < 0) {
      return { partitionIndex: identity.partition, errorCode: leaderNotAvailable, errorMessage: null, currentLeader };
    }
    if (lookup.metadata.leaderId !== this.nodeId) {
      return { partitionIndex: identity.partition, errorCode: notLeaderOrFollower, errorMessage: null, currentLeader };
    }
    const runtime = this.partitions.get(runtimeKey(identity));
    if (!runtime) {
      return { partitionIndex: identity.partition, errorCode: invalidRecordState, errorMessage: null, currentLeader };
    }
    return this.enqueue(runtimeKey(identity), async () => {
      const expirationError = await this.expireLocks(runtime);
      if (expirationError !== 0) {
        return { partitionIndex: identity.partition, errorCode: expirationError, errorMessage: null, currentLeader };
      }
      const completions: KafkaShareStateRpcBatch[] = [];
      const renewals: LockedRange[] = [];
      for (const batch of batches) {
        const changes = this.collectAcknowledgementBatch(runtime, memberId, batch, apiVersion, isRenewAck);
        if (changes.errorCode !== 0) {
          return { partitionIndex: identity.partition, errorCode: changes.errorCode, errorMessage: null, currentLeader };
        }
        appendArray(completions, changes.completions);
        appendArray(renewals, changes.renewals);
      }
      if (completions.length > 0) {
        const errorCode = await this.persistState(runtime, coalesceStateBatches(completions));
        if (errorCode !== 0) {
          return { partitionIndex: identity.partition, errorCode, errorMessage: null, currentLeader };
        }
        for (const completion of completions) {
          this.removeLockRange(runtime, memberId, completion.firstOffset, completion.lastOffset);
          if (completion.deliveryState === 3) {
            this.scheduleDeadLetterQueueWrite(runtime, lookup, completion, clientRejectMessage);
          }
        }
      }
      const renewedUntil = Date.now() + this.recordLockDurationMs;
      for (const renewal of renewals) {
        this.renewLockRange(runtime, memberId, renewal.firstOffset, renewal.lastOffset, renewedUntil);
      }
      return { partitionIndex: identity.partition, errorCode: 0, errorMessage: null, currentLeader };
    });
  }

  private collectAcknowledgementBatch(
    runtime: SharePartitionRuntime,
    memberId: string,
    batch: {
      readonly firstOffset: bigint;
      readonly lastOffset: bigint;
      readonly acknowledgeTypes: readonly KafkaShareAcknowledgeType[];
    },
    apiVersion: number,
    isRenewAck: boolean,
  ): AcknowledgementChanges {
    const count = batch.lastOffset - batch.firstOffset + 1n;
    if (batch.firstOffset < 0n || batch.lastOffset < batch.firstOffset || batch.acknowledgeTypes.length === 0 ||
      (batch.acknowledgeTypes.length !== 1 && count !== BigInt(batch.acknowledgeTypes.length))) {
      return emptyAcknowledgementChanges(invalidRecordState);
    }
    const ranges = acknowledgementRanges(batch.firstOffset, batch.lastOffset, batch.acknowledgeTypes);
    if (ranges.length === 0) {
      return emptyAcknowledgementChanges(invalidRequest);
    }
    const completions: KafkaShareStateRpcBatch[] = [];
    const renewals: LockedRange[] = [];
    for (const range of ranges) {
      const changes = this.collectAcknowledgementRange(runtime, memberId, range, apiVersion, isRenewAck);
      if (changes.errorCode !== 0) {
        return changes;
      }
      appendArray(completions, changes.completions);
      appendArray(renewals, changes.renewals);
    }
    return { errorCode: 0, completions, renewals };
  }

  private collectAcknowledgementRange(
    runtime: SharePartitionRuntime,
    memberId: string,
    range: ReturnType<typeof acknowledgementRanges>[number],
    apiVersion: number,
    isRenewAck: boolean,
  ): AcknowledgementChanges {
    const { acknowledgeType: type } = range;
    if (type < 0 || type > 4 || (apiVersion < 2 && type === 4) || (isRenewAck && type !== 4)) {
      return emptyAcknowledgementChanges(invalidRequest);
    }
    const lockedRanges = findLockedRanges(runtime.locks, memberId, range.firstOffset, range.lastOffset);
    if (!lockedRanges) {
      return emptyAcknowledgementChanges(invalidRecordState);
    }
    if (type === 4) {
      return { errorCode: 0, completions: [], renewals: lockedRanges };
    }
    let deliveryState: KafkaShareStateRpcBatch['deliveryState'] = 4;
    if (type === 1) {
      deliveryState = 2;
    } else if (type === 2) {
      deliveryState = 0;
    } else if (type === 3 && this.deadLetterQueue?.isEnabledForGroup(runtime.identity.groupId) === true) {
      deliveryState = 3;
    }
    const completions = lockedRanges.map((lockedRange) => ({
      firstOffset: lockedRange.firstOffset,
      lastOffset: lockedRange.lastOffset,
      deliveryState,
      deliveryCount: lockedRange.deliveryCount,
    }));
    return { errorCode: 0, completions, renewals: [] };
  }

  private async loadPartition(
    identity: KafkaSharePartitionIdentity,
    lookup: SharePartitionLookup,
  ): Promise<{ readonly errorCode: number; readonly runtime?: SharePartitionRuntime }> {
    const key = runtimeKey(identity);
    const current = this.partitions.get(key);
    const leaderEpoch = lookup.metadata.leaderEpoch ?? -1;
    if (current && current.leaderEpoch === leaderEpoch) {
      return { errorCode: 0, runtime: current };
    }
    const client = this.stateClient();
    let persisted = await client.readState(identity, leaderEpoch);
    if (persisted.errorCode === invalidRequest) {
      const initialized = await client.initializeState(identity, 0, -1n);
      if (initialized.errorCode !== 0) {
        return { errorCode: initialized.errorCode };
      }
      persisted = await client.readState(identity, leaderEpoch);
    }
    if (persisted.errorCode !== 0) {
      return { errorCode: persisted.errorCode };
    }
    const startOffset = persisted.startOffset < lookup.log.logStartOffset
      ? lookup.log.logStartOffset
      : persisted.startOffset;
    const runtime: SharePartitionRuntime = {
      identity,
      locks: [],
      leaderEpoch,
      stateEpoch: persisted.stateEpoch,
      startOffset,
      deliveryCompleteCount: completedOffsetCount(persisted.stateBatches, startOffset),
      stateBatches: persisted.stateBatches.map((batch) => ({ ...batch })),
      nextOffset: 0n,
    };
    runtime.nextOffset = computeShareNextOffset(runtime.startOffset, runtime.stateBatches);
    if (persisted.startOffset !== startOffset) {
      const errorCode = await this.persistState(runtime, []);
      if (errorCode !== 0) {
        return { errorCode };
      }
    }
    this.partitions.set(key, runtime);
    const partitionKeys = this.partitionKeysByGroup.get(identity.groupId) ?? new Set<string>();
    partitionKeys.add(key);
    this.partitionKeysByGroup.set(identity.groupId, partitionKeys);
    this.resumeArchiving(runtime, lookup);
    return { errorCode: 0, runtime };
  }

  private resumeArchiving(runtime: SharePartitionRuntime, lookup: SharePartitionLookup): void {
    for (const batch of runtime.stateBatches) {
      if (batch.deliveryState === 3) {
        this.scheduleDeadLetterQueueWrite(runtime, lookup, batch, undefined);
      }
    }
  }

  private scheduleDeadLetterQueueWrite(
    runtime: SharePartitionRuntime,
    lookup: SharePartitionLookup,
    batch: KafkaShareStateRpcBatch,
    message: string | undefined,
  ): void {
    const key = `${runtimeKey(runtime.identity)}\u0000${batch.firstOffset}\u0000${batch.lastOffset}`;
    if (batch.deliveryState !== 3 || this.deadLetterQueueTaskKeys.has(key)) {
      return;
    }
    const entry: KafkaShareDeadLetterQueueEntry = {
      groupId: runtime.identity.groupId,
      sourceTopic: lookup.topicName,
      sourcePartition: runtime.identity.partition,
      firstOffset: batch.firstOffset,
      lastOffset: batch.lastOffset,
      deliveryCount: batch.deliveryCount,
      message,
      sourceLog: lookup.log,
    };
    this.deadLetterQueueTaskKeys.add(key);
    const operation = (async (): Promise<void> => {
      try {
        await this.deadLetterQueue?.enqueue(entry);
      } catch (cause) {
        shareFetchDebug('dead-letter queue write failed for group %s, topic %s partition %d offsets %s-%s: %O',
          entry.groupId, entry.sourceTopic, entry.sourcePartition, entry.firstOffset, entry.lastOffset, cause);
      }
      try {
        const errorCode = await this.enqueue(runtimeKey(runtime.identity), async () => {
          const stillArchiving = runtime.stateBatches.some((state) => state.deliveryState === 3 &&
            state.firstOffset <= batch.lastOffset && state.lastOffset >= batch.firstOffset);
          if (!stillArchiving) {
            return 0;
          }
          return this.persistState(runtime, [{ ...batch, deliveryState: 4 }]);
        });
        if (errorCode !== 0) {
          shareFetchDebug('could not persist archived state for group %s, topic %s partition %d offsets %s-%s: %d',
            entry.groupId, entry.sourceTopic, entry.sourcePartition, entry.firstOffset, entry.lastOffset, errorCode);
        }
      } catch (cause) {
        shareFetchDebug('could not persist archived state for group %s, topic %s partition %d offsets %s-%s: %O',
          entry.groupId, entry.sourceTopic, entry.sourcePartition, entry.firstOffset, entry.lastOffset, cause);
      }
    })();
    this.deadLetterQueueTasks.add(operation);
    void operation.finally(() => {
      this.deadLetterQueueTasks.delete(operation);
      this.deadLetterQueueTaskKeys.delete(key);
    });
  }

  private async persistState(
    runtime: SharePartitionRuntime,
    updates: readonly KafkaShareStateRpcBatch[],
  ): Promise<number> {
    const mergedBatches = mergeLocalStateBatches(runtime.stateBatches, updates, runtime.startOffset);
    const startOffset = advanceShareStartOffset(runtime.startOffset, mergedBatches);
    const stateBatches = stateBatchesFromOffset(mergedBatches, startOffset);
    const deliveryCompleteCount = completedOffsetCount(stateBatches, startOffset);
    const result = await this.stateClient().writeState(runtime.identity, {
      partition: runtime.identity.partition,
      stateEpoch: runtime.stateEpoch,
      leaderEpoch: runtime.leaderEpoch,
      startOffset,
      deliveryCompleteCount,
      stateBatches: updates,
    });
    if (result.errorCode !== 0) {
      return result.errorCode;
    }
    runtime.stateBatches = stateBatches;
    runtime.startOffset = startOffset;
    runtime.deliveryCompleteCount = deliveryCompleteCount;
    runtime.nextOffset = computeShareNextOffset(runtime.startOffset, runtime.stateBatches);
    this.shareStateGeneration = notifyGenerationChange(this.shareStateWaiters, this.shareStateGeneration);
    return 0;
  }

  private lookupPartition(topicId: string, partitionIndex: number): SharePartitionLookup | undefined {
    const topicName = this.logManager.getTopicName(topicId);
    if (!topicName) {
      return undefined;
    }
    const metadata = this.logManager.getTopicPartitionMetadata(topicName)[partitionIndex];
    const log = this.logManager.getTopic(topicName)?.[partitionIndex];
    if (!metadata || !log || partitionIndex < 0) {
      return undefined;
    }
    return { topicName, metadata, log };
  }

  private partitionMetadata(topicId: string, partitionIndex: number): KafkaTopicPartitionMetadata | undefined {
    const topicName = this.logManager.getTopicName(topicId);
    return topicName ? this.logManager.getTopicPartitionMetadata(topicName)[partitionIndex] : undefined;
  }

  private currentLeader(metadata: KafkaTopicPartitionMetadata): { readonly leaderId: number; readonly leaderEpoch: number } {
    return { leaderId: metadata.leaderId, leaderEpoch: metadata.leaderEpoch ?? -1 };
  }

  private nextAvailableOffset(runtime: SharePartitionRuntime): bigint | undefined {
    const batches = [...runtime.stateBatches].sort((left, right) =>
      compareOrderedScalars(left.firstOffset, right.firstOffset));
    for (const batch of batches) {
      if (batch.deliveryState !== 0 || batch.lastOffset < runtime.startOffset) {
        continue;
      }
      let offset = batch.firstOffset < runtime.startOffset ? runtime.startOffset : batch.firstOffset;
      while (offset <= batch.lastOffset) {
        const lock = runtime.locks.find((range) => range.firstOffset <= offset && range.lastOffset >= offset);
        if (!lock) {
          return offset;
        }
        offset = lock.lastOffset + 1n;
      }
    }
    return undefined;
  }

  private nextLockExpiry(session: ShareSession): number | undefined {
    let earliest: number | undefined;
    for (const partition of session.partitions.values()) {
      const runtime = this.partitions.get(runtimeKey({
        groupId: session.groupId,
        topicId: partition.topicId,
        partition: partition.partitionIndex,
      }));
      for (const lock of runtime?.locks ?? []) {
        if (lock.expiresAt > Date.now() && (earliest === undefined || lock.expiresAt < earliest)) {
          earliest = lock.expiresAt;
        }
      }
    }
    return earliest;
  }

  private async waitForFetchChange(
    logGeneration: number,
    shareStateGeneration: number,
    timeoutMs: number,
    signal: AbortSignal,
  ): Promise<void> {
    if (signal.aborted) {
      return;
    }
    const waitController = new AbortController();
    const abortWait = (): void => waitController.abort();
    signal.addEventListener('abort', abortWait, { once: true });
    try {
      await Promise.race([
        this.logManager.waitForDataAfter(logGeneration, timeoutMs, waitController.signal),
        waitForGenerationChange(
          shareStateGeneration,
          () => this.shareStateGeneration,
          timeoutMs,
          waitController.signal,
          this.shareStateWaiters,
        ),
      ]);
    } finally {
      signal.removeEventListener('abort', abortWait);
      waitController.abort();
    }
  }

  private async expireLocks(runtime: SharePartitionRuntime): Promise<number> {
    const now = Date.now();
    const expired = runtime.locks.filter((lock) => lock.expiresAt <= now);
    if (expired.length === 0) {
      return 0;
    }
    const updates = coalesceStateBatches(expired.map((lock) => ({
      firstOffset: lock.firstOffset,
      lastOffset: lock.lastOffset,
      deliveryState: 0,
      deliveryCount: lock.deliveryCount,
    })));
    const errorCode = await this.persistState(runtime, updates);
    if (errorCode !== 0) {
      return errorCode;
    }
    const expiredSet = new Set(expired);
    runtime.locks.splice(0, runtime.locks.length, ...runtime.locks.filter((lock) => !expiredSet.has(lock)));
    for (const lock of expired) {
      if (runtime.nextOffset > lock.firstOffset) {
        runtime.nextOffset = lock.firstOffset;
      }
    }
    return 0;
  }

  private removeLockRange(
    runtime: SharePartitionRuntime,
    memberId: string,
    firstOffset: bigint,
    lastOffset: bigint,
  ): void {
    runtime.locks.splice(0, runtime.locks.length, ...rewriteLockRange(
      runtime.locks,
      memberId,
      firstOffset,
      lastOffset,
      undefined,
    ));
  }

  private renewLockRange(
    runtime: SharePartitionRuntime,
    memberId: string,
    firstOffset: bigint,
    lastOffset: bigint,
    expiresAt: number,
  ): void {
    runtime.locks.splice(0, runtime.locks.length, ...rewriteLockRange(
      runtime.locks,
      memberId,
      firstOffset,
      lastOffset,
      expiresAt,
    ));
  }

  private async releaseSession(session: ShareSession): Promise<void> {
    const key = shareSessionKey(session.groupId, session.memberId);
    if (this.sessions.get(key) !== session) {
      return;
    }
    this.sessions.delete(key);
    await this.releaseSessionPartitions(session, [...session.partitions.values()]);
    this.removeIdlePartitionsForEmptyGroup(session.groupId);
  }

  private removeIdlePartitionsForEmptyGroup(groupId: string): void {
    if ([...this.sessions.values()].some((session) => session.groupId === groupId)) {
      return;
    }
    const partitionKeys = this.partitionKeysByGroup.get(groupId);
    if (!partitionKeys) {
      return;
    }
    const now = Date.now();
    const partitionKeySnapshot = Array.from(partitionKeys);
    for (const key of partitionKeySnapshot) {
      const runtime = this.partitions.get(key);
      if (!runtime || runtime.locks.some((lock) => lock.expiresAt > now)) {
        continue;
      }
      this.removePartitionRuntime(key, runtime);
    }
  }

  private removePartitionRuntime(key: string, runtime: SharePartitionRuntime): void {
    this.partitions.delete(key);
    const partitionKeys = this.partitionKeysByGroup.get(runtime.identity.groupId);
    partitionKeys?.delete(key);
    if (partitionKeys?.size === 0) {
      this.partitionKeysByGroup.delete(runtime.identity.groupId);
    }
  }

  private async releaseSessionPartitions(
    session: ShareSession,
    partitions: readonly ShareSessionPartition[],
  ): Promise<number> {
    const errors = await Promise.all(partitions.map(async (partition) => {
      const runtime = this.partitions.get(runtimeKey({
        groupId: session.groupId,
        topicId: partition.topicId,
        partition: partition.partitionIndex,
      }));
      if (!runtime) {
        return 0;
      }
      return this.enqueue(runtimeKey(runtime.identity), async () => {
        const owned = runtime.locks.filter((lock) => lock.memberId === session.memberId);
        if (owned.length === 0) {
          return 0;
        }
        const updates = coalesceStateBatches(owned.map((lock) => ({
          firstOffset: lock.firstOffset,
          lastOffset: lock.lastOffset,
          deliveryState: 0,
          deliveryCount: lock.deliveryCount,
        })));
        const persistError = await this.persistState(runtime, updates);
        if (persistError !== 0) {
          return persistError;
        }
        for (const lock of owned) {
          this.removeLockRange(runtime, session.memberId, lock.firstOffset, lock.lastOffset);
        }
        return 0;
      }).catch(() => coordinatorNotAvailable);
    }));
    return errors.find((errorCode) => errorCode !== 0) ?? 0;
  }

  private enqueue<Value>(key: string, action: () => Promise<Value>): Promise<Value> {
    const previous = this.partitionTails.get(key) ?? Promise.resolve();
    const result = previous.then(action);
    const tail = result.then(() => undefined, () => undefined);
    this.partitionTails.set(key, tail);
    void tail.then(() => {
      if (this.partitionTails.get(key) === tail) {
        this.partitionTails.delete(key);
      }
    });
    return result;
  }

  private nodeEndpoints(responses: Iterable<KafkaShareFetchPartitionResponse>, listenerName?: string): KafkaShareNodeEndpoint[] {
    return this.nodeEndpointsFromLeaders([...responses].map(({ currentLeader }) => currentLeader), listenerName);
  }

  private nodeEndpointsFromLeaders(leaders: readonly { readonly leaderId: number; readonly leaderEpoch: number }[],
    listenerName?: string): KafkaShareNodeEndpoint[] {
    const leaderIds = new Set(leaders.map(({ leaderId }) => leaderId).filter((nodeId) => nodeId >= 0));
    return this.brokers(listenerName)
      .filter((broker) => leaderIds.has(broker.nodeId) && broker.port > 0)
      .map((broker) => ({ nodeId: broker.nodeId, host: broker.host, port: broker.port, rack: null }));
  }

  private emptyFetchResponse(apiVersion: number, errorCode: number): KafkaShareFetchResponse {
    let errorMessage: string | null = null;
    if (errorCode === shareSessionLimitReached) {
      errorMessage = 'Share fetch session limit reached.';
    } else if (errorCode === coordinatorNotAvailable) {
      errorMessage = 'Share coordinator is not available.';
    }
    return {
      throttleTimeMs: 0,
      errorCode,
      errorMessage,
      acquisitionLockTimeoutMs: errorCode === 0 && apiVersion >= 1 ? this.recordLockDurationMs : 0,
      responses: [],
      nodeEndpoints: [],
    };
  }

  private emptyAcknowledgeResponse(errorCode: number): KafkaShareAcknowledgeResponse {
    return {
      throttleTimeMs: 0,
      errorCode,
      errorMessage: null,
      acquisitionLockTimeoutMs: 0,
      responses: [],
      nodeEndpoints: [],
    };
  }

}

function emptyAcknowledgementChanges(errorCode: number): AcknowledgementChanges {
  return { errorCode, completions: [], renewals: [] };
}
