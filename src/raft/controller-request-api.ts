import { fencedLeaderEpoch, inconsistentClusterId, invalidRequest, invalidVoterKey, messageTooLarge, notLeaderOrFollower, unknownLeaderEpoch, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaBootstrapVoter, KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';
import { encodeVoteResponse, type KafkaVoteRequest, type KafkaVoteResponse } from './protocol.js';
import { encodeBeginQuorumEpochResponse, encodeEndQuorumEpochResponse, type KafkaBeginQuorumEpochRequest, type KafkaEndQuorumEpochRequest } from './epoch-protocol.js';
import { encodeRaftFetchResponseV12, metadataTopicId, type KafkaRaftFetchPartitionResponse, type KafkaRaftFetchRequest } from './fetch-protocol.js';
import { decodeFetchSnapshotRequest, encodeFetchSnapshotResponse, fetchSnapshotMaxVersion, fetchSnapshotMinVersion, positionOutOfRangeErrorCode, snapshotNotFoundErrorCode } from './fetch-snapshot-protocol.js';
import { encodeFetchResponse, type KafkaFetchRequest, type KafkaFetchResponsePartitionInput } from '../protocol/fetch.js';
import { noDirectoryId, controllerNodeEndpoint, encodeTopLevelVoteError, emptyVoteTopic } from './controller-helpers.js';
import { KafkaRaftControllerPartitionApi } from './controller-partition-api.js';

type KafkaRaftFetchResponseBudget = {
  readonly maxResponseBytes: number;
  readonly reserveBytes: (bytes: number) => Promise<void>;
  readonly releaseBytes: (bytes: number) => void;
};

function hasValidMetadataFetchEnvelope(request: KafkaFetchRequest): boolean {
  return request.maxWaitMs >= 0 && request.minBytes >= 0 && request.maxBytes >= 0 && request.isolationLevel === 0;
}

export class KafkaRaftControllerRequestApi extends KafkaRaftControllerPartitionApi {
  async handleBeginQuorumEpochRequest(request: KafkaBeginQuorumEpochRequest): Promise<Uint8Array> {
      const apiVersion = request.apiVersion ?? 1;
      if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
        return encodeBeginQuorumEpochResponse({ apiVersion, errorCode: inconsistentClusterId, topics: [] });
      }
      if (!this.isValidBeginQuorumEpochRequest(request, apiVersion)) {
        return encodeBeginQuorumEpochResponse({ apiVersion, errorCode: invalidRequest, topics: [] });
      }
      const partition = request.topics[0]!.partitions[0]!;
      const leader = this.currentVoters.find((voter) => voter.nodeId === partition.leaderId);
      if (!leader || !this.isValidBeginQuorumEpochPartition(request, partition, leader, apiVersion)) {
        return encodeBeginQuorumEpochResponse({
          apiVersion,
          errorCode: invalidVoterKey,
          topics: [],
        });
      }

      let errorCode = 0;
      await this.updateQuorumState((state) => {
        if (partition.leaderEpoch < state.leaderEpoch ||
          (partition.leaderEpoch === state.leaderEpoch && state.leaderId >= 0 &&
            state.leaderId !== partition.leaderId)) {
          errorCode = fencedLeaderEpoch;
          return state;
        }
        // Repeat heartbeats refresh liveness without rewriting the durable vote.
        if (partition.leaderEpoch === state.leaderEpoch && partition.leaderId === state.leaderId) {
          return state;
        }
        return {
          ...state,
          leaderId: partition.leaderId,
          leaderEpoch: partition.leaderEpoch,
          votedId: partition.leaderEpoch > state.leaderEpoch ? partition.leaderId : state.votedId,
          votedDirectoryId: partition.leaderEpoch > state.leaderEpoch ? leader.directoryId : state.votedDirectoryId,
        };
      });
      if (errorCode === 0) {
        this.lastLeaderContactAt = Date.now();
        this.scheduleElectionTimeout();
        this.scheduleFollowerFetch();
      }
      const nodeEndpoints = this.currentLeaderEndpoints();
      return encodeBeginQuorumEpochResponse({
        apiVersion,
        errorCode: 0,
        topics: [{
          name: '__cluster_metadata',
          partitions: [{
            partitionIndex: partition.partitionIndex,
            errorCode,
            leaderId: this.leaderId,
            leaderEpoch: this.epoch,
          }],
        }],
        ...(nodeEndpoints.length > 0 ? { nodeEndpoints } : {}),
      });
    }

  async handleEndQuorumEpochRequest(request: KafkaEndQuorumEpochRequest): Promise<Uint8Array> {
      const apiVersion = request.apiVersion ?? 1;
      if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
        return encodeEndQuorumEpochResponse({ apiVersion, errorCode: inconsistentClusterId, topics: [] });
      }
      if (!this.isValidEndQuorumEpochRequest(request, apiVersion)) {
        return encodeEndQuorumEpochResponse({ apiVersion, errorCode: invalidRequest, topics: [] });
      }
      const partition = request.topics[0]!.partitions[0]!;
      const leader = this.currentVoters.find((voter) => voter.nodeId === partition.leaderId);
      const errorCode = this.endQuorumEpochPartitionError(request, partition, leader, apiVersion);
      if (errorCode === 0) {
        if (this.followerFetchTimer !== undefined) {
          clearTimeout(this.followerFetchTimer);
          this.followerFetchTimer = undefined;
        }
        this.lastLeaderContactAt = Date.now() - this.electionTimeoutMs;
        this.scheduleElectionTimeout(this.preferredCandidateDelay(partition.preferredCandidates));
      }
      const nodeEndpoints = this.currentLeaderEndpoints();
      return encodeEndQuorumEpochResponse({
        apiVersion,
        errorCode: 0,
        topics: [{
          name: '__cluster_metadata',
          partitions: [{
            partitionIndex: partition.partitionIndex,
            errorCode,
            leaderId: this.leaderId,
            leaderEpoch: this.epoch,
          }],
        }],
        ...(nodeEndpoints.length > 0 ? { nodeEndpoints } : {}),
      });
    }

  private isValidBeginQuorumEpochRequest(request: KafkaBeginQuorumEpochRequest, apiVersion: number): boolean {
    const topic = request.topics[0];
    const partition = topic?.partitions[0];
    const expectedApiVersion = this.identity.kraftVersion === 0 ? 0 : 1;
    return apiVersion === expectedApiVersion && this.localIsVoter &&
      (apiVersion === 0 || request.voterId === this.identity.nodeId) &&
      request.topics.length === 1 && topic?.name === '__cluster_metadata' &&
      topic.partitions.length === 1 && partition?.partitionIndex === 0;
  }

  private isValidBeginQuorumEpochPartition(
    request: KafkaBeginQuorumEpochRequest,
    partition: KafkaBeginQuorumEpochRequest['topics'][number]['partitions'][number],
    leader: KafkaBootstrapVoter,
    apiVersion: number,
  ): boolean {
    return partition.leaderEpoch >= 0 &&
      (apiVersion === 0 || partition.voterDirectoryId === this.identity.directoryId) &&
      (apiVersion === 0 || hasKnownControllerEndpoint(leader, request.leaderEndpoints));
  }

  private isValidEndQuorumEpochRequest(request: KafkaEndQuorumEpochRequest, apiVersion: number): boolean {
    const topic = request.topics[0];
    const partition = topic?.partitions[0];
    const expectedApiVersion = this.identity.kraftVersion === 0 ? 0 : 1;
    return apiVersion === expectedApiVersion && request.topics.length === 1 &&
      topic?.name === '__cluster_metadata' && topic.partitions.length === 1 && partition?.partitionIndex === 0;
  }

  private endQuorumEpochPartitionError(
    request: KafkaEndQuorumEpochRequest,
    partition: KafkaEndQuorumEpochRequest['topics'][number]['partitions'][number],
    leader: KafkaBootstrapVoter | undefined,
    apiVersion: number,
  ): number {
    if (!leader || partition.leaderEpoch < 0 ||
      (apiVersion >= 1 && !hasKnownControllerEndpoint(leader, request.leaderEndpoints))) {
      return invalidVoterKey;
    }
    if (partition.leaderEpoch < this.epoch) {
      return fencedLeaderEpoch;
    }
    if (partition.leaderEpoch > this.epoch) {
      return unknownLeaderEpoch;
    }
    return partition.leaderId === this.leaderId ? 0 : fencedLeaderEpoch;
  }

  async handleVoteRequest(request: KafkaVoteRequest): Promise<Uint8Array> {
    if (this.identity.kraftVersion === 0 && request.apiVersion !== 0) {
      return encodeTopLevelVoteError(request.apiVersion, invalidRequest);
    }
    const validation = this.validateVoteRequest(request);
    if (validation.kind === 'top-level-error') {
      return encodeTopLevelVoteError(request.apiVersion, validation.errorCode);
    }
    if (validation.kind === 'partition-error') {
      return this.votePartitionErrorResponse(request, validation.partitionIndex, validation.errorCode);
    }
    const result = await this.recordVote(request, validation.partition, validation.candidate);
    return encodeVoteResponse({
      ...this.voteResponse(request.apiVersion),
      topics: [emptyVoteTopic(
        validation.partition.partitionIndex,
        result.errorCode,
        this.leaderId,
        this.epoch,
        result.voteGranted,
      )],
    });
  }

  private validateVoteRequest(request: KafkaVoteRequest) {
    const headerError = this.voteRequestHeaderError(request);
    if (headerError !== undefined) {
      return { kind: 'top-level-error' as const, errorCode: headerError };
    }
    const partition = request.topics[0]!.partitions[0]!;
    if (!this.isValidVotePartition(partition)) {
      return {
        kind: 'partition-error' as const,
        errorCode: invalidRequest,
        partitionIndex: partition.partitionIndex,
      };
    }
    const candidate = this.voteCandidate(request, partition);
    if ('errorCode' in candidate) {
      return { kind: 'partition-error' as const, errorCode: candidate.errorCode, partitionIndex: partition.partitionIndex };
    }
    return { kind: 'valid' as const, partition, candidate: candidate.candidate };
  }

  private voteRequestHeaderError(request: KafkaVoteRequest): number | undefined {
    if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      return inconsistentClusterId;
    }
    const topic = request.topics[0];
    if (request.topics.length !== 1 || topic?.name !== '__cluster_metadata' ||
      topic.partitions.length !== 1 || topic.partitions[0]?.partitionIndex !== 0) {
      return invalidRequest;
    }
    return undefined;
  }

  private isValidVotePartition(
    partition: KafkaVoteRequest['topics'][number]['partitions'][number],
  ): boolean {
    return partition.replicaId >= 0 && partition.replicaEpoch >= 0 &&
      partition.lastOffset >= 0n && partition.lastOffsetEpoch >= 0 &&
      (partition.preVote
        ? partition.lastOffsetEpoch <= partition.replicaEpoch
        : partition.lastOffsetEpoch < partition.replicaEpoch);
  }

  private voteCandidate(
    request: KafkaVoteRequest,
    partition: KafkaVoteRequest['topics'][number]['partitions'][number],
  ) {
    if (!this.localIsVoter) {
      return { errorCode: invalidVoterKey };
    }
    if (request.voterId >= 0 && (request.voterId !== this.identity.nodeId ||
      (partition.voterDirectoryId !== null && partition.voterDirectoryId !== noDirectoryId &&
        partition.voterDirectoryId !== this.identity.directoryId))) {
      return { errorCode: invalidVoterKey };
    }
    const candidate = this.currentVoters.find((voter) => voter.nodeId === partition.replicaId);
    if (!candidate || (partition.replicaDirectoryId !== null &&
      partition.replicaDirectoryId !== candidate.directoryId)) {
      return { errorCode: invalidVoterKey };
    }
    if (partition.replicaEpoch < this.epoch) {
      return { errorCode: fencedLeaderEpoch };
    }
    return { candidate };
  }

  private votePartitionErrorResponse(
    request: KafkaVoteRequest,
    partitionIndex: number,
    errorCode: number,
  ): Uint8Array {
    return encodeVoteResponse({
      ...this.voteResponse(request.apiVersion),
      topics: [emptyVoteTopic(partitionIndex, errorCode, this.identity.nodeId, this.epoch)],
    });
  }

  private async recordVote(
    request: KafkaVoteRequest,
    partition: KafkaVoteRequest['topics'][number]['partitions'][number],
    candidate: KafkaRaftControllerRequestApi['currentVoters'][number],
  ) {
    const logManager = this.logManager;
    const localLastEpoch = logManager?.metadataLogLastFetchedEpoch ?? 0;
    const localEndOffset = logManager?.metadataLogEndOffset ?? 0n;
    const candidateIsUpToDate = partition.lastOffsetEpoch > localLastEpoch ||
      (partition.lastOffsetEpoch === localLastEpoch && partition.lastOffset >= localEndOffset);
    let errorCode = 0;
    let voteGranted = false;
    await this.updateQuorumState((state) => {
      if (partition.replicaEpoch < state.leaderEpoch) {
        errorCode = fencedLeaderEpoch;
        return state;
      }
      let nextState = state;
      if (!partition.preVote && partition.replicaEpoch > state.leaderEpoch) {
        nextState = {
          ...state,
          leaderId: -1,
          leaderEpoch: partition.replicaEpoch,
          votedId: -1,
          votedDirectoryId: noDirectoryId,
        };
      }
      if (partition.preVote && nextState.leaderId >= 0 &&
        Date.now() - this.lastLeaderContactAt < this.electionTimeoutMs) {
        return nextState;
      }
      const votedForAnotherCandidate = !partition.preVote && nextState.votedId >= 0 &&
        (nextState.votedId !== candidate.nodeId ||
          (nextState.votedDirectoryId !== noDirectoryId &&
            nextState.votedDirectoryId !== candidate.directoryId));
      const conflictingLeader = !partition.preVote && nextState.leaderId >= 0 &&
        nextState.leaderId !== candidate.nodeId;
      if (!candidateIsUpToDate || conflictingLeader || votedForAnotherCandidate) {
        return nextState;
      }
      voteGranted = true;
      if (partition.preVote || (nextState.votedId === candidate.nodeId &&
        nextState.votedDirectoryId === candidate.directoryId)) {
        return nextState;
      }
      return {
        ...nextState,
        leaderId: -1,
        votedId: candidate.nodeId,
        votedDirectoryId: candidate.directoryId,
      };
    });
    if (voteGranted && !partition.preVote) {
      this.scheduleElectionTimeout();
    }
    return { errorCode, voteGranted };
  }

  async handleFetchRequestV12(
    request: KafkaRaftFetchRequest,
    logManager: KafkaLogManager,
    signal: AbortSignal,
    responseBudget?: KafkaRaftFetchResponseBudget,
  ): Promise<Uint8Array | null> {
    const requestError = this.raftFetchRequestError(request);
    if (requestError !== undefined) {
      return encodeRaftFetchResponseV12({ errorCode: requestError, sessionId: 0, topics: [] });
    }
    const partition = request.topics[0]?.partitions[0];
    if (!partition) {
      return encodeRaftFetchResponseV12({ errorCode: invalidRequest, sessionId: 0, topics: [] });
    }
    const partitionError = this.raftFetchPartitionError(partition);
    if (partitionError !== 0) {
      return this.fetchErrorResponse(partition.partitionIndex, partitionError, logManager);
    }
    if (!this.isLeader) {
      return this.fetchErrorResponse(partition.partitionIndex, notLeaderOrFollower, logManager);
    }
    if (partition.fetchOffset < logManager.metadataLogStartOffset) {
      return this.metadataSnapshotFetchResponse(partition.partitionIndex, logManager);
    }
    const divergingEpoch = logManager.validateMetadataFetchOffsetAndEpoch(
      partition.fetchOffset,
      partition.lastFetchedEpoch,
    );
    if (divergingEpoch) {
      return encodeRaftFetchResponseV12({
        errorCode: 0,
        sessionId: 0,
        topics: [{
          name: '__cluster_metadata',
          partitions: [this.fetchPartitionResponse(partition.partitionIndex, 0, null, logManager, divergingEpoch)],
        }],
      });
    }
    this.recordReplicaFetch(
      request.replicaId,
      partition.fetchOffset,
      logManager,
      partition.replicaDirectoryId,
    );
    return this.waitForMetadataFetch(request, partition, logManager, signal, responseBudget);
  }

  async handleFetchApiRequest(
    apiVersion: number,
    request: KafkaFetchRequest,
    logManager: KafkaLogManager,
    signal: AbortSignal,
    responseBudget?: KafkaRaftFetchResponseBudget,
  ): Promise<Uint8Array | null> {
    if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      return encodeFetchResponse(apiVersion, [], { errorCode: inconsistentClusterId, sessionId: 0 });
    }
    if (!hasValidMetadataFetchEnvelope(request)) {
      return encodeFetchResponse(apiVersion, [], { errorCode: invalidRequest, sessionId: 0 });
    }

    const topic = request.topics[0];
    const partition = topic?.partitions[0];
    const isMetadataTopic = apiVersion >= 13
      ? topic?.topicId === metadataTopicId
      : topic?.name === '__cluster_metadata';
    if (request.topics.length !== 1 || !topic || !isMetadataTopic || topic.partitions.length !== 1 ||
      partition?.partitionIndex !== 0) {
      return encodeFetchResponse(apiVersion, [], { errorCode: invalidRequest, sessionId: 0 });
    }
    if (!partition || partition.fetchOffset < 0n || partition.lastFetchedEpoch < 0 ||
      partition.lastFetchedEpoch > partition.currentLeaderEpoch) {
      return this.encodeFetchApiErrorPartitionResponse(apiVersion, 0, invalidRequest, logManager);
    }

    const partitionError = this.raftFetchPartitionError(partition);
    if (partitionError !== 0) {
      return this.encodeFetchApiErrorPartitionResponse(
        apiVersion,
        partition.partitionIndex,
        partitionError,
        logManager,
      );
    }
    if (!this.isLeader) {
      return this.encodeFetchApiErrorPartitionResponse(
        apiVersion,
        partition.partitionIndex,
        notLeaderOrFollower,
        logManager,
      );
    }
    if (partition.fetchOffset < logManager.metadataLogStartOffset) {
      const snapshot = logManager.latestMetadataSnapshot;
      if (!snapshot || snapshot.endOffset !== logManager.metadataLogStartOffset) {
        throw new KafkaProtocolError('Kafka metadata log start offset has no matching snapshot');
      }
      return this.encodeFetchApiPartitionResponse(
        apiVersion,
        partition.partitionIndex,
        0,
        null,
        logManager,
        undefined,
        { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
      );
    }

    const divergingEpoch = logManager.validateMetadataFetchOffsetAndEpoch(
      partition.fetchOffset,
      partition.lastFetchedEpoch,
    );
    if (divergingEpoch) {
      return this.encodeFetchApiPartitionResponse(
        apiVersion,
        partition.partitionIndex,
        0,
        null,
        logManager,
        divergingEpoch,
      );
    }

    this.recordReplicaFetch(
      request.replicaId,
      partition.fetchOffset,
      logManager,
      partition.replicaDirectoryId,
    );
    return this.waitForMetadataFetchApi(apiVersion, request, partition, logManager, signal, responseBudget);
  }

  private async waitForMetadataFetchApi(
    apiVersion: number,
    request: KafkaFetchRequest,
    partition: KafkaFetchRequest['topics'][number]['partitions'][number],
    logManager: KafkaLogManager,
    signal: AbortSignal,
    responseBudget?: KafkaRaftFetchResponseBudget,
  ): Promise<Uint8Array | null> {
    const startedAt = Date.now();
    const responseLimit = Math.min(responseBudget?.maxResponseBytes ?? 100 * 1024 * 1024, 100 * 1024 * 1024);
    const responseDataLimit = Math.max(0, responseLimit - 1_024);
    const responseReservationBytes = responseLimit * 2;
    while (true) {
      if (signal.aborted) {
        return null;
      }
      const leaderError = this.currentRaftFetchLeaderError(partition);
      if (leaderError !== 0) {
        return this.encodeFetchApiErrorPartitionResponse(
          apiVersion,
          partition.partitionIndex,
          leaderError,
          logManager,
        );
      }

      const generation = logManager.dataGeneration;
      const hasData = partition.fetchOffset < logManager.metadataLogEndOffset;
      if (hasData) {
        await responseBudget?.reserveBytes(responseReservationBytes);
      }
      const maxBytes = Math.max(0, Math.min(request.maxBytes, partition.maxBytes, responseDataLimit));
      const fetched = await logManager.fetchMetadataLog(partition.fetchOffset, maxBytes, responseDataLimit);
      if (fetched.oversizedBatch) {
        return this.encodeFetchApiErrorPartitionResponse(
          apiVersion,
          partition.partitionIndex,
          messageTooLarge,
          logManager,
        );
      }

      const records = fetched.records;
      const remainingWaitMs = request.maxWaitMs - (Date.now() - startedAt);
      const highWatermarkUpdated = partition.highWatermark !== undefined &&
        partition.highWatermark < logManager.metadataLogHighWatermark;
      if ((records?.byteLength ?? 0) >= request.minBytes || request.maxWaitMs === 0 || remainingWaitMs <= 0 ||
        highWatermarkUpdated) {
        return this.encodeFetchApiPartitionResponse(
          apiVersion,
          partition.partitionIndex,
          0,
          records,
          logManager,
        );
      }
      if (hasData) {
        responseBudget?.releaseBytes(responseReservationBytes);
      }
      await logManager.waitForDataAfter(generation, remainingWaitMs, signal);
    }
  }

  private encodeFetchApiPartitionResponse(
    apiVersion: number,
    partitionIndex: number,
    errorCode: number,
    records: Uint8Array | null,
    logManager: KafkaLogManager,
    divergingEpoch?: { readonly epoch: number; readonly endOffset: bigint },
    snapshotId?: { readonly endOffset: bigint; readonly epoch: number },
    highWatermark?: bigint,
  ): Uint8Array {
    const raftPartition = this.fetchPartitionResponse(partitionIndex, errorCode, records, logManager, divergingEpoch);
    const partition: KafkaFetchResponsePartitionInput = {
      partitionIndex: raftPartition.partitionIndex,
      errorCode: raftPartition.errorCode,
      highWatermark: highWatermark ?? raftPartition.highWatermark,
      lastStableOffset: raftPartition.lastStableOffset,
      logStartOffset: raftPartition.logStartOffset,
      abortedTransactions: null,
      preferredReadReplica: -1,
      records: raftPartition.records,
      currentLeader: {
        leaderId: raftPartition.currentLeaderId,
        leaderEpoch: raftPartition.currentLeaderEpoch,
      },
      ...(divergingEpoch === undefined ? {} : { divergingEpoch }),
      ...(snapshotId === undefined ? {} : { snapshotId }),
    };
    const nodeEndpoints = apiVersion >= 17 ? this.fetchLeaderEndpoints() : [];
    return encodeFetchResponse(apiVersion, [{
      name: apiVersion < 13 ? '__cluster_metadata' : null,
      ...(apiVersion < 13 ? {} : { topicId: metadataTopicId }),
      partitions: [partition],
    }], {
      errorCode: 0,
      sessionId: 0,
      ...(nodeEndpoints.length === 0 ? {} : { nodeEndpoints }),
    });
  }

  private encodeFetchApiErrorPartitionResponse(
    apiVersion: number,
    partitionIndex: number,
    errorCode: number,
    logManager: KafkaLogManager,
  ): Uint8Array {
    return this.encodeFetchApiPartitionResponse(
      apiVersion,
      partitionIndex,
      errorCode,
      null,
      logManager,
      undefined,
      undefined,
      -1n,
    );
  }

  private fetchLeaderEndpoints(): ReturnType<typeof this.currentLeaderEndpoints> {
    const leaderId = this.leaderId;
    if (leaderId < 0) {
      return [];
    }
    const leader = this.currentVoters.find((voter) => voter.nodeId === leaderId);
    const endpoint = leader?.endpoints.find(({ name }) => name === this.identity.controllerEndpoint.name);
    return endpoint === undefined ? [] : [controllerNodeEndpoint(leaderId, endpoint)];
  }

  private raftFetchRequestError(request: KafkaRaftFetchRequest): number | undefined {
    if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
      return inconsistentClusterId;
    }
    if (request.maxWaitMs < 0 || request.minBytes < 0 || request.maxBytes < 0 ||
      request.isolationLevel !== 0 || request.topics.length !== 1 ||
      request.topics[0]?.name !== '__cluster_metadata' || request.topics[0].partitions.length !== 1 ||
      request.topics[0].partitions[0]?.partitionIndex !== 0) {
      return invalidRequest;
    }
    return undefined;
  }

  private raftFetchPartitionError(
    partition: KafkaRaftFetchRequest['topics'][number]['partitions'][number],
  ): number {
    if (partition.fetchOffset < 0n || partition.lastFetchedEpoch < 0 ||
      partition.lastFetchedEpoch > this.epoch || partition.maxBytes < 0) {
      return invalidRequest;
    }
    if (partition.currentLeaderEpoch < this.epoch) {
      return fencedLeaderEpoch;
    }
    if (partition.currentLeaderEpoch > this.epoch) {
      return unknownLeaderEpoch;
    }
    return 0;
  }

  private metadataSnapshotFetchResponse(
    partitionIndex: number,
    logManager: KafkaLogManager,
  ): Uint8Array {
    const snapshot = logManager.latestMetadataSnapshot;
    if (!snapshot || snapshot.endOffset !== logManager.metadataLogStartOffset) {
      throw new KafkaProtocolError('Kafka metadata log start offset has no matching snapshot');
    }
    return encodeRaftFetchResponseV12({
      errorCode: 0,
      sessionId: 0,
      topics: [{
        name: '__cluster_metadata',
        partitions: [{
          ...this.fetchPartitionResponse(partitionIndex, 0, null, logManager),
          snapshotId: { endOffset: snapshot.endOffset, epoch: snapshot.epoch },
        }],
      }],
    });
  }

  private async waitForMetadataFetch(
    request: KafkaRaftFetchRequest,
    partition: KafkaRaftFetchRequest['topics'][number]['partitions'][number],
    logManager: KafkaLogManager,
    signal: AbortSignal,
    responseBudget?: KafkaRaftFetchResponseBudget,
  ): Promise<Uint8Array | null> {
    const startedAt = Date.now();
    const responseLimit = Math.min(responseBudget?.maxResponseBytes ?? 100 * 1024 * 1024, 100 * 1024 * 1024);
    const responseDataLimit = Math.max(0, responseLimit - 1_024);
    const responseReservationBytes = responseLimit * 2;
    while (true) {
      if (signal.aborted) {
        return null;
      }
      const leaderError = this.currentRaftFetchLeaderError(partition);
      if (leaderError !== 0) {
        return this.fetchErrorResponse(partition.partitionIndex, leaderError, logManager);
      }
      const generation = logManager.dataGeneration;
      const hasData = partition.fetchOffset < logManager.metadataLogEndOffset;
      if (hasData) {
        await responseBudget?.reserveBytes(responseReservationBytes);
      }
      const maxBytes = Math.max(0, Math.min(request.maxBytes, partition.maxBytes, responseDataLimit));
      const fetched = await logManager.fetchMetadataLog(partition.fetchOffset, maxBytes, responseDataLimit);
      if (fetched.oversizedBatch) {
        return this.fetchErrorResponse(partition.partitionIndex, messageTooLarge, logManager);
      }
      const records = fetched.records;
      const remainingWaitMs = request.maxWaitMs - (Date.now() - startedAt);
      if ((records?.byteLength ?? 0) >= request.minBytes || request.maxWaitMs === 0 || remainingWaitMs <= 0) {
        return encodeRaftFetchResponseV12({
          errorCode: 0,
          sessionId: 0,
          topics: [{
            name: '__cluster_metadata',
            partitions: [this.fetchPartitionResponse(partition.partitionIndex, 0, records, logManager)],
          }],
        });
      }
      if (hasData) {
        responseBudget?.releaseBytes(responseReservationBytes);
      }
      await logManager.waitForDataAfter(generation, remainingWaitMs, signal);
    }
  }

  private currentRaftFetchLeaderError(
    partition: KafkaRaftFetchRequest['topics'][number]['partitions'][number],
  ): number {
    if (partition.currentLeaderEpoch < this.epoch) {
      return fencedLeaderEpoch;
    }
    if (partition.currentLeaderEpoch > this.epoch) {
      return unknownLeaderEpoch;
    }
    return this.isLeader ? 0 : notLeaderOrFollower;
  }

  protected voteResponse(apiVersion: number): KafkaVoteResponse {
      const response: KafkaVoteResponse = {
        apiVersion,
        errorCode: 0,
        topics: [],
      };
      if (apiVersion >= 1) {
        return {
          ...response,
          nodeEndpoints: this.currentLeaderEndpoints(),
        };
      }
      return response;
    }

  async handleFetchSnapshotRequest(
      apiVersion: number,
      body: Uint8Array,
      logManager: KafkaLogManager,
      maxResponseBytes: number,
    ): Promise<Uint8Array> {
      if (apiVersion < fetchSnapshotMinVersion || apiVersion > fetchSnapshotMaxVersion) {
        throw new KafkaProtocolError(`FetchSnapshot API version ${apiVersion} is not supported`);
      }
      const request = decodeFetchSnapshotRequest(apiVersion, body);
      if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
        return encodeFetchSnapshotResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: inconsistentClusterId,
          topics: [],
        });
      }
      const topic = request.topics[0];
      const partition = topic?.partitions[0];
      if (request.maxBytes < 0 || request.topics.length !== 1 ||
        topic?.partitions.length !== 1 || !partition) {
        return encodeFetchSnapshotResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: invalidRequest,
          topics: [],
        });
      }

      const latestSnapshot = logManager.latestMetadataSnapshot;
      let errorCode = 0;
      let size = 0n;
      let records: Uint8Array | null = null;
      if (topic.name !== '__cluster_metadata' || partition.partitionIndex !== 0) {
        errorCode = unknownTopicOrPartition;
      } else if (partition.currentLeaderEpoch < this.epoch) {
        errorCode = fencedLeaderEpoch;
      } else if (partition.currentLeaderEpoch > this.epoch) {
        errorCode = invalidRequest;
      } else if (!this.isLeader) {
        errorCode = notLeaderOrFollower;
      } else if (!latestSnapshot || latestSnapshot.endOffset !== partition.snapshotId.endOffset ||
        latestSnapshot.epoch !== partition.snapshotId.epoch) {
        errorCode = snapshotNotFoundErrorCode;
      } else if (partition.position < 0n || partition.position >= latestSnapshot.sizeBytes) {
        errorCode = positionOutOfRangeErrorCode;
        size = latestSnapshot.sizeBytes;
      } else {
        const chunk = await logManager.readMetadataSnapshotChunk(
          partition.snapshotId,
          partition.position,
          Math.max(0, Math.min(request.maxBytes, maxResponseBytes - 1_024)),
        );
        if (chunk) {
          size = chunk.size;
          records = chunk.records;
          this.recordReplicaFetch(
            request.replicaId,
            partition.snapshotId.endOffset,
            logManager,
            partition.replicaDirectoryId,
          );
        } else {
          errorCode = snapshotNotFoundErrorCode;
        }
      }

      const currentLeaderEndpoints = this.currentLeaderEndpoints();
      return encodeFetchSnapshotResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: 0,
        topics: [{
          name: topic.name,
          partitions: [{
            partitionIndex: partition.partitionIndex,
            errorCode,
            snapshotId: partition.snapshotId,
            currentLeaderId: this.leaderId,
            currentLeaderEpoch: this.epoch,
            size,
            position: partition.position,
            records,
          }],
        }],
        ...(apiVersion >= 1 ? {
          nodeEndpoints: currentLeaderEndpoints.map(({ nodeId, host, port }) => ({ nodeId, host, port })),
        } : {}),
      });
    }

  protected fetchErrorResponse(
      partitionIndex: number,
      errorCode: number,
      logManager: KafkaLogManager,
    ): Uint8Array {
      return encodeRaftFetchResponseV12({
        errorCode: 0,
        sessionId: 0,
        topics: [{
          name: '__cluster_metadata',
          partitions: [this.fetchPartitionResponse(partitionIndex, errorCode, null, logManager)],
        }],
      });
    }

  protected fetchPartitionResponse(
      partitionIndex: number,
      errorCode: number,
      records: Uint8Array | null,
      logManager: KafkaLogManager,
      divergingEpoch?: { readonly epoch: number; readonly endOffset: bigint },
    ): KafkaRaftFetchPartitionResponse {
      const highWatermark = logManager.metadataLogHighWatermark;
      return {
        partitionIndex,
        errorCode,
        highWatermark,
        lastStableOffset: -1n,
        logStartOffset: logManager.metadataLogStartOffset,
        currentLeaderId: this.leaderId,
        currentLeaderEpoch: this.epoch,
        preferredReadReplica: -1,
        records,
        ...(divergingEpoch === undefined ? {} : { divergingEpoch }),
      };
    }
}

function hasKnownControllerEndpoint(
  voter: KafkaBootstrapVoter,
  endpoints: readonly KafkaControllerEndpoint[] | undefined,
): boolean {
  return endpoints === undefined || endpoints.length === 0 || endpoints.some((endpoint) =>
    voter.endpoints.some((known) => known.name === endpoint.name && known.host === endpoint.host &&
      known.port === endpoint.port));
}
