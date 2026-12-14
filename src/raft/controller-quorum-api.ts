import { brokerNotAvailable, clusterAuthorizationFailed, duplicateVoter, fencedLeaderEpoch, inconsistentClusterId, invalidRequest, notLeaderOrFollower, requestTimedOut, unknownLeaderEpoch, unknownTopicOrPartition, unsupportedVersion, voterNotFound } from '../protocol/error-codes.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { KafkaRaftPeerClient } from './peer-client.js';
import { decodeDescribeQuorumRequest, describeQuorumMaxVersion, describeQuorumMinVersion, encodeDescribeQuorumResponse, type KafkaDescribeQuorumPartition, type KafkaDescribeQuorumReplicaState } from '../protocol/describe-quorum.js';
import { decodeAddRaftVoterRequest, decodeRemoveRaftVoterRequest, decodeUpdateRaftVoterRequest, encodeAddRaftVoterResponse, encodeRemoveRaftVoterResponse, encodeUpdateRaftVoterResponse, type KafkaAddRaftVoterRequest, type KafkaAddRaftVoterResponse, type KafkaRemoveRaftVoterRequest, type KafkaRemoveRaftVoterResponse, type KafkaUpdateRaftVoterRequest, type KafkaUpdateRaftVoterResponse } from '../protocol/raft-voters.js';
import { noDirectoryId, observerExpirationMs } from './controller-helpers.js';
import { KafkaRaftControllerBrokerApi } from './controller-broker-api.js';

export class KafkaRaftControllerQuorumApi extends KafkaRaftControllerBrokerApi {
  handleDescribeQuorumRequest(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
      if (apiVersion < describeQuorumMinVersion || apiVersion > describeQuorumMaxVersion) {
        throw new KafkaProtocolError(`DescribeQuorum API version ${apiVersion} is not supported`);
      }
      const request = decodeDescribeQuorumRequest(apiVersion, body);
      if (!authorized) {
        return encodeDescribeQuorumResponse(apiVersion, { errorCode: clusterAuthorizationFailed, topics: [] });
      }
      const logManager = this.logManager;
      if (!logManager) {
        return encodeDescribeQuorumResponse(apiVersion, { errorCode: brokerNotAvailable, topics: [] });
      }

      const now = Date.now();
      const voterIds = new Set(this.currentVoters.map(({ nodeId }) => nodeId));
      const topics = request.topics.map((topic) => ({
        name: topic.name,
        partitions: topic.partitions.map(({ partitionIndex }) => {
          if (topic.name !== '__cluster_metadata' || partitionIndex !== 0) {
            return this.describeQuorumPartitionError(partitionIndex, unknownTopicOrPartition);
          }
          if (!this.hasCurrentMetadataLeader) {
            return this.describeQuorumPartitionError(partitionIndex, notLeaderOrFollower);
          }

          const currentVoters = this.currentVoters.map((voter) =>
            this.describeQuorumReplicaState(voter.nodeId, voter.directoryId, logManager, now));
          const observers = [...this.replicaFetchOffsets.keys()]
            .filter((replicaId) => replicaId !== this.identity.nodeId && !voterIds.has(replicaId))
            .filter((replicaId) => {
              const lastFetchAt = this.replicaLastFetchAt.get(replicaId);
              return lastFetchAt !== undefined && now - lastFetchAt <= observerExpirationMs;
            })
            .sort((left, right) => left - right)
            .map((replicaId) => this.describeQuorumReplicaState(replicaId, noDirectoryId, logManager, now));
          const partition: KafkaDescribeQuorumPartition = {
            partitionIndex,
            errorCode: 0,
            leaderId: this.leaderId,
            leaderEpoch: this.epoch,
            highWatermark: logManager.metadataLogHighWatermark,
            currentVoters,
            observers,
          };
          return partition;
        }),
      }));
      const nodes = this.currentVoters.map((voter) => ({
        nodeId: voter.nodeId,
        listeners: voter.endpoints.map(({ name, host, port }) => ({ name, host, port })),
      }));
      return encodeDescribeQuorumResponse(apiVersion, { errorCode: 0, topics, nodes });
    }

  async handleAddRaftVoterRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      const request = decodeAddRaftVoterRequest(apiVersion, body);
      let response: KafkaAddRaftVoterResponse;
      if (!authorized) {
        response = { errorCode: clusterAuthorizationFailed };
      } else if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
        response = { errorCode: inconsistentClusterId };
      } else {
        response = await this.queueVoterChange(() => this.addRaftVoter(request));
      }
      return encodeAddRaftVoterResponse(apiVersion, response);
    }

  async handleRemoveRaftVoterRequest(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
      const request = decodeRemoveRaftVoterRequest(body);
      let response: KafkaRemoveRaftVoterResponse;
      if (!authorized) {
        response = { errorCode: clusterAuthorizationFailed };
      } else if (request.clusterId !== null && request.clusterId !== this.identity.clusterId) {
        response = { errorCode: inconsistentClusterId };
      } else {
        response = await this.queueVoterChange(() => this.removeRaftVoter(request));
      }
      return encodeRemoveRaftVoterResponse(response);
    }

  async handleUpdateRaftVoterRequest(
      apiVersion: number,
      body: Uint8Array,
    ): Promise<Uint8Array> {
      const request = decodeUpdateRaftVoterRequest(apiVersion, body);
      const response = request.clusterId !== null && request.clusterId !== this.identity.clusterId
        ? { errorCode: inconsistentClusterId, currentLeader: this.currentRaftLeader }
        : await this.queueVoterChange(() => this.updateRaftVoter(request));
      return encodeUpdateRaftVoterResponse(apiVersion, response);
    }

  protected async updateRaftVoter(request: KafkaUpdateRaftVoterRequest): Promise<KafkaUpdateRaftVoterResponse> {
      const currentLeader = this.currentRaftLeader;
      const logManager = this.logManager;
      if (!logManager) {
        return { errorCode: brokerNotAvailable, currentLeader };
      }
      const kraftVersion = logManager.getFinalizedFeatureLevels().get('kraft.version') ??
        this.identity.kraftVersion ?? 0;
      if (kraftVersion !== 0 && kraftVersion !== 1) {
        return { errorCode: unsupportedVersion, currentLeader };
      }
      if (request.currentLeaderEpoch < this.epoch) {
        return { errorCode: fencedLeaderEpoch, currentLeader };
      }
      if (request.currentLeaderEpoch > this.epoch) {
        return { errorCode: unknownLeaderEpoch, currentLeader };
      }
      if (!this.isLeader) {
        return { errorCode: notLeaderOrFollower, currentLeader };
      }
      if (request.voterId < 0 || request.voterDirectoryId === noDirectoryId ||
        request.minSupportedKRaftVersion < 0 || request.maxSupportedKRaftVersion < 0 ||
        request.maxSupportedKRaftVersion < request.minSupportedKRaftVersion) {
        return { errorCode: invalidRequest, currentLeader };
      }
      const listenerNames = new Set<string>();
      if (request.listeners.length === 0 || request.listeners.some(({ name, host, port }) => {
        const invalid = name.length === 0 || host.length === 0 || !Number.isSafeInteger(port) ||
          port < 1 || port > 0xffff || listenerNames.has(name);
        listenerNames.add(name);
        return invalid;
      }) || !listenerNames.has(this.identity.controllerEndpoint.name)) {
        return { errorCode: invalidRequest, currentLeader };
      }
      if (logManager.metadataLogHighWatermark <= this.leaderEpochStartOffset) {
        return { errorCode: requestTimedOut, currentLeader };
      }
      if (kraftVersion === 1 && logManager.voterSetRecordOffset >= logManager.metadataLogHighWatermark) {
        return { errorCode: requestTimedOut, currentLeader };
      }
      if (request.minSupportedKRaftVersion > kraftVersion || request.maxSupportedKRaftVersion < kraftVersion) {
        return { errorCode: invalidRequest, currentLeader };
      }
      const voters = this.currentVoters;
      const target = voters.find((voter) => voter.nodeId === request.voterId &&
        (kraftVersion === 0 || voter.directoryId === request.voterDirectoryId));
      if (!target) {
        return { errorCode: voterNotFound, currentLeader };
      }
      const nextVoters = voters.map((voter) => voter === target
        ? {
          ...voter,
          endpoints: request.listeners.map(({ name, host, port }) => ({ name, host, port })),
          minSupportedKRaftVersion: request.minSupportedKRaftVersion,
          maxSupportedKRaftVersion: request.maxSupportedKRaftVersion,
        }
        : voter);
      if (kraftVersion === 0) {
        const updatedVoter = nextVoters.find((voter) => voter.nodeId === request.voterId);
        if (updatedVoter) {
          this.legacyVoterOverrides.set(updatedVoter.nodeId, updatedVoter);
        }
      } else {
        await logManager.appendControllerVoterSet(nextVoters);
      }
      return { errorCode: 0, currentLeader: this.currentRaftLeader };
    }

  protected get currentRaftLeader(): KafkaUpdateRaftVoterResponse['currentLeader'] {
      const endpoint = this.leaderEndpoint;
      return {
        leaderId: this.leaderId,
        leaderEpoch: this.epoch,
        host: endpoint?.host ?? '',
        port: endpoint?.port ?? 0,
      };
    }

  protected async addRaftVoter(request: KafkaAddRaftVoterRequest): Promise<KafkaAddRaftVoterResponse> {
      const logManager = this.logManager;
      if (!logManager) {
        return { errorCode: brokerNotAvailable };
      }
      if (!this.isLeader || !this.hasCurrentMetadataLeader ||
        logManager.metadataLogHighWatermark <= this.leaderEpochStartOffset) {
        return { errorCode: requestTimedOut, errorMessage: 'The current metadata leader has not established a committed high watermark' };
      }
      if (!Number.isSafeInteger(request.timeoutMs) || request.timeoutMs < 0) {
        return { errorCode: invalidRequest, errorMessage: 'TimeoutMs must be a non-negative INT32' };
      }
      if (request.timeoutMs === 0) {
        return { errorCode: requestTimedOut, errorMessage: 'The voter change request timed out immediately' };
      }
      if (logManager.voterSetRecordOffset >= logManager.metadataLogHighWatermark) {
        return { errorCode: requestTimedOut, errorMessage: 'A previous voter change is still pending' };
      }
      const voters = this.currentVoters;
      if (voters.some((voter) => voter.nodeId === request.voterId)) {
        return { errorCode: duplicateVoter, errorMessage: `Voter ${request.voterId} is already in the voter set` };
      }
      const controllerEndpoint = request.listeners.find(({ name }) => name === this.identity.controllerEndpoint.name);
      if (!controllerEndpoint) {
        return { errorCode: invalidRequest, errorMessage: 'The new voter must advertise the active controller listener' };
      }
      let supportedKRaftVersion;
      try {
        supportedKRaftVersion = await new KafkaRaftPeerClient({
          endpoint: controllerEndpoint,
          requestTimeoutMs: Math.min(request.timeoutMs, 5_000),
          ...(this.tls === undefined ? {} : { tls: this.tls }),
          ...(this.sasl === undefined ? {} : { sasl: this.sasl }),
        }).getSupportedKRaftVersionRange();
      } catch {
        return { errorCode: requestTimedOut, errorMessage: 'The new voter is not ready to receive requests' };
      }
      if (!supportedKRaftVersion || supportedKRaftVersion.minVersion > 1 || supportedKRaftVersion.maxVersion < 1) {
        return { errorCode: invalidRequest, errorMessage: 'The new voter does not support kraft.version 1' };
      }
      const caughtUpOffset = this.replicaFetchOffsets.get(request.voterId);
      const lastFetchAt = this.replicaLastFetchAt.get(request.voterId);
      const lastCaughtUpAt = this.replicaLastCaughtUpAt.get(request.voterId);
      const leaderEndOffset = logManager.metadataLogEndOffset;
      if (caughtUpOffset === undefined || caughtUpOffset < leaderEndOffset || lastFetchAt === undefined ||
        lastCaughtUpAt === undefined || lastFetchAt < Date.now() - 60 * 60 * 1_000) {
        return { errorCode: requestTimedOut, errorMessage: 'The new voter has not caught up to the metadata log end offset' };
      }
      const nextVoters = [...voters, {
        nodeId: request.voterId,
        directoryId: request.voterDirectoryId,
        endpoints: request.listeners.map(({ name, host, port }) => ({ name, host, port })),
        minSupportedKRaftVersion: supportedKRaftVersion.minVersion,
        maxSupportedKRaftVersion: supportedKRaftVersion.maxVersion,
      }];
      const endOffset = await logManager.appendControllerVoterSet(nextVoters);
      if (request.ackWhenCommitted === false) {
        return { errorCode: 0 };
      }
      return await logManager.waitForMetadataHighWatermark(endOffset, request.timeoutMs)
        ? { errorCode: 0 }
        : { errorCode: requestTimedOut, errorMessage: 'Timed out waiting for the new voter set to commit' };
    }

  protected async removeRaftVoter(request: KafkaRemoveRaftVoterRequest): Promise<KafkaRemoveRaftVoterResponse> {
      if (this.identity.kraftVersion === 0) {
        return { errorCode: unsupportedVersion, errorMessage: 'Static controller voter configuration is read-only.' };
      }
      const logManager = this.logManager;
      if (!logManager) {
        return { errorCode: brokerNotAvailable };
      }
      if (!this.isLeader || !this.hasCurrentMetadataLeader ||
        logManager.metadataLogHighWatermark <= this.leaderEpochStartOffset) {
        return { errorCode: requestTimedOut, errorMessage: 'The current metadata leader has not established a committed high watermark' };
      }
      if (logManager.voterSetRecordOffset >= logManager.metadataLogHighWatermark) {
        return { errorCode: requestTimedOut, errorMessage: 'A previous voter change is still pending' };
      }
      const voters = this.currentVoters;
      const target = voters.find((voter) => voter.nodeId === request.voterId &&
        voter.directoryId === request.voterDirectoryId);
      if (!target) {
        return { errorCode: voterNotFound, errorMessage: `Voter ${request.voterId} is not in the voter set` };
      }
      const nextVoters = voters.filter((voter) => voter !== target);
      if (nextVoters.length === 0) {
        return { errorCode: voterNotFound, errorMessage: 'The last voter cannot be removed' };
      }
      const endOffset = await logManager.appendControllerVoterSet(nextVoters);
      if (!await logManager.waitForMetadataHighWatermark(endOffset, 30_000)) {
        return { errorCode: requestTimedOut, errorMessage: 'Timed out waiting for the new voter set to commit' };
      }
      this.clearReplicaProgress(target.nodeId);
      if (target.nodeId === this.identity.nodeId && target.directoryId === this.identity.directoryId) {
        await this.resignRemovedLeader();
      }
      return { errorCode: 0 };
    }

  protected queueVoterChange<Response>(operation: () => Promise<Response>): Promise<Response> {
      const task = this.voterChangeTail.then(operation);
      this.voterChangeTail = task.then(() => undefined, () => undefined);
      return task;
    }

  protected describeQuorumPartitionError(partitionIndex: number, errorCode: number): KafkaDescribeQuorumPartition {
      return {
        partitionIndex,
        errorCode,
        leaderId: -1,
        leaderEpoch: -1,
        highWatermark: -1n,
        currentVoters: [],
        observers: [],
      };
    }

  protected describeQuorumReplicaState(
      replicaId: number,
      directoryId: string,
      logManager: KafkaLogManager,
      now: number,
    ): KafkaDescribeQuorumReplicaState {
      const local = replicaId === this.identity.nodeId;
      const logEndOffset = local ? logManager.metadataLogEndOffset : this.replicaFetchOffsets.get(replicaId) ?? -1n;
      const lastFetchAt = local ? -1n : BigInt(this.replicaLastFetchAt.get(replicaId) ?? -1);
      const lastCaughtUpAt = BigInt(local ? now : this.replicaLastCaughtUpAt.get(replicaId) ?? -1);
      return {
        replicaId,
        replicaDirectoryId: directoryId,
        logEndOffset,
        lastFetchTimestamp: lastFetchAt,
        lastCaughtUpTimestamp: lastCaughtUpAt,
      };
    }
}
