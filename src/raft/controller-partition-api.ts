import { clusterAuthorizationFailed, electionNotNeeded, eligibleLeadersNotAvailable, fencedLeaderEpoch, ineligibleReplica, invalidReplicaAssignment, invalidReplicationFactor, invalidRequest, newLeaderElected, noReassignmentInProgress, notController, notLeaderOrFollower, preferredLeaderNotAvailable, staleBrokerEpoch, unknownTopicId, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaLogManager, KafkaPartitionChangeRequest, KafkaPartitionChangeResult } from '../storage/log-manager.js';
import type { KafkaPartitionRecord } from '../protocol/metadata-record.js';
import { encodeAlterPartitionResponseV2, type KafkaAlterPartitionRequest, type KafkaAlterPartitionResponse } from './alter-partition-protocol.js';
import { decodeElectLeadersRequest, encodeElectLeadersResponse, preferredLeaderElection, uncleanLeaderElection, type KafkaElectLeadersPartitionResult, type KafkaElectLeadersTopicPartitions } from '../protocol/elect-leaders.js';
import { decodeAlterPartitionReassignmentsRequest, decodeListPartitionReassignmentsRequest, encodeAlterPartitionReassignmentsResponse, encodeListPartitionReassignmentsResponse, type KafkaAlterPartitionReassignmentsResponse, type KafkaListPartitionReassignmentsResponse, type KafkaReassignablePartitionResult } from '../protocol/partition-reassignments.js';
import { metadataCommitResultErrorCode, metadataCommitResultErrorMessage, sameReplicaSet, completePartitionReassignment, alterPartitionResult, alterPartitionCommitResult } from './controller-helpers.js';
import { KafkaRaftControllerQuorumApi } from './controller-quorum-api.js';

type KafkaAlterPartitionPartitionResponse = KafkaAlterPartitionResponse['topics'][number]['partitions'][number];
const MAX_ALTER_PARTITION_COMMIT_BATCH_SIZE = 64;

interface PendingAlterPartitionCommit {
  readonly key: string;
  readonly controllerEpoch: number;
  readonly logManager: KafkaLogManager;
  readonly request: KafkaPartitionChangeRequest;
  readonly partitionIndex: number;
  readonly leaderChanged: boolean;
  readonly resolve: (response: KafkaAlterPartitionPartitionResponse) => void;
  readonly reject: (cause: unknown) => void;
}

export class KafkaRaftControllerPartitionApi extends KafkaRaftControllerQuorumApi {
  private readonly pendingAlterPartitionCommits: PendingAlterPartitionCommit[] = [];
  private alterPartitionCommitFlushTimer: ReturnType<typeof setTimeout> | undefined;

  async handleAlterPartitionRequestV2(request: KafkaAlterPartitionRequest): Promise<Uint8Array> {
    return this.handleAlterPartitionRequest(2, request);
  }

  async handleAlterPartitionRequestV3(request: KafkaAlterPartitionRequest): Promise<Uint8Array> {
    return this.handleAlterPartitionRequest(3, request);
  }

  async handleAlterPartitionRequest(
    apiVersion: 2 | 3,
    request: KafkaAlterPartitionRequest,
  ): Promise<Uint8Array> {
    const logManager = this.logManager;
    if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
      return encodeAlterPartitionResponseV2({ errorCode: notController, topics: [] });
    }
    const registration = logManager.getBrokerRegistration(request.brokerId);
    if (!registration || registration.brokerEpoch !== request.brokerEpoch) {
      return encodeAlterPartitionResponseV2({ errorCode: staleBrokerEpoch, topics: [] });
    }
    const responseTopics: KafkaAlterPartitionResponse['topics'][number][] = [];
    const epoch = this.epoch;
    const seen = new Set<string>();
    for (const topic of request.topics) {
      const partitions: KafkaAlterPartitionResponse['topics'][number]['partitions'][number][] = [];
      for (const partition of topic.partitions) {
        partitions.push(await this.applyAlterPartitionRequest(
          apiVersion,
          request,
          topic.topicId,
          partition,
          seen,
          logManager,
        ));
        if (!this.isLeader || this.epoch !== epoch) {
          return encodeAlterPartitionResponseV2({ errorCode: notController, topics: [] });
        }
      }
      responseTopics.push({ topicId: topic.topicId, partitions });
    }
    return encodeAlterPartitionResponseV2({ topics: responseTopics });
  }

  private async applyAlterPartitionRequest(
    apiVersion: 2 | 3,
    request: KafkaAlterPartitionRequest,
    topicId: string,
    partition: KafkaAlterPartitionRequest['topics'][number]['partitions'][number],
    seen: Set<string>,
    logManager: KafkaLogManager,
  ): Promise<KafkaAlterPartitionResponse['topics'][number]['partitions'][number]> {
    const key = `${topicId}:${partition.partitionIndex}`;
    const current = logManager.getPartitionRecord(topicId, partition.partitionIndex);
    if (seen.has(key)) {
      return alterPartitionResult(partition.partitionIndex, invalidRequest, current);
    }
    seen.add(key);
    if (!current) {
      return alterPartitionResult(partition.partitionIndex, unknownTopicId);
    }
    if (current.leader !== request.brokerId) {
      return alterPartitionResult(partition.partitionIndex, notLeaderOrFollower, current);
    }
    if (partition.leaderEpoch !== current.leaderEpoch || partition.partitionEpoch !== current.partitionEpoch) {
      return alterPartitionResult(
        partition.partitionIndex,
        partition.leaderEpoch !== current.leaderEpoch ? fencedLeaderEpoch : newLeaderElected,
        current,
      );
    }
    if ((partition.leaderRecoveryState !== 0 && partition.leaderRecoveryState !== 1) ||
      (partition.leaderRecoveryState === 1 && (current.leaderRecoveryState === 0 || partition.newIsr.length > 1))) {
      return alterPartitionResult(partition.partitionIndex, invalidRequest, current);
    }
    if (!this.isValidAlterPartitionIsr(apiVersion, partition, current, logManager)) {
      return alterPartitionResult(partition.partitionIndex, ineligibleReplica, current);
    }
    return this.commitAlterPartitionIsr(request, topicId, partition, current, logManager);
  }

  private isValidAlterPartitionIsr(
    apiVersion: 2 | 3,
    partition: KafkaAlterPartitionRequest['topics'][number]['partitions'][number],
    current: KafkaPartitionRecord,
    logManager: KafkaLogManager,
  ): boolean {
    const brokerStates = partition.newIsrWithEpochs;
    const validBrokerEpochs = apiVersion === 2 || (brokerStates !== undefined &&
      brokerStates.length === partition.newIsr.length &&
      brokerStates.every(({ brokerId, brokerEpoch }, index) => {
        if (brokerId !== partition.newIsr[index] || brokerEpoch < -1n) {
          return false;
        }
        if (brokerEpoch === -1n) {
          return true;
        }
        return logManager.getBrokerRegistration(brokerId)?.brokerEpoch === brokerEpoch;
      }));
    return validBrokerEpochs &&
      partition.newIsr.length > 0 && new Set(partition.newIsr).size === partition.newIsr.length &&
      partition.newIsr.every((replica) => current.replicas.includes(replica)) &&
      partition.newIsr.includes(current.leader) &&
      partition.newIsr.every((replica) => this.isBrokerEligibleForPartitionLeadership(replica, logManager));
  }

  private async commitAlterPartitionIsr(
    request: KafkaAlterPartitionRequest,
    topicId: string,
    partition: KafkaAlterPartitionRequest['topics'][number]['partitions'][number],
    current: KafkaPartitionRecord,
    logManager: KafkaLogManager,
  ): Promise<KafkaAlterPartitionPartitionResponse> {
    const completion = completePartitionReassignment(
      current.replicas,
      current.addingReplicas,
      current.removingReplicas,
      partition.newIsr,
    );
    const recoveryStateChanged = partition.leaderRecoveryState !== current.leaderRecoveryState;
    const sameIsr = partition.newIsr.length === current.isr.length &&
      partition.newIsr.every((replica) => current.isr.includes(replica));
    if (sameIsr && completion === undefined && !recoveryStateChanged) {
      return alterPartitionResult(partition.partitionIndex, 0, current);
    }
    const nextIsr = completion?.isr ?? partition.newIsr;
    const nextLeader = this.alterPartitionNextLeader(current, completion, nextIsr);
    const leaderChanged = nextLeader !== current.leader;
    return this.queueAlterPartitionCommit({
      key: `${topicId}:${partition.partitionIndex}`,
      controllerEpoch: this.epoch,
      logManager,
      request: {
        topicId,
        partitionId: partition.partitionIndex,
        expectedLeaderEpoch: partition.leaderEpoch,
        expectedPartitionEpoch: partition.partitionEpoch,
        isr: nextIsr,
        ...(recoveryStateChanged ? { leaderRecoveryState: partition.leaderRecoveryState } : {}),
        ...(completion === undefined ? {} : {
          replicas: completion.replicas,
          addingReplicas: [],
          removingReplicas: [],
        }),
        ...(leaderChanged ? { leader: nextLeader } : {}),
      },
      partitionIndex: partition.partitionIndex,
      leaderChanged,
    });
  }

  private queueAlterPartitionCommit(
    pending: Omit<PendingAlterPartitionCommit, 'resolve' | 'reject'>,
  ): Promise<KafkaAlterPartitionPartitionResponse> {
    const promise = new Promise<KafkaAlterPartitionPartitionResponse>((resolve, reject) => {
      this.pendingAlterPartitionCommits.push({ ...pending, resolve, reject });
    });
    if (this.alterPartitionCommitFlushTimer === undefined) {
      this.alterPartitionCommitFlushTimer = setTimeout(() => {
        this.alterPartitionCommitFlushTimer = undefined;
        void this.flushAlterPartitionCommits();
      }, 5);
    }
    return promise;
  }

  private async flushAlterPartitionCommits(): Promise<void> {
    const pending = this.pendingAlterPartitionCommits.splice(0);
    const byLogManager = new Map<KafkaLogManager, PendingAlterPartitionCommit[]>();
    for (const item of pending) {
      const group = byLogManager.get(item.logManager) ?? [];
      group.push(item);
      byLogManager.set(item.logManager, group);
    }

    await Promise.all([...byLogManager].map(async ([logManager, requests]) => {
      let remaining = requests;
      while (remaining.length > 0) {
        const seen = new Set<string>();
        const batch: PendingAlterPartitionCommit[] = [];
        const deferred: PendingAlterPartitionCommit[] = [];
        for (const item of remaining) {
          if (!this.isLeader || this.epoch !== item.controllerEpoch) {
            item.resolve(alterPartitionResult(item.partitionIndex, notController));
          } else if (seen.has(item.key) || batch.length >= MAX_ALTER_PARTITION_COMMIT_BATCH_SIZE) {
            deferred.push(item);
          } else {
            seen.add(item.key);
            batch.push(item);
          }
        }

        if (batch.length === 0) {
          return;
        }
        let results: readonly KafkaPartitionChangeResult[];
        try {
          results = batch.length === 1
            ? [await logManager.commitPartitionChange({ ...batch[0]!.request, timeoutMs: 5_000 })]
            : await logManager.commitPartitionChanges(batch.map(({ request: change }) => change), { timeoutMs: 5_000 });
        } catch (cause: unknown) {
          for (const item of [...batch, ...deferred]) {
            item.reject(cause);
          }
          return;
        }

        for (const [index, item] of batch.entries()) {
          const result = results[index];
          if (!result) {
            item.reject(new KafkaProtocolError(`Kafka ISR update ${item.partitionIndex} did not return a commit result`));
            continue;
          }
          const response = alterPartitionCommitResult(item.partitionIndex, result);
          item.resolve(item.leaderChanged && result.status === 'updated'
            ? { ...response, errorCode: newLeaderElected }
            : response);
        }
        remaining = deferred;
      }
    }));
  }

  private alterPartitionNextLeader(
    current: KafkaPartitionRecord,
    completion: ReturnType<typeof completePartitionReassignment>,
    nextIsr: readonly number[],
  ): number {
    if (current.leader !== -1 && nextIsr.includes(current.leader)) {
      return current.leader;
    }
    if (completion) {
      return completion.replicas.find((replica) => nextIsr.includes(replica)) ?? nextIsr[0] as number;
    }
    return current.leader;
  }

  async handleElectLeadersRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      const request = decodeElectLeadersRequest(apiVersion, body);
      const encodeError = (errorCode: number, errorMessage: string | null = null): Uint8Array => encodeElectLeadersResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode,
        results: request.topicPartitions?.map(({ topic, partitions }) => ({
          name: topic,
          partitions: partitions.map((partitionIndex) => ({ partitionIndex, errorCode, errorMessage })),
        })) ?? [],
      });
      if (!authorized) {
        return encodeError(clusterAuthorizationFailed, 'Cluster authorization failed.');
      }
      if ((request.electionType !== preferredLeaderElection && request.electionType !== uncleanLeaderElection) ||
        request.timeoutMs < 0) {
        return encodeError(
          invalidRequest,
          request.electionType !== preferredLeaderElection && request.electionType !== uncleanLeaderElection
            ? `Unknown election type ${request.electionType}.`
            : 'ElectLeaders timeout must be non-negative.',
        );
      }
      const logManager = this.logManager;
      if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
        return encodeError(notController);
      }

    const electAllPartitions = request.topicPartitions === null;
    const topicPartitions = this.electLeaderTopicPartitions(request.topicPartitions, electAllPartitions, logManager);
    const topicResults = topicPartitions.map(({ topic }) => ({ name: topic, partitions: [] as KafkaElectLeadersPartitionResult[] }));
    const pending = this.planElectLeaderChanges(
      topicPartitions,
      topicResults,
      electAllPartitions,
      request.electionType,
      logManager,
    );
    await this.commitElectLeaderChanges(pending, topicResults, request.timeoutMs, logManager);

      return encodeElectLeadersResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: 0,
        results: topicResults,
      });
    }

  private electLeaderTopicPartitions(
    requested: readonly KafkaElectLeadersTopicPartitions[] | null,
    electAllPartitions: boolean,
    logManager: KafkaLogManager,
  ): readonly KafkaElectLeadersTopicPartitions[] {
    if (!electAllPartitions) {
      return requested ?? [];
    }
    return logManager.listTopics().map(({ name }) => ({
      topic: name,
      partitions: logManager.getTopicPartitionMetadata(name).map(({ partition }) => partition),
    }));
  }

  private planElectLeaderChanges(
    topics: readonly KafkaElectLeadersTopicPartitions[],
    topicResults: Array<{ name: string; partitions: KafkaElectLeadersPartitionResult[] }>,
    electAllPartitions: boolean,
    electionType: number,
    logManager: KafkaLogManager,
  ): Array<{
    readonly topicResultIndex: number;
    readonly partitionIndex: number;
    readonly request: KafkaPartitionChangeRequest;
  }> {
    const pending: Array<{
      readonly topicResultIndex: number;
      readonly partitionIndex: number;
      readonly request: KafkaPartitionChangeRequest;
    }> = [];
    const seen = new Set<string>();
    for (let topicIndex = 0; topicIndex < topics.length; topicIndex += 1) {
      const topicRequest = topics[topicIndex];
      const topicResult = topicResults[topicIndex];
      if (!topicRequest || !topicResult) {
        continue;
      }
      const topicId = logManager.getTopicId(topicRequest.topic);
      for (const partitionIndex of topicRequest.partitions) {
        this.planElectLeaderPartition(
          topicRequest,
          topicResult,
          topicIndex,
          partitionIndex,
          topicId,
          electAllPartitions,
          electionType,
          seen,
          pending,
          logManager,
        );
      }
    }
    return pending;
  }

  private planElectLeaderPartition(
    topicRequest: KafkaElectLeadersTopicPartitions,
    topicResult: { name: string; partitions: KafkaElectLeadersPartitionResult[] },
    topicIndex: number,
    partitionIndex: number,
    topicId: string | undefined,
    electAllPartitions: boolean,
    electionType: number,
    seen: Set<string>,
    pending: Array<{
      readonly topicResultIndex: number;
      readonly partitionIndex: number;
      readonly request: KafkaPartitionChangeRequest;
    }>,
    logManager: KafkaLogManager,
  ): void {
    const key = `${topicRequest.topic}\u0000${partitionIndex}`;
    if (seen.has(key)) {
      topicResult.partitions.push({
        partitionIndex,
        errorCode: invalidRequest,
        errorMessage: 'The partition appears more than once in the election request.',
      });
      return;
    }
    seen.add(key);
    const current = topicId === undefined ? undefined : logManager.getPartitionRecord(topicId, partitionIndex);
    if (!current) {
      if (!electAllPartitions) {
        topicResult.partitions.push({
          partitionIndex,
          errorCode: unknownTopicOrPartition,
          errorMessage: topicId === undefined
            ? `No such topic as ${topicRequest.topic}`
            : `No such partition as ${topicRequest.topic}-${partitionIndex}`,
        });
      }
      return;
    }
    const plan = this.planLeaderElection(current, electionType, logManager);
    if (plan.errorCode !== 0) {
      if (!electAllPartitions || plan.errorCode !== electionNotNeeded) {
        topicResult.partitions.push({
          partitionIndex,
          errorCode: plan.errorCode,
          errorMessage: plan.errorMessage,
        });
      }
      return;
    }
    if (plan.leader === undefined) {
      throw new KafkaProtocolError('Kafka leader election plan did not select a leader');
    }
    pending.push({
      topicResultIndex: topicIndex,
      partitionIndex,
      request: {
        topicId: current.topicId,
        partitionId: partitionIndex,
        expectedLeaderEpoch: current.leaderEpoch,
        expectedPartitionEpoch: current.partitionEpoch,
        leader: plan.leader,
        ...(plan.isr === undefined ? {} : { isr: plan.isr }),
        ...(plan.leaderRecoveryState === undefined ? {} : { leaderRecoveryState: plan.leaderRecoveryState }),
      },
    });
  }

  private async commitElectLeaderChanges(
    pending: readonly {
      readonly topicResultIndex: number;
      readonly partitionIndex: number;
      readonly request: KafkaPartitionChangeRequest;
    }[],
    topicResults: Array<{ name: string; partitions: KafkaElectLeadersPartitionResult[] }>,
    timeoutMs: number,
    logManager: KafkaLogManager,
  ): Promise<void> {
    if (pending.length === 0) {
      return;
    }
    const committed = await logManager.commitPartitionChanges(
      pending.map(({ request: change }) => change),
      { timeoutMs },
    );
    for (let index = 0; index < pending.length; index += 1) {
      const election = pending[index];
      const result = committed[index];
      if (!election || !result) {
        throw new KafkaProtocolError(`Kafka leader election ${index} did not return a commit result`);
      }
      topicResults[election.topicResultIndex]?.partitions.push({
        partitionIndex: election.partitionIndex,
        errorCode: metadataCommitResultErrorCode(result.status),
        errorMessage: metadataCommitResultErrorMessage(
          result.status,
          'A new leader was elected before this election completed.',
          'The leader election timed out.',
        ),
      });
    }
  }

  async handleAlterPartitionReassignmentsRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      const request = decodeAlterPartitionReassignmentsRequest(apiVersion, body);
      const response = (
        errorCode: number,
        errorMessage: string | null,
        responses: KafkaAlterPartitionReassignmentsResponse['responses'] = [],
      ): Uint8Array => encodeAlterPartitionReassignmentsResponse(apiVersion, {
        throttleTimeMs: 0,
        allowReplicationFactorChange: request.allowReplicationFactorChange,
        errorCode,
        errorMessage,
        responses,
      });
      if (!authorized) {
        return response(clusterAuthorizationFailed, 'Cluster authorization failed.');
      }
      if (request.timeoutMs < 0) {
        return response(invalidRequest, 'AlterPartitionReassignments timeout must be non-negative.');
      }
      const logManager = this.logManager;
      if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
        return response(notController, 'This broker is not the active controller.');
      }

    const responses: Array<{ readonly name: string; readonly partitions: KafkaReassignablePartitionResult[] }> =
      request.topics.map(({ name }) => ({ name, partitions: [] }));
    const pending = this.planPartitionReassignments(request, responses, logManager);
    await this.commitPartitionReassignments(pending, responses, request.timeoutMs, logManager);
      return response(0, null, responses);
    }

  private planPartitionReassignments(
    request: ReturnType<typeof decodeAlterPartitionReassignmentsRequest>,
    responses: Array<{ readonly name: string; readonly partitions: KafkaReassignablePartitionResult[] }>,
    logManager: KafkaLogManager,
  ): Array<{ readonly topicIndex: number; readonly resultIndex: number; readonly change: KafkaPartitionChangeRequest }> {
    const pending: Array<{ readonly topicIndex: number; readonly resultIndex: number; readonly change: KafkaPartitionChangeRequest }> = [];
    const brokerIds = new Set(logManager.getConfiguredBrokerIds());
    const seen = new Set<string>();
    for (let topicIndex = 0; topicIndex < request.topics.length; topicIndex += 1) {
      const topic = request.topics[topicIndex];
      const topicResponse = responses[topicIndex];
      if (!topic || !topicResponse) {
        continue;
      }
      const topicId = logManager.getTopicId(topic.name);
      for (const partition of topic.partitions) {
        this.planPartitionReassignment(
          request,
          topicIndex,
          topic,
          topicResponse,
          partition,
          topicId,
          brokerIds,
          seen,
          pending,
          logManager,
        );
      }
    }
    return pending;
  }

  private planPartitionReassignment(
    request: ReturnType<typeof decodeAlterPartitionReassignmentsRequest>,
    topicIndex: number,
    topic: ReturnType<typeof decodeAlterPartitionReassignmentsRequest>['topics'][number],
    topicResponse: { readonly name: string; readonly partitions: KafkaReassignablePartitionResult[] },
    partition: ReturnType<typeof decodeAlterPartitionReassignmentsRequest>['topics'][number]['partitions'][number],
    topicId: string | undefined,
    brokerIds: Set<number>,
    seen: Set<string>,
    pending: Array<{ readonly topicIndex: number; readonly resultIndex: number; readonly change: KafkaPartitionChangeRequest }>,
    logManager: KafkaLogManager,
  ): void {
    const addResult = (errorCode: number, errorMessage: string | null = null): void => {
      topicResponse.partitions.push({ partitionIndex: partition.partitionIndex, errorCode, errorMessage });
    };
    const key = `${topic.name}\u0000${partition.partitionIndex}`;
    if (seen.has(key)) {
      addResult(invalidRequest, 'The topic partition appears more than once in the request.');
      return;
    }
    seen.add(key);
    const current = topicId === undefined ? undefined : logManager.getPartitionRecord(topicId, partition.partitionIndex);
    if (!current) {
      addResult(unknownTopicOrPartition, `No such topic partition as ${topic.name}-${partition.partitionIndex}.`);
      return;
    }
    if (partition.replicas === null) {
      this.planReassignmentCancellation(topicIndex, partition.partitionIndex, topicResponse, current, pending, addResult);
      return;
    }
    this.planReassignmentTarget(
      request,
      topicIndex,
      partition,
      topicResponse,
      current,
      partition.replicas,
      brokerIds,
      pending,
      addResult,
    );
  }

  private planReassignmentCancellation(
    topicIndex: number,
    partitionIndex: number,
    topicResponse: { readonly name: string; readonly partitions: KafkaReassignablePartitionResult[] },
    current: KafkaPartitionRecord,
    pending: Array<{ readonly topicIndex: number; readonly resultIndex: number; readonly change: KafkaPartitionChangeRequest }>,
    addResult: (errorCode: number, errorMessage?: string | null) => void,
  ): void {
    if (current.addingReplicas.length === 0 && current.removingReplicas.length === 0) {
      addResult(noReassignmentInProgress, 'No partition reassignment is in progress.');
      return;
    }
    const originalReplicas = current.replicas.filter((replica) => !current.addingReplicas.includes(replica));
    const originalIsr = current.isr.filter((replica) => originalReplicas.includes(replica));
    if (originalIsr.length === 0) {
      addResult(invalidReplicaAssignment, 'The reassignment cannot be cancelled without removing every in-sync replica.');
      return;
    }
    const nextLeader = originalIsr.includes(current.leader)
      ? current.leader
      : originalReplicas.find((replica) => originalIsr.includes(replica)) ?? originalIsr[0] as number;
    this.pushReassignmentChange(topicIndex, partitionIndex, topicResponse, current, {
      replicas: originalReplicas,
      isr: originalIsr,
      addingReplicas: [],
      removingReplicas: [],
      ...(nextLeader === current.leader ? {} : { leader: nextLeader }),
    }, pending);
  }

  private planReassignmentTarget(
    request: ReturnType<typeof decodeAlterPartitionReassignmentsRequest>,
    topicIndex: number,
    partition: ReturnType<typeof decodeAlterPartitionReassignmentsRequest>['topics'][number]['partitions'][number],
    topicResponse: { readonly name: string; readonly partitions: KafkaReassignablePartitionResult[] },
    current: KafkaPartitionRecord,
    targetReplicas: readonly number[],
    brokerIds: Set<number>,
    pending: Array<{ readonly topicIndex: number; readonly resultIndex: number; readonly change: KafkaPartitionChangeRequest }>,
    addResult: (errorCode: number, errorMessage?: string | null) => void,
  ): void {
    if (targetReplicas.length === 0 || new Set(targetReplicas).size !== targetReplicas.length ||
      targetReplicas.some((replica) => replica < 0 || !brokerIds.has(replica))) {
      addResult(invalidReplicaAssignment, 'The requested replica assignment is invalid.');
      return;
    }
    if (targetReplicas.length > brokerIds.size) {
      addResult(invalidReplicationFactor, 'The replication factor exceeds the number of configured brokers.');
      return;
    }
    if (!request.allowReplicationFactorChange && targetReplicas.length !== current.replicas.length) {
      addResult(invalidReplicationFactor, 'The replication factor change is disabled for this request.');
      return;
    }
    const target = this.buildReassignmentTarget(current, targetReplicas);
    if (target === undefined) {
      addResult(0);
      return;
    }
    this.pushReassignmentChange(topicIndex, partition.partitionIndex, topicResponse, current, target, pending);
  }

  private buildReassignmentTarget(
    current: KafkaPartitionRecord,
    targetReplicas: readonly number[],
  ): Omit<KafkaPartitionChangeRequest, 'topicId' | 'partitionId' | 'expectedLeaderEpoch' | 'expectedPartitionEpoch'> | undefined {
    const currentReplicas = new Set(current.replicas);
    const targetSet = new Set(targetReplicas);
    const removingReplicas = [...currentReplicas].filter((replica) => !targetSet.has(replica)).sort((a, b) => a - b);
    const addingReplicas = [...targetSet].filter((replica) => !currentReplicas.has(replica)).sort((a, b) => a - b);
    const transitionalReplicas = [...targetReplicas, ...removingReplicas];
    const completion = completePartitionReassignment(
      transitionalReplicas,
      addingReplicas,
      removingReplicas,
      current.isr,
    );
    const replicas = completion?.replicas ?? transitionalReplicas;
    const isr = completion?.isr ?? current.isr;
    const nextAddingReplicas = completion ? [] : addingReplicas;
    const nextRemovingReplicas = completion ? [] : removingReplicas;
    if (sameReplicaSet(replicas, current.replicas) && sameReplicaSet(isr, current.isr) &&
      sameReplicaSet(nextAddingReplicas, current.addingReplicas) &&
      sameReplicaSet(nextRemovingReplicas, current.removingReplicas)) {
      return undefined;
    }
    const nextLeader = isr.includes(current.leader)
      ? current.leader
      : replicas.find((replica) => isr.includes(replica)) ?? isr[0] as number;
    return {
      replicas,
      isr,
      addingReplicas: nextAddingReplicas,
      removingReplicas: nextRemovingReplicas,
      ...(nextLeader === current.leader ? {} : { leader: nextLeader }),
    };
  }

  private pushReassignmentChange(
    topicIndex: number,
    partitionIndex: number,
    topicResponse: { readonly name: string; readonly partitions: KafkaReassignablePartitionResult[] },
    current: KafkaPartitionRecord,
    change: Omit<KafkaPartitionChangeRequest, 'topicId' | 'partitionId' | 'expectedLeaderEpoch' | 'expectedPartitionEpoch'>,
    pending: Array<{ readonly topicIndex: number; readonly resultIndex: number; readonly change: KafkaPartitionChangeRequest }>,
  ): void {
    pending.push({
      topicIndex,
      resultIndex: topicResponse.partitions.length,
      change: {
        topicId: current.topicId,
        partitionId: current.partitionId,
        expectedLeaderEpoch: current.leaderEpoch,
        expectedPartitionEpoch: current.partitionEpoch,
        ...change,
      },
    });
    topicResponse.partitions.push({ partitionIndex, errorCode: 0, errorMessage: null });
  }

  private async commitPartitionReassignments(
    pending: readonly { readonly topicIndex: number; readonly resultIndex: number; readonly change: KafkaPartitionChangeRequest }[],
    responses: Array<{ readonly name: string; readonly partitions: KafkaReassignablePartitionResult[] }>,
    timeoutMs: number,
    logManager: KafkaLogManager,
  ): Promise<void> {
    if (pending.length === 0) {
      return;
    }
    const results = await logManager.commitPartitionChanges(
      pending.map(({ change }) => change),
      { timeoutMs },
    );
    for (let index = 0; index < pending.length; index += 1) {
      const item = pending[index];
      const result = results[index];
      const topicResponse = item ? responses[item.topicIndex] : undefined;
      if (!item || !result || !topicResponse) {
        throw new KafkaProtocolError(`Kafka partition reassignment ${index} did not return a commit result`);
      }
      topicResponse.partitions[item.resultIndex] = {
        partitionIndex: item.change.partitionId,
        errorCode: metadataCommitResultErrorCode(result.status),
        errorMessage: metadataCommitResultErrorMessage(
          result.status,
          'Partition metadata changed before the reassignment was committed.',
          'The partition reassignment timed out.',
        ),
      };
    }
  }

  async handleListPartitionReassignmentsRequest(
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      const request = decodeListPartitionReassignmentsRequest(body);
      const response = (errorCode: number, errorMessage: string | null): Uint8Array =>
        encodeListPartitionReassignmentsResponse({ throttleTimeMs: 0, errorCode, errorMessage, topics: [] });
      if (!authorized) {
        return response(clusterAuthorizationFailed, 'Cluster authorization failed.');
      }
      if (request.timeoutMs < 0) {
        return response(invalidRequest, 'ListPartitionReassignments timeout must be non-negative.');
      }
      const logManager = this.logManager;
      if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
        return response(notController, 'This broker is not the active controller.');
      }
      const topics = new Map<string, KafkaListPartitionReassignmentsResponse['topics'][number]['partitions'][number][]>();
      const filters = request.topics === null
        ? logManager.listTopics().map(({ name }) => ({ name, partitionIndexes: null as readonly number[] | null }))
        : request.topics;
      for (const filter of filters) {
        const partitions = logManager.getTopicPartitionMetadata(filter.name);
        for (const partition of partitions) {
          if ((filter.partitionIndexes !== null && !filter.partitionIndexes.includes(partition.partition)) ||
            (partition.addingReplicas.length === 0 && partition.removingReplicas.length === 0)) {
            continue;
          }
          let results = topics.get(filter.name);
          if (!results) {
            results = [];
            topics.set(filter.name, results);
          }
          if (results.some((result) => result.partitionIndex === partition.partition)) {
            continue;
          }
          results.push({
            partitionIndex: partition.partition,
            replicas: partition.replicas,
            addingReplicas: partition.addingReplicas,
            removingReplicas: partition.removingReplicas,
          });
        }
      }
      return encodeListPartitionReassignmentsResponse({
        throttleTimeMs: 0,
        errorCode: 0,
        errorMessage: null,
        topics: [...topics].map(([name, partitions]) => ({
          name,
          partitions: partitions.sort((left, right) => left.partitionIndex - right.partitionIndex),
        })),
      });
    }

  protected planLeaderElection(
      current: KafkaPartitionRecord,
      electionType: number,
      logManager: KafkaLogManager,
    ): {
      readonly errorCode: number;
      readonly errorMessage: string | null;
      readonly leader?: number;
      readonly isr?: readonly number[];
      readonly leaderRecoveryState?: number;
    } {
      const isActiveIsr = (replicaId: number): boolean =>
        current.isr.includes(replicaId) && this.isReplicaMetadataActive(replicaId, logManager);

      if (electionType === preferredLeaderElection) {
        const preferredReplica = current.replicas[0];
        if (preferredReplica !== undefined && current.leader === preferredReplica) {
          return { errorCode: electionNotNeeded, errorMessage: null };
        }
        let leader = current.replicas.slice(1).find(isActiveIsr);
        if (isActiveIsr(current.leader)) {
          leader = current.leader;
        }
        if (preferredReplica !== undefined && isActiveIsr(preferredReplica)) {
          leader = preferredReplica;
        }
        if (leader === undefined || leader === current.leader) {
          return { errorCode: preferredLeaderNotAvailable, errorMessage: null };
        }
        return { errorCode: 0, errorMessage: null, leader };
      }

      if (current.leader !== -1) {
        return { errorCode: electionNotNeeded, errorMessage: null };
      }
      const leader = current.replicas.find(isActiveIsr) ??
        current.replicas.find((replicaId) => this.isReplicaMetadataActive(replicaId, logManager));
      if (leader === undefined) {
        return { errorCode: eligibleLeadersNotAvailable, errorMessage: null };
      }
      if (current.isr.includes(leader)) {
        return { errorCode: 0, errorMessage: null, leader };
      }
      return {
        errorCode: 0,
        errorMessage: null,
        leader,
        isr: [leader],
        ...(current.leaderRecoveryState === 1 ? {} : { leaderRecoveryState: 1 }),
      };
    }
}
