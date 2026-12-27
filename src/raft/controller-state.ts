import { KafkaProtocolError } from '../errors.js';
import { voterNotFound } from '../protocol/error-codes.js';
import { compareOrderedScalars } from '../utils/comparison.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaSASLOptions } from '../client/sasl.js';
import type { KafkaBootstrapVoter, KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';
import type { KafkaStorageIdentity } from '../storage/storage-format.js';
import type { KafkaLogManager, KafkaPartitionChangeRequest } from '../storage/log-manager.js';
import type { KafkaPartitionRecord } from '../protocol/metadata-record.js';
import type { KafkaRaftFetchPartitionResponse, KafkaRaftFetchResponse } from './fetch-protocol.js';
import { KafkaRaftPeerClient } from './peer-client.js';
import { fetchSnapshotMaxVersion, fetchSnapshotMinVersion } from './fetch-snapshot-protocol.js';
import { noDirectoryId, electionTimeoutMs as defaultElectionTimeoutMs, fetchTimeoutMs as defaultFetchTimeoutMs, requestTimeoutMs as defaultRequestTimeoutMs, heartbeatIntervalMs, partitionLeadershipCheckIntervalMs, brokerContactTimeoutMs, maxPartitionLeadershipBatchSize, estimatedPartitionChangeRecordBytes, maxMetadataFetchBytes, brokerSessionTimeoutMs, sameReplicaSet, controllerNodeEndpoint, writeQuorumState, type PersistedQuorumState, RetryableMetadataSnapshotFetchError } from './controller-helpers.js';

const uncleanLeaderElectionCheckIntervalMs = 5 * 60 * 1_000;
const maxPreferredLeaderElectionsPerCheck = 1_000;

function sameControllerEndpoints(
  left: readonly KafkaControllerEndpoint[],
  right: readonly KafkaControllerEndpoint[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const endpointsByName = new Map(right.map((endpoint) => [endpoint.name, endpoint]));
  return left.every((endpoint) => {
    const other = endpointsByName.get(endpoint.name);
    return other?.host === endpoint.host && other.port === endpoint.port;
  });
}

export class KafkaRaftControllerState {
  protected quorumState: PersistedQuorumState;

  protected readonly quorumStatePath: string;

  protected voterChangeTail: Promise<void> = Promise.resolve();

  protected logManager: KafkaLogManager | undefined;

  protected stateWriteTail: Promise<void> = Promise.resolve();

  protected electionTimer: ReturnType<typeof setTimeout> | undefined;

  protected heartbeatTimer: ReturnType<typeof setTimeout> | undefined;

  protected followerFetchTimer: ReturnType<typeof setTimeout> | undefined;

  protected partitionLeadershipTimer: ReturnType<typeof setTimeout> | undefined;

  protected electionTask: Promise<void> | undefined;

  protected heartbeatTask: Promise<void> | undefined;

  protected followerFetchTask: Promise<void> | undefined;

  protected partitionLeadershipTask: Promise<void> | undefined;

  protected nextUncleanLeaderElectionCheckAt = 0;

  protected nextPreferredLeaderElectionCheckAt = 0;

  protected preferredLeaderElectionCheckPending = false;

  protected closeTask: Promise<void> | undefined;

  protected electionInProgress = false;

  protected started = false;

  protected closing = false;

  protected stopped = false;

  protected lastLeaderContactAt = 0;

  protected leaderEpochStartOffset = 0n;

  protected readonly replicaFetchOffsets = new Map<number, bigint>();
  protected readonly brokerMetadataOffsets = new Map<number, bigint>();
  protected readonly brokerControlledShutdownOffsets = new Map<number, bigint>();

  protected readonly replicaFetchDirectoryIds = new Map<number, string>();

  protected readonly voterLastContactAt = new Map<number, number>();

  protected readonly replicaLastFetchAt = new Map<number, number>();

  protected readonly replicaLastCaughtUpAt = new Map<number, number>();

  protected readonly replicaLastLeaderEndOffset = new Map<number, bigint>();

  protected discoveredVoters: readonly KafkaBootstrapVoter[] = [];

  protected readonly legacyVoterOverrides = new Map<number, KafkaBootstrapVoter>();

  protected controllerVoterUpdateInProgress = false;

  protected readonly sasl: KafkaSASLOptions | undefined;

  protected readonly autoJoinEnabled: boolean;

  protected readonly localControllerEndpoints: readonly KafkaControllerEndpoint[];

  protected readonly electionTimeoutMs: number;

  protected readonly fetchTimeoutMs: number;

  protected readonly requestTimeoutMs: number;

  protected readonly brokerLastContactAt = new Map<number, number>();

  protected brokerLifecycleTail: Promise<void> = Promise.resolve();

  protected constructor(
      protected readonly identity: KafkaStorageIdentity,
      initialState: PersistedQuorumState,
      quorumStatePath: string,
      protected readonly bootstrapEndpoints: readonly KafkaControllerEndpoint[],
      protected readonly tls: KafkaTLSOptions | undefined,
      sasl: KafkaSASLOptions | undefined,
      autoJoinEnabled = false,
      localControllerEndpoints: readonly KafkaControllerEndpoint[] = [],
      electionTimeoutMs = defaultElectionTimeoutMs,
      fetchTimeoutMs = defaultFetchTimeoutMs,
      requestTimeoutMs = defaultRequestTimeoutMs,
      protected readonly autoLeaderRebalanceEnabled = true,
      protected readonly leaderImbalanceCheckIntervalMs = 300_000,
    ) {
      this.quorumState = initialState;
      this.quorumStatePath = quorumStatePath;
      this.sasl = sasl;
      this.autoJoinEnabled = autoJoinEnabled;
      this.localControllerEndpoints = localControllerEndpoints.length > 0
        ? localControllerEndpoints
        : [identity.controllerEndpoint];
      this.electionTimeoutMs = electionTimeoutMs;
      this.fetchTimeoutMs = fetchTimeoutMs;
      this.requestTimeoutMs = requestTimeoutMs;
    }

  protected createPeerClient(
    endpoint: KafkaControllerEndpoint,
    options: { readonly connectionTimeoutMs?: number; readonly requestTimeoutMs?: number } = {},
  ): KafkaRaftPeerClient {
    return new KafkaRaftPeerClient({
      endpoint,
      ...options,
      ...(this.tls === undefined ? {} : { tls: this.tls }),
      ...(this.sasl === undefined ? {} : { sasl: this.sasl }),
    });
  }

  async start(logManager: KafkaLogManager): Promise<void> {
      if (this.started || this.stopped) {
        throw new KafkaProtocolError('Kafka controller is already started or stopped');
      }
      this.started = true;
      this.logManager = logManager;
      logManager.setLeaderEpoch(this.epoch, this.isLeader);
      const voters = this.currentVoters;
      const localVoter = voters.find((voter) => voter.nodeId === this.identity.nodeId &&
        (this.identity.kraftVersion === 0 || voter.directoryId === this.identity.directoryId));
      if (!localVoter) {
        await this.updateQuorumState((state) => {
          const knownVote = voters.find((voter) => voter.nodeId === state.votedId &&
            (this.identity.kraftVersion === 0 || voter.directoryId === state.votedDirectoryId));
          return {
            ...state,
            leaderId: -1,
            votedId: knownVote?.nodeId ?? -1,
            votedDirectoryId: knownVote?.directoryId ?? noDirectoryId,
          };
        });
        this.scheduleElectionTimeout(0);
        return;
      }
      if (voters.length > 1) {
        logManager.resetMetadataLogHighWatermark(0n);
        await this.updateQuorumState((state) => {
          const knownVote = voters.find((voter) => voter.nodeId === state.votedId &&
            (this.identity.kraftVersion === 0 || voter.directoryId === state.votedDirectoryId));
          return {
            ...state,
            leaderId: -1,
            votedId: knownVote?.nodeId ?? -1,
            votedDirectoryId: knownVote?.directoryId ?? noDirectoryId,
          };
        });
        this.scheduleElectionTimeout();
        return;
      }
      if (!this.isLeader) {
        await this.updateQuorumState((state) => {
          if (state.leaderEpoch === 0x7fff_ffff) {
            throw new KafkaProtocolError('Kafka controller leader epoch reached INT32_MAX');
          }
          return {
            ...state,
            leaderId: this.identity.nodeId,
            leaderEpoch: state.leaderEpoch + 1,
            votedId: -1,
            votedDirectoryId: noDirectoryId,
          };
        });
      }
      this.leaderEpochStartOffset = logManager.metadataLogEndOffset;
      await logManager.appendLeaderChangeRecord({
        leaderId: this.identity.nodeId,
        voters: this.currentVoters,
        grantingVoters: [this.identity.nodeId],
        epoch: this.epoch,
      });
      this.lastLeaderContactAt = Date.now();
      this.resetBrokerHeartbeatSessions(logManager);
      this.beginLeaderHeartbeats(); this.beginPartitionLeadershipChecks();
    }

  close(): Promise<void> {
      if (this.closeTask) {
        return this.closeTask;
      }
      const closeTask = this.closeController();
      this.closeTask = closeTask;
      return closeTask;
    }

  protected async closeController(): Promise<void> {
      this.closing = true;
      if (this.electionTimer !== undefined) {
        clearTimeout(this.electionTimer);
        this.electionTimer = undefined;
      }
      if (this.heartbeatTimer !== undefined) {
        clearTimeout(this.heartbeatTimer);
        this.heartbeatTimer = undefined;
      }
      if (this.followerFetchTimer !== undefined) {
        clearTimeout(this.followerFetchTimer);
        this.followerFetchTimer = undefined;
      }
      if (this.partitionLeadershipTimer !== undefined) {
        clearTimeout(this.partitionLeadershipTimer);
        this.partitionLeadershipTimer = undefined;
      }
      await Promise.all([
        this.electionTask ?? Promise.resolve(),
        this.heartbeatTask ?? Promise.resolve(),
        this.followerFetchTask ?? Promise.resolve(),
        this.partitionLeadershipTask ?? Promise.resolve(),
      ]);
      if (this.isLeader && this.currentVoters.length > 1) {
        await this.sendEndQuorumEpochRequests();
      }
      this.stopped = true;
      await this.stateWriteTail;
    }

  get epoch(): number {
      return this.quorumState.leaderEpoch;
    }

  get leaderId(): number {
      return this.quorumState.leaderId;
    }

  get isLeader(): boolean {
      return this.quorumState.leaderId === this.identity.nodeId &&
        (this.identity.kraftVersion === 0 || this.quorumState.votedDirectoryId === noDirectoryId ||
          this.quorumState.votedDirectoryId === this.identity.directoryId);
    }

  get leaderEndpoint(): KafkaControllerEndpoint | undefined {
      const leader = this.currentVoters.find((voter) => voter.nodeId === this.leaderId);
      return leader?.endpoints.find((endpoint) => endpoint.name === this.identity.controllerEndpoint.name);
    }

  get bootstrapControllerEndpoints(): readonly KafkaControllerEndpoint[] {
      return this.bootstrapEndpoints;
    }

  protected serializeBrokerLifecycle<T>(operation: () => Promise<T>): Promise<T> {
      const result = this.brokerLifecycleTail.then(operation);
      this.brokerLifecycleTail = result.then(() => undefined, () => undefined);
      return result;
    }

  protected resetBrokerHeartbeatSessions(logManager: KafkaLogManager): void {
      this.brokerLastContactAt.clear();
      this.brokerMetadataOffsets.clear();
      this.brokerControlledShutdownOffsets.clear();
      const now = Date.now();
      for (const registration of logManager.getBrokerRegistrations()) {
        this.brokerLastContactAt.set(registration.brokerId, now);
        this.brokerMetadataOffsets.set(registration.brokerId, 0n);
        if (registration.inControlledShutdown) {
          this.brokerControlledShutdownOffsets.set(
            registration.brokerId,
            logManager.metadataLogHighWatermark,
          );
        }
      }
    }

  protected async fenceOneExpiredBroker(): Promise<void> {
    return this.serializeBrokerLifecycle(async () => {
      const logManager = this.logManager;
      if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader || this.closing || this.stopped) {
        return;
      }
      const now = Date.now();
      for (const registration of logManager.getBrokerRegistrations()) {
        const lastContactAt = this.brokerLastContactAt.get(registration.brokerId);
        if (lastContactAt === undefined || Math.max(0, now - lastContactAt) < brokerSessionTimeoutMs) {
          continue;
        }
        const current = logManager.getAppliedBrokerRegistration(registration.brokerId);
        if (!current || current.brokerEpoch !== registration.brokerEpoch) {
          continue;
        }
        if (!current.fenced) {
          try {
            await logManager.appendBrokerRegistrationChangeRecord({
              type: 'broker-registration-change',
              brokerId: current.brokerId,
              brokerEpoch: current.brokerEpoch,
              fenced: 1,
            }, 1_000);
          } catch {
            // Keep the expired session so a later heartbeat can retry the fence.
            return;
          }
        }
        this.brokerLastContactAt.delete(registration.brokerId);
        this.brokerMetadataOffsets.delete(registration.brokerId);
        this.brokerControlledShutdownOffsets.delete(registration.brokerId);
        return;
      }
    });
    }

  protected get currentVoters(): KafkaStorageIdentity['controllerVoters'] {
      const metadataVoters = this.logManager?.controllerVoters;
      let voters = this.identity.controllerVoters;
      if (this.discoveredVoters.length > 0) {
        voters = this.discoveredVoters;
      }
      if (metadataVoters && metadataVoters.length > 0) {
        voters = metadataVoters;
      }
      const kraftVersion = this.logManager?.getFinalizedFeatureLevels().get('kraft.version') ??
        this.identity.kraftVersion ?? 0;
      return kraftVersion === 0 && this.legacyVoterOverrides.size > 0
        ? voters.map((voter) => this.legacyVoterOverrides.get(voter.nodeId) ?? voter)
        : voters;
    }

  protected get localIsVoter(): boolean {
      return this.currentVoters.some((voter) => this.isLocalController(voter));
    }

  protected isLocalController(voter: KafkaStorageIdentity['controllerVoters'][number]): boolean {
      return voter.nodeId === this.identity.nodeId &&
        (this.identity.kraftVersion === 0 || voter.directoryId === this.identity.directoryId);
    }

  protected clearReplicaProgress(replicaId: number): void {
      this.replicaFetchOffsets.delete(replicaId);
      this.replicaFetchDirectoryIds.delete(replicaId);
      this.voterLastContactAt.delete(replicaId);
      this.replicaLastFetchAt.delete(replicaId);
      this.replicaLastCaughtUpAt.delete(replicaId);
      this.replicaLastLeaderEndOffset.delete(replicaId);
    }

  get hasCurrentMetadataLeader(): boolean {
      if (this.currentVoters.length === 1 && this.localIsVoter) {
        return this.isLeader;
      }
      const age = Date.now() - this.lastLeaderContactAt;
      return this.isLeader
        ? age <= this.fetchTimeoutMs
        : this.leaderId >= 0 && age <= this.electionTimeoutMs;
    }

  protected updateQuorumState(
      update: (state: PersistedQuorumState) => PersistedQuorumState,
    ): Promise<PersistedQuorumState> {
      const operation = this.stateWriteTail.then(async () => {
        const next = update(this.quorumState);
        if (next !== this.quorumState) {
          await writeQuorumState(this.quorumStatePath, next);
          this.quorumState = next;
          this.logManager?.setLeaderEpoch(next.leaderEpoch, this.isLeader);
        }
        return this.quorumState;
      });
      this.stateWriteTail = operation.then(() => undefined, () => undefined);
      return operation;
    }

  protected scheduleElectionTimeout(
    delayMs = this.electionTimeoutMs + Math.floor(Math.random() * this.electionTimeoutMs),
  ): void {
      if (this.closing || this.stopped || !this.started || this.isLeader ||
        (this.currentVoters.length === 0 && this.bootstrapEndpoints.length === 0)) {
        return;
      }
      if (this.electionTimer !== undefined) {
        clearTimeout(this.electionTimer);
      }
      this.electionTimer = setTimeout(() => {
        this.electionTimer = undefined;
        const task = this.onElectionTimeout().catch((cause: unknown) => {
          this.failBackgroundTask(cause);
        });
        this.electionTask = task;
        void task.finally(() => {
          if (this.electionTask === task) {
            this.electionTask = undefined;
          }
        });
      }, delayMs);
    }

  protected async onElectionTimeout(): Promise<void> {
      if (this.closing || this.stopped || this.isLeader) {
        return;
      }
      if (this.leaderId >= 0 && Date.now() - this.lastLeaderContactAt < this.electionTimeoutMs) {
        await this.tryAutoJoinController();
        this.scheduleElectionTimeout();
        return;
      }
      if (!this.localIsVoter) {
        await this.discoverLeader();
        await this.tryAutoJoinController();
        this.scheduleElectionTimeout();
        return;
      }
      await this.runElection();
      if (!this.isLeader) {
        this.scheduleElectionTimeout();
      }
    }

  protected async tryAutoJoinController(): Promise<void> {
      const logManager = this.logManager;
      if (!logManager || this.controllerVoterUpdateInProgress) {
        return;
      }
      this.controllerVoterUpdateInProgress = true;
      try {
        const kraftVersion = logManager.getFinalizedFeatureLevels().get('kraft.version') ??
          this.identity.kraftVersion ?? 0;
        if (kraftVersion !== 0 && kraftVersion !== 1) {
          return;
        }
        const voters = this.currentVoters;
        const currentVoter = voters.find((voter) => voter.nodeId === this.identity.nodeId &&
          (kraftVersion === 0 || voter.directoryId === this.identity.directoryId));
        const staleVoters = kraftVersion === 1
          ? voters.filter((voter) => voter.nodeId === this.identity.nodeId &&
            voter.directoryId !== this.identity.directoryId)
          : [];
        const leader = voters.find((voter) => voter.nodeId === this.leaderId);
        if (!leader) {
          return;
        }
        const leaderIsLocal = this.isLocalController(leader);
        const endpoint = leaderIsLocal ? undefined : this.endpointFor(leader);
        if (!leaderIsLocal && !endpoint) {
          return;
        }
        const peer = endpoint ? this.createPeerClient(endpoint, { requestTimeoutMs: this.requestTimeoutMs }) : undefined;
        if (currentVoter) {
          await this.updateLocalVoterRegistration(
            logManager,
            voters,
            currentVoter,
            kraftVersion,
            leaderIsLocal,
            peer,
          );
          return;
        }
        if (!this.autoJoinEnabled || kraftVersion !== 1 || !peer || !endpoint) {
          return;
        }
        const membershipPeer = this.createPeerClient(endpoint, { requestTimeoutMs: 35_000 });
        await this.addOrReplaceControllerVoter(membershipPeer, staleVoters[0]);
      } finally {
        this.controllerVoterUpdateInProgress = false;
      }
    }

  protected async updateLocalVoterRegistration(
    logManager: KafkaLogManager,
    voters: readonly KafkaBootstrapVoter[],
    currentVoter: KafkaBootstrapVoter,
    kraftVersion: number,
    leaderIsLocal: boolean,
    peer: KafkaRaftPeerClient | undefined,
  ): Promise<void> {
      if (sameControllerEndpoints(currentVoter.endpoints, this.localControllerEndpoints) &&
        currentVoter.minSupportedKRaftVersion === 0 && currentVoter.maxSupportedKRaftVersion === 1) {
        return;
      }
      const updatedVoter: KafkaBootstrapVoter = {
        ...currentVoter,
        endpoints: this.localControllerEndpoints,
        minSupportedKRaftVersion: 0,
        maxSupportedKRaftVersion: 1,
      };
      if (leaderIsLocal) {
        await this.storeLocalVoterRegistration(logManager, voters, updatedVoter, kraftVersion);
        return;
      }
      if (!peer) {
        return;
      }
      try {
        const response = await peer.updateRaftVoter({
          clusterId: this.identity.clusterId,
          currentLeaderEpoch: this.epoch,
          voterId: this.identity.nodeId,
          voterDirectoryId: this.identity.directoryId,
          listeners: this.localControllerEndpoints,
          minSupportedKRaftVersion: 0,
          maxSupportedKRaftVersion: 1,
        });
        if (response.errorCode === 0 && kraftVersion === 1) {
          await this.fetchMetadataFromLeader();
        }
      } catch {
        return;
      }
    }

  protected async storeLocalVoterRegistration(
    logManager: KafkaLogManager,
    voters: readonly KafkaBootstrapVoter[],
    updatedVoter: KafkaBootstrapVoter,
    kraftVersion: number,
  ): Promise<void> {
      if (kraftVersion === 0) {
        this.legacyVoterOverrides.set(updatedVoter.nodeId, updatedVoter);
        return;
      }
      if (logManager.voterSetRecordOffset < logManager.metadataLogHighWatermark) {
        await logManager.appendControllerVoterSet(voters.map((voter) =>
          voter.nodeId === updatedVoter.nodeId && voter.directoryId === updatedVoter.directoryId
            ? updatedVoter
            : voter));
      }
    }

  protected async addOrReplaceControllerVoter(
    peer: KafkaRaftPeerClient,
    staleVoter: KafkaBootstrapVoter | undefined,
  ): Promise<void> {
      if (staleVoter) {
        try {
          const response = await peer.removeRaftVoter({
            clusterId: this.identity.clusterId,
            voterId: staleVoter.nodeId,
            voterDirectoryId: staleVoter.directoryId,
          });
          if (response.errorCode !== 0 && response.errorCode !== voterNotFound) {
            return;
          }
          await this.fetchMetadataFromLeader();
          return;
        } catch {
          return;
        }
      }
      try {
        const response = await peer.addRaftVoter({
          clusterId: this.identity.clusterId,
          timeoutMs: 30_000,
          voterId: this.identity.nodeId,
          voterDirectoryId: this.identity.directoryId,
          listeners: this.localControllerEndpoints,
          ackWhenCommitted: true,
        });
        if (response.errorCode === 0) {
          await this.fetchMetadataFromLeader();
        }
      } catch {
        return;
      }
    }

  protected async runElection(): Promise<void> {
      if (this.electionInProgress || this.closing || this.stopped || !this.logManager || !this.localIsVoter) {
        return;
      }
      this.electionInProgress = true;
      const initialEpoch = this.epoch;
      try {
        if ((this.identity.kraftVersion ?? 1) >= 1) {
          const preVotes = await this.requestVotes(initialEpoch, true);
          if (this.closing || this.stopped || this.epoch !== initialEpoch || preVotes.length < this.quorumSize()) {
            return;
          }
        }
        if (initialEpoch === 0x7fff_ffff) {
          throw new KafkaProtocolError('Kafka controller leader epoch reached INT32_MAX');
        }
        const candidateEpoch = initialEpoch + 1;
        const localId = this.identity.nodeId;
        const localDirectoryId = this.identity.kraftVersion === 0 ? noDirectoryId : this.identity.directoryId;
        await this.updateQuorumState((state) => {
          if (state.leaderEpoch !== initialEpoch ||
            (state.leaderId >= 0 && Date.now() - this.lastLeaderContactAt < this.electionTimeoutMs)) {
            return state;
          }
          return {
            ...state,
            leaderId: -1,
            leaderEpoch: candidateEpoch,
            votedId: localId,
            votedDirectoryId: localDirectoryId,
          };
        });
        if (this.epoch !== candidateEpoch || this.quorumState.votedId !== localId) {
          return;
        }
        const grantingVoters = await this.requestVotes(candidateEpoch, false);
        if (this.closing || this.stopped || this.epoch !== candidateEpoch ||
          grantingVoters.length < this.quorumSize()) {
          return;
        }
        await this.updateQuorumState((state) => {
          if (state.leaderEpoch !== candidateEpoch || state.votedId !== localId ||
            state.votedDirectoryId !== localDirectoryId ||
            (state.leaderId >= 0 && state.leaderId !== localId)) {
            return state;
          }
          return {
            ...state,
            leaderId: localId,
          };
        });
        if (!this.isLeader) {
          return;
        }
        this.leaderEpochStartOffset = this.logManager.metadataLogEndOffset;
        this.resetBrokerHeartbeatSessions(this.logManager);
        this.replicaFetchOffsets.clear();
        this.replicaFetchDirectoryIds.clear();
        this.voterLastContactAt.clear();
        this.replicaLastFetchAt.clear();
        this.replicaLastCaughtUpAt.clear();
        this.replicaLastLeaderEndOffset.clear();
        this.replicaFetchOffsets.set(localId, this.leaderEpochStartOffset);
        this.voterLastContactAt.set(localId, Date.now());
        this.logManager.resetMetadataLogHighWatermark(0n);
        await this.logManager.appendLeaderChangeRecord({
          leaderId: localId,
          voters: this.currentVoters,
          grantingVoters,
          epoch: candidateEpoch,
        });
        this.lastLeaderContactAt = Date.now();
        this.beginLeaderHeartbeats();
        this.beginPartitionLeadershipChecks();
      } finally {
        this.electionInProgress = false;
      }
    }

  protected async discoverLeader(): Promise<boolean> {
      const voters = this.currentVoters;
      const voterTargets = voters.flatMap((voter) => {
        const endpoint = this.endpointFor(voter);
        return endpoint && !this.isLocalController(voter) ? [{ endpoint, voter }] : [];
      });
      const knownEndpointKeys = new Set(voterTargets.map(({ endpoint }) => `${endpoint.host}:${endpoint.port}`));
      const bootstrapTargets = voters.length === 0
        ? this.bootstrapEndpoints
          .filter((endpoint) => !knownEndpointKeys.has(`${endpoint.host}:${endpoint.port}`))
          .map((endpoint) => ({ endpoint, voter: undefined }))
        : [];
      const discoveries = await Promise.all([...voterTargets, ...bootstrapTargets].map(async ({ endpoint, voter }) => {
        if (!endpoint) {
          return undefined;
        }
        try {
          const response = await this.createPeerClient(endpoint, { requestTimeoutMs: this.requestTimeoutMs })
            .describeMetadataQuorum();
          const partition = response.topics.find((topic) => topic.name === '__cluster_metadata')
            ?.partitions.find((item) => item.partitionIndex === 0);
          if (response.errorCode === 0 && partition?.errorCode === 0 && partition && partition.leaderId >= 0 &&
            partition.leaderEpoch >= this.epoch) {
            if (voter === undefined && partition.currentVoters.length > 0) {
              const endpointsByNodeId = new Map((response.nodes ?? []).map((node) => [node.nodeId,
                node.listeners.map(({ name, host, port }) => ({ name, host, port }))]));
              this.discoveredVoters = partition.currentVoters.flatMap((replica) => {
                const directoryId = replica.replicaDirectoryId;
                const endpoints = endpointsByNodeId.get(replica.replicaId) ?? [];
                if (directoryId === undefined || !endpoints.some(({ name }) =>
                  name === this.identity.controllerEndpoint.name)) {
                  return [];
                }
                return [{
                  nodeId: replica.replicaId,
                  directoryId,
                  endpoints,
                  minSupportedKRaftVersion: 0,
                  maxSupportedKRaftVersion: 1,
                }];
              });
            }
            const leader = this.currentVoters.find((candidate) => candidate.nodeId === partition.leaderId);
            if (leader) {
              return { leader, epoch: partition.leaderEpoch };
            }
          }
        } catch {
          // Vote is the fallback when DescribeQuorum is unavailable or unauthorized.
        }
        const logManager = this.logManager;
        if (!logManager || voter === undefined) {
          return undefined;
        }
        try {
          const lastOffsetEpoch = logManager.metadataLogLastFetchedEpoch;
          if (this.identity.kraftVersion === 0) {
            return undefined;
          }
          const response = await this.createPeerClient(endpoint, { requestTimeoutMs: this.requestTimeoutMs }).requestVote({
            apiVersion: 2,
            clusterId: this.identity.clusterId,
            voterId: voter.nodeId,
            topics: [{
              name: '__cluster_metadata',
              partitions: [{
                partitionIndex: 0,
                replicaEpoch: Math.max(this.epoch, lastOffsetEpoch),
                replicaId: this.identity.nodeId,
                replicaDirectoryId: this.identity.directoryId,
                voterDirectoryId: voter.directoryId,
                lastOffsetEpoch,
                lastOffset: logManager.metadataLogEndOffset,
                preVote: true,
              }],
            }],
          });
          const partition = response.topics[0]?.partitions[0];
          const leader = this.currentVoters.find((candidate) => candidate.nodeId === partition?.leaderId);
          return leader && partition && partition.leaderEpoch >= this.epoch
            ? { leader, epoch: partition.leaderEpoch }
            : undefined;
        } catch {
          return undefined;
        }
      }));
      const discovered = discoveries.find((value) => value !== undefined);
      if (!discovered) {
        return false;
      }
      await this.updateQuorumState((state) => state.leaderEpoch > discovered.epoch
        ? state
        : {
          ...state,
          leaderId: discovered.leader.nodeId,
          leaderEpoch: discovered.epoch,
          votedId: discovered.leader.nodeId,
          votedDirectoryId: discovered.leader.directoryId,
        });
      this.lastLeaderContactAt = Date.now();
      this.scheduleFollowerFetch();
      return true;
    }

  protected async requestVotes(epoch: number, preVote: boolean): Promise<readonly number[]> {
      const logManager = this.logManager;
      if (!logManager) {
        return [];
      }
      const localId = this.identity.nodeId;
      const lastOffsetEpoch = logManager.metadataLogLastFetchedEpoch;
      const lastOffset = logManager.metadataLogEndOffset;
      if (lastOffsetEpoch >= epoch && !preVote) {
        throw new KafkaProtocolError('Kafka candidate log epoch must be less than its new election epoch');
      }
      const requests = this.currentVoters
        .filter((voter) => voter.nodeId !== localId)
        .map(async (voter) => {
          const endpoint = this.endpointFor(voter);
          if (!endpoint) {
            return { nodeId: voter.nodeId, granted: false };
          }
          try {
            const response = await this.createPeerClient(endpoint, { requestTimeoutMs: this.requestTimeoutMs }).requestVote({
              apiVersion: this.identity.kraftVersion === 0 ? 0 : 2,
              clusterId: this.identity.clusterId,
              voterId: voter.nodeId,
              topics: [{
                name: '__cluster_metadata',
                partitions: [{
                  partitionIndex: 0,
                  replicaEpoch: epoch,
                  replicaId: localId,
                  replicaDirectoryId: this.identity.directoryId,
                  voterDirectoryId: voter.directoryId,
                  lastOffsetEpoch,
                  lastOffset,
                  preVote,
                }],
              }],
            });
            const partition = response.topics[0]?.partitions[0];
            if (partition && partition.leaderEpoch > this.epoch) {
              await this.observeHigherEpoch(partition.leaderEpoch, partition.leaderId);
            }
            return {
              nodeId: voter.nodeId,
              granted: response.errorCode === 0 && partition?.errorCode === 0 && partition.voteGranted,
            };
          } catch {
            return { nodeId: voter.nodeId, granted: false };
          }
        });
      const responses = await Promise.all(requests);
      return [localId, ...responses.filter(({ granted }) => granted).map(({ nodeId }) => nodeId)];
    }

  protected async observeHigherEpoch(epoch: number, leaderId: number): Promise<void> {
      if (epoch <= this.epoch || !this.currentVoters.some((voter) => voter.nodeId === leaderId)) {
        return;
      }
      await this.updateQuorumState((state) => epoch > state.leaderEpoch
        ? {
          ...state,
          leaderId,
          leaderEpoch: epoch,
          votedId: leaderId,
          votedDirectoryId: this.currentVoters.find((voter) => voter.nodeId === leaderId)?.directoryId ?? noDirectoryId,
        }
        : state);
      this.lastLeaderContactAt = Date.now();
      this.scheduleElectionTimeout();
      this.scheduleFollowerFetch();
    }

  protected scheduleFollowerFetch(delayMs = 0): void {
      if (this.closing || this.stopped || !this.started || this.currentVoters.length === 0 ||
        this.leaderId < 0 || this.isLeader || this.followerFetchTimer !== undefined ||
        this.followerFetchTask !== undefined) {
        return;
      }
      this.followerFetchTimer = setTimeout(() => {
        this.followerFetchTimer = undefined;
        const task = this.fetchMetadataFromLeader().catch((cause: unknown) => {
          this.failBackgroundTask(cause);
        });
        this.followerFetchTask = task;
        void task.finally(() => {
          if (this.followerFetchTask === task) {
            this.followerFetchTask = undefined;
          }
          this.scheduleFollowerFetch(heartbeatIntervalMs);
        });
      }, delayMs);
    }

  protected async fetchMetadataFromLeader(): Promise<void> {
    const logManager = this.logManager;
    const leaderId = this.leaderId;
    const leader = this.currentVoters.find((voter) => voter.nodeId === leaderId);
    const endpoint = leader ? this.endpointFor(leader) : undefined;
    if (!logManager || !leader || !endpoint || this.isLocalController(leader)) {
      return;
    }
    const epoch = this.epoch;
    const response = await this.requestLeaderMetadata(logManager, leaderId, endpoint);
    if (!response || !this.isCurrentFollowerLeader(leaderId, epoch)) {
      return;
    }
    const partition = response.topics[0]?.partitions[0];
    if (!partition) {
      throw new KafkaProtocolError('Kafka metadata Fetch response omitted its partition');
    }
    if (partition.currentLeaderEpoch > this.epoch) {
      await this.observeHigherEpoch(partition.currentLeaderEpoch, partition.currentLeaderId);
      return;
    }
    if (partition.currentLeaderEpoch === this.epoch && partition.currentLeaderId !== leaderId &&
      partition.currentLeaderId >= 0) {
      await this.followVerifiedLeader(logManager, leaderId, partition.currentLeaderId, partition.currentLeaderEpoch);
      return;
    }
    if (response.errorCode !== 0 || partition.errorCode !== 0 ||
      partition.currentLeaderId !== leaderId || partition.currentLeaderEpoch !== this.epoch) {
      return;
    }
    await this.applyLeaderMetadataFetch(partition, logManager, leaderId, endpoint);
  }

  private async followVerifiedLeader(
    logManager: KafkaLogManager,
    previousLeaderId: number,
    leaderId: number,
    epoch: number,
  ): Promise<void> {
    const leader = this.currentVoters.find((voter) => voter.nodeId === leaderId);
    const endpoint = leader && this.endpointFor(leader);
    if (!endpoint || leaderId === this.identity.nodeId || !this.isCurrentFollowerLeader(previousLeaderId, epoch)) {
      return;
    }
    const response = await this.requestLeaderMetadata(logManager, leaderId, endpoint);
    const partition = response?.topics[0]?.partitions[0];
    if (response?.errorCode !== 0 || !partition || partition.errorCode !== 0 ||
      partition.currentLeaderId !== leaderId || partition.currentLeaderEpoch !== epoch) {
      return;
    }
    await this.updateQuorumState((state) => state.leaderId === previousLeaderId && state.leaderEpoch === epoch
      ? { ...state, leaderId }
      : state);
    if (this.isCurrentFollowerLeader(leaderId, epoch)) {
      await this.applyLeaderMetadataFetch(partition, logManager, leaderId, endpoint);
    }
  }

  private async requestLeaderMetadata(
    logManager: KafkaLogManager,
    leaderId: number,
    endpoint: KafkaControllerEndpoint,
  ): Promise<KafkaRaftFetchResponse | undefined> {
    try {
      return await this.createPeerClient(endpoint, { requestTimeoutMs: this.requestTimeoutMs }).fetchMetadataLog({
        clusterId: this.identity.clusterId,
        replicaId: this.identity.nodeId,
        maxWaitMs: 500,
        minBytes: 1,
        maxBytes: maxMetadataFetchBytes,
        isolationLevel: 0,
        sessionId: 0,
        sessionEpoch: -1,
        topics: [{
          name: '__cluster_metadata',
          partitions: [{
            partitionIndex: 0,
            currentLeaderEpoch: this.epoch,
            fetchOffset: logManager.metadataLogEndOffset,
            lastFetchedEpoch: logManager.metadataLogLastFetchedEpoch,
            logStartOffset: logManager.metadataLogStartOffset,
            maxBytes: maxMetadataFetchBytes,
            replicaDirectoryId: this.identity.directoryId,
            highWatermark: logManager.metadataLogHighWatermark,
          }],
        }],
      });
    } catch {
      return undefined;
    }
  }

  private async applyLeaderMetadataFetch(
    partition: KafkaRaftFetchPartitionResponse,
    logManager: KafkaLogManager,
    leaderId: number,
    endpoint: KafkaControllerEndpoint,
  ): Promise<void> {
    // A new election may finish while a follower waits for queued metadata writes.
    const isCurrent = () => this.isCurrentFollowerLeader(leaderId, partition.currentLeaderEpoch);
    if (partition.snapshotId !== undefined) {
      await this.installLeaderMetadataSnapshot(partition, logManager, leaderId, endpoint);
    } else if (partition.divergingEpoch !== undefined) {
      // Equal log lengths can hide different records from competing elections.
      const { epoch, endOffset } = partition.divergingEpoch;
      const localEpochEnd = epoch === 0 ? undefined : logManager.validateMetadataFetchOffsetAndEpoch(endOffset, epoch);
      const end = localEpochEnd?.endOffset ?? endOffset;
      const truncationOffset = end < logManager.metadataLogEndOffset ? end : logManager.metadataLogEndOffset;
      if (endOffset < logManager.metadataLogHighWatermark || truncationOffset < logManager.metadataLogHighWatermark) {
        throw new KafkaProtocolError('Kafka metadata leader requested truncation below the follower high watermark');
      }
      await logManager.truncateMetadataLog(truncationOffset, isCurrent);
    } else if (partition.records && partition.records.byteLength > 0) {
      await logManager.appendMetadataLogAsFollower(partition.records, partition.currentLeaderEpoch, isCurrent);
    }
    if (!isCurrent()) {
      return;
    }
    const previousHighWatermark = logManager.metadataLogHighWatermark;
    // A subsequent fetch verifies the retained prefix against the leader.
    if (partition.divergingEpoch === undefined && partition.highWatermark >= previousHighWatermark) {
      logManager.setMetadataLogHighWatermark(
        partition.highWatermark > logManager.metadataLogEndOffset
          ? logManager.metadataLogEndOffset
          : partition.highWatermark,
      );
    }
    if (logManager.metadataLogHighWatermark > previousHighWatermark) {
      await logManager.reconcileLocalTopicPartitions();
      await logManager.cleanupCommittedTopicDeletes();
    }
    this.lastLeaderContactAt = Date.now();
    this.scheduleElectionTimeout();
  }

  private async installLeaderMetadataSnapshot(
    partition: KafkaRaftFetchPartitionResponse,
    logManager: KafkaLogManager,
    leaderId: number,
    endpoint: KafkaControllerEndpoint,
  ): Promise<void> {
    const snapshotId = partition.snapshotId;
    if (!snapshotId) {
      return;
    }
    const kraftVersion = logManager.getFinalizedFeatureLevels().get('kraft.version') ??
      this.identity.kraftVersion ?? 0;
    const fetchSnapshotApiVersion = kraftVersion >= 1 ? fetchSnapshotMaxVersion : fetchSnapshotMinVersion;
    if (snapshotId.endOffset < 0n || snapshotId.epoch < 0) {
      throw new KafkaProtocolError('Kafka metadata leader returned an invalid snapshot ID');
    }
    try {
      await logManager.installMetadataSnapshot(
        snapshotId,
        (position, maxBytes) => this.fetchLeaderSnapshotChunk(
          snapshotId,
          partition.currentLeaderEpoch,
          position,
          maxBytes,
          leaderId,
          endpoint,
          fetchSnapshotApiVersion,
        ),
        () => this.isCurrentFollowerLeader(leaderId, partition.currentLeaderEpoch),
      );
    } catch (cause) {
      if (cause instanceof RetryableMetadataSnapshotFetchError ||
        !this.isCurrentFollowerLeader(leaderId, partition.currentLeaderEpoch)) {
        return;
      }
      throw cause;
    }
  }

  private async fetchLeaderSnapshotChunk(
    snapshotId: NonNullable<KafkaRaftFetchPartitionResponse['snapshotId']>,
    leaderEpoch: number,
    position: bigint,
    maxBytes: number,
    leaderId: number,
    endpoint: KafkaControllerEndpoint,
    apiVersion: number,
  ): Promise<{ readonly size: bigint; readonly position: bigint; readonly records: Uint8Array | null }> {
    if (!this.isCurrentFollowerLeader(leaderId, leaderEpoch)) {
      throw new RetryableMetadataSnapshotFetchError();
    }
    let response;
    try {
      response = await this.createPeerClient(endpoint, { requestTimeoutMs: this.requestTimeoutMs })
        .fetchMetadataSnapshot(apiVersion, {
        clusterId: this.identity.clusterId,
        replicaId: this.identity.nodeId,
        maxBytes,
        topics: [{
          name: '__cluster_metadata',
          partitions: [{
            partitionIndex: 0,
            currentLeaderEpoch: leaderEpoch,
            snapshotId,
            position,
            replicaDirectoryId: this.identity.directoryId,
          }],
        }],
      });
    } catch {
      throw new RetryableMetadataSnapshotFetchError();
    }
    const snapshotPartition = response.topics[0]?.partitions[0];
    if (!snapshotPartition) {
      throw new KafkaProtocolError('Kafka FetchSnapshot response omitted its partition');
    }
    if (snapshotPartition.currentLeaderEpoch > this.epoch) {
      await this.observeHigherEpoch(snapshotPartition.currentLeaderEpoch, snapshotPartition.currentLeaderId);
      throw new RetryableMetadataSnapshotFetchError();
    }
    if (response.errorCode !== 0 || snapshotPartition.errorCode !== 0 ||
      snapshotPartition.currentLeaderId !== leaderId || snapshotPartition.currentLeaderEpoch !== leaderEpoch ||
      snapshotPartition.snapshotId.endOffset !== snapshotId.endOffset ||
      snapshotPartition.snapshotId.epoch !== snapshotId.epoch) {
      throw new RetryableMetadataSnapshotFetchError();
    }
    return {
      size: snapshotPartition.size,
      position: snapshotPartition.position,
      records: snapshotPartition.records,
    };
  }

  private isCurrentFollowerLeader(leaderId: number, leaderEpoch: number): boolean {
    return !this.stopped && !this.closing && this.leaderId === leaderId && this.epoch === leaderEpoch;
  }

  protected isReplicaMetadataActive(replicaId: number, logManager: KafkaLogManager): boolean {
      if (!this.isBrokerEligibleForPartitionLeadership(replicaId, logManager)) {
        return false;
      }
      if (replicaId === this.identity.nodeId) {
        return this.hasCurrentMetadataLeader;
      }
      const fetchOffset = this.replicaFetchOffsets.get(replicaId);
      return this.isReplicaContactFresh(replicaId) && fetchOffset !== undefined &&
        fetchOffset >= logManager.metadataLogHighWatermark;
    }

  protected isBrokerEligibleForPartitionLeadership(replicaId: number, logManager: KafkaLogManager): boolean {
      const registration = logManager.getBrokerRegistration(replicaId);
      return registration !== undefined && !registration.fenced && !registration.inControlledShutdown;
    }

  protected isBrokerRegistrationUnavailable(replicaId: number, logManager: KafkaLogManager): boolean {
      const registration = logManager.getBrokerRegistration(replicaId);
      return registration?.inControlledShutdown === true ||
        (registration?.fenced === true && !this.brokerLastContactAt.has(replicaId));
    }

  protected isReplicaContactFresh(replicaId: number): boolean {
      if (replicaId === this.identity.nodeId) {
        return this.hasCurrentMetadataLeader;
      }
      const voter = this.currentVoters.find((candidate) => candidate.nodeId === replicaId);
      if (voter && this.replicaFetchDirectoryIds.get(replicaId) !== voter.directoryId) {
        return false;
      }
      const lastContactAt = this.voterLastContactAt.get(replicaId);
      return lastContactAt !== undefined && Date.now() - lastContactAt <= brokerContactTimeoutMs;
    }

  protected beginPartitionLeadershipChecks(): void {
      if (this.closing || this.stopped || !this.isLeader || this.partitionLeadershipTask) {
        return;
      }
      if (this.partitionLeadershipTimer !== undefined) {
        clearTimeout(this.partitionLeadershipTimer);
      }
      this.partitionLeadershipTimer = setTimeout(() => {
        this.partitionLeadershipTimer = undefined;
        const task = this.checkPartitionLeadership().catch((cause: unknown) => {
          this.failBackgroundTask(cause);
        });
        this.partitionLeadershipTask = task;
        void task.finally(() => {
          if (this.partitionLeadershipTask === task) {
            this.partitionLeadershipTask = undefined;
          }
          this.beginPartitionLeadershipChecks();
        });
      }, partitionLeadershipCheckIntervalMs);
    }

  protected async checkPartitionLeadership(): Promise<void> {
    const logManager = this.logManager;
    if (!logManager || !this.isLeader || !this.hasCurrentMetadataLeader) {
      return;
    }
    const uncleanElectionCheckDue = this.shouldCheckUncleanLeaderElection();
    const preferredLeaderElectionCheckDue = this.preferredLeaderElectionCheckPending ||
      this.shouldCheckPreferredLeaderElection();
    this.preferredLeaderElectionCheckPending = false;
    let preferredLeaderElectionCount = 0;
    const changes: KafkaPartitionChangeRequest[] = [];
    for (const current of logManager.getCommittedPartitionRecords()) {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return;
      }
      let electPreferredLeader = preferredLeaderElectionCheckDue &&
        this.isPreferredLeaderElectionEligible(current, logManager);
      if (electPreferredLeader && preferredLeaderElectionCount >= maxPreferredLeaderElectionsPerCheck) {
        this.preferredLeaderElectionCheckPending = true;
        electPreferredLeader = false;
      }
      const change = this.partitionLeadershipChange(
        current,
        logManager,
        uncleanElectionCheckDue,
        electPreferredLeader,
      );
      if (change) {
        changes.push(change);
        if (electPreferredLeader) {
          preferredLeaderElectionCount += 1;
        }
      }
    }
    await this.commitPartitionLeadershipChanges(changes, logManager);
  }

  private partitionLeadershipChange(
    current: KafkaPartitionRecord,
    logManager: KafkaLogManager,
    uncleanElectionCheckDue: boolean,
    electPreferredLeader: boolean,
  ): KafkaPartitionChangeRequest | undefined {
    const leaderContactFresh = current.leader >= 0 && this.isReplicaContactFresh(current.leader);
    const leaderExcludedByBrokerState = this.isBrokerRegistrationUnavailable(current.leader, logManager);
    const leaderAvailable = leaderContactFresh && this.isReplicaMetadataActive(current.leader, logManager);
    const stableLeader = leaderAvailable && current.isr.includes(current.leader);
    const unavailableIsrReplicas = new Set(current.isr.filter((replicaId) =>
      this.isBrokerRegistrationUnavailable(replicaId, logManager)));
    if (leaderContactFresh && !leaderAvailable && !leaderExcludedByBrokerState) {
      return undefined;
    }
    if (stableLeader && unavailableIsrReplicas.size === 0) {
      const preferredReplica = current.replicas[0];
      if (electPreferredLeader && preferredReplica !== undefined) {
        return {
          topicId: current.topicId,
          partitionId: current.partitionId,
          expectedLeaderEpoch: current.leaderEpoch,
          expectedPartitionEpoch: current.partitionEpoch,
          leader: preferredReplica,
        };
      }
      return undefined;
    }
    const liveIsrSet = new Set(current.isr.filter((replicaId) =>
      !unavailableIsrReplicas.has(replicaId) &&
      (stableLeader || this.isReplicaMetadataActive(replicaId, logManager))));
    if (leaderAvailable) {
      liveIsrSet.add(current.leader);
    }
    const liveIsr = current.replicas.filter((replicaId) => liveIsrSet.has(replicaId));
    const uncleanLeader = this.uncleanLeaderCandidate(current, logManager, liveIsr, uncleanElectionCheckDue);
    const nextLeader = leaderAvailable ? current.leader : liveIsr[0] ?? uncleanLeader ?? -1;
    if (nextLeader < 0) {
      return this.drainingLeaderChange(current, logManager, leaderExcludedByBrokerState);
    }
    const nextIsr = uncleanLeader === undefined ? liveIsr : [uncleanLeader];
    const leaderChanged = nextLeader !== current.leader;
    const isrChanged = !sameReplicaSet(nextIsr, current.isr);
    if (!leaderChanged && !isrChanged) {
      return undefined;
    }
    return {
      topicId: current.topicId,
      partitionId: current.partitionId,
      expectedLeaderEpoch: current.leaderEpoch,
      expectedPartitionEpoch: current.partitionEpoch,
      ...(isrChanged ? { isr: nextIsr } : {}),
      ...(leaderChanged ? { leader: nextLeader } : {}),
      ...(uncleanLeader !== undefined && current.leaderRecoveryState !== 1 ? { leaderRecoveryState: 1 } : {}),
    };
  }

  private drainingLeaderChange(
    current: KafkaPartitionRecord,
    logManager: KafkaLogManager,
    leaderExcludedByBrokerState: boolean,
  ): KafkaPartitionChangeRequest | undefined {
    if (current.leader < 0 || !leaderExcludedByBrokerState) {
      return undefined;
    }
    if (!logManager.getBrokerRegistration(current.leader)?.inControlledShutdown) {
      return undefined;
    }
    // Clear a draining leader even when no replacement exists. Keep the ISR
    // so the same replica can recover leadership after restarting.
    return {
      topicId: current.topicId,
      partitionId: current.partitionId,
      expectedLeaderEpoch: current.leaderEpoch,
      expectedPartitionEpoch: current.partitionEpoch,
      leader: -1,
    };
  }

  private shouldCheckPreferredLeaderElection(): boolean {
    if (!this.autoLeaderRebalanceEnabled) {
      return false;
    }
    const now = Date.now();
    if (this.nextPreferredLeaderElectionCheckAt === 0) {
      this.nextPreferredLeaderElectionCheckAt = now + this.leaderImbalanceCheckIntervalMs;
      return false;
    }
    if (now < this.nextPreferredLeaderElectionCheckAt) {
      return false;
    }
    this.nextPreferredLeaderElectionCheckAt = now + this.leaderImbalanceCheckIntervalMs;
    return true;
  }

  private isPreferredLeaderElectionEligible(current: KafkaPartitionRecord, logManager: KafkaLogManager): boolean {
    const preferredReplica = current.replicas[0];
    return preferredReplica !== undefined && current.leader >= 0 && current.leader !== preferredReplica &&
      current.addingReplicas.length === 0 && current.removingReplicas.length === 0 &&
      current.isr.includes(current.leader) && current.isr.includes(preferredReplica) &&
      current.isr.every((replicaId) => this.isReplicaMetadataActive(replicaId, logManager)) &&
      this.isReplicaMetadataActive(current.leader, logManager) &&
      this.isReplicaMetadataActive(preferredReplica, logManager);
  }

  private shouldCheckUncleanLeaderElection(): boolean {
    const now = Date.now();
    if (this.nextUncleanLeaderElectionCheckAt === 0) {
      this.nextUncleanLeaderElectionCheckAt = now + uncleanLeaderElectionCheckIntervalMs;
      return false;
    }
    if (now < this.nextUncleanLeaderElectionCheckAt) {
      return false;
    }
    this.nextUncleanLeaderElectionCheckAt = now + uncleanLeaderElectionCheckIntervalMs;
    return true;
  }

  private uncleanLeaderCandidate(
    current: KafkaPartitionRecord,
    logManager: KafkaLogManager,
    liveIsr: readonly number[],
    checkDue: boolean,
  ): number | undefined {
    if (liveIsr.length > 0 || !checkDue) {
      return undefined;
    }
    const topicName = logManager.getTopicName(current.topicId);
    if (topicName === undefined || logManager.getTopicConfigValues(topicName)
      .get('unclean.leader.election.enable')?.trim().toLowerCase() !== 'true') {
      return undefined;
    }
    return current.replicas.find((replicaId) => this.isReplicaMetadataActive(replicaId, logManager));
  }

  private async commitPartitionLeadershipChanges(
    changes: readonly KafkaPartitionChangeRequest[],
    logManager: KafkaLogManager,
  ): Promise<void> {
    const epoch = this.epoch;
    const batchSize = Math.max(1, Math.min(
      maxPartitionLeadershipBatchSize,
      Math.floor(logManager.maxBatchBytes / estimatedPartitionChangeRecordBytes),
    ));
    for (let index = 0; index < changes.length; index += batchSize) {
      if (!this.isLeader || this.epoch !== epoch) {
        return;
      }
      const results = await logManager.commitPartitionChanges(changes.slice(index, index + batchSize), {
        timeoutMs: 4_000,
      });
      if (results.some(({ status }) => status === 'timeout')) {
        return;
      }
    }
  }

  protected async resignRemovedLeader(): Promise<void> {
    await this.updateQuorumState((state) => ({
      ...state,
      leaderId: -1,
      votedId: -1,
      votedDirectoryId: noDirectoryId,
    }));
    this.lastLeaderContactAt = 0;
    this.scheduleElectionTimeout(0);
  }

  protected recordReplicaFetch(
    replicaId: number,
    fetchOffset: bigint,
    logManager: KafkaLogManager,
    replicaDirectoryId?: string,
  ): void {
      if (replicaId < 0 || replicaId === this.identity.nodeId) {
        return;
      }
      const voter = this.currentVoters.find((candidate) => candidate.nodeId === replicaId);
      if (voter && voter.directoryId !== noDirectoryId && voter.directoryId !== replicaDirectoryId) {
        return;
      }
      if (voter) {
        this.replicaFetchDirectoryIds.set(replicaId, voter.directoryId);
      } else {
        this.replicaFetchDirectoryIds.delete(replicaId);
      }
      const now = Date.now();
      const leaderEndOffset = logManager.metadataLogEndOffset;
      const offset = fetchOffset > leaderEndOffset ? leaderEndOffset : fetchOffset;
      const previousFetchAt = this.replicaLastFetchAt.get(replicaId);
      const previousLeaderEndOffset = this.replicaLastLeaderEndOffset.get(replicaId);
      const previousCaughtUpAt = this.replicaLastCaughtUpAt.get(replicaId) ?? -1;
      if (offset >= leaderEndOffset) {
        this.replicaLastCaughtUpAt.set(replicaId, Math.max(previousCaughtUpAt, now));
      } else if (previousLeaderEndOffset !== undefined && previousLeaderEndOffset > 0n &&
        offset >= previousLeaderEndOffset &&
        previousFetchAt !== undefined) {
        this.replicaLastCaughtUpAt.set(replicaId, Math.max(previousCaughtUpAt, previousFetchAt));
      }
      this.replicaFetchOffsets.set(replicaId, offset);
      this.voterLastContactAt.set(replicaId, now);
      this.replicaLastFetchAt.set(replicaId, Math.max(previousFetchAt ?? -1, now));
      this.replicaLastLeaderEndOffset.set(replicaId, leaderEndOffset);
      const quorumOffsets = this.currentVoters.map((voter) => {
        if (voter.nodeId === this.identity.nodeId) {
          return logManager.metadataLogEndOffset;
        }
        if (this.replicaFetchDirectoryIds.get(voter.nodeId) !== voter.directoryId) {
          return 0n;
        }
        return this.replicaFetchOffsets.get(voter.nodeId) ?? 0n;
      }).sort((left, right) => compareOrderedScalars(right, left));
      const majorityOffset = quorumOffsets[this.quorumSize() - 1];
      if (majorityOffset !== undefined && majorityOffset > this.leaderEpochStartOffset &&
        majorityOffset > logManager.metadataLogHighWatermark) {
        logManager.setMetadataLogHighWatermark(majorityOffset);
        if (!this.localIsVoter && this.isLeader && logManager.voterSetRecordOffset >= 0n &&
          majorityOffset > logManager.voterSetRecordOffset) {
          void this.resignRemovedLeader().catch((cause: unknown) => this.failBackgroundTask(cause));
        }
      }
    }

  protected beginLeaderHeartbeats(): void {
      if (this.closing || this.stopped || !this.isLeader) {
        return;
      }
      if (this.heartbeatTimer !== undefined) {
        clearTimeout(this.heartbeatTimer);
      }
      this.heartbeatTimer = setTimeout(() => {
        this.heartbeatTimer = undefined;
        const task = this.sendBeginQuorumEpochRequests().catch((cause: unknown) => {
          this.failBackgroundTask(cause);
        });
        this.heartbeatTask = task;
        void task.finally(() => {
          if (this.heartbeatTask === task) {
            this.heartbeatTask = undefined;
          }
        });
      }, heartbeatIntervalMs);
    }

  protected async sendBeginQuorumEpochRequests(): Promise<void> {
      if (this.closing || this.stopped || !this.isLeader) {
        return;
      }
      const localVoter = this.currentVoters.find((voter) => voter.nodeId === this.identity.nodeId);
      if (!localVoter) {
        return;
      }
      const remoteVoters = this.currentVoters.filter((voter) => voter.nodeId !== this.identity.nodeId);
      const responses = await Promise.all(remoteVoters.map(async (voter) => {
        const endpoint = this.endpointFor(voter);
        if (!endpoint) {
          return { nodeId: voter.nodeId, acknowledged: false };
        }
        try {
          const response = await this.createPeerClient(endpoint, { requestTimeoutMs: this.requestTimeoutMs })
            .beginQuorumEpoch({
              apiVersion: this.identity.kraftVersion === 0 ? 0 : 1,
              clusterId: this.identity.clusterId,
              voterId: voter.nodeId,
              topics: [{
                name: '__cluster_metadata',
                partitions: [{
                  partitionIndex: 0,
                  voterDirectoryId: voter.directoryId,
                  leaderId: this.identity.nodeId,
                  leaderEpoch: this.epoch,
                }],
              }],
              leaderEndpoints: localVoter.endpoints,
            });
          const partition = response.topics[0]?.partitions[0];
          return {
            nodeId: voter.nodeId,
            acknowledged: response.errorCode === 0 && partition?.errorCode === 0 &&
              partition.leaderId === this.identity.nodeId && partition.leaderEpoch === this.epoch,
          };
        } catch {
          return { nodeId: voter.nodeId, acknowledged: false };
        }
      }));
      if (!this.isLeader || this.closing || this.stopped) {
        return;
      }
      const now = Date.now();
      this.voterLastContactAt.set(this.identity.nodeId, now);
      for (const response of responses) {
        if (response.acknowledged) {
          this.voterLastContactAt.set(response.nodeId, now);
        }
      }
      const acknowledgements = 1 + responses.filter(({ acknowledged }) => acknowledged).length;
      if (acknowledgements < this.quorumSize()) {
        if (Date.now() - this.lastLeaderContactAt >= this.fetchTimeoutMs) {
          const localId = this.identity.nodeId;
          await this.updateQuorumState((state) => state.leaderId === localId
            ? { ...state, leaderId: -1 }
            : state);
          this.lastLeaderContactAt = 0;
          this.scheduleElectionTimeout();
          return;
        }
      } else {
        this.lastLeaderContactAt = now;
        await this.tryAutoJoinController();
      }
      void this.fenceOneExpiredBroker().catch((cause: unknown) => this.failBackgroundTask(cause));
      void this.logManager?.maybeCreateMetadataSnapshot().catch((cause: unknown) => this.failBackgroundTask(cause));
      this.beginLeaderHeartbeats();
    }

  protected async sendEndQuorumEpochRequests(): Promise<void> {
      const localVoter = this.currentVoters.find((voter) => voter.nodeId === this.identity.nodeId);
      if (!localVoter) {
        return;
      }
      const preferredCandidates = this.currentVoters
        .filter((voter) => voter.nodeId !== this.identity.nodeId)
        .map((voter) => ({
          candidateId: voter.nodeId,
          candidateDirectoryId: voter.directoryId,
        }));
      await Promise.all(this.currentVoters
        .filter((voter) => voter.nodeId !== this.identity.nodeId)
        .map(async (voter) => {
          const endpoint = this.endpointFor(voter);
          if (!endpoint) {
            return;
          }
          try {
            await this.createPeerClient(endpoint, { requestTimeoutMs: this.requestTimeoutMs }).endQuorumEpoch({
              apiVersion: this.identity.kraftVersion === 0 ? 0 : 1,
              clusterId: this.identity.clusterId,
              topics: [{
                name: '__cluster_metadata',
                partitions: [{
                  partitionIndex: 0,
                  leaderId: this.identity.nodeId,
                  leaderEpoch: this.epoch,
                  preferredCandidates,
                  ...(this.identity.kraftVersion === 0 ? {
                    preferredSuccessors: preferredCandidates.map(({ candidateId }) => candidateId),
                  } : {}),
                }],
              }],
              leaderEndpoints: localVoter.endpoints,
            });
          } catch {
            // The election timeout remains the fallback when a voter cannot be reached.
          }
        }));
    }

  protected preferredCandidateDelay(
      candidates: readonly { readonly candidateId: number; readonly candidateDirectoryId: string }[],
    ): number {
      const position = candidates.findIndex((candidate) => candidate.candidateId === this.identity.nodeId &&
        (this.identity.kraftVersion === 0 || candidate.candidateDirectoryId === this.identity.directoryId));
      const candidatePosition = position < 0 ? candidates.length : position;
      if (candidatePosition === 0 && candidates.length > 0) {
        return 0;
      }
      if (candidatePosition >= candidates.length) {
        return this.electionTimeoutMs;
      }
      const baseDelay = Math.floor(this.electionTimeoutMs / 2 ** (candidates.length - 1));
      return Math.min(this.electionTimeoutMs, baseDelay * 2 ** (candidatePosition - 1));
    }

  protected quorumSize(): number {
      return Math.floor(this.currentVoters.length / 2) + 1;
    }

  protected currentLeaderEndpoints(): ReturnType<typeof controllerNodeEndpoint>[] {
      const leaderId = this.leaderId;
      if (leaderId < 0) {
        return [];
      }
      const leader = this.currentVoters.find((voter) => voter.nodeId === leaderId);
      return leader?.endpoints.map((endpoint) => controllerNodeEndpoint(leader.nodeId, endpoint)) ?? [];
    }

  protected endpointFor(voter: KafkaStorageIdentity['controllerVoters'][number]) {
      return voter.endpoints.find((endpoint) => endpoint.name === this.identity.controllerEndpoint.name);
    }

  protected failBackgroundTask(cause: unknown): void {
      this.stopped = true;
      if (this.electionTimer !== undefined) {
        clearTimeout(this.electionTimer);
        this.electionTimer = undefined;
      }
      if (this.heartbeatTimer !== undefined) {
        clearTimeout(this.heartbeatTimer);
        this.heartbeatTimer = undefined;
      }
      if (this.followerFetchTimer !== undefined) {
        clearTimeout(this.followerFetchTimer);
        this.followerFetchTimer = undefined;
      }
      if (this.partitionLeadershipTimer !== undefined) {
        clearTimeout(this.partitionLeadershipTimer);
        this.partitionLeadershipTimer = undefined;
      }
      process.emitWarning(new KafkaProtocolError('Kafka Raft controller background task failed', { cause }));
    }
}
