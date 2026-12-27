import { brokerIdNotRegistered, brokerNotAvailable, clusterAuthorizationFailed, controllerIdNotRegistered, duplicateBrokerRegistration, featureUpdateFailed, inconsistentClusterId, invalidRegistration, invalidRequest, invalidUpdateVersion, notController, notLeaderOrFollower, requestTimedOut, staleBrokerEpoch, unknownServerError, unknownTopicId, unknownTopicOrPartition, unsupportedVersion } from '../protocol/error-codes.js';
import { debuglog } from 'node:util';
import { KafkaBrokerError, KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../errors.js';
import { kafka44FeatureCapabilities } from '../protocol/features.js';
import { decodeUpdateFeaturesRequest, encodeUpdateFeaturesResponse, type KafkaUpdateFeatureResult, updateFeaturesMaxVersion } from '../protocol/update-features.js';
import type { KafkaLogManager, KafkaPartitionChangeRequest } from '../storage/log-manager.js';
import type { KafkaBrokerRegistrationChangeRecord, KafkaBrokerRegistrationRecord, KafkaControllerRegistrationRecord, KafkaFeatureLevelRecord, KafkaPartitionRecord } from '../protocol/metadata-record.js';
import { controllerRegistrationMaxVersion, decodeControllerRegistrationRequest, decodeUnregisterControllerRequest, encodeControllerLifecycleResponse, unregisterControllerMaxVersion } from '../protocol/controller-lifecycle.js';
import { brokerHeartbeatMaxVersion, brokerRegistrationMaxVersion, decodeBrokerHeartbeatRequest, decodeBrokerRegistrationRequest, decodeUnregisterBrokerRequest, encodeBrokerHeartbeatResponse, encodeBrokerRegistrationResponse, encodeUnregisterBrokerResponse, type KafkaBrokerHeartbeatRequest, unregisterBrokerMaxVersion } from '../protocol/broker-lifecycle.js';
import { decodeAllocateProducerIdsRequest, encodeAllocateProducerIdsResponse } from '../protocol/producer-id.js';
import { assignReplicasToDirsMaxVersion, decodeAssignReplicasToDirsRequest, encodeAssignReplicasToDirsResponse, type KafkaAssignReplicasToDirsResponse } from '../protocol/assign-replicas-to-dirs.js';
import { noDirectoryId, directoryAssignmentMetadataVersion, brokerHeartbeatRequestTimeoutMs, brokerSessionTimeoutMs, supportedRegistrationFeatureLevels, metadataCommitResultErrorCode, brokerHeartbeatChangeFields } from './controller-helpers.js';
import { KafkaRaftControllerState } from './controller-state.js';
import { decodeRemoteLogMetadataRequest, encodeRemoteLogMetadataResponse } from '../protocol/remote-log-metadata.js';

const producerIdDebug = debuglog('kafka:producer-id');

export class KafkaRaftControllerBrokerApi extends KafkaRaftControllerState {
  async handleRemoteLogMetadataRequest(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    const failure = (errorCode: number): Uint8Array =>
      encodeRemoteLogMetadataResponse({ errorCode, committedOffset: -1n });
    if (!authorized) {
      return failure(clusterAuthorizationFailed);
    }
    if (!this.isLeader || !this.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    if (!this.logManager) {
      return failure(brokerNotAvailable);
    }
    let request;
    try {
      request = decodeRemoteLogMetadataRequest(body);
    } catch {
      return failure(invalidRequest);
    }
    try {
      const committedOffset = await this.logManager.commitRemoteLogMetadataFromBroker(request);
      return encodeRemoteLogMetadataResponse({ errorCode: 0, committedOffset });
    } catch (cause) {
      if (cause instanceof KafkaMetadataCommitTimeoutError) {
        return failure(requestTimedOut);
      }
      if (cause instanceof KafkaBrokerError) {
        return failure(cause.errorCode);
      }
      if (cause instanceof KafkaProtocolError) {
        return failure(invalidRequest);
      }
      return failure(unknownServerError);
    }
  }

  async handleAllocateProducerIdsRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      if (apiVersion !== 0) {
        throw new KafkaProtocolError(`AllocateProducerIds API version ${apiVersion} is not supported`);
      }
      const request = decodeAllocateProducerIdsRequest(body);
      const failure = (errorCode: number): Uint8Array => encodeAllocateProducerIdsResponse({
        throttleTimeMs: 0,
        errorCode,
        producerIdStart: -1n,
        producerIdLen: 0,
      });
      if (!authorized) {
        return failure(clusterAuthorizationFailed);
      }
      const logManager = this.logManager;
      if (!logManager) {
        return failure(brokerNotAvailable);
      }
      if (!logManager.getConfiguredBrokerIds().includes(request.brokerId)) {
        return failure(102);
      }
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return failure(notController);
      }
      const registration = logManager.getBrokerRegistration(request.brokerId);
      if (!registration || registration.brokerEpoch !== request.brokerEpoch) {
        return failure(staleBrokerEpoch);
      }
      try {
        const allocation = await logManager.allocateProducerIdBlock(request.brokerId, request.brokerEpoch);
        return encodeAllocateProducerIdsResponse({
          throttleTimeMs: 0,
          errorCode: 0,
          ...allocation,
        });
      } catch (cause) {
        producerIdDebug('Controller producer ID allocation for broker %d failed: %O', request.brokerId, cause);
        if (cause instanceof KafkaBrokerError) {
          return failure(cause.errorCode);
        }
        return failure(cause instanceof KafkaMetadataCommitTimeoutError ? requestTimedOut : unknownServerError);
      }
    }

  async handleControllerRegistrationRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      if (apiVersion < 0 || apiVersion > controllerRegistrationMaxVersion) {
        throw new KafkaProtocolError(`ControllerRegistration API version ${apiVersion} is not supported`);
      }
      const response = (errorCode: number, errorMessage: string | null = null): Uint8Array =>
        encodeControllerLifecycleResponse({ throttleTimeMs: 0, errorCode, errorMessage });
      let request;
      try {
        request = decodeControllerRegistrationRequest(apiVersion, body);
      } catch {
        return response(invalidRequest, 'ControllerRegistration request is malformed.');
      }
      if (!authorized) {
        return response(clusterAuthorizationFailed,
          'The authenticated principal is not authorized to register controllers.');
      }
      const logManager = this.logManager;
      if (!logManager) {
        return response(brokerNotAvailable, 'The Kafka controller is not ready.');
      }
      return this.serializeBrokerLifecycle(async () => {
        if (!this.isLeader || !this.hasCurrentMetadataLeader) {
          return response(notController, 'This node is not the active Kafka controller.');
        }
        if (logManager.getFeatureLevel('metadata.version') < 15) {
          return response(unsupportedVersion, 'The current metadata.version does not support controller registration.');
        }
        const record: KafkaControllerRegistrationRecord = {
          type: 'controller-registration',
          controllerId: request.controllerId,
          incarnationId: request.incarnationId,
          zkMigrationReady: false,
          endpoints: request.listeners,
          features: request.features,
        };
        try {
          await logManager.appendControllerRegistrationRecord(record, 30_000);
          return response(0);
        } catch {
          return response(requestTimedOut, 'Controller registration did not commit before the request timed out.');
        }
      });
    }

  async handleUnregisterControllerRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      if (apiVersion < 0 || apiVersion > unregisterControllerMaxVersion) {
        throw new KafkaProtocolError(`UnregisterController API version ${apiVersion} is not supported`);
      }
      const response = (errorCode: number, errorMessage: string | null = null): Uint8Array =>
        encodeControllerLifecycleResponse({ throttleTimeMs: 0, errorCode, errorMessage });
      let request;
      try {
        request = decodeUnregisterControllerRequest(apiVersion, body);
      } catch {
        return response(invalidRequest, 'UnregisterController request is malformed.');
      }
      if (!authorized) {
        return response(clusterAuthorizationFailed,
          'The authenticated principal is not authorized to unregister controllers.');
      }
      const logManager = this.logManager;
      if (!logManager) {
        return response(brokerNotAvailable, 'The Kafka controller is not ready.');
      }
      return this.serializeBrokerLifecycle(async () => {
        if (!this.isLeader || !this.hasCurrentMetadataLeader) {
          return response(notController, 'This node is not the active Kafka controller.');
        }
        if (logManager.getFeatureLevel('metadata.version') < 33) {
          return response(unsupportedVersion, 'The current metadata.version does not support controller unregistration.');
        }
        if (request.controllerId === this.identity.nodeId) {
          return response(invalidRequest, 'The active controller cannot unregister itself.');
        }
        try {
          const result = await logManager.unregisterController(request.controllerId, 30_000);
          if (result === 'not-registered') {
            return response(controllerIdNotRegistered, `Controller ID ${request.controllerId} is not registered.`);
          }
          if (result === 'timeout') {
            return response(requestTimedOut, `Controller ID ${request.controllerId} unregistration timed out.`);
          }
          return response(0);
        } catch {
          return response(requestTimedOut, `Controller ID ${request.controllerId} unregistration timed out.`);
        }
      });
    }

  async handleBrokerRegistrationRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      if (apiVersion < 0 || apiVersion > brokerRegistrationMaxVersion) {
        throw new KafkaProtocolError(`BrokerRegistration API version ${apiVersion} is not supported`);
      }
      const request = decodeBrokerRegistrationRequest(apiVersion, body);
      const failure = (errorCode: number): Uint8Array => encodeBrokerRegistrationResponse({
        throttleTimeMs: 0,
        errorCode,
        brokerEpoch: -1n,
      });
      if (!authorized) {
        return failure(clusterAuthorizationFailed);
      }
      const logManager = this.logManager;
      if (!logManager) {
        return failure(brokerNotAvailable);
      }
      return this.serializeBrokerLifecycle(async () => {
        if (!this.isLeader || !this.hasCurrentMetadataLeader) {
          return failure(notController);
        }
        if (request.clusterId !== this.identity.clusterId) {
          return failure(inconsistentClusterId);
        }
        if (!logManager.getConfiguredBrokerIds().includes(request.brokerId)) {
          return failure(brokerIdNotRegistered);
        }
        if (request.isMigratingZkBroker || request.logDirs.length === 0 ||
          request.listeners.some((listener) => listener.port === 0)) {
          return failure(invalidRegistration);
        }
        const requestedFeatures = new Map(request.features.map((feature) => [feature.name, feature]));
        for (const [name, finalizedVersion] of supportedRegistrationFeatureLevels) {
          const feature = requestedFeatures.get(name);
          if (!feature || feature.minSupportedVersion > finalizedVersion ||
            feature.maxSupportedVersion < finalizedVersion) {
            return failure(unsupportedVersion);
          }
        }

        const existing = logManager.getAppliedBrokerRegistration(request.brokerId);
        const sameIncarnation = existing?.incarnationId === request.incarnationId;
        const lastContactAt = this.brokerLastContactAt.get(request.brokerId);
        const sessionIsActive = lastContactAt !== undefined &&
          Math.max(0, Date.now() - lastContactAt) < brokerSessionTimeoutMs;
        if (existing && !sameIncarnation && sessionIsActive && !existing.fenced && !existing.inControlledShutdown) {
          return failure(duplicateBrokerRegistration);
        }
        const brokerEpoch = sameIncarnation && existing ? existing.brokerEpoch : 0n;
        const record: KafkaBrokerRegistrationRecord = {
          type: 'broker-registration',
          brokerId: request.brokerId,
          incarnationId: request.incarnationId,
          brokerEpoch,
          endpoints: request.listeners,
          features: request.features,
          rack: request.rack,
          fenced: sameIncarnation && existing ? existing.fenced : true,
          inControlledShutdown: false,
          isMigratingZkBroker: false,
          logDirs: request.logDirs,
          cordonedLogDirs: null,
        };
        return this.commitBrokerRegistration(logManager, record, !sameIncarnation, failure);
      });
    }

  private async commitBrokerRegistration(
    logManager: KafkaLogManager,
    record: KafkaBrokerRegistrationRecord,
    assignBrokerEpoch: boolean,
    failure: (errorCode: number) => Uint8Array,
  ): Promise<Uint8Array> {
    const leaderEpoch = this.epoch;
    let brokerEpoch: bigint;
    try {
      ({ brokerEpoch } = await logManager.appendBrokerRegistrationRecord(record, 30_000, assignBrokerEpoch));
    } catch {
      return failure(requestTimedOut);
    }
    if (!this.isLeader || this.epoch !== leaderEpoch) {
      return failure(notController);
    }
    const committed = logManager.getBrokerRegistration(record.brokerId);
    if (committed?.brokerEpoch !== brokerEpoch || committed.incarnationId !== record.incarnationId) {
      return failure(requestTimedOut);
    }
    this.brokerLastContactAt.set(record.brokerId, Date.now());
    this.brokerMetadataOffsets.set(record.brokerId, 0n);
    this.brokerControlledShutdownOffsets.delete(record.brokerId);
    return encodeBrokerRegistrationResponse({ throttleTimeMs: 0, errorCode: 0, brokerEpoch });
  }

  async handleAssignReplicasToDirsRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      const failure = (errorCode: number): Uint8Array => encodeAssignReplicasToDirsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode,
        directories: [],
      });
      if (apiVersion < 0 || apiVersion > assignReplicasToDirsMaxVersion) {
        throw new KafkaProtocolError(`AssignReplicasToDirs API version ${apiVersion} is not supported`);
      }
    const request = decodeAssignReplicasToDirsRequest(apiVersion, body);
    if (!authorized) {
      return failure(clusterAuthorizationFailed);
    }
    const logManager = this.logManager;
    if (!logManager) {
      return failure(brokerNotAvailable);
    }
    return this.serializeBrokerLifecycle(async () => {
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return failure(notController);
      }
      if (logManager.getFeatureLevel('metadata.version') < directoryAssignmentMetadataVersion) {
        return failure(unsupportedVersion);
      }
      const registration = logManager.getBrokerRegistration(request.brokerId);
      if (!registration) {
        return failure(brokerIdNotRegistered);
      }
      if (request.brokerEpoch !== -1n && request.brokerEpoch !== registration.brokerEpoch) {
        return failure(staleBrokerEpoch);
      }

      const responseDirectories = request.directories.map((directory) => ({
        id: directory.id,
        topics: directory.topics.map((topic) => ({
          topicId: topic.topicId,
          partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })),
        })),
      }));
      const occurrences = this.countAssignedPartitions(request.directories);
      const pending = this.collectDirectoryAssignmentChanges(
        request,
        registration,
        logManager,
        responseDirectories,
        occurrences,
      );
      await this.commitDirectoryAssignmentChanges(logManager, pending);
      const response: KafkaAssignReplicasToDirsResponse = {
        throttleTimeMs: 0,
        errorCode: 0,
        directories: responseDirectories,
      };
      return encodeAssignReplicasToDirsResponse(apiVersion, response);
    });
    }

  private countAssignedPartitions(
    directories: ReturnType<typeof decodeAssignReplicasToDirsRequest>['directories'],
  ): Map<string, number> {
    const occurrences = new Map<string, number>();
    for (const directory of directories) {
      for (const topic of directory.topics) {
        for (const { partitionIndex } of topic.partitions) {
          const key = `${topic.topicId}:${partitionIndex}`;
          occurrences.set(key, (occurrences.get(key) ?? 0) + 1);
        }
      }
    }
    return occurrences;
  }

  private collectDirectoryAssignmentChanges(
    request: ReturnType<typeof decodeAssignReplicasToDirsRequest>,
    registration: NonNullable<ReturnType<KafkaLogManager['getBrokerRegistration']>>,
    logManager: KafkaLogManager,
    responseDirectories: Array<{
      id: string;
      topics: Array<{
        topicId: string;
        partitions: Array<{ partitionIndex: number; errorCode: number }>;
      }>;
    }>,
    occurrences: Map<string, number>,
  ): Array<{
    readonly response: { partitionIndex: number; errorCode: number };
    readonly change: KafkaPartitionChangeRequest;
  }> {
    const pending: Array<{
      readonly response: { partitionIndex: number; errorCode: number };
      readonly change: KafkaPartitionChangeRequest;
    }> = [];
    for (let directoryIndex = 0; directoryIndex < request.directories.length; directoryIndex += 1) {
      const requestDirectory = request.directories[directoryIndex];
      const responseDirectory = responseDirectories[directoryIndex];
      if (!requestDirectory || !responseDirectory) {
        continue;
      }
      const directoryIsOffline = !registration.logDirs.includes(requestDirectory.id);
      for (let topicIndex = 0; topicIndex < requestDirectory.topics.length; topicIndex += 1) {
        const requestTopic = requestDirectory.topics[topicIndex];
        const responseTopic = responseDirectory.topics[topicIndex];
        if (!requestTopic || !responseTopic) {
          continue;
        }
        const topicName = logManager.getTopicName(requestTopic.topicId);
        for (let partitionIndex = 0; partitionIndex < requestTopic.partitions.length; partitionIndex += 1) {
          const requestPartition = requestTopic.partitions[partitionIndex];
          const responsePartition = responseTopic.partitions[partitionIndex];
          if (!requestPartition || !responsePartition) {
            continue;
          }
          const change = this.prepareDirectoryAssignmentChange(
            request,
            requestDirectory,
            requestTopic.topicId,
            requestPartition.partitionIndex,
            topicName,
            directoryIsOffline,
            responsePartition,
            occurrences,
            logManager,
          );
          if (change) {
            pending.push({ response: responsePartition, change });
          }
        }
      }
    }
    return pending;
  }

  private prepareDirectoryAssignmentChange(
    request: ReturnType<typeof decodeAssignReplicasToDirsRequest>,
    requestDirectory: ReturnType<typeof decodeAssignReplicasToDirsRequest>['directories'][number],
    topicId: string,
    partitionId: number,
    topicName: string | undefined,
    directoryIsOffline: boolean,
    response: { partitionIndex: number; errorCode: number },
    occurrences: Map<string, number>,
    logManager: KafkaLogManager,
  ): KafkaPartitionChangeRequest | undefined {
    const key = `${topicId}:${partitionId}`;
    if ((occurrences.get(key) ?? 0) > 1) {
      response.errorCode = invalidRequest;
      return undefined;
    }
    if (topicName === undefined) {
      response.errorCode = unknownTopicId;
      return undefined;
    }
    const current = logManager.getPartitionRecord(topicId, partitionId);
    if (!current) {
      response.errorCode = unknownTopicOrPartition;
      return undefined;
    }
    const replicaIndex = current.replicas.indexOf(request.brokerId);
    if (replicaIndex < 0) {
      response.errorCode = notLeaderOrFollower;
      return undefined;
    }
    const directories = current.directories.length === 0
      ? current.replicas.map(() => noDirectoryId)
      : [...current.directories];
    if (directories.length !== current.replicas.length) {
      response.errorCode = invalidRequest;
      return undefined;
    }
    directories[replicaIndex] = requestDirectory.id;
    const offlineChange = directoryIsOffline
      ? this.offlineDirectoryAssignmentChange(request.brokerId, current, directories, logManager)
      : {};
    return {
      topicId: current.topicId,
      partitionId: current.partitionId,
      expectedLeaderEpoch: current.leaderEpoch,
      expectedPartitionEpoch: current.partitionEpoch,
      directories,
      ...(offlineChange.isr === undefined ? {} : { isr: offlineChange.isr }),
      ...(offlineChange.leader === undefined ? {} : { leader: offlineChange.leader }),
    };
  }

  private offlineDirectoryAssignmentChange(
    brokerId: number,
    partition: KafkaPartitionRecord,
    directories: readonly string[],
    logManager: KafkaLogManager,
  ): { readonly isr?: readonly number[]; readonly leader?: number } {
    const nextIsr = partition.isr.filter((replicaId) => replicaId !== brokerId);
    const eligibleLeader = nextIsr.find((replicaId) =>
      this.isDirectoryAssignmentBrokerActive(replicaId, logManager) &&
      this.hasOnlinePartitionDirectory(partition, replicaId, directories, logManager));
    const currentLeaderAvailable = partition.leader !== brokerId && nextIsr.includes(partition.leader) &&
      this.isDirectoryAssignmentBrokerActive(partition.leader, logManager) &&
      this.hasOnlinePartitionDirectory(partition, partition.leader, directories, logManager);
    const nextLeader = currentLeaderAvailable ? partition.leader : eligibleLeader ?? -1;
    return {
      ...(nextIsr.length === partition.isr.length ? {} : { isr: nextIsr }),
      ...(nextLeader === partition.leader ? {} : { leader: nextLeader }),
    };
  }

  private isDirectoryAssignmentBrokerActive(brokerId: number, logManager: KafkaLogManager): boolean {
    const broker = logManager.getBrokerRegistration(brokerId);
    return broker !== undefined && !broker.fenced && !broker.inControlledShutdown;
  }

  private hasOnlinePartitionDirectory(
    partition: KafkaPartitionRecord,
    brokerId: number,
    directories: readonly string[],
    logManager: KafkaLogManager,
  ): boolean {
    const replicaIndex = partition.replicas.indexOf(brokerId);
    const broker = logManager.getBrokerRegistration(brokerId);
    if (replicaIndex < 0 || !broker || broker.logDirs.length === 0) {
      return false;
    }
    const assignedDirectoryId = directories[replicaIndex];
    const directoryId = assignedDirectoryId === undefined || assignedDirectoryId === noDirectoryId
      ? broker.logDirs[0]
      : assignedDirectoryId;
    return directoryId !== undefined && broker.logDirs.includes(directoryId);
  }

  private async commitDirectoryAssignmentChanges(
    logManager: KafkaLogManager,
    pending: readonly {
      readonly response: { partitionIndex: number; errorCode: number };
      readonly change: KafkaPartitionChangeRequest;
    }[],
  ): Promise<void> {
    if (pending.length === 0) {
      return;
    }
    try {
      const results = await logManager.commitPartitionChanges(pending.map(({ change }) => change));
      for (let index = 0; index < pending.length; index += 1) {
        const item = pending[index];
        const result = results[index];
        if (!item || !result) {
          throw new KafkaProtocolError(`AssignReplicasToDirs result ${index} is missing`);
        }
        item.response.errorCode = metadataCommitResultErrorCode(result.status);
      }
    } catch (cause) {
      if (!(cause instanceof KafkaMetadataCommitTimeoutError)) {
        throw cause;
      }
      for (const { response } of pending) {
        response.errorCode = requestTimedOut;
      }
    }
  }

  async handleBrokerHeartbeatRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      if (apiVersion < 0 || apiVersion > brokerHeartbeatMaxVersion) {
        throw new KafkaProtocolError(`BrokerHeartbeat API version ${apiVersion} is not supported`);
      }
      const request = decodeBrokerHeartbeatRequest(apiVersion, body);
      // Final heartbeats can queue behind one another as the quorum shuts down.
      const fenceDeadlineMs = request.wantShutDown && request.wantFence
        ? Date.now() + brokerHeartbeatRequestTimeoutMs : undefined;
      const failure = (errorCode: number): Uint8Array => encodeBrokerHeartbeatResponse({
        throttleTimeMs: 0,
        errorCode,
        isCaughtUp: false,
        isFenced: true,
        shouldShutDown: false,
      });
      if (!authorized) {
        return failure(clusterAuthorizationFailed);
      }
      const logManager = this.logManager;
      if (!logManager) {
        return failure(brokerNotAvailable);
      }
      return this.serializeBrokerLifecycle(async () => {
        if (!this.isLeader || !this.hasCurrentMetadataLeader) {
          return failure(notController);
        }
        const registration = logManager.getBrokerRegistration(request.brokerId);
        if (!registration || registration.brokerEpoch !== request.brokerEpoch) {
          return failure(staleBrokerEpoch);
        }
        const registrationOffset = logManager.getBrokerRegistrationRecordOffset(request.brokerId);
        if (registrationOffset === undefined) {
          return failure(staleBrokerEpoch);
        }
        const commitTimeoutMs = fenceDeadlineMs === undefined ? 30_000 : Math.max(0, fenceDeadlineMs - Date.now());
        return this.applyBrokerHeartbeatRequest(request, registration, registrationOffset, logManager, failure, commitTimeoutMs);
      });
    }

  private async applyBrokerHeartbeatRequest(
    request: KafkaBrokerHeartbeatRequest,
    registration: KafkaBrokerRegistrationRecord,
    registrationOffset: bigint,
    logManager: KafkaLogManager,
    failure: (errorCode: number) => Uint8Array,
    commitTimeoutMs: number,
  ): Promise<Uint8Array> {
    this.brokerLastContactAt.set(request.brokerId, Date.now());
    this.brokerMetadataOffsets.set(request.brokerId, request.currentMetadataOffset);
    const isCaughtUp = request.currentMetadataOffset >= registrationOffset;
    const hasLeaderships = request.wantShutDown && logManager.getCommittedPartitionRecords().some((partition) =>
      partition.leader === request.brokerId);
    const change = this.brokerHeartbeatRegistrationChange(request, registration, isCaughtUp, hasLeaderships);
    let changeEndOffset: bigint | undefined;
    if (change.fenced !== undefined || change.inControlledShutdown !== undefined) {
      try {
        changeEndOffset = await logManager.appendBrokerRegistrationChangeRecord(change, commitTimeoutMs);
      } catch {
        return failure(requestTimedOut);
      }
    }
    if (change.inControlledShutdown === 1 && changeEndOffset !== undefined) {
      this.brokerControlledShutdownOffsets.set(request.brokerId, changeEndOffset);
    } else if (change.inControlledShutdown === -1 || change.fenced === 1) {
      this.brokerControlledShutdownOffsets.delete(request.brokerId);
    }
    const current = logManager.getBrokerRegistration(request.brokerId) ?? registration;
    if (request.wantShutDown && current.inControlledShutdown && !hasLeaderships) {
      this.updateControlledShutdownOffset(request.brokerId, logManager.metadataLogHighWatermark);
    }
    const activeBrokersAppliedShutdownOffset = request.wantShutDown && current.inControlledShutdown &&
      !hasLeaderships && this.activeBrokersAppliedShutdownOffset(request.brokerId, logManager);
    const shouldShutDown = request.wantShutDown &&
      (request.wantFence || current.fenced || !hasLeaderships &&
        (!current.inControlledShutdown || activeBrokersAppliedShutdownOffset));
    if (shouldShutDown) {
      this.brokerLastContactAt.delete(request.brokerId);
    }
    return encodeBrokerHeartbeatResponse({
      throttleTimeMs: 0,
      errorCode: 0,
      isCaughtUp,
      isFenced: current.fenced,
      shouldShutDown,
    });
  }

  private brokerHeartbeatRegistrationChange(
    request: KafkaBrokerHeartbeatRequest,
    registration: KafkaBrokerRegistrationRecord,
    isCaughtUp: boolean,
    hasLeaderships: boolean,
  ): KafkaBrokerRegistrationChangeRecord {
    const immediateShutdown = request.wantShutDown && !request.wantFence && !registration.fenced &&
      !registration.inControlledShutdown && !hasLeaderships;
    return {
      type: 'broker-registration-change',
      brokerId: request.brokerId,
      brokerEpoch: request.brokerEpoch,
      ...brokerHeartbeatChangeFields(
        registration,
        isCaughtUp,
        request.wantShutDown,
        request.wantFence || immediateShutdown,
      ),
    };
  }

  private updateControlledShutdownOffset(brokerId: number, metadataOffset: bigint): void {
    const currentOffset = this.brokerControlledShutdownOffsets.get(brokerId) ?? 0n;
    if (metadataOffset > currentOffset) {
      this.brokerControlledShutdownOffsets.set(brokerId, metadataOffset);
    }
  }

  private activeBrokersAppliedShutdownOffset(brokerId: number, logManager: KafkaLogManager): boolean {
    const controlledShutdownOffset = this.brokerControlledShutdownOffsets.get(brokerId);
    return controlledShutdownOffset !== undefined &&
      controlledShutdownOffset <= this.minimumActiveBrokerMetadataOffset(logManager);
  }

  async handleUnregisterBrokerRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      if (apiVersion < 0 || apiVersion > unregisterBrokerMaxVersion) {
        throw new KafkaProtocolError(`UnregisterBroker API version ${apiVersion} is not supported`);
      }
      let request;
      try {
        request = decodeUnregisterBrokerRequest(apiVersion, body);
      } catch {
        return encodeUnregisterBrokerResponse({
          throttleTimeMs: 0,
          errorCode: invalidRequest,
          errorMessage: 'UnregisterBroker request is malformed.',
        });
      }
      const response = (errorCode: number, errorMessage: string | null = null): Uint8Array =>
        encodeUnregisterBrokerResponse({ throttleTimeMs: 0, errorCode, errorMessage });
      if (!authorized) {
        return response(clusterAuthorizationFailed, 'The authenticated principal is not authorized to unregister brokers.');
      }
      const logManager = this.logManager;
      if (!logManager) {
        return response(brokerNotAvailable, 'The Kafka controller is not ready.');
      }
      return this.serializeBrokerLifecycle(async () => {
        if (!this.isLeader || !this.hasCurrentMetadataLeader) {
          return response(notController, 'This node is not the active Kafka controller.');
        }
        if (request.brokerId < 0) {
          return response(brokerIdNotRegistered, `Broker ID ${request.brokerId} is not registered.`);
        }
        try {
          const result = await logManager.unregisterBroker(request.brokerId, 30_000);
          if (result === 'not-registered') {
            return response(brokerIdNotRegistered, `Broker ID ${request.brokerId} is not registered.`);
          }
          if (result === 'timeout') {
            return response(requestTimedOut, `Broker ID ${request.brokerId} unregistration timed out.`);
          }
          this.brokerLastContactAt.delete(request.brokerId);
          this.brokerMetadataOffsets.delete(request.brokerId);
          this.brokerControlledShutdownOffsets.delete(request.brokerId);
          return response(0);
        } catch {
          return response(requestTimedOut, `Broker ID ${request.brokerId} unregistration timed out.`);
        }
      });
    }

  private minimumActiveBrokerMetadataOffset(logManager: KafkaLogManager): bigint {
    let minimum = 0x7fff_ffff_ffff_ffffn;
    for (const registration of logManager.getBrokerRegistrations()) {
      if (registration.fenced || registration.inControlledShutdown) {
        continue;
      }
      const metadataOffset = this.brokerMetadataOffsets.get(registration.brokerId) ?? 0n;
      if (metadataOffset < minimum) {
        minimum = metadataOffset;
      }
    }
    return minimum;
  }

  async handleUpdateFeaturesRequest(
      apiVersion: number,
      body: Uint8Array,
      authorized: boolean,
    ): Promise<Uint8Array> {
      if (apiVersion < 0 || apiVersion > updateFeaturesMaxVersion) {
        throw new KafkaProtocolError(`UpdateFeatures API version ${apiVersion} is not supported`);
      }
      let request;
      try {
        request = decodeUpdateFeaturesRequest(apiVersion, body);
      } catch {
        return encodeUpdateFeaturesResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: invalidRequest,
          errorMessage: 'UpdateFeatures request is malformed.',
          results: [],
        });
      }
      const response = (
        errorCode: number,
        errorMessage: string | null,
        results: readonly KafkaUpdateFeatureResult[] = [],
      ): Uint8Array => encodeUpdateFeaturesResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode,
        errorMessage,
        results,
      });
      if (!authorized) {
        return response(clusterAuthorizationFailed, 'Cluster authorization failed.');
      }
      const logManager = this.logManager;
      if (!logManager) {
        return response(brokerNotAvailable, 'The Kafka metadata log is unavailable.');
      }
      if (!this.isLeader || !this.hasCurrentMetadataLeader) {
        return response(notController, 'This node is not the active Kafka controller.');
      }

      return this.serializeBrokerLifecycle(async () => {
        const prepared = this.prepareFeatureLevelRecords(apiVersion, request, logManager);
        if (prepared.error) {
          return response(invalidUpdateVersion, prepared.error);
        }
        if (!request.validateOnly) {
          try {
            await logManager.appendFeatureLevelRecords(prepared.records, request.timeoutMs);
          } catch (cause) {
            if (cause instanceof KafkaMetadataCommitTimeoutError) {
              return response(requestTimedOut, cause.message);
            }
            return response(featureUpdateFailed,
              cause instanceof Error ? cause.message : 'The feature update could not be committed.');
          }
        }
        const results = request.featureUpdates.map(({ feature }) => ({
          feature,
          errorCode: 0,
          errorMessage: null,
        }));
        return response(0, null, results);
      });
    }

  private prepareFeatureLevelRecords(
    apiVersion: number,
    request: ReturnType<typeof decodeUpdateFeaturesRequest>,
    logManager: KafkaLogManager,
  ): { readonly error?: string; readonly records: KafkaFeatureLevelRecord[] } {
    const capabilities = new Map<string, (typeof kafka44FeatureCapabilities)[number]>(
      kafka44FeatureCapabilities.map((feature) => [feature.name, feature]),
    );
    const updates = new Map<string, { readonly feature: string; readonly version: number; readonly upgradeType: number }>();
    for (const update of request.featureUpdates) {
      let upgradeType = update.upgradeType ?? 1;
      if (apiVersion === 0) {
        upgradeType = update.allowDowngrade ? 2 : 1;
      }
      updates.set(update.feature, { feature: update.feature, version: update.maxVersionLevel, upgradeType });
    }

    const records: KafkaFeatureLevelRecord[] = [];
    const finalizedFeatures = logManager.getFinalizedFeatureLevels();
    const brokers = logManager.getBrokerRegistrations();
    for (const update of updates.values()) {
      const currentVersion = finalizedFeatures.get(update.feature) ?? 0;
      const error = this.validateFeatureLevelUpdate(update, currentVersion, capabilities, brokers);
      if (error) {
        return { error, records: [] };
      }
      if (update.feature !== 'kraft.version') {
        records.push({ type: 'feature-level', name: update.feature, featureLevel: update.version });
      }
    }
    return { records };
  }

  private validateFeatureLevelUpdate(
    update: { readonly feature: string; readonly version: number; readonly upgradeType: number },
    currentVersion: number,
    capabilities: ReadonlyMap<string, (typeof kafka44FeatureCapabilities)[number]>,
    brokers: ReturnType<KafkaLogManager['getBrokerRegistrations']>,
  ): string | undefined {
    const capability = capabilities.get(update.feature);
    if (!capability || update.version < capability.minSupportedVersion ||
      update.version > capability.maxSupportedVersion) {
      return `Feature ${update.feature} does not support version level ${update.version}.`;
    }
    if (update.upgradeType < 1 || update.upgradeType > 3) {
      return `Feature ${update.feature} uses an unsupported upgrade type.`;
    }
    if (update.version < currentVersion && update.upgradeType === 1) {
      return `Feature ${update.feature} cannot be downgraded without a downgrade upgrade type.`;
    }
    if (update.version > currentVersion && update.upgradeType !== 1) {
      return `Feature ${update.feature} cannot be upgraded with a downgrade upgrade type.`;
    }
    if (update.feature === 'metadata.version' && update.version < currentVersion) {
      return 'metadata.version cannot be downgraded by this controller.';
    }
    if (update.feature === 'kraft.version') {
      return update.version === currentVersion
        ? undefined
        : 'kraft.version cannot be downgraded or changed by this controller.';
    }
    for (const broker of brokers) {
      const supported = broker.features.find(({ name }) => name === update.feature);
      if (!supported || update.version < supported.minSupportedVersion ||
        update.version > supported.maxSupportedVersion) {
        return `Broker ${broker.brokerId} does not support ${update.feature} version ${update.version}.`;
      }
    }
    return undefined;
  }
}
