import {
  clusterAuthorizationFailed,
  invalidRequest,
  invalidTopic,
  kafkaStorageError,
  mismatchedEndpointType,
  notLeaderOrFollower,
  topicAuthorizationFailed,
  unknownTopicOrPartition,
  unsupportedEndpointType,
} from '../protocol/error-codes.js';
import {
  type KafkaAclAuthorizer,
  kafkaAclOperations,
  kafkaAclResourceTypes,
} from './acl-authorizer.js';
import type { KafkaAccessControlEntryRecord } from '../protocol/metadata-record.js';
import {
  decodeDescribeClusterRequest,
  describeClusterAuthorizedOperationsOmitted,
  describeClusterBrokerEndpoint,
  describeClusterControllerEndpoint,
  encodeDescribeClusterResponse,
  type KafkaDescribeClusterBroker,
} from '../protocol/describe-cluster.js';
import {
  decodeDescribeProducersRequest,
  encodeDescribeProducersResponse,
  type KafkaDescribeProducersPartition,
  type KafkaDescribeProducersResponse,
} from '../protocol/describe-producers.js';
import {
  decodeDescribeTopicPartitionsRequest,
  encodeDescribeTopicPartitionsResponse,
  type KafkaDescribeTopicPartitionsTopic,
} from '../protocol/topic-partitions.js';
import { statfs } from 'node:fs/promises';
import {
  decodeDescribeLogDirsRequest,
  encodeDescribeLogDirsResponse,
  type KafkaDescribeLogDirResult,
  type KafkaDescribeLogDirsTopic,
} from '../protocol/log-dirs.js';
import {
  decodeAlterReplicaLogDirsRequest,
  encodeAlterReplicaLogDirsResponse,
  type KafkaAlterReplicaLogDirsTopicResult,
} from '../protocol/alter-replica-log-dirs.js';
import type { KafkaLogManager } from '../storage/log-manager.js';

interface KafkaDescribeApiContext {
  readonly clusterResourceName: string;
  readonly internalTopicNames: ReadonlySet<string>;
  readonly zeroTopicId: string;
  readonly requireLogManager: () => KafkaLogManager;
  readonly controllerLeaderId: () => number;
  readonly brokerAddresses: (listenerName?: string) => readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
    readonly rack?: string | null;
  }[];
  readonly getAclAuthorizer: () => KafkaAclAuthorizer | undefined;
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly isValidTopicName: (name: string) => boolean;
  readonly isValidKafkaTopicName: (name: string) => boolean;
  readonly compareTopicNames: (left: string, right: string) => number;
}

export class KafkaDescribeApiHandler {
  constructor(private readonly context: KafkaDescribeApiContext) {}

  describeClusterResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    principal: string,
    clientHost: string,
    listenerName = 'BROKER',
  ): Uint8Array {
    const request = decodeDescribeClusterRequest(apiVersion, body);
    const endpointType = listener === 'broker'
      ? describeClusterBrokerEndpoint
      : describeClusterControllerEndpoint;
    const logManager = this.context.requireLogManager();
    const authorized = this.context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      this.context.clusterResourceName,
      listener === 'broker' ? kafkaAclOperations.describe : kafkaAclOperations.alter,
    );
    let errorCode = 0;
    let errorMessage: string | null = null;
    if (!authorized) {
      errorCode = clusterAuthorizationFailed;
      errorMessage = 'Cluster authorization failed.';
    } else if (apiVersion >= 1 && request.endpointType !== endpointType) {
      if (request.endpointType !== describeClusterBrokerEndpoint &&
        request.endpointType !== describeClusterControllerEndpoint) {
        errorCode = unsupportedEndpointType;
        errorMessage = 'The requested endpoint type is not supported.';
      } else {
        errorCode = mismatchedEndpointType;
        errorMessage = 'The request was sent to an endpoint of the wrong type.';
      }
    }

    let brokers: KafkaDescribeClusterBroker[] = [];
    let controllerId = -1;
    let clusterId = '';
    let clusterAuthorizedOperations = describeClusterAuthorizedOperationsOmitted;
    if (errorCode === 0) {
      clusterId = logManager.clusterId;
      controllerId = this.context.controllerLeaderId();
      brokers = listener === 'broker'
        ? this.context.brokerAddresses(listenerName).map((broker) => ({
          brokerId: broker.nodeId,
          host: broker.host,
          port: broker.port,
          rack: broker.rack ?? null,
          ...(apiVersion >= 2 ? { isFenced: false } : {}),
        }))
        : logManager.storageIdentity.controllerVoters.flatMap((voter) => {
          const controllerEndpointName = logManager.storageIdentity.controllerEndpoint.name;
          const controllerEndpoint = voter.endpoints.find(({ name }) => name === controllerEndpointName) ??
            voter.endpoints[0];
          return controllerEndpoint
            ? [{
              brokerId: voter.nodeId,
              host: controllerEndpoint.host,
              port: controllerEndpoint.port,
              rack: null,
              ...(apiVersion >= 2 ? { isFenced: false } : {}),
            }]
            : [];
        });
      if (request.includeClusterAuthorizedOperations) {
        clusterAuthorizedOperations = this.clusterAuthorizedOperations(principal, clientHost);
      }
    }
    return encodeDescribeClusterResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      errorMessage,
      ...(apiVersion >= 1 ? { endpointType } : {}),
      clusterId,
      controllerId,
      brokers,
      clusterAuthorizedOperations,
    });
  }

  describeTopicPartitionsResponse(
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const logManager = this.context.requireLogManager();
    const request = decodeDescribeTopicPartitionsRequest(body);
    const fetchAllTopics = request.topics.length === 0;
    const cursor = request.cursor;
    const cursorTopicName = cursor?.topicName ?? '';
    const requestedNames = fetchAllTopics
      ? logManager.listTopics().map(({ name }) => name)
      : [...new Set(request.topics)];
    const topicNames = requestedNames
      .filter((name) => name >= cursorTopicName)
      .sort(this.context.compareTopicNames);
    if ((cursor !== null && cursor.partitionIndex < 0) ||
      (!fetchAllTopics && cursor !== null && !topicNames.includes(cursor.topicName))) {
      const invalidTopics = fetchAllTopics ? [] : [...new Set(request.topics)].map((name) => ({
        errorCode: invalidRequest,
        name,
        topicId: this.context.zeroTopicId,
        isInternal: false,
        partitions: [],
      }));
      return encodeDescribeTopicPartitionsResponse({ throttleTimeMs: 0, topics: invalidTopics, nextCursor: null });
    }

    const authorizedTopicNames: string[] = [];
    const responseTopics: KafkaDescribeTopicPartitionsTopic[] = [];
    const topicAcls = this.context.getAclAuthorizer() ? logManager.getAcls() : [];
    for (const name of topicNames) {
      if (this.context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        name,
        kafkaAclOperations.describe,
      )) {
        authorizedTopicNames.push(name);
      } else if (!fetchAllTopics) {
        responseTopics.push({
          errorCode: topicAuthorizationFailed,
          name,
          topicId: this.context.zeroTopicId,
          isInternal: false,
          partitions: [],
        });
      }
    }

    let remainingPartitions = Math.max(1, Math.min(2_000, request.responsePartitionLimit));
    let nextCursor = null as { readonly topicName: string; readonly partitionIndex: number } | null;
    for (const name of authorizedTopicNames) {
      if (remainingPartitions === 0) {
        nextCursor = { topicName: name, partitionIndex: 0 };
        break;
      }
      const topicId = logManager.getTopicId(name);
      if (topicId === undefined) {
        if (!fetchAllTopics) {
          responseTopics.push({
            errorCode: this.context.isValidKafkaTopicName(name) ? unknownTopicOrPartition : invalidTopic,
            name,
            topicId: this.context.zeroTopicId,
            isInternal: this.context.internalTopicNames.has(name),
            partitions: [],
            topicAuthorizedOperations: this.topicAuthorizedOperations(principal, clientHost, name, topicAcls),
          });
        }
        continue;
      }

      const allPartitions = logManager.getTopicPartitionMetadata(name);
      const startPartition = cursor?.topicName === name ? cursor.partitionIndex : 0;
      const availablePartitions = allPartitions.filter(({ partition }) => partition >= startPartition);
      const partitions = availablePartitions.slice(0, remainingPartitions).map((partition) => ({
        errorCode: 0,
        partitionIndex: partition.partition,
        leaderId: partition.leaderId,
        leaderEpoch: partition.leaderEpoch,
        replicaNodes: partition.replicas,
        isrNodes: partition.isr,
        eligibleLeaderReplicas: [],
        lastKnownElr: [],
        offlineReplicas: [],
      }));
      const nextPartition = availablePartitions[partitions.length];
      responseTopics.push({
        errorCode: 0,
        name,
        topicId,
        isInternal: this.context.internalTopicNames.has(name),
        partitions,
        topicAuthorizedOperations: this.topicAuthorizedOperations(principal, clientHost, name, topicAcls),
      });
      if (nextPartition) {
        nextCursor = { topicName: name, partitionIndex: nextPartition.partition };
        break;
      }
      remainingPartitions -= partitions.length;
    }

    responseTopics.sort((left, right) =>
      this.context.compareTopicNames(left.name ?? '', right.name ?? '') || left.errorCode - right.errorCode);
    return encodeDescribeTopicPartitionsResponse({ throttleTimeMs: 0, topics: responseTopics, nextCursor });
  }

  describeProducersResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Uint8Array {
    const logManager = this.context.requireLogManager();
    const request = decodeDescribeProducersRequest(apiVersion, body);
    const topics = request.topics.map((topicRequest) => {
      let topicError: { readonly errorCode: number; readonly errorMessage: string } | undefined;
      if (!this.context.isValidTopicName(topicRequest.name)) {
        topicError = {
          errorCode: invalidTopic,
          errorMessage: `Topic name '${topicRequest.name}' is invalid.`,
        };
      } else if (!this.context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topicRequest.name,
        kafkaAclOperations.read,
      )) {
        topicError = {
          errorCode: topicAuthorizationFailed,
          errorMessage: `The authenticated principal is not authorized to describe topic '${topicRequest.name}'.`,
        };
      } else if (logManager.getTopicId(topicRequest.name) === undefined) {
        topicError = {
          errorCode: unknownTopicOrPartition,
          errorMessage: `Topic '${topicRequest.name}' does not exist.`,
        };
      }

      const partitions: KafkaDescribeProducersPartition[] = topicRequest.partitionIndexes.map((partitionIndex) => {
        if (topicError) {
          return {
            partitionIndex,
            errorCode: topicError.errorCode,
            errorMessage: topicError.errorMessage,
            activeProducers: [],
          };
        }
        const metadata = logManager.getTopicPartitionMetadata(topicRequest.name)
          .find((candidate) => candidate.partition === partitionIndex);
        if (!metadata) {
          return { partitionIndex, errorCode: unknownTopicOrPartition, activeProducers: [] };
        }
        const partitionLog = logManager.getTopic(topicRequest.name)?.[partitionIndex];
        if (!partitionLog) {
          return { partitionIndex, errorCode: notLeaderOrFollower, activeProducers: [] };
        }
        return {
          partitionIndex,
          errorCode: 0,
          activeProducers: partitionLog.getActiveProducerStates(),
        };
      });
      return { name: topicRequest.name, partitions };
    });
    const response: KafkaDescribeProducersResponse = { throttleTimeMs: 0, topics };
    return encodeDescribeProducersResponse(apiVersion, response);
  }

  async describeLogDirsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const request = decodeDescribeLogDirsRequest(apiVersion, body);
    if (!this.context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      this.context.clusterResourceName,
      kafkaAclOperations.describe,
    )) {
      return encodeDescribeLogDirsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        results: [],
      });
    }

    const logManager = this.context.requireLogManager();
    const logDirectories = logManager.getLogDirectoryViews();
    const requestedPartitions = new Map<string, Set<number>>();
    if (request.topics === null) {
      for (const directory of logDirectories) {
        for (const partition of directory.partitions) {
          const partitions = requestedPartitions.get(partition.topic) ?? new Set<number>();
          partitions.add(partition.partition);
          requestedPartitions.set(partition.topic, partitions);
        }
      }
    } else {
      for (const topic of request.topics) {
        const partitions = requestedPartitions.get(topic.name) ?? new Set<number>();
        for (const partition of topic.partitions) {
          partitions.add(partition);
        }
        requestedPartitions.set(topic.name, partitions);
      }
    }

    const maxInt64 = 0x7fff_ffff_ffff_ffffn;
    const toInt64 = (value: bigint): bigint => value < 0n || value > maxInt64 ? maxInt64 : value;
    const currentLogEndOffsets = new Map<string, bigint>();
    for (const directory of logDirectories) {
      for (const partition of directory.partitions) {
        if (!partition.isFuture) {
          currentLogEndOffsets.set(`${partition.topic}\u0000${partition.partition}`, partition.log.logEndOffset);
        }
      }
    }
    const results: KafkaDescribeLogDirResult[] = [];
    for (const directory of logDirectories) {
      const logs = new Map(directory.partitions.map(({ topic, partition, log, isFuture }) => [
        `${topic}\u0000${partition}`,
        { log, isFuture },
      ]));
      const topics: KafkaDescribeLogDirsTopic[] = [];
      for (const [name, partitionIndexes] of [...requestedPartitions.entries()].sort(([left], [right]) =>
        this.context.compareTopicNames(left, right))) {
        const partitions = [...partitionIndexes]
          .sort((left, right) => left - right)
          .flatMap((partitionIndex) => {
            const partitionKey = `${name}\u0000${partitionIndex}`;
            const partitionEntry = logs.get(partitionKey);
            const partitionLog = partitionEntry?.log;
            if (!partitionEntry || !partitionLog) {
              return [];
            }
            const currentLogEndOffset = currentLogEndOffsets.get(partitionKey);
            let offsetLag = 0n;
            if (partitionEntry.isFuture) {
              offsetLag = currentLogEndOffset === undefined
                ? -1n
                : currentLogEndOffset - partitionLog.logEndOffset;
            } else if (partitionLog.highWatermark > partitionLog.logEndOffset) {
              offsetLag = partitionLog.highWatermark - partitionLog.logEndOffset;
            }
            return [{
              partitionIndex,
              partitionSize: partitionLog.sizeBytes,
              offsetLag,
              isFuture: partitionEntry.isFuture,
            }];
          });
        if (partitions.length > 0) {
          topics.push({ name, partitions });
        }
      }
      try {
        const filesystem = await statfs(directory.path, { bigint: true });
        const totalBytes = filesystem.blocks * filesystem.bsize;
        const usableBytes = filesystem.bavail * filesystem.bsize;
        results.push({
          errorCode: 0,
          logDir: directory.path,
          topics,
          totalBytes: toInt64(totalBytes),
          usableBytes: toInt64(usableBytes),
          isCordoned: false,
        });
      } catch {
        results.push({
          errorCode: kafkaStorageError,
          logDir: directory.path,
          topics: [],
          totalBytes: -1n,
          usableBytes: -1n,
          isCordoned: false,
        });
      }
    }
    return encodeDescribeLogDirsResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: 0,
      results,
    });
  }

  async alterReplicaLogDirsResponse(
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
  ): Promise<Uint8Array> {
    const request = decodeAlterReplicaLogDirsRequest(apiVersion, body);
    const authorized = this.context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      this.context.clusterResourceName,
      kafkaAclOperations.alter,
    );
    const resultsByTopic = new Map<string, Map<number, number>>();
    for (const directory of request.dirs) {
      for (const topic of directory.topics) {
        let partitions = resultsByTopic.get(topic.name);
        if (!partitions) {
          partitions = new Map();
          resultsByTopic.set(topic.name, partitions);
        }
        for (const partition of topic.partitions) {
          if (partitions.has(partition)) {
            partitions.set(partition, invalidRequest);
            continue;
          }
          const errorCode = authorized
            ? await this.context.requireLogManager().alterReplicaLogDirectory(topic.name, partition, directory.path)
            : clusterAuthorizationFailed;
          partitions.set(partition, errorCode);
        }
      }
    }
    const results: KafkaAlterReplicaLogDirsTopicResult[] = [...resultsByTopic]
      .sort(([left], [right]) => this.context.compareTopicNames(left, right))
      .map(([name, partitions]) => ({
        name,
        partitions: [...partitions]
          .sort(([left], [right]) => left - right)
          .map(([partitionIndex, errorCode]) => ({ partitionIndex, errorCode })),
      }));
    return encodeAlterReplicaLogDirsResponse(apiVersion, { throttleTimeMs: 0, results });
  }

  clusterAuthorizedOperations(principal: string, clientHost: string): number {
    const authorizer = this.context.getAclAuthorizer();
    if (!authorizer) {
      return describeClusterAuthorizedOperationsOmitted;
    }
    const acls = this.context.requireLogManager().getAcls();
    let authorizedOperations = 0;
    for (const operation of Object.values(kafkaAclOperations)) {
      if (operation <= kafkaAclOperations.all || !authorizer.authorize(
        acls,
        principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        this.context.clusterResourceName,
        operation,
      )) {
        continue;
      }
      authorizedOperations |= 1 << operation;
    }
    return authorizedOperations;
  }

  topicAuthorizedOperations(
    principal: string,
    clientHost: string,
    topicName: string,
    acls: readonly KafkaAccessControlEntryRecord[],
  ): number {
    const authorizer = this.context.getAclAuthorizer();
    if (!authorizer) {
      return -0x8000_0000;
    }
    let authorizedOperations = 0;
    for (const operation of Object.values(kafkaAclOperations)) {
      if (operation <= kafkaAclOperations.all || !authorizer.authorize(
        acls,
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topicName,
        operation,
      )) {
        continue;
      }
      authorizedOperations |= 1 << operation;
    }
    return authorizedOperations;
  }
}
