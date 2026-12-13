import { coordinatorNotAvailable, invalidRequest } from '../protocol/error-codes.js';
import { KafkaProduceError, KafkaProtocolError } from '../errors.js';
import { KafkaConnection } from '../network/kafka-connection.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import { authenticateKafkaConnection, type KafkaSASLOptions } from '../client/sasl.js';
import type { KafkaApiVersion } from '../protocol/api-versions.js';
import { saslAuthenticateApiKey, saslHandshakeApiKey } from '../protocol/sasl.js';
import {
  decodeShareStateSummaryResponse,
  decodeShareStateDeleteResponse,
  decodeShareStateInitializeResponse,
  decodeShareStateReadResponse,
  decodeShareStateWriteResponse,
  deleteShareGroupStateApiKey,
  encodeShareStateSummaryRequest,
  encodeShareStateDeleteRequest,
  encodeShareStateInitializeRequest,
  encodeShareStateReadRequest,
  encodeShareStateWriteRequest,
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  readShareGroupStateSummaryMaxVersion,
  writeShareGroupStateApiKey,
  type KafkaShareStateDeleteResponse,
  type KafkaShareStateInitializeResponse,
  type KafkaShareStateReadResponse,
  type KafkaShareStateReadPartitionResult,
  type KafkaShareStateWritePartition,
  type KafkaShareStateWriteResponse,
  type KafkaShareStatePartitionResult,
  type KafkaShareStateSummaryRequest,
  type KafkaShareStateSummaryResponse,
} from '../protocol/share-state.js';
import type {
  KafkaShareCoordinatorAddress,
  KafkaSharePartitionIdentity,
  KafkaShareStateManager,
} from './share-state-manager.js';

const requestTimeoutMs = 5_000;


const interBrokerSaslApiVersions: readonly KafkaApiVersion[] = [
  { apiKey: saslHandshakeApiKey, minVersion: 0, maxVersion: 1 },
  { apiKey: saslAuthenticateApiKey, minVersion: 0, maxVersion: 2 },
];

export class KafkaShareStateClient {
  constructor(
    private readonly nodeId: number,
    private readonly stateManager: KafkaShareStateManager,
    private readonly brokerAddresses: () => readonly KafkaShareCoordinatorAddress[],
    private readonly fallbackBroker: () => KafkaShareCoordinatorAddress,
    private readonly tls: KafkaTLSOptions | undefined,
    private readonly sasl: KafkaSASLOptions | undefined,
  ) {}

  async initializeState(
    identity: KafkaSharePartitionIdentity,
    stateEpoch: number,
    startOffset: bigint,
  ): Promise<KafkaShareStatePartitionResult> {
    const endpoint = this.resolveCoordinator(identity);
    if (endpoint.errorCode !== 0) {
      return result(identity.partition, endpoint.errorCode);
    }
    if (endpoint.broker.nodeId === this.nodeId) {
      return result(identity.partition, await this.stateManager.initializeCoordinatorState(
        identity,
        stateEpoch,
        startOffset,
      ));
    }
    const request = encodeShareStateInitializeRequest({
      groupId: identity.groupId,
      topics: [{
        topicId: identity.topicId,
        partitions: [{ partition: identity.partition, stateEpoch, startOffset }],
      }],
    });
    const body = await this.request(endpoint.broker, initializeShareGroupStateApiKey, 0, request);
    const response = decodeShareStateInitializeResponse(body);
    return readPartitionResult(response, identity.partition);
  }

  async initializeStates(
    groupId: string,
    partitions: readonly KafkaShareStateInitialization[],
  ): Promise<readonly KafkaShareStateInitializationResult[]> {
    if (partitions.length === 0) {
      return [];
    }
    const topicsById = new Map<string, {
      readonly topicId: string;
      readonly partitions: Map<number, KafkaShareStateInitialization>;
    }>();
    for (const partition of partitions) {
      const topic = topicsById.get(partition.topicId) ?? {
        topicId: partition.topicId,
        partitions: new Map<number, KafkaShareStateInitialization>(),
      };
      topic.partitions.set(partition.partition, partition);
      topicsById.set(partition.topicId, topic);
    }
    const summaryTopics = [...topicsById.values()].map((topic) => ({
      topicId: topic.topicId,
      partitions: [...topic.partitions.values()].map(({ partition, leaderEpoch }) => ({
        partition,
        leaderEpoch,
      })),
    }));
    const summary = await this.readStateSummary(groupId, summaryTopics);
    const summaryByIdentity = new Map<string, number>();
    for (const topic of summary.results) {
      for (const partition of topic.partitions) {
        summaryByIdentity.set(identityKey(topic.topicId, partition.partition), partition.errorCode);
      }
    }

    const pendingByBroker = new Map<number, {
      readonly broker: KafkaShareCoordinatorAddress;
      readonly partitions: KafkaShareStateInitialization[];
    }>();
    const results = new Map<string, KafkaShareStateInitializationResult>();
    const localInitializations: KafkaShareStateInitialization[] = [];
    for (const partition of partitions) {
      const key = identityKey(partition.topicId, partition.partition);
      const existingErrorCode = summaryByIdentity.get(key);
      if (existingErrorCode === 0) {
        results.set(key, { topicId: partition.topicId, partition: partition.partition, errorCode: 0 });
        continue;
      }
      if (existingErrorCode !== invalidRequest) {
        results.set(key, {
          topicId: partition.topicId,
          partition: partition.partition,
          errorCode: existingErrorCode ?? coordinatorNotAvailable,
        });
        continue;
      }
      const identity = { groupId, topicId: partition.topicId, partition: partition.partition };
      const endpoint = this.resolveCoordinator(identity);
      if (endpoint.errorCode !== 0) {
        results.set(key, {
          topicId: partition.topicId,
          partition: partition.partition,
          errorCode: endpoint.errorCode,
        });
      } else if (endpoint.broker.nodeId === this.nodeId) {
        localInitializations.push(partition);
      } else {
        const broker = pendingByBroker.get(endpoint.broker.nodeId) ?? {
          broker: endpoint.broker,
          partitions: [],
        };
        broker.partitions.push(partition);
        pendingByBroker.set(endpoint.broker.nodeId, broker);
      }
    }

    await Promise.all([
      ...localInitializations.map(async (partition) => {
        const errorCode = await this.stateManager.initializeCoordinatorState({
          groupId,
          topicId: partition.topicId,
          partition: partition.partition,
        }, partition.stateEpoch, partition.startOffset);
        results.set(identityKey(partition.topicId, partition.partition), {
          topicId: partition.topicId,
          partition: partition.partition,
          errorCode,
        });
      }),
      ...[...pendingByBroker.values()].map(async ({ broker, partitions: brokerPartitions }) => {
        const brokerTopics = groupInitializationsByTopic(brokerPartitions);
        try {
          const body = encodeShareStateInitializeRequest({ groupId, topics: brokerTopics });
          const responseBody = await this.request(broker, initializeShareGroupStateApiKey, 0, body);
          const response = decodeShareStateInitializeResponse(responseBody);
          for (const result of response.results) {
            for (const partition of result.partitions) {
              results.set(identityKey(result.topicId, partition.partition), {
                topicId: result.topicId,
                partition: partition.partition,
                errorCode: partition.errorCode,
              });
            }
          }
          for (const partition of brokerPartitions) {
            const key = identityKey(partition.topicId, partition.partition);
            if (!results.has(key)) {
              results.set(key, {
                topicId: partition.topicId,
                partition: partition.partition,
                errorCode: coordinatorNotAvailable,
              });
            }
          }
        } catch {
          for (const partition of brokerPartitions) {
            results.set(identityKey(partition.topicId, partition.partition), {
              topicId: partition.topicId,
              partition: partition.partition,
              errorCode: coordinatorNotAvailable,
            });
          }
        }
      }),
    ]);

    return partitions.map((partition) => results.get(identityKey(partition.topicId, partition.partition)) ?? {
      topicId: partition.topicId,
      partition: partition.partition,
      errorCode: coordinatorNotAvailable,
    });
  }

  async alterStates(
    groupId: string,
    partitions: readonly KafkaShareStateInitialization[],
  ): Promise<readonly KafkaShareStateInitializationResult[]> {
    const results = new Map<string, KafkaShareStateInitializationResult>();
    const pendingByBroker = new Map<number, {
      readonly broker: KafkaShareCoordinatorAddress;
      readonly partitions: KafkaShareStateInitialization[];
    }>();
    const localPartitions: KafkaShareStateInitialization[] = [];
    for (const partition of partitions) {
      const identity = { groupId, topicId: partition.topicId, partition: partition.partition };
      const key = identityKey(partition.topicId, partition.partition);
      const endpoint = this.resolveCoordinator(identity);
      if (endpoint.errorCode !== 0) {
        results.set(key, { topicId: partition.topicId, partition: partition.partition, errorCode: endpoint.errorCode });
      } else if (endpoint.broker.nodeId === this.nodeId) {
        localPartitions.push(partition);
      } else {
        const broker = pendingByBroker.get(endpoint.broker.nodeId) ?? {
          broker: endpoint.broker,
          partitions: [],
        };
        broker.partitions.push(partition);
        pendingByBroker.set(endpoint.broker.nodeId, broker);
      }
    }

    await Promise.all([
      ...localPartitions.map(async (partition) => {
        let errorCode: number;
        try {
          errorCode = await this.stateManager.initializeCoordinatorState({
            groupId,
            topicId: partition.topicId,
            partition: partition.partition,
          }, partition.stateEpoch, partition.startOffset);
        } catch (cause) {
          errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
        }
        results.set(identityKey(partition.topicId, partition.partition), {
          topicId: partition.topicId,
          partition: partition.partition,
          errorCode,
        });
      }),
      ...[...pendingByBroker.values()].map(async ({ broker, partitions: brokerPartitions }) => {
        try {
          const body = encodeShareStateInitializeRequest({
            groupId,
            topics: groupInitializationsByTopic(brokerPartitions),
          });
          const responseBody = await this.request(broker, initializeShareGroupStateApiKey, 0, body);
          const response = decodeShareStateInitializeResponse(responseBody);
          for (const topic of response.results) {
            for (const partition of topic.partitions) {
              results.set(identityKey(topic.topicId, partition.partition), {
                topicId: topic.topicId,
                partition: partition.partition,
                errorCode: partition.errorCode,
              });
            }
          }
        } catch {
          for (const partition of brokerPartitions) {
            results.set(identityKey(partition.topicId, partition.partition), {
              topicId: partition.topicId,
              partition: partition.partition,
              errorCode: coordinatorNotAvailable,
            });
          }
        }
        for (const partition of brokerPartitions) {
          const key = identityKey(partition.topicId, partition.partition);
          if (!results.has(key)) {
            results.set(key, {
              topicId: partition.topicId,
              partition: partition.partition,
              errorCode: coordinatorNotAvailable,
            });
          }
        }
      }),
    ]);

    return partitions.map((partition) => results.get(identityKey(partition.topicId, partition.partition)) ?? {
      topicId: partition.topicId,
      partition: partition.partition,
      errorCode: coordinatorNotAvailable,
    });
  }

  async deleteStates(
    groupId: string,
    partitions: readonly KafkaShareStateDeletion[],
  ): Promise<readonly KafkaShareStateDeletionResult[]> {
    const results = new Map<string, KafkaShareStateDeletionResult>();
    const pendingByBroker = new Map<number, {
      readonly broker: KafkaShareCoordinatorAddress;
      readonly partitions: KafkaShareStateDeletion[];
    }>();
    const localPartitions: KafkaShareStateDeletion[] = [];
    for (const partition of partitions) {
      const identity = { groupId, topicId: partition.topicId, partition: partition.partition };
      const key = identityKey(partition.topicId, partition.partition);
      const endpoint = this.resolveCoordinator(identity);
      if (endpoint.errorCode !== 0) {
        results.set(key, { topicId: partition.topicId, partition: partition.partition, errorCode: endpoint.errorCode });
      } else if (endpoint.broker.nodeId === this.nodeId) {
        localPartitions.push(partition);
      } else {
        const broker = pendingByBroker.get(endpoint.broker.nodeId) ?? {
          broker: endpoint.broker,
          partitions: [],
        };
        broker.partitions.push(partition);
        pendingByBroker.set(endpoint.broker.nodeId, broker);
      }
    }

    await Promise.all([
      ...localPartitions.map(async (partition) => {
        let errorCode: number;
        try {
          errorCode = await this.stateManager.deleteCoordinatorState({
            groupId,
            topicId: partition.topicId,
            partition: partition.partition,
          });
        } catch (cause) {
          errorCode = cause instanceof KafkaProduceError ? cause.errorCode : coordinatorNotAvailable;
        }
        results.set(identityKey(partition.topicId, partition.partition), {
          topicId: partition.topicId,
          partition: partition.partition,
          errorCode,
        });
      }),
      ...[...pendingByBroker.values()].map(async ({ broker, partitions: brokerPartitions }) => {
        const topicsById = new Map<string, number[]>();
        for (const partition of brokerPartitions) {
          const topicPartitions = topicsById.get(partition.topicId) ?? [];
          topicPartitions.push(partition.partition);
          topicsById.set(partition.topicId, topicPartitions);
        }
        try {
          const body = encodeShareStateDeleteRequest({
            groupId,
            topics: [...topicsById].map(([topicId, topicPartitions]) => ({
              topicId,
              partitions: topicPartitions.map((partition) => ({ partition })),
            })),
          });
          const responseBody = await this.request(broker, deleteShareGroupStateApiKey, 0, body);
          const response = decodeShareStateDeleteResponse(responseBody);
          for (const topic of response.results) {
            for (const partition of topic.partitions) {
              results.set(identityKey(topic.topicId, partition.partition), {
                topicId: topic.topicId,
                partition: partition.partition,
                errorCode: partition.errorCode,
              });
            }
          }
        } catch {
          for (const partition of brokerPartitions) {
            results.set(identityKey(partition.topicId, partition.partition), {
              topicId: partition.topicId,
              partition: partition.partition,
              errorCode: coordinatorNotAvailable,
            });
          }
        }
        for (const partition of brokerPartitions) {
          const key = identityKey(partition.topicId, partition.partition);
          if (!results.has(key)) {
            results.set(key, {
              topicId: partition.topicId,
              partition: partition.partition,
              errorCode: coordinatorNotAvailable,
            });
          }
        }
      }),
    ]);

    return partitions.map((partition) => results.get(identityKey(partition.topicId, partition.partition)) ?? {
      topicId: partition.topicId,
      partition: partition.partition,
      errorCode: coordinatorNotAvailable,
    });
  }

  async readStateSummary(
    groupId: string,
    topics: KafkaShareStateSummaryRequest['topics'],
  ): Promise<KafkaShareStateSummaryResponse> {
    const localResults = new Map<string, KafkaShareStateSummaryResponse['results'][number]['partitions'][number]>();
    const remoteByBroker = new Map<number, {
      readonly broker: KafkaShareCoordinatorAddress;
      readonly topics: Map<string, Map<number, number>>;
    }>();
    for (const topic of topics) {
      for (const partition of topic.partitions) {
        const identity = { groupId, topicId: topic.topicId, partition: partition.partition };
        const endpoint = this.resolveCoordinator(identity);
        const key = identityKey(topic.topicId, partition.partition);
        if (endpoint.errorCode !== 0) {
          localResults.set(key, emptySummary(partition.partition, endpoint.errorCode));
          continue;
        }
        if (endpoint.broker.nodeId === this.nodeId) {
          try {
            const result = await this.stateManager.readCoordinatorState(identity, partition.leaderEpoch);
            localResults.set(key, {
              partition: partition.partition,
              errorCode: result.errorCode,
              errorMessage: null,
              stateEpoch: result.state?.stateEpoch ?? -1,
              leaderEpoch: result.state?.leaderEpoch ?? -1,
              startOffset: result.state?.startOffset ?? -1n,
              deliveryCompleteCount: result.state?.deliveryCompleteCount ?? -1,
            });
          } catch {
            localResults.set(key, emptySummary(partition.partition, coordinatorNotAvailable));
          }
          continue;
        }
        let broker = remoteByBroker.get(endpoint.broker.nodeId);
        if (!broker) {
          broker = { broker: endpoint.broker, topics: new Map() };
          remoteByBroker.set(endpoint.broker.nodeId, broker);
        }
        let partitions = broker.topics.get(topic.topicId);
        if (!partitions) {
          partitions = new Map();
          broker.topics.set(topic.topicId, partitions);
        }
        partitions.set(partition.partition, partition.leaderEpoch);
      }
    }

    await Promise.all([...remoteByBroker.values()].map(async ({ broker, topics: brokerTopics }) => {
      const requestTopics = [...brokerTopics].map(([topicId, partitions]) => ({
        topicId,
        partitions: [...partitions].map(([partition, leaderEpoch]) => ({ partition, leaderEpoch })),
      }));
      const requestedPartitions = requestTopics.flatMap((topic) => topic.partitions.map((partition) => ({
        topicId: topic.topicId,
        partition: partition.partition,
      })));
      try {
        const body = encodeShareStateSummaryRequest(readShareGroupStateSummaryMaxVersion, {
          groupId,
          topics: requestTopics,
        });
        const responseBody = await this.request(
          broker,
          readShareGroupStateSummaryApiKey,
          readShareGroupStateSummaryMaxVersion,
          body,
        );
        const response = decodeShareStateSummaryResponse(readShareGroupStateSummaryMaxVersion, responseBody);
        for (const topic of response.results) {
          for (const partition of topic.partitions) {
            localResults.set(identityKey(topic.topicId, partition.partition), partition);
          }
        }
        for (const item of requestedPartitions) {
          const key = identityKey(item.topicId, item.partition);
          if (!localResults.has(key)) {
            localResults.set(key, emptySummary(item.partition, coordinatorNotAvailable));
          }
        }
      } catch {
        for (const item of requestedPartitions) {
          localResults.set(identityKey(item.topicId, item.partition), emptySummary(item.partition, coordinatorNotAvailable));
        }
      }
    }));

    return {
      results: topics.map((topic) => ({
        topicId: topic.topicId,
        partitions: topic.partitions.map((partition) => localResults.get(
          identityKey(topic.topicId, partition.partition),
        ) ?? emptySummary(partition.partition, coordinatorNotAvailable)),
      })),
    };
  }

  async readState(
    identity: KafkaSharePartitionIdentity,
    leaderEpoch: number,
  ): Promise<KafkaShareStateReadPartitionResult> {
    const endpoint = this.resolveCoordinator(identity);
    if (endpoint.errorCode !== 0) {
      return readResult(identity.partition, endpoint.errorCode);
    }
    if (endpoint.broker.nodeId === this.nodeId) {
      const response = await this.stateManager.readCoordinatorState(identity, leaderEpoch);
      return {
        partition: identity.partition,
        errorCode: response.errorCode,
        errorMessage: null,
        stateEpoch: response.state?.stateEpoch ?? -1,
        startOffset: response.state?.startOffset ?? -1n,
        stateBatches: response.state?.stateBatches ?? [],
      };
    }
    const request = encodeShareStateReadRequest({
      groupId: identity.groupId,
      topics: [{ topicId: identity.topicId, partitions: [{ partition: identity.partition, leaderEpoch }] }],
    });
    const body = await this.request(endpoint.broker, readShareGroupStateApiKey, 0, request);
    const response = decodeShareStateReadResponse(body);
    return readReadPartitionResult(response, identity.partition);
  }

  async writeState(
    identity: KafkaSharePartitionIdentity,
    partition: KafkaShareStateWritePartition,
  ): Promise<KafkaShareStatePartitionResult> {
    const endpoint = this.resolveCoordinator(identity);
    if (endpoint.errorCode !== 0) {
      return result(identity.partition, endpoint.errorCode);
    }
    if (endpoint.broker.nodeId === this.nodeId) {
      return result(identity.partition, await this.stateManager.writeCoordinatorState(identity, partition));
    }
    const request = encodeShareStateWriteRequest(1, {
      groupId: identity.groupId,
      topics: [{ topicId: identity.topicId, partitions: [partition] }],
    });
    const body = await this.request(endpoint.broker, writeShareGroupStateApiKey, 1, request);
    const response = decodeShareStateWriteResponse(body);
    return readPartitionResult(response, identity.partition);
  }

  async deleteState(identity: KafkaSharePartitionIdentity): Promise<KafkaShareStatePartitionResult> {
    const endpoint = this.resolveCoordinator(identity);
    if (endpoint.errorCode !== 0) {
      return result(identity.partition, endpoint.errorCode);
    }
    if (endpoint.broker.nodeId === this.nodeId) {
      return result(identity.partition, await this.stateManager.deleteCoordinatorState(identity));
    }
    const request = encodeShareStateDeleteRequest({
      groupId: identity.groupId,
      topics: [{ topicId: identity.topicId, partitions: [{ partition: identity.partition }] }],
    });
    const body = await this.request(endpoint.broker, deleteShareGroupStateApiKey, 0, request);
    const response = decodeShareStateDeleteResponse(body);
    return readPartitionResult(response, identity.partition);
  }

  private resolveCoordinator(
    identity: KafkaSharePartitionIdentity,
  ): { readonly errorCode: number; readonly broker: KafkaShareCoordinatorAddress } {
    return this.stateManager.findCoordinator(identity, this.brokerAddresses(), this.fallbackBroker());
  }

  private async request(
    endpoint: KafkaShareCoordinatorAddress,
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
  ): Promise<Uint8Array> {
    const connection = new KafkaConnection({
      host: endpoint.host,
      port: endpoint.port,
      clientId: 'kafka-platform-share-state',
      connectionTimeoutMs: 1_000,
      requestTimeoutMs,
      ...(this.tls === undefined ? {} : { tls: this.tls }),
    });
    try {
      await connection.connect();
      await authenticateKafkaConnection(connection, interBrokerSaslApiVersions, this.sasl);
      return (await connection.request({
        apiKey,
        apiVersion,
        body,
        requestHeaderVersion: 2,
        responseHeaderVersion: 1,
      })).body;
    } finally {
      connection.close();
    }
  }
}

export interface KafkaShareStateInitialization {
  readonly topicId: string;
  readonly partition: number;
  readonly leaderEpoch: number;
  readonly stateEpoch: number;
  readonly startOffset: bigint;
}

export interface KafkaShareStateInitializationResult {
  readonly topicId: string;
  readonly partition: number;
  readonly errorCode: number;
}

export interface KafkaShareStateDeletion {
  readonly topicId: string;
  readonly partition: number;
}

export interface KafkaShareStateDeletionResult extends KafkaShareStateDeletion {
  readonly errorCode: number;
}

function groupInitializationsByTopic(
  partitions: readonly KafkaShareStateInitialization[],
): { readonly topicId: string; readonly partitions: { readonly partition: number; readonly stateEpoch: number; readonly startOffset: bigint }[] }[] {
  const topics = new Map<string, KafkaShareStateInitialization[]>();
  for (const partition of partitions) {
    const topicPartitions = topics.get(partition.topicId) ?? [];
    topicPartitions.push(partition);
    topics.set(partition.topicId, topicPartitions);
  }
  return [...topics].map(([topicId, values]) => ({
    topicId,
    partitions: values.map(({ partition, stateEpoch, startOffset }) => ({
      partition,
      stateEpoch,
      startOffset,
    })),
  }));
}

function identityKey(topicId: string, partition: number): string {
  return topicId + '\u0000' + String(partition);
}

function emptySummary(
  partition: number,
  errorCode: number,
): KafkaShareStateSummaryResponse['results'][number]['partitions'][number] {
  return {
    partition,
    errorCode,
    errorMessage: null,
    stateEpoch: -1,
    leaderEpoch: -1,
    startOffset: -1n,
    deliveryCompleteCount: -1,
  };
}

function result(partition: number, errorCode: number): KafkaShareStatePartitionResult {
  return { partition, errorCode, errorMessage: null };
}

function readResult(partition: number, errorCode: number): KafkaShareStateReadPartitionResult {
  return {
    partition,
    errorCode,
    errorMessage: null,
    stateEpoch: -1,
    startOffset: -1n,
    stateBatches: [],
  };
}

function readPartitionResult<
  Response extends KafkaShareStateInitializeResponse | KafkaShareStateWriteResponse | KafkaShareStateDeleteResponse,
>(response: Response, partition: number): KafkaShareStatePartitionResult {
  const result = response.results.flatMap((topic) => topic.partitions)
    .find((candidate) => candidate.partition === partition);
  if (!result) {
    throw new KafkaProtocolError('Kafka share state coordinator response omitted partition ' + partition);
  }
  return result;
}

function readReadPartitionResult(
  response: KafkaShareStateReadResponse,
  partition: number,
): KafkaShareStateReadPartitionResult {
  const result = response.results.flatMap((topic) => topic.partitions)
    .find((candidate) => candidate.partition === partition);
  if (!result) {
    throw new KafkaProtocolError('Kafka share state coordinator response omitted partition ' + partition);
  }
  return result;
}
