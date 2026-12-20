import { debuglog } from 'node:util';
import type { KafkaSASLOptions } from '../client/sasl.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaCreateTopicsRequestTopic } from '../protocol/admin.js';
import { topicAlreadyExists } from '../protocol/error-codes.js';
import type { KafkaRaftController } from '../raft/controller.js';
import { KafkaRaftPeerClient } from '../raft/peer-client.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { defaultShareGroupStatePartitions, shareGroupStateTopic } from './share-state-manager.js';

const coordinatorTopicDebug = debuglog('kafka:coordinator-topic');
const creationTimeoutMs = 10_000;

export type KafkaCoordinatorTopicKind = 'group' | 'transaction' | 'share';

interface KafkaCoordinatorTopicContext {
  readonly logManager: KafkaLogManager | undefined;
  readonly controller: KafkaRaftController | undefined;
  readonly tls: KafkaTLSOptions | undefined;
  readonly sasl: KafkaSASLOptions | undefined;
  readonly closing: boolean;
  readonly offsetsPartitions: number;
  readonly offsetsReplicationFactor: number;
  readonly transactionPartitions: number;
  readonly defaultReplicationFactor: number;
}

function coordinatorTopic(kind: KafkaCoordinatorTopicKind, context: KafkaCoordinatorTopicContext): KafkaCreateTopicsRequestTopic {
  switch (kind) {
    case 'group':
      return { name: '__consumer_offsets', numPartitions: context.offsetsPartitions,
        replicationFactor: context.offsetsReplicationFactor };
    case 'transaction':
      return { name: '__transaction_state', numPartitions: context.transactionPartitions,
        replicationFactor: context.defaultReplicationFactor };
    case 'share':
      return { name: shareGroupStateTopic, numPartitions: defaultShareGroupStatePartitions,
        replicationFactor: context.defaultReplicationFactor,
        configs: [{ name: 'cleanup.policy', value: 'delete' }, { name: 'retention.ms', value: '-1' }] };
  }
}

export class KafkaCoordinatorTopicInitializer {
  private readonly pending = new Map<KafkaCoordinatorTopicKind, Promise<void>>();

  constructor(private readonly context: () => KafkaCoordinatorTopicContext) {}

  request(kind: KafkaCoordinatorTopicKind): Promise<void> {
    const context = this.context();
    if (context.closing || !context.logManager || !context.controller) {
      return Promise.resolve();
    }
    const topic = coordinatorTopic(kind, context);
    if (context.logManager.getTopic(topic.name)) {
      return Promise.resolve();
    }
    const existing = this.pending.get(kind);
    if (existing) {
      return existing;
    }
    const task = this.create(context, topic).catch((cause: unknown) => {
      coordinatorTopicDebug('could not initialize %s: %O', topic.name, cause);
    }).finally(() => {
      if (this.pending.get(kind) === task) {
        this.pending.delete(kind);
      }
    });
    this.pending.set(kind, task);
    return task;
  }

  private async create(context: KafkaCoordinatorTopicContext, topic: KafkaCreateTopicsRequestTopic): Promise<void> {
    const { controller, logManager } = context;
    if (!controller || !logManager) {
      return;
    }
    if (controller.isLeader) {
      if (!controller.hasCurrentMetadataLeader) {
        return;
      }
      const configs = new Map(topic.configs?.map(({ name, value }) => [name, value ?? '']));
      const result = await logManager.createTopicIfAbsent(
        topic.name, topic.numPartitions!, creationTimeoutMs, topic.replicationFactor!, undefined, configs,
      );
      if (!result.committed) {
        throw new KafkaProtocolError(`Kafka coordinator topic ${topic.name} did not commit`);
      }
      return;
    }
    const endpoint = controller.leaderEndpoint;
    if (!endpoint) {
      return;
    }
    const client = new KafkaRaftPeerClient({ endpoint,
      ...(context.tls === undefined ? {} : { tls: context.tls }),
      ...(context.sasl === undefined ? {} : { sasl: context.sasl }) });
    const response = await client.createTopics([topic], creationTimeoutMs);
    const result = response.topics.find(({ name }) => name === topic.name);
    if (!result) {
      throw new KafkaProtocolError(`Kafka controller omitted coordinator topic ${topic.name}`);
    }
    if (result.errorCode !== 0 && result.errorCode !== topicAlreadyExists) {
      throw new KafkaBrokerError(result.errorCode, `Kafka controller could not create ${topic.name}`);
    }
  }
}
