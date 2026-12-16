import type { KafkaBrokerServerOptions } from '../broker/server.js';

export function kafkaTopicOptionDefinitions() {
  return {
    'default-partitions': { type: 'string' as const, default: process.env.KAFKA_DEFAULT_PARTITIONS ?? '1' },
    'default-replication-factor': {
      type: 'string' as const, default: process.env.KAFKA_DEFAULT_REPLICATION_FACTOR ?? '1',
    },
    'offsets-topic-partitions': { type: 'string' as const, default: process.env.KAFKA_OFFSETS_TOPIC_PARTITIONS },
    'transaction-state-topic-partitions': {
      type: 'string' as const, default: process.env.KAFKA_TRANSACTION_STATE_TOPIC_PARTITIONS,
    },
    'offsets-topic-replication-factor': {
      type: 'string' as const, default: process.env.KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR,
    },
  };
}

export const kafkaTopicDirectProperties: [keyof ReturnType<typeof kafkaTopicOptionDefinitions>, string][] = [
  ['default-partitions', 'num.partitions'],
  ['default-replication-factor', 'default.replication.factor'],
  ['offsets-topic-partitions', 'offsets.topic.num.partitions'],
  ['transaction-state-topic-partitions', 'transaction.state.log.num.partitions'],
  ['offsets-topic-replication-factor', 'offsets.topic.replication.factor'],
];

type KafkaTopicOptionValues = Partial<Record<keyof ReturnType<typeof kafkaTopicOptionDefinitions>, string>>;

export function kafkaTopicServerOptions(
  values: KafkaTopicOptionValues,
  parseInteger: (name: string, value: string) => number,
): Pick<KafkaBrokerServerOptions, 'defaultPartitions' | 'defaultReplicationFactor' | 'offsetsTopicPartitions' |
  'transactionStateTopicPartitions' | 'offsetsTopicReplicationFactor'> {
  const optional = (name: keyof KafkaTopicOptionValues): number | undefined => {
    const value = values[name];
    return value === undefined ? undefined : parseInteger(name, value);
  };
  const offsetsTopicPartitions = optional('offsets-topic-partitions');
  const transactionStateTopicPartitions = optional('transaction-state-topic-partitions');
  const offsetsTopicReplicationFactor = optional('offsets-topic-replication-factor');
  return {
    defaultPartitions: parseInteger('default-partitions', values['default-partitions'] ?? '1'),
    defaultReplicationFactor: parseInteger('default-replication-factor', values['default-replication-factor'] ?? '1'),
    ...(offsetsTopicPartitions === undefined ? {} : { offsetsTopicPartitions }),
    ...(transactionStateTopicPartitions === undefined ? {} : { transactionStateTopicPartitions }),
    ...(offsetsTopicReplicationFactor === undefined ? {} : { offsetsTopicReplicationFactor }),
  };
}
