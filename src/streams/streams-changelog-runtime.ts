import { KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import { topicAlreadyExists } from '../protocol/error-codes.js';

export async function ensureKafkaStreamsChangelogTopic(options: {
  readonly client: KafkaClient;
  readonly consumer: ReturnType<KafkaClient['consumer']>;
  readonly changelogTopic: string;
  readonly partitionCount: number;
  readonly replicationFactor: number;
  readonly signal: AbortSignal;
  readonly logConfig?: Readonly<Record<string, string>>;
}): Promise<void> {
  const lookupOptions = { signal: options.signal, allowAutoTopicCreation: false };
  let changelogPartitions = await options.consumer.partitionsFor(options.changelogTopic, lookupOptions);
  if (changelogPartitions.length === 0) {
    const created = await options.client.admin.topics.createTopics({
      topics: [{
        name: options.changelogTopic,
        numPartitions: options.partitionCount,
        replicationFactor: options.replicationFactor,
        configs: Object.entries({
          'cleanup.policy': 'compact',
          ...options.logConfig,
        }).map(([name, value]) => ({ name, value })),
      }],
    });
    const result = created.topics.find((topic) => topic.name === options.changelogTopic);
    if (result === undefined || (result.errorCode !== 0 && result.errorCode !== topicAlreadyExists)) {
      throw new KafkaProtocolError(
        `Kafka Streams could not create changelog topic ${options.changelogTopic}: ${result?.errorMessage ??
          `Kafka error ${result?.errorCode ?? 'unknown'}`}`,
      );
    }
    changelogPartitions = await options.consumer.partitionsFor(options.changelogTopic, lookupOptions);
  }
  if (changelogPartitions.length !== options.partitionCount) {
    throw new KafkaProtocolError(
      `Kafka Streams internal topic ${options.changelogTopic} has invalid partitions: ` +
        `expected ${options.partitionCount}; actual ${changelogPartitions.length}. ` +
        'Run kafka-streams-application-reset and restart the application to rebuild its internal topics.',
    );
  }
}

export async function assertKafkaStreamsChangelogTopicCompacted(
  client: KafkaClient,
  changelogTopic: string,
): Promise<void> {
  const configs = await client.admin.configs.describeConfigs({
    resources: [{
      resourceType: kafkaConfigResourceTypes.topic,
      resourceName: changelogTopic,
      configurationKeys: ['cleanup.policy'],
    }],
  });
  const config = configs.results.find((resource) => resource.resourceName === changelogTopic);
  if (config === undefined || config.errorCode !== 0) {
    throw new KafkaProtocolError(
      `Kafka Streams could not inspect changelog topic ${changelogTopic}: ${config?.errorMessage ??
        `Kafka error ${config?.errorCode ?? 'unknown'}`}`,
    );
  }
  const cleanupPolicy = config.configs.find(({ name }) => name === 'cleanup.policy')?.value ?? '';
  if (!cleanupPolicy.split(',').map((policy) => policy.trim()).includes('compact')) {
    throw new KafkaProtocolError(`Kafka Streams changelog topic ${changelogTopic} must include compact in cleanup.policy`);
  }
}
