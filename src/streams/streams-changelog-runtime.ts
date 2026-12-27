import { KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import { ensureKafkaStreamsInternalTopic } from './streams-internal-topic.js';

export async function ensureKafkaStreamsChangelogTopic(options: {
  readonly client: KafkaClient;
  readonly consumer: ReturnType<KafkaClient['consumer']>;
  readonly changelogTopic: string;
  readonly partitionCount: number;
  readonly replicationFactor: number;
  readonly signal: AbortSignal;
  readonly requestTimeoutMs?: number;
  readonly logConfig?: Readonly<Record<string, string>>;
}): Promise<void> {
  await ensureKafkaStreamsInternalTopic({
    client: options.client,
    consumer: options.consumer,
    signal: options.signal,
    kind: 'changelog',
    ...(options.requestTimeoutMs === undefined ? {} : { requestTimeoutMs: options.requestTimeoutMs }),
    topic: {
      name: options.changelogTopic,
      numPartitions: options.partitionCount,
      replicationFactor: options.replicationFactor,
      configs: Object.entries({
        'cleanup.policy': 'compact',
        ...options.logConfig,
      }).map(([name, value]) => ({ name, value })),
    },
  });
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
