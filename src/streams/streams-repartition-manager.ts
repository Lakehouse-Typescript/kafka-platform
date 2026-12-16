import { KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import { topicAlreadyExists } from '../protocol/error-codes.js';
import type { KafkaStreamsRepartitionTopic } from './streams-types.js';
import { compileKafkaStreamsTopicPattern } from './streams-pattern.js';

function coPartitionComponents(groups: readonly (readonly string[])[]): readonly (readonly string[])[] {
  const parents = new Map<string, string>();
  const findRoot = (topic: string): string => {
    const parent = parents.get(topic);
    if (parent === undefined) {
      parents.set(topic, topic);
      return topic;
    }
    if (parent === topic) {
      return topic;
    }
    const root = findRoot(parent);
    parents.set(topic, root);
    return root;
  };
  for (const group of groups) {
    const uniqueTopics = [...new Set(group)];
    const firstTopic = uniqueTopics[0];
    if (firstTopic === undefined) {
      continue;
    }
    for (const topic of uniqueTopics.slice(1)) {
      const firstRoot = findRoot(firstTopic);
      const topicRoot = findRoot(topic);
      if (firstRoot !== topicRoot) {
        parents.set(topicRoot, firstRoot);
      }
    }
  }
  const components = new Map<string, string[]>();
  for (const topic of parents.keys()) {
    const root = findRoot(topic);
    const component = components.get(root) ?? [];
    component.push(topic);
    components.set(root, component);
  }
  return [...components.values()];
}

export class KafkaStreamsRepartitionManager {
  constructor(
    private readonly client: KafkaClient,
    private readonly consumer: ReturnType<KafkaClient['consumer']>,
    private readonly applicationId: string,
    private readonly replicationFactor: number,
    private readonly topics: readonly KafkaStreamsRepartitionTopic[],
    private readonly internalSourceTopics: ReadonlySet<string>,
    private readonly coPartitionGroups: readonly (readonly string[])[],
  ) {}

  async prepare(
    signal: AbortSignal,
    physicalTopicName: (topicName: string) => string,
  ): Promise<Map<string, number>> {
    const partitionCounts = new Map<string, number>();
    const topicsByName = new Map(this.topics.map((topic) => [topic.name, topic]));
    const groupsByTopic = new Map<string, readonly string[]>();
    for (const group of coPartitionComponents(this.coPartitionGroups)) {
      for (const topicName of group) {
        groupsByTopic.set(topicName, group);
      }
    }
    const preparedGroups = new Set<readonly string[]>();
    for (const repartitionTopic of this.topics) {
      const group = groupsByTopic.get(repartitionTopic.name);
      if (group !== undefined) {
        if (preparedGroups.has(group)) {
          continue;
        }
        const partitionTarget = await this.coPartitionTarget(
          group,
          topicsByName,
          physicalTopicName,
          signal,
        );
        const groupTopics = group
          .filter((topicName) => topicsByName.has(topicName))
          .sort((left, right) => this.topics.findIndex(({ name }) => name === left) -
            this.topics.findIndex(({ name }) => name === right));
        for (const topicName of groupTopics) {
          const physicalName = physicalTopicName(topicName);
          const partitionCount = await this.ensureTopic(physicalName, partitionTarget, signal);
          await this.assertTopicConfig(physicalName);
          partitionCounts.set(topicName, partitionCount);
        }
        preparedGroups.add(group);
        continue;
      }
      const physicalName = physicalTopicName(repartitionTopic.name);
      const partitionTarget = await this.repartitionPartitionTarget(
        repartitionTopic,
        signal,
        physicalTopicName,
      );
      const partitionCount = await this.ensureTopic(physicalName, partitionTarget, signal);
      await this.assertTopicConfig(physicalName);
      partitionCounts.set(repartitionTopic.name, partitionCount);
    }
    return partitionCounts;
  }

  private async coPartitionTarget(
    group: readonly string[],
    topicsByName: ReadonlyMap<string, KafkaStreamsRepartitionTopic>,
    physicalTopicName: (topicName: string) => string,
    signal: AbortSignal,
  ): Promise<number> {
    const memberCounts = new Map<string, number>();
    for (const topicName of group) {
      const repartitionTopic = topicsByName.get(topicName);
      if (repartitionTopic !== undefined) {
        memberCounts.set(topicName, await this.repartitionPartitionTarget(
          repartitionTopic,
          signal,
          physicalTopicName,
        ));
        continue;
      }
      const partitions = await this.consumer.partitionsFor(physicalTopicName(topicName), { signal });
      if (partitions.length === 0) {
        throw new KafkaProtocolError(`Kafka Streams co-partition source ${topicName} has no partitions`);
      }
      memberCounts.set(topicName, partitions.length);
    }
    const fixedCounts = group.flatMap((topicName) => {
      const topic = topicsByName.get(topicName);
      if (topic?.numberOfPartitions !== undefined) {
        return [topic.numberOfPartitions];
      }
      if (topic?.partitionCountSourceTopic !== undefined) {
        const partitionCount = memberCounts.get(topicName);
        return partitionCount === undefined ? [] : [partitionCount];
      }
      return [];
    });
    if (new Set(fixedCounts).size > 1) {
      throw new KafkaProtocolError('Kafka Streams co-partition topics have incompatible fixed partition counts');
    }
    return fixedCounts[0] ?? Math.max(...memberCounts.values());
  }

  private async repartitionPartitionTarget(
    repartitionTopic: KafkaStreamsRepartitionTopic,
    signal: AbortSignal,
    physicalTopicName: (topicName: string) => string,
  ): Promise<number> {
    const sourceTopics = new Set(repartitionTopic.sourceTopics);
    const patterns = (repartitionTopic.sourceTopicPatterns ?? []).map(compileKafkaStreamsTopicPattern);
    if (patterns.length > 0) {
      const topicMetadata = await this.consumer.listTopics({ signal });
      for (const { name } of topicMetadata) {
        if (name !== null && !this.internalSourceTopics.has(name) &&
          patterns.some((pattern) => pattern.matches(name))) {
          sourceTopics.add(name);
        }
      }
    }
    if (sourceTopics.size === 0 && patterns.length > 0 &&
      repartitionTopic.numberOfPartitions === undefined &&
      repartitionTopic.partitionCountSourceTopic === undefined) {
      throw new KafkaProtocolError(
        `Kafka Streams repartition topic ${repartitionTopic.name} needs at least one matching source topic`,
      );
    }
    const sourcePartitionCounts = await Promise.all([...sourceTopics].map(async (sourceTopic) => {
      const physicalSourceTopic = physicalTopicName(sourceTopic);
      const partitions = await this.consumer.partitionsFor(physicalSourceTopic, { signal });
      if (partitions.length === 0) {
        throw new KafkaProtocolError(`Kafka Streams source topic ${physicalSourceTopic} has no partitions`);
      }
      return partitions.length;
    }));
    let alignedPartitionCount: number | undefined;
    if (repartitionTopic.partitionCountSourceTopic !== undefined) {
      const alignedTopic = physicalTopicName(repartitionTopic.partitionCountSourceTopic);
      const alignedPartitions = await this.consumer.partitionsFor(alignedTopic, { signal });
      if (alignedPartitions.length === 0) {
        throw new KafkaProtocolError(`Kafka Streams partition-count source ${alignedTopic} has no partitions`);
      }
      alignedPartitionCount = alignedPartitions.length;
    }
    if (alignedPartitionCount !== undefined && repartitionTopic.numberOfPartitions !== undefined &&
      alignedPartitionCount !== repartitionTopic.numberOfPartitions) {
      throw new KafkaProtocolError(
        `Kafka Streams repartition topic ${repartitionTopic.name} does not match its partition-count source`,
      );
    }
    return repartitionTopic.numberOfPartitions ?? alignedPartitionCount ?? Math.max(1, ...sourcePartitionCounts);
  }

  private async ensureTopic(
    topicName: string,
    requiredPartitions: number,
    signal: AbortSignal,
  ): Promise<number> {
    const lookupOptions = { signal, allowAutoTopicCreation: false };
    let partitions = await this.consumer.partitionsFor(topicName, lookupOptions);
    if (partitions.length === 0) {
      const created = await this.client.admin.topics.createTopics({
        topics: [{
          name: topicName,
          numPartitions: requiredPartitions,
          replicationFactor: this.replicationFactor,
          configs: [
            { name: 'cleanup.policy', value: 'delete' },
            { name: 'retention.ms', value: '-1' },
          ],
        }],
      });
      const result = created.topics.find((topic) => topic.name === topicName);
      if (result === undefined || (result.errorCode !== 0 && result.errorCode !== topicAlreadyExists)) {
        throw new KafkaProtocolError(
          `Kafka Streams could not create repartition topic ${topicName}: ${result?.errorMessage ??
            `Kafka error ${result?.errorCode ?? 'unknown'}`}`,
        );
      }
      partitions = await this.consumer.partitionsFor(topicName, lookupOptions);
    }
    if (partitions.length !== requiredPartitions) {
      throw new KafkaProtocolError(
        `Kafka Streams internal topic ${topicName} has invalid partitions: expected ${requiredPartitions}; ` +
          `actual ${partitions.length}. Run kafka-streams-application-reset and restart the application ` +
          'to rebuild its internal topics.',
      );
    }
    return partitions.length;
  }

  private async assertTopicConfig(topicName: string): Promise<void> {
    const configs = await this.client.admin.configs.describeConfigs({
      resources: [{
        resourceType: kafkaConfigResourceTypes.topic,
        resourceName: topicName,
        configurationKeys: ['cleanup.policy', 'retention.ms'],
      }],
    });
    const config = configs.results.find((resource) => resource.resourceName === topicName);
    if (config === undefined || config.errorCode !== 0) {
      throw new KafkaProtocolError(
        `Kafka Streams could not inspect repartition topic ${topicName}: ${config?.errorMessage ??
          `Kafka error ${config?.errorCode ?? 'unknown'}`}`,
      );
    }
    const values = new Map(config.configs.map(({ name, value }) => [name, value]));
    if (values.get('cleanup.policy') !== 'delete' || values.get('retention.ms') !== '-1') {
      throw new KafkaProtocolError(
        `Kafka Streams repartition topic ${topicName} must use cleanup.policy=delete and retention.ms=-1`,
      );
    }
  }
}
