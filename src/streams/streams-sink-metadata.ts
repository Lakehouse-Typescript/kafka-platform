import { KafkaProtocolError } from '../errors.js';
import type { KafkaMetadata, KafkaPartitionMetadata, KafkaTopicMetadata } from '../protocol/metadata.js';

function usablePartitionCount(topic: KafkaTopicMetadata | undefined): number | undefined {
  if (topic?.errorCode !== 0 || topic.partitions.length === 0 ||
    topic.partitions.some(({ errorCode }) => errorCode !== 0)) {
    return undefined;
  }
  return topic.partitions.length;
}

export class KafkaStreamsSinkPartitionCounts {
  private readonly counts = new Map<string, number>();
  private readonly pending = new Map<string, Promise<number>>();
  private metadata: KafkaMetadata | undefined;

  constructor(
    private readonly getMetadata: () => KafkaMetadata | undefined,
    private readonly loadPartitions: (topic: string) => Promise<readonly KafkaPartitionMetadata[]>,
  ) {}

  async forTopic(topicName: string): Promise<number> {
    this.refresh();
    const cached = this.counts.get(topicName);
    if (cached !== undefined) {
      return cached;
    }
    const pending = this.pending.get(topicName);
    if (pending !== undefined) {
      return pending;
    }
    const loading = this.load(topicName);
    this.pending.set(topicName, loading);
    try {
      return await loading;
    } finally {
      this.pending.delete(topicName);
    }
  }

  private async load(topicName: string): Promise<number> {
    const partitions = await this.loadPartitions(topicName);
    this.refresh();
    const topic = this.metadata?.topics.find(({ name }) => name === topicName);
    const currentCount = usablePartitionCount(topic);
    const count = currentCount ?? partitions.length;
    if (count === 0) {
      throw new KafkaProtocolError(`Kafka Streams sink topic ${topicName} has no partitions`);
    }
    if (currentCount !== undefined) {
      this.counts.set(topicName, count);
    }
    return count;
  }

  private refresh(): void {
    const metadata = this.getMetadata();
    if (metadata === this.metadata) {
      return;
    }
    this.metadata = metadata;
    const remaining = new Set(this.counts.keys());
    if (remaining.size === 0) {
      return;
    }
    for (const topic of metadata?.topics ?? []) {
      if (topic.name === null || !remaining.delete(topic.name)) {
        continue;
      }
      const count = usablePartitionCount(topic);
      if (count === undefined) {
        this.counts.delete(topic.name);
      } else {
        this.counts.set(topic.name, count);
      }
    }
    for (const topic of remaining) {
      this.counts.delete(topic);
    }
  }
}
