import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import type { KafkaClient } from '../client/kafka-client.js';
import { listOffsetsLatestTimestamp } from '../protocol/list-offsets.js';
import { stateStoreTopicName } from './streams-runtime-utils.js';
import type { KafkaStreamsStateStore } from './streams-types.js';

export class KafkaStreamsLagInfo {
  readonly offsetLag: bigint;

  constructor(
    readonly currentOffsetPosition: bigint,
    readonly endOffsetPosition: bigint,
  ) {
    this.offsetLag = endOffsetPosition > currentOffsetPosition
      ? endOffsetPosition - currentOffsetPosition
      : 0n;
    Object.freeze(this);
  }
}

export interface KafkaStreamsLocalStorePartitionLagsOptions {
  readonly applicationId: string;
  readonly stateStores: readonly KafkaStreamsStateStore[];
  readonly stateStoreChangelogOffsets: ReadonlyMap<string, ReadonlyMap<number, bigint>>;
  readonly client: KafkaClient;
  readonly queryablePartitionsForStore: (
    storeName: string,
  ) => ReadonlyMap<number, 'active' | 'standby'>;
}

interface LocalStorePartition {
  readonly storeName: string;
  readonly topic: string;
  readonly partition: number;
  readonly role: 'active' | 'standby';
}

export async function readKafkaStreamsLocalStorePartitionLags(
  options: KafkaStreamsLocalStorePartitionLagsOptions,
): Promise<ReadonlyMap<string, ReadonlyMap<number, KafkaStreamsLagInfo>>> {
  const localPartitions: LocalStorePartition[] = [];
  const requestedPartitions = new Map<string, Set<number>>();
  for (const stateStore of options.stateStores) {
    if (stateStore.loggingEnabled === false) {
      continue;
    }
    const topic = stateStoreTopicName(options.applicationId, stateStore);
    for (const [partition, role] of options.queryablePartitionsForStore(stateStore.name)) {
      localPartitions.push({ storeName: stateStore.name, topic, partition, role });
      const partitions = requestedPartitions.get(topic) ?? new Set<number>();
      partitions.add(partition);
      requestedPartitions.set(topic, partitions);
    }
  }
  if (localPartitions.length === 0) {
    return new Map();
  }

  const response = await options.client.admin.topics.listOffsets({
    partitions: [...requestedPartitions].flatMap(([topic, partitions]) =>
      [...partitions].map((partition) => ({
        topic,
        partition,
        timestamp: listOffsetsLatestTimestamp,
      }))),
    isolationLevel: 'read_committed',
  });
  const endOffsets = new Map<string, bigint>();
  for (const topic of response.topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode !== 0) {
        throw new KafkaBrokerError(
          partition.errorCode,
          `Kafka Streams could not read changelog end offset for ${topic.name} partition ${partition.partitionIndex}`,
          { topic: topic.name, partition: partition.partitionIndex },
        );
      }
      endOffsets.set(offsetKey(topic.name, partition.partitionIndex), partition.offset);
    }
  }

  const lagsByStore = new Map<string, Map<number, KafkaStreamsLagInfo>>();
  for (const localPartition of localPartitions) {
    const { storeName, topic, partition, role } = localPartition;
    const endOffset = endOffsets.get(offsetKey(topic, partition));
    if (endOffset === undefined) {
      throw new KafkaProtocolError(
        `Kafka Streams did not receive a changelog end offset for ${topic} partition ${partition}`,
      );
    }
    const currentOffset = role === 'active'
      ? endOffset
      : options.stateStoreChangelogOffsets.get(storeName)?.get(partition) ?? 0n;
    const storeLags = lagsByStore.get(storeName) ?? new Map<number, KafkaStreamsLagInfo>();
    storeLags.set(partition, new KafkaStreamsLagInfo(currentOffset, endOffset));
    lagsByStore.set(storeName, storeLags);
  }
  return lagsByStore;
}

function offsetKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}
