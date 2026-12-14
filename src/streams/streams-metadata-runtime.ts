import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsGroupEndpointPartitions } from '../protocol/streams-group.js';
import type {
  KafkaStreamsGlobalStateStore,
  KafkaStreamsPartitioner,
  KafkaStreamsStateStore,
} from './streams-types.js';
import {
  createKafkaStreamsMetadata,
  kafkaStreamsMetadataForStore,
  kafkaStreamsQueryMetadataForKey,
  type KafkaStreamsHostInfo,
  type KafkaStreamsKeyQueryMetadata,
  type KafkaStreamsKeyQueryOptions,
  type KafkaStreamsMetadata,
} from './streams-metadata.js';

export interface KafkaStreamsMetadataRuntimeOptions {
  readonly isReady: () => boolean;
  readonly endpointPartitions: () => readonly KafkaStreamsGroupEndpointPartitions[];
  readonly stateStores: readonly KafkaStreamsStateStore[];
  readonly globalStores: readonly KafkaStreamsGlobalStateStore[];
  readonly stateStorePartitionCounts: ReadonlyMap<string, number>;
  readonly applicationServer: KafkaStreamsHostInfo | null;
  readonly physicalTopicName: (topicName: string) => string;
}

export class KafkaStreamsMetadataRuntime {
  constructor(private readonly options: KafkaStreamsMetadataRuntimeOptions) {}

  metadataForAllStreamsClients(): readonly KafkaStreamsMetadata[] {
    this.assertReady();
    return createKafkaStreamsMetadata(
      this.options.endpointPartitions(),
      this.options.stateStores,
      this.options.globalStores.map(({ name }) => name),
      this.options.physicalTopicName,
    );
  }

  streamsMetadataForStore(storeName: string): readonly KafkaStreamsMetadata[] {
    return kafkaStreamsMetadataForStore(this.metadataForAllStreamsClients(), storeName);
  }

  queryMetadataForKey<Key, Value = unknown>(
    storeName: string,
    key: Key,
    options?: KafkaStreamsKeyQueryOptions<Key, Value> | KafkaStreamsPartitioner<Key, Value>,
  ): KafkaStreamsKeyQueryMetadata {
    this.assertReady();
    const metadata = this.metadataForAllStreamsClients();
    const queryOptions = typeof options === 'function' ? { partitioner: options } : options;
    const globalStore = this.options.globalStores.find(({ name }) => name === storeName);
    if (globalStore !== undefined) {
      return kafkaStreamsQueryMetadataForKey(
        metadata,
        undefined,
        key,
        1,
        this.options.physicalTopicName(globalStore.sourceTopic),
        undefined,
        this.options.applicationServer,
        true,
        null,
        queryOptions?.headers,
      );
    }
    const stateStore = this.options.stateStores.find(({ name }) => name === storeName);
    if (stateStore === undefined) {
      return kafkaStreamsQueryMetadataForKey(metadata, undefined, key, undefined, '', queryOptions?.partitioner);
    }
    return kafkaStreamsQueryMetadataForKey(
      metadata,
      stateStore,
      key,
      this.options.stateStorePartitionCounts.get(storeName),
      this.options.physicalTopicName(stateStore.sourceTopic),
      queryOptions?.partitioner,
      undefined,
      false,
      queryOptions?.value ?? null,
      queryOptions?.headers,
    );
  }

  private assertReady(): void {
    if (!this.options.isReady()) {
      throw new KafkaProtocolError('Kafka Streams metadata is available after the runtime is ready');
    }
  }
}
