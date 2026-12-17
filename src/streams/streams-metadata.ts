import { isIP } from 'node:net';
import { KafkaProtocolError } from '../errors.js';
import { positiveMurmur2 } from '../client/kafka-client-shared.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import type { KafkaStreamsGroupEndpointPartitions } from '../protocol/streams-group.js';
import type { KafkaStreamsPartitioner, KafkaStreamsStateStore } from './streams-types.js';

export interface KafkaStreamsHostInfo {
  readonly host: string;
  readonly port: number;
}

export interface KafkaStreamsTopicPartition {
  readonly topic: string;
  readonly partition: number;
}

export interface KafkaStreamsMetadata {
  readonly hostInfo: KafkaStreamsHostInfo;
  readonly stateStoreNames: readonly string[];
  readonly standbyStateStoreNames: readonly string[];
  readonly topicPartitions: readonly KafkaStreamsTopicPartition[];
  readonly standbyTopicPartitions: readonly KafkaStreamsTopicPartition[];
}

export interface KafkaStreamsKeyQueryMetadata {
  readonly partition: number | null;
  readonly activeHost: KafkaStreamsHostInfo | null;
  readonly standbyHosts: readonly KafkaStreamsHostInfo[];
}

export interface KafkaStreamsKeyQueryOptions<Key, Value> {
  readonly headers?: readonly KafkaRecordHeader[];
  readonly partitioner?: KafkaStreamsPartitioner<Key, Value>;
  readonly value?: Value | null;
}

export function parseKafkaStreamsApplicationServer(value: unknown): KafkaStreamsHostInfo | null {
  if (value === undefined || value === null || value === '') {
    return null;
  }
  if (typeof value !== 'string' || value.trim() !== value) {
    throw new KafkaProtocolError('Kafka Streams application.server must be a host:port string');
  }

  let host: string;
  let portValue: string;
  if (value.startsWith('[')) {
    const match = /^\[([^\]]+)\]:(\d+)$/.exec(value);
    if (match === null || isIP(match[1]!) !== 6) {
      throw new KafkaProtocolError('Kafka Streams application.server must contain a valid bracketed IPv6 host and port');
    }
    host = match[1]!;
    portValue = match[2]!;
  } else {
    const separator = value.lastIndexOf(':');
    if (separator < 1 || value.indexOf(':') !== separator) {
      throw new KafkaProtocolError('Kafka Streams application.server must use host:port with IPv6 hosts in brackets');
    }
    host = value.slice(0, separator);
    portValue = value.slice(separator + 1);
    const invalidHostCharacters = ['/', '\\', '?', '#', '@', '[', ']'];
    if (!host || /\s/.test(host) || invalidHostCharacters.some((character) => host.includes(character))) {
      throw new KafkaProtocolError('Kafka Streams application.server host is invalid');
    }
  }

  const port = Number(portValue);
  if (!/^\d+$/u.test(portValue) || !Number.isSafeInteger(port) || port < 1 || port > 65_535) {
    throw new KafkaProtocolError('Kafka Streams application.server port must be between 1 and 65535');
  }
  return Object.freeze({ host, port });
}

export function createKafkaStreamsMetadata(
  endpointPartitions: readonly KafkaStreamsGroupEndpointPartitions[],
  stateStores: readonly KafkaStreamsStateStore[],
  globalStoreNames: readonly string[],
  physicalTopicName: (topicName: string) => string,
): readonly KafkaStreamsMetadata[] {
  const globalNames = new Set(globalStoreNames);
  return endpointPartitions.map(({ userEndpoint, activePartitions, standbyPartitions }) => {
    const activeTopicPartitions = flattenTopicPartitions(activePartitions);
    const standbyTopicPartitions = flattenTopicPartitions(standbyPartitions);
    const activeStoreNames = stateStores
      .filter(({ sourceTopic }) => {
        const topic = physicalTopicName(sourceTopic);
        return activeTopicPartitions.some((partition) => partition.topic === topic);
      })
      .map(({ name }) => name);
    const standbyStoreNames = stateStores
      .filter(({ sourceTopic }) => {
        const topic = physicalTopicName(sourceTopic);
        return standbyTopicPartitions.some((partition) => partition.topic === topic);
      })
      .map(({ name }) => name);
    return Object.freeze({
      hostInfo: Object.freeze({ ...userEndpoint }),
      stateStoreNames: Object.freeze([...new Set([...globalNames, ...activeStoreNames])].sort()),
      standbyStateStoreNames: Object.freeze([...new Set(standbyStoreNames)].sort()),
      topicPartitions: activeTopicPartitions,
      standbyTopicPartitions,
    });
  });
}

export function kafkaStreamsMetadataForStore(
  metadata: readonly KafkaStreamsMetadata[],
  storeName: string,
): readonly KafkaStreamsMetadata[] {
  return metadata.filter(({ stateStoreNames, standbyStateStoreNames }) =>
    stateStoreNames.includes(storeName) || standbyStateStoreNames.includes(storeName));
}

export function kafkaStreamsQueryMetadataForKey<Key, Value>(
  metadata: readonly KafkaStreamsMetadata[],
  stateStore: KafkaStreamsStateStore | undefined,
  key: Key,
  partitionCount: number | undefined,
  topic: string,
  partitioner?: KafkaStreamsPartitioner<Key, Value>,
  localHostInfo?: KafkaStreamsHostInfo | null,
  isGlobalStore = false,
  value: Value | null = null,
  headers: readonly KafkaRecordHeader[] = [],
): KafkaStreamsKeyQueryMetadata {
  if (key === null || key === undefined) {
    return unavailableKeyQueryMetadata;
  }
  if (isGlobalStore) {
    const local = localHostInfo ?? metadata[0]?.hostInfo ?? null;
    return {
      partition: null,
      activeHost: local,
      standbyHosts: [],
    };
  }
  if (stateStore === undefined || !Number.isInteger(partitionCount) || partitionCount! < 1) {
    return unavailableKeyQueryMetadata;
  }

  let partition: number | null = null;
  if (partitioner !== undefined) {
    const selected = partitioner(topic, key, value, headers, partitionCount!);
    if (selected !== null) {
      if (selected.length !== 1) {
        return unavailableKeyQueryMetadata;
      }
      partition = selected[0] ?? null;
    }
  }
  if (partition === null) {
    const serializedKey = stateStore.keySerde.serialize(key, headers);
    if (serializedKey === null) {
      return unavailableKeyQueryMetadata;
    }
    partition = positiveMurmur2(serializedKey) % partitionCount!;
  }
  if (!Number.isSafeInteger(partition) || partition < 0 || partition >= partitionCount!) {
    throw new KafkaProtocolError('Kafka Streams key partitioner returned an invalid partition');
  }

  const hasPartition = (partitions: readonly KafkaStreamsTopicPartition[]): boolean =>
    partitions.some((candidate) => candidate.topic === topic && candidate.partition === partition);
  const active = metadata.find(({ stateStoreNames, topicPartitions }) =>
    stateStoreNames.includes(stateStore.name) && hasPartition(topicPartitions));
  const standbyHosts = metadata
    .filter(({ standbyStateStoreNames, standbyTopicPartitions }) =>
      standbyStateStoreNames.includes(stateStore.name) && hasPartition(standbyTopicPartitions))
    .map(({ hostInfo }) => hostInfo);
  return {
    partition,
    activeHost: active?.hostInfo ?? null,
    standbyHosts,
  };
}

const unavailableKeyQueryMetadata: KafkaStreamsKeyQueryMetadata = Object.freeze({
  partition: null,
  activeHost: null,
  standbyHosts: Object.freeze([]),
});

function flattenTopicPartitions(
  topicPartitions: readonly { readonly topic: string; readonly partitions: readonly number[] }[],
): readonly KafkaStreamsTopicPartition[] {
  return Object.freeze(topicPartitions
    .flatMap(({ topic, partitions }) => partitions.map((partition) => ({ topic, partition })))
    .sort((left, right) => left.topic.localeCompare(right.topic) || left.partition - right.partition));
}

