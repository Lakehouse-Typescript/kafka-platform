import { xxh3 } from '@node-rs/xxhash';
import type { KafkaLogManager } from '../storage/log-manager.js';
import { compareKafkaStrings, compileConsumerGroupRegex } from './consumer-group-assignor.js';
import type { ConsumerGroupState } from './consumer-group-state.js';

export const consumerGroupMetadataHashRefreshIntervalMs = 0x7fff_ffff;

type ConsumerGroupHashStream = ReturnType<typeof xxh3.Xxh3.withSeed>;

function writeInt(hash: ConsumerGroupHashStream, value: number): void {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setUint32(0, value >>> 0, true);
  hash.update(bytes);
}

function writeLong(hash: ConsumerGroupHashStream, value: bigint): void {
  const bytes = new Uint8Array(8);
  new DataView(bytes.buffer).setBigUint64(0, BigInt.asUintN(64, value), true);
  hash.update(bytes);
}

function writeString(hash: ConsumerGroupHashStream, value: string): void {
  const bytes = new Uint8Array(value.length * 2);
  const view = new DataView(bytes.buffer);
  for (let index = 0; index < value.length; index += 1) {
    view.setUint16(index * 2, value.charCodeAt(index), true);
  }
  hash.update(bytes);
  writeInt(hash, value.length);
}

function kafkaUuidBytes(value: string): Uint8Array | undefined {
  if (/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value)) {
    return Uint8Array.from(Buffer.from(value.replaceAll('-', ''), 'hex'));
  }
  const bytes = Buffer.from(value, 'base64url');
  return bytes.byteLength === 16 && bytes.toString('base64url') === value
    ? Uint8Array.from(bytes)
    : undefined;
}

function readUuidLong(bytes: Uint8Array, offset: number): bigint {
  let value = 0n;
  for (let index = 0; index < 8; index += 1) {
    value = (value << 8n) | BigInt(bytes[offset + index] ?? 0);
  }
  return BigInt.asIntN(64, value);
}

function computeTopicHash(
  topicName: string,
  logManager: KafkaLogManager,
  includeReplicaRacks: boolean,
): bigint {
  const topicId = logManager.getTopicId(topicName);
  const topicIdBytes = topicId === undefined ? undefined : kafkaUuidBytes(topicId);
  if (!topicIdBytes) {
    return 0n;
  }

  const partitions = [...logManager.getTopicPartitionMetadata(topicName)]
    .sort((left, right) => left.partition - right.partition);
  const partitionsById = new Map(partitions.map((partition) => [partition.partition, partition]));
  const hash = xxh3.Xxh3.withSeed();
  hash.update(Uint8Array.of(0));
  writeLong(hash, readUuidLong(topicIdBytes, 0));
  writeLong(hash, readUuidLong(topicIdBytes, 8));
  writeString(hash, topicName);
  writeInt(hash, partitions.length);

  if (includeReplicaRacks) {
    for (let partitionId = 0; partitionId < partitions.length; partitionId += 1) {
      writeInt(hash, partitionId);
      const partition = partitionsById.get(partitionId);
      const racks = (partition?.replicas ?? [])
        .map((brokerId) => logManager.getBrokerRegistration(brokerId)?.rack)
        .filter((rack): rack is string => rack !== undefined && rack !== null)
        .sort();
      for (const rack of racks) {
        writeInt(hash, rack.length);
        writeString(hash, rack);
      }
    }
  }

  return BigInt.asIntN(64, hash.digest());
}

export function computeGroupMetadataHash(
  topicNames: Iterable<string>,
  logManager: KafkaLogManager,
  includeReplicaRacks = false,
): bigint {
  const availableTopicNames = new Set<string>();
  for (const topicName of topicNames) {
    if (logManager.getTopicId(topicName) !== undefined) {
      availableTopicNames.add(topicName);
    }
  }
  if (availableTopicNames.size === 0) {
    return 0n;
  }

  const hash = xxh3.Xxh3.withSeed();
  for (const topicName of [...availableTopicNames].sort(compareKafkaStrings)) {
    writeLong(hash, computeTopicHash(topicName, logManager, includeReplicaRacks));
  }
  return BigInt.asIntN(64, hash.digest());
}

export function computeConsumerGroupMetadataHash(
  group: ConsumerGroupState,
  logManager: KafkaLogManager,
  resolvedRegexTopicNames?: ReadonlySet<string>,
  rackAwareAssignmentEnabled = false,
): bigint {
  const subscribedTopicNames = new Set<string>();
  let availableTopics: readonly { readonly name: string }[] | undefined;
  for (const member of group.members.values()) {
    for (const topicName of member.metadata.subscribedTopicNames) {
      subscribedTopicNames.add(topicName);
    }
    if (member.metadata.subscribedTopicRegex !== null) {
      const expression = compileConsumerGroupRegex(member.metadata.subscribedTopicRegex);
      if (expression !== null) {
        availableTopics ??= resolvedRegexTopicNames === undefined
          ? logManager.listTopics()
          : [...resolvedRegexTopicNames].map((name) => ({ name }));
        addMatchingRegexTopics(expression, availableTopics, subscribedTopicNames);
      }
    }
  }

  return computeGroupMetadataHash(subscribedTopicNames, logManager, rackAwareAssignmentEnabled);
}

function addMatchingRegexTopics(
  expression: NonNullable<ReturnType<typeof compileConsumerGroupRegex>>,
  topics: readonly { readonly name: string }[],
  topicNames: Set<string>,
): void {
  for (const { name } of topics) {
    if (expression.matches(name)) {
      topicNames.add(name);
    }
  }
}
