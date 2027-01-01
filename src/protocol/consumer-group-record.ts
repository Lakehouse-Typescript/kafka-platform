import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';
import type { KafkaConsumerGroupTopicPartitions } from './consumer-group.js';

export type KafkaConsumerGroupRecordKey =
  | { readonly type: 'group-metadata'; readonly groupId: string }
  | { readonly type: 'member-metadata'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'current-assignment'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'target-assignment'; readonly groupId: string; readonly memberId: string }
  | { readonly type: 'target-assignment-metadata'; readonly groupId: string };

export type KafkaConsumerGroupMemberMetadataRecord = Extract<
  KafkaConsumerGroupRecordKey,
  { readonly type: 'member-metadata' }
> & {
  readonly instanceId: string | null;
  readonly rackId: string | null;
  readonly clientId: string;
  readonly clientHost: string;
  readonly subscribedTopicNames: readonly string[];
  readonly subscribedTopicRegex: string | null;
  readonly rebalanceTimeoutMs: number;
  readonly serverAssignor: string | null;
  readonly classicMemberMetadata: Uint8Array | null;
};

export interface KafkaConsumerGroupClassicProtocol {
  readonly name: string;
  readonly metadata: Uint8Array;
}

export interface KafkaConsumerGroupClassicMemberMetadata {
  readonly sessionTimeoutMs: number;
  readonly supportedProtocols: readonly KafkaConsumerGroupClassicProtocol[];
}

export interface KafkaConsumerGroupRecordTopicPartitions extends KafkaConsumerGroupTopicPartitions {
  readonly assignmentEpochs?: readonly number[] | null;
}

export type KafkaConsumerGroupRecordValue =
  | { readonly type: 'group-metadata'; readonly groupEpoch: number; readonly metadataHash: bigint }
  | KafkaConsumerGroupMemberMetadataRecord
  | {
    readonly type: 'current-assignment';
    readonly memberEpoch: number;
    readonly previousMemberEpoch: number;
    readonly state: number;
    readonly assignedPartitions: readonly KafkaConsumerGroupRecordTopicPartitions[];
    readonly partitionsPendingRevocation: readonly KafkaConsumerGroupRecordTopicPartitions[];
  }
  | { readonly type: 'target-assignment'; readonly partitions: readonly KafkaConsumerGroupTopicPartitions[] }
  | { readonly type: 'target-assignment-metadata'; readonly assignmentEpoch: number; readonly assignmentTimestamp: bigint };

const keyTypeForRecord = {
  'group-metadata': 3,
  'member-metadata': 5,
  'target-assignment-metadata': 6,
  'target-assignment': 7,
  'current-assignment': 8,
} as const;
const consumerGroupRecordKeyTypes = new Set<number>(Object.values(keyTypeForRecord));

function readClassicMemberTag(tag: Uint8Array | undefined): Uint8Array | null {
  if (tag === undefined || (tag.length === 1 && tag[0] === 0)) return null;
  // Earlier local logs stored the struct directly, beginning with the session timeout.
  if (tag[0] === 1) {
    const payload = tag.subarray(1);
    if (tag.length < 6) return payload;
    try {
      decodeConsumerGroupClassicMemberMetadata(payload);
      return payload;
    } catch (error) {
      if (!(error instanceof KafkaProtocolError)) throw error;
    }
  }
  decodeConsumerGroupClassicMemberMetadata(tag);
  return tag;
}

export function encodeConsumerGroupClassicMemberMetadata(
  metadata: KafkaConsumerGroupClassicMemberMetadata,
): Uint8Array {
  const encoder = new KafkaEncoder().writeInt32(metadata.sessionTimeoutMs);
  encoder.writeCompactArray(metadata.supportedProtocols, (protocol, output) => {
    output.writeCompactString(protocol.name)
      .writeCompactBytes(protocol.metadata)
      .writeTaggedFields();
  });
  encoder.writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeConsumerGroupClassicMemberMetadata(bytes: Uint8Array): KafkaConsumerGroupClassicMemberMetadata {
  const decoder = new KafkaDecoder(bytes);
  const sessionTimeoutMs = decoder.readInt32();
  const supportedProtocols = decoder.readCompactArray((input) => {
    const protocol = {
      name: input.readCompactString(),
      metadata: input.readCompactBytes(),
    };
    input.readTaggedFields();
    return protocol;
  });
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka consumer group classic member metadata');
  return { sessionTimeoutMs, supportedProtocols };
}

export function encodeConsumerGroupRecordKey(key: KafkaConsumerGroupRecordKey): Uint8Array {
  const encoder = new KafkaEncoder().writeInt16(keyTypeForRecord[key.type]).writeString(key.groupId);
  if (key.type === 'member-metadata' || key.type === 'current-assignment' || key.type === 'target-assignment') {
    encoder.writeString(key.memberId);
  }
  return encoder.toUint8Array();
}

export function decodeConsumerGroupRecordKey(
  keyType: number,
  body: Uint8Array,
): KafkaConsumerGroupRecordKey | null {
  if (!consumerGroupRecordKeyTypes.has(keyType)) {
    return null;
  }
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readString();
  let key: KafkaConsumerGroupRecordKey;
  switch (keyType) {
    case 3:
      key = { type: 'group-metadata', groupId };
      break;
    case 5:
      key = { type: 'member-metadata', groupId, memberId: decoder.readString() };
      break;
    case 6:
      key = { type: 'target-assignment-metadata', groupId };
      break;
    case 7:
      key = { type: 'target-assignment', groupId, memberId: decoder.readString() };
      break;
    case 8:
      key = { type: 'current-assignment', groupId, memberId: decoder.readString() };
      break;
    default:
      return null;
  }
  decoder.expectEnd(`Kafka ${key.type} key`);
  if (groupId.length === 0 || ('memberId' in key && key.memberId.length === 0)) {
    throw new KafkaProtocolError(`Kafka ${key.type} key contains an empty identifier`);
  }
  return key;
}

export function encodeConsumerGroupRecordValue(record: KafkaConsumerGroupRecordValue): Uint8Array {
  const encoder = new KafkaEncoder().writeInt16(0);
  switch (record.type) {
    case 'group-metadata': {
      const tags = record.metadataHash === 0n
        ? new Map<number, Uint8Array>()
        : new Map([[0, new KafkaEncoder().writeInt64(record.metadataHash).toUint8Array()]]);
      return encoder.writeInt32(record.groupEpoch).writeTaggedFields(tags).toUint8Array();
    }
    case 'member-metadata': {
      encoder.writeCompactNullableString(record.instanceId)
        .writeCompactNullableString(record.rackId)
        .writeCompactString(record.clientId)
        .writeCompactString(record.clientHost)
        .writeCompactArray(record.subscribedTopicNames, (topic, output) => output.writeCompactString(topic))
        .writeCompactNullableString(record.subscribedTopicRegex)
        .writeInt32(record.rebalanceTimeoutMs)
        .writeCompactNullableString(record.serverAssignor);
      const tags = record.classicMemberMetadata === null
        ? new Map<number, Uint8Array>()
        : new Map([[0, new KafkaEncoder().writeInt8(1).writeRawBytes(record.classicMemberMetadata).toUint8Array()]]);
      return encoder.writeTaggedFields(tags).toUint8Array();
    }
    case 'current-assignment':
      encoder.writeInt32(record.memberEpoch)
        .writeInt32(record.previousMemberEpoch)
        .writeInt8(record.state);
      writeRecordTopicPartitions(encoder, record.assignedPartitions);
      writeRecordTopicPartitions(encoder, record.partitionsPendingRevocation);
      return encoder.writeTaggedFields().toUint8Array();
    case 'target-assignment':
      writeRecordTopicPartitions(encoder, record.partitions);
      return encoder.writeTaggedFields().toUint8Array();
    case 'target-assignment-metadata': {
      encoder.writeInt32(record.assignmentEpoch);
      const tags = record.assignmentTimestamp === 0n
        ? new Map<number, Uint8Array>()
        : new Map([[0, new KafkaEncoder().writeInt64(record.assignmentTimestamp).toUint8Array()]]);
      return encoder.writeTaggedFields(tags).toUint8Array();
    }
  }
}

export function decodeConsumerGroupRecordValue(
  key: KafkaConsumerGroupRecordKey,
  bytes: Uint8Array,
): KafkaConsumerGroupRecordValue {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka ${key.type} value version ${version} is not supported`);
  }
  switch (key.type) {
    case 'group-metadata': {
      const groupEpoch = decoder.readInt32();
      const tags = decoder.readTaggedFields();
      const hash = tags.get(0);
      let metadataHash = 0n;
      if (hash) {
        const tagDecoder = new KafkaDecoder(hash);
        metadataHash = tagDecoder.readInt64();
        tagDecoder.expectEnd('Kafka consumer group metadata hash tag');
      }
      decoder.expectEnd('Kafka consumer group metadata value');
      return { type: key.type, groupEpoch, metadataHash };
    }
    case 'member-metadata': {
      const instanceId = decoder.readCompactNullableString();
      const rackId = decoder.readCompactNullableString();
      const clientId = decoder.readCompactString();
      const clientHost = decoder.readCompactString();
      const subscribedTopicNames = decoder.readCompactArray((input) => input.readCompactString());
      const subscribedTopicRegex = decoder.readCompactNullableString();
      const rebalanceTimeoutMs = decoder.readInt32();
      const serverAssignor = decoder.readCompactNullableString();
      const tags = decoder.readTaggedFields();
      decoder.expectEnd('Kafka consumer group member metadata value');
      return {
        ...key,
        instanceId,
        rackId,
        clientId,
        clientHost,
        subscribedTopicNames,
        subscribedTopicRegex,
        rebalanceTimeoutMs,
        serverAssignor,
        classicMemberMetadata: readClassicMemberTag(tags.get(0)),
      };
    }
    case 'current-assignment': {
      const memberEpoch = decoder.readInt32();
      const previousMemberEpoch = decoder.readInt32();
      const state = decoder.readInt8();
      const assignedPartitions = readRecordTopicPartitions(decoder, true);
      const partitionsPendingRevocation = readRecordTopicPartitions(decoder, true);
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka consumer group current assignment value');
      return {
        type: key.type,
        memberEpoch,
        previousMemberEpoch,
        state,
        assignedPartitions,
        partitionsPendingRevocation,
      };
    }
    case 'target-assignment': {
      const partitions = readRecordTopicPartitions(decoder, false);
      decoder.readTaggedFields();
      decoder.expectEnd('Kafka consumer group target assignment value');
      return { type: key.type, partitions };
    }
    case 'target-assignment-metadata': {
      const assignmentEpoch = decoder.readInt32();
      const tags = decoder.readTaggedFields();
      const timestamp = tags.get(0);
      let assignmentTimestamp = 0n;
      if (timestamp) {
        const tagDecoder = new KafkaDecoder(timestamp);
        assignmentTimestamp = tagDecoder.readInt64();
        tagDecoder.expectEnd('Kafka consumer group assignment timestamp tag');
      }
      decoder.expectEnd('Kafka consumer group target assignment metadata value');
      return { type: key.type, assignmentEpoch, assignmentTimestamp };
    }
  }
}

function writeRecordTopicPartitions(
  encoder: KafkaEncoder,
  topics: readonly KafkaConsumerGroupRecordTopicPartitions[],
): void {
  encoder.writeCompactArray(topics, (topic, output) => {
    output.writeRawBytes(uuidBytes(topic.topicId))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition);
      });
    const tags = topic.assignmentEpochs === undefined || topic.assignmentEpochs === null
      ? new Map<number, Uint8Array>()
      : new Map([[0, new KafkaEncoder()
        .writeCompactArray(topic.assignmentEpochs, (epoch, epochOutput) => epochOutput.writeInt32(epoch))
        .toUint8Array()]]);
    output.writeTaggedFields(tags);
  });
}

function readRecordTopicPartitions(
  decoder: KafkaDecoder,
  includeAssignmentEpochs: boolean,
): KafkaConsumerGroupRecordTopicPartitions[] {
  return decoder.readCompactArray((input) => {
    const topicId = uuidString(input.readRawBytesView(16));
    const partitions = input.readCompactArray((partition) => partition.readInt32());
    const tags = input.readTaggedFields();
    const assignmentEpochsTag = includeAssignmentEpochs ? tags.get(0) : undefined;
    let assignmentEpochs: number[] | null | undefined;
    if (assignmentEpochsTag) {
      const tagDecoder = new KafkaDecoder(assignmentEpochsTag);
      assignmentEpochs = tagDecoder.readCompactArray((epoch) => epoch.readInt32(), true);
      tagDecoder.expectEnd('Kafka consumer group assignment epochs tag');
      if (assignmentEpochs !== null && assignmentEpochs.length !== partitions.length) {
        throw new KafkaProtocolError('Kafka consumer group assignment epoch count does not match its partitions');
      }
    }
    return {
      topicId,
      partitions,
      ...(assignmentEpochs === undefined ? {} : { assignmentEpochs }),
    };
  });
}

function uuidBytes(value: string): Uint8Array {
  return encodeKafkaUuid(value, 'Consumer group record topic ID');
}

function uuidString(value: Uint8Array): string {
  return decodeKafkaUuid(value, 'Consumer group record topic ID');
}
