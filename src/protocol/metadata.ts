import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const metadataApiKey = 3;

export interface KafkaBroker {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
  readonly rack?: string | null;
}

export interface KafkaPartitionMetadata {
  readonly errorCode: number;
  readonly partitionIndex: number;
  readonly leaderId: number;
  readonly leaderEpoch?: number;
  readonly replicas: readonly number[];
  readonly inSyncReplicas: readonly number[];
  readonly offlineReplicas?: readonly number[];
}

export interface KafkaMetadataTopicQuery {
  readonly name: string | null;
  readonly topicId?: string;
}

export type KafkaMetadataTopicInput = string | KafkaMetadataTopicQuery;

export interface KafkaTopicMetadata {
  readonly errorCode: number;
  readonly name: string | null;
  readonly topicId?: string;
  readonly isInternal?: boolean;
  readonly topicAuthorizedOperations?: number;
  readonly partitions: readonly KafkaPartitionMetadata[];
}

export interface KafkaMetadata {
  readonly brokers: readonly KafkaBroker[];
  readonly topics: readonly KafkaTopicMetadata[];
  readonly clusterId?: string | null;
  readonly controllerId?: number;
  readonly throttleTimeMs?: number;
  readonly clusterAuthorizedOperations?: number;
  readonly errorCode?: number;
}

export interface KafkaControllerMetadata {
  readonly brokers: readonly KafkaBroker[];
  readonly controllerId: number;
}

export function encodeMetadataRequest(
  apiVersion: number,
  topics: readonly KafkaMetadataTopicInput[] | null = null,
  allowAutoTopicCreation = true,
  includeClusterAuthorizedOperations = false,
  includeTopicAuthorizedOperations = false,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 13) {
    throw new KafkaProtocolError(`Metadata request version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 9;
  const encoder = new KafkaEncoder();
  const writeTopic = (topic: KafkaMetadataTopicInput, output: KafkaEncoder) => {
    const name = typeof topic === 'string' ? topic : topic.name;
    const topicId = typeof topic === 'string' ? ZERO_TOPIC_ID : topic.topicId ?? ZERO_TOPIC_ID;
    if (name === null && apiVersion < 12) {
      throw new KafkaProtocolError(`Metadata request v${apiVersion} does not support a null topic name`);
    }
    if (name === null && topicId === ZERO_TOPIC_ID) {
      throw new KafkaProtocolError('Metadata topic-ID lookup requires a non-zero topic ID');
    }
    if (typeof topic !== 'string' && apiVersion < 10 && topic.topicId !== undefined &&
      topic.topicId !== ZERO_TOPIC_ID) {
      throw new KafkaProtocolError(`Metadata request v${apiVersion} does not support topic IDs`);
    }
    if (apiVersion >= 10) {
      if (apiVersion < 12 && (topicId !== ZERO_TOPIC_ID || name === null)) {
        throw new KafkaProtocolError(`Metadata request v${apiVersion} does not support topic ID lookups`);
      }
      output.writeRawBytes(topicId === ZERO_TOPIC_ID ? ZERO_TOPIC_ID_BYTES : kafkaUuidBytes(topicId));
    }
    if (name === null) {
      output.writeCompactNullableString(null);
    } else if (flexible) {
      output.writeCompactString(name);
    } else {
      output.writeString(name);
    }
    if (flexible) {
      output.writeTaggedFields();
    }
  };
  if (apiVersion === 0) {
    encoder.writeArray(topics ?? [], (topic, output) => {
      const name = typeof topic === 'string' ? topic : topic.name;
      if (name === null) {
        throw new KafkaProtocolError('Metadata v0 request does not support a null topic name');
      }
      if (typeof topic !== 'string' && topic.topicId !== undefined && topic.topicId !== ZERO_TOPIC_ID) {
        throw new KafkaProtocolError('Metadata v0 request does not support topic IDs');
      }
      output.writeString(name);
    });
  } else if (flexible) {
    encoder.writeCompactNullableArray(topics, writeTopic);
  } else {
    encoder.writeNullableArray(topics, writeTopic);
  }
  if (apiVersion >= 4) {
    encoder.writeBoolean(allowAutoTopicCreation);
  }
  if (apiVersion >= 8 && apiVersion <= 10) {
    encoder.writeBoolean(includeClusterAuthorizedOperations);
  }
  if (apiVersion >= 8) {
    encoder.writeBoolean(includeTopicAuthorizedOperations);
  }
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function encodeMetadataRequestV0(topics: readonly string[] = []): Uint8Array {
  return encodeMetadataRequest(0, topics);
}

export function decodeMetadataResponseV0(body: Uint8Array): KafkaMetadata {
  return decodeMetadataResponse(0, body);
}

export function decodeMetadataResponse(apiVersion: number, body: Uint8Array): KafkaMetadata {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 13) {
    throw new KafkaProtocolError(`Metadata response version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 9;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 3 ? decoder.readInt32() : undefined;
  const brokers = readKafkaArray(decoder, (input) => decodeMetadataBroker(input, apiVersion, flexible), flexible);
  const clusterId = apiVersion >= 2 ? readMetadataNullableString(decoder, flexible) : undefined;
  const controllerId = apiVersion >= 1 ? decoder.readInt32() : undefined;
  const topics = readKafkaArray(decoder, (input) => decodeMetadataTopic(input, apiVersion, flexible), flexible);
  const clusterAuthorizedOperations = apiVersion >= 8 && apiVersion <= 10
    ? decoder.readInt32()
    : undefined;
  const errorCode = apiVersion >= 13 ? decoder.readInt16() : undefined;
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`Metadata v${apiVersion} response`);
  if (!brokers || !topics) {
    throw new KafkaProtocolError(`Metadata v${apiVersion} response has a null required array`);
  }
  const brokerIds = validateMetadataBrokers(brokers);
  validateMetadataTopics(topics);
  validateMetadataController(controllerId, brokerIds);
  return {
    brokers,
    topics,
    ...(clusterId === undefined ? {} : { clusterId }),
    ...(controllerId === undefined ? {} : { controllerId }),
    ...(throttleTimeMs === undefined ? {} : { throttleTimeMs }),
    ...(clusterAuthorizedOperations === undefined ? {} : { clusterAuthorizedOperations }),
    ...(errorCode === undefined ? {} : { errorCode }),
  };
}

function readKafkaArray<Value>(
  input: KafkaDecoder,
  readValue: (decoder: KafkaDecoder) => Value,
  flexible: boolean,
): Value[] {
  return flexible ? input.readCompactArray(readValue) : input.readArray(readValue);
}

function readMetadataString(input: KafkaDecoder, flexible: boolean): string {
  return flexible ? input.readCompactString() : input.readString();
}

function readMetadataNullableString(input: KafkaDecoder, flexible: boolean): string | null {
  return flexible ? input.readCompactNullableString() : input.readNullableString();
}

function decodeMetadataBroker(input: KafkaDecoder, apiVersion: number, flexible: boolean): KafkaBroker {
  const broker = {
    nodeId: input.readInt32(),
    host: readMetadataString(input, flexible),
    port: input.readInt32(),
  };
  const result = apiVersion >= 1
    ? { ...broker, rack: readMetadataNullableString(input, flexible) }
    : broker;
  if (flexible) {
    input.readTaggedFields();
  }
  return result;
}

function decodeMetadataTopic(input: KafkaDecoder, apiVersion: number, flexible: boolean): KafkaTopicMetadata {
  const errorCode = input.readInt16();
  const name = apiVersion >= 12
    ? readMetadataNullableString(input, flexible)
    : readMetadataString(input, flexible);
  const topicId = apiVersion >= 10 ? kafkaUuidString(input.readRawBytesView(16)) : undefined;
  const isInternal = apiVersion >= 1 ? input.readBoolean() : undefined;
  const partitions = readKafkaArray(input, (partition) =>
    decodeMetadataPartition(partition, apiVersion, flexible), flexible);
  const topicAuthorizedOperations = apiVersion >= 8 ? input.readInt32() : undefined;
  if (flexible) {
    input.readTaggedFields();
  }
  return {
    errorCode,
    name,
    ...(topicId === undefined ? {} : { topicId }),
    ...(isInternal === undefined ? {} : { isInternal }),
    ...(topicAuthorizedOperations === undefined ? {} : { topicAuthorizedOperations }),
    partitions,
  };
}

function decodeMetadataPartition(input: KafkaDecoder, apiVersion: number, flexible: boolean): KafkaPartitionMetadata {
  const errorCode = input.readInt16();
  const partitionIndex = input.readInt32();
  const leaderId = input.readInt32();
  const leaderEpoch = apiVersion >= 7 ? input.readInt32() : undefined;
  const replicas = readKafkaArray(input, (replica) => replica.readInt32(), flexible);
  const inSyncReplicas = readKafkaArray(input, (replica) => replica.readInt32(), flexible);
  const offlineReplicas = apiVersion >= 5
    ? readKafkaArray(input, (replica) => replica.readInt32(), flexible)
    : undefined;
  if (flexible) {
    input.readTaggedFields();
  }
  return {
    errorCode,
    partitionIndex,
    leaderId,
    ...(leaderEpoch === undefined ? {} : { leaderEpoch }),
    replicas,
    inSyncReplicas,
    ...(offlineReplicas === undefined ? {} : { offlineReplicas }),
  };
}

function validateMetadataBrokers(brokers: readonly KafkaBroker[]): Set<number> {
  const brokerIds = new Set<number>();
  for (const broker of brokers) {
    if (broker.nodeId < 0 || broker.host.length === 0 || broker.port < 1 || broker.port > 65535) {
      throw new KafkaProtocolError('Metadata response contains an invalid broker address');
    }
    if (brokerIds.has(broker.nodeId)) {
      throw new KafkaProtocolError(`Metadata response repeats broker ${broker.nodeId}`);
    }
    brokerIds.add(broker.nodeId);
  }
  return brokerIds;
}

function validateMetadataTopics(topics: readonly KafkaTopicMetadata[]): void {
  const topicKeys = new Set<string>();
  for (const topic of topics) {
    validateMetadataTopicIdentity(topic);
    const topicKey = topic.topicId !== undefined && topic.topicId !== ZERO_TOPIC_ID
      ? `id:${topic.topicId}`
      : `name:${topic.name ?? ''}`;
    if (topicKeys.has(topicKey)) {
      throw new KafkaProtocolError(`Metadata response repeats topic ${topic.name ?? topic.topicId ?? ''}`);
    }
    topicKeys.add(topicKey);
    validateMetadataTopicPartitions(topic);
  }
}

function validateMetadataTopicIdentity(topic: KafkaTopicMetadata): void {
  if (topic.name === null && (topic.topicId === undefined || topic.topicId === ZERO_TOPIC_ID)) {
    throw new KafkaProtocolError('Metadata response has a null topic name without a topic ID');
  }
  if (topic.name === null && topic.errorCode === 0) {
    throw new KafkaProtocolError('Metadata response has a null topic name for a successful topic');
  }
  if (topic.topicId === ZERO_TOPIC_ID && topic.errorCode === 0) {
    throw new KafkaProtocolError('Metadata response has a zero topic ID for a successful topic');
  }
}

function validateMetadataTopicPartitions(topic: KafkaTopicMetadata): void {
  const partitionIds = new Set<number>();
  for (const partition of topic.partitions) {
    if (partition.partitionIndex < 0 || partitionIds.has(partition.partitionIndex)) {
      throw new KafkaProtocolError(`Topic ${topic.name ?? topic.topicId ?? ''} has an invalid partition list`);
    }
    partitionIds.add(partition.partitionIndex);
  }
}

function validateMetadataController(controllerId: number | undefined, brokerIds: ReadonlySet<number>): void {
  if (controllerId === undefined) {
    return;
  }
  if (controllerId < -1) {
    throw new KafkaProtocolError('Metadata response contains an invalid controller ID');
  }
  if (controllerId >= 0 && !brokerIds.has(controllerId)) {
    throw new KafkaProtocolError(`Metadata response omitted controller broker ${controllerId}`);
  }
}

const ZERO_TOPIC_ID_BYTES = Buffer.alloc(16);
const ZERO_TOPIC_ID = ZERO_TOPIC_ID_BYTES.toString('base64url');

function kafkaUuidBytes(value: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError('Kafka topic ID must be a 16-byte base64url UUID');
  }
  return bytes;
}

function kafkaUuidString(value: Uint8Array): string {
  return Buffer.from(value).toString('base64url');
}

export function decodeMetadataResponseV1(body: Uint8Array): KafkaControllerMetadata {
  const decoder = new KafkaDecoder(body);
  const brokers = decoder.readArray((input) => {
    const broker = {
      nodeId: input.readInt32(),
      host: input.readString(),
      port: input.readInt32(),
    };
    input.readNullableString();
    return broker;
  });
  const controllerId = decoder.readInt32();
  decoder.readArray((input) => {
    input.readInt16();
    input.readString();
    input.readBoolean();
    input.readArray((partition) => {
      partition.readInt16();
      partition.readInt32();
      partition.readInt32();
      partition.readArray((replica) => replica.readInt32());
      partition.readArray((replica) => replica.readInt32());
    });
  });
  decoder.expectEnd('Metadata v1 response');
  if (controllerId < -1) {
    throw new KafkaProtocolError('Metadata v1 response contains an invalid controller ID');
  }
  const brokerIds = new Set<number>();
  for (const broker of brokers) {
    if (broker.nodeId < 0 || broker.host.length === 0 || broker.port < 1 || broker.port > 65535) {
      throw new KafkaProtocolError('Metadata response contains an invalid broker address');
    }
    if (brokerIds.has(broker.nodeId)) {
      throw new KafkaProtocolError(`Metadata response repeats broker ${broker.nodeId}`);
    }
    brokerIds.add(broker.nodeId);
  }
  if (controllerId >= 0 && !brokerIds.has(controllerId)) {
    throw new KafkaProtocolError(`Metadata response omitted controller broker ${controllerId}`);
  }
  return { brokers, controllerId };
}
