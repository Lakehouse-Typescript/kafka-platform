import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const electLeadersApiKey = 43;
export const electLeadersMinVersion = 0;
export const electLeadersMaxVersion = 2;
export const preferredLeaderElection = 0;
export const uncleanLeaderElection = 1;

export interface KafkaElectLeadersTopicPartitions {
  readonly topic: string;
  readonly partitions: readonly number[];
}

export interface KafkaElectLeadersRequest {
  readonly electionType?: number;
  readonly topicPartitions?: readonly KafkaElectLeadersTopicPartitions[] | null;
  readonly timeoutMs?: number;
}

export interface KafkaElectLeadersPartitionResult {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaElectLeadersTopicResult {
  readonly name: string;
  readonly partitions: readonly KafkaElectLeadersPartitionResult[];
}

export interface KafkaElectLeadersResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly results: readonly KafkaElectLeadersTopicResult[];
}

function assertVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < electLeadersMinVersion ||
    apiVersion > electLeadersMaxVersion) {
    throw new KafkaProtocolError(`ElectLeaders API version ${apiVersion} is not supported`);
  }
}

function isFlexible(apiVersion: number): boolean {
  return apiVersion >= 2;
}

function validateInt32(value: number, label: string): void {
  if (!Number.isSafeInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${label} must be an INT32`);
  }
}

function validateInt8(value: number, label: string): void {
  if (!Number.isInteger(value) || value < -0x80 || value > 0x7f) {
    throw new KafkaProtocolError(`${label} must be an INT8`);
  }
}

export function encodeElectLeadersRequest(
  apiVersion: number,
  request: KafkaElectLeadersRequest = {},
): Uint8Array {
  assertVersion(apiVersion);
  const electionType = request.electionType ?? preferredLeaderElection;
  const timeoutMs = request.timeoutMs ?? 60_000;
  const topicPartitions = request.topicPartitions ?? null;
  if (apiVersion === 0 && electionType !== preferredLeaderElection) {
    throw new KafkaProtocolError('ElectLeaders API version 0 only supports preferred leader elections');
  }
  if (apiVersion >= 1) {
    validateInt8(electionType, 'ElectLeaders election type');
  }
  validateInt32(timeoutMs, 'ElectLeaders timeout');

  const flexible = isFlexible(apiVersion);
  const encoder = new KafkaEncoder();
  if (apiVersion >= 1) {
    encoder.writeInt8(electionType);
  }
  const writeTopic = (topic: KafkaElectLeadersTopicPartitions, output: KafkaEncoder): void => {
    if (typeof topic.topic !== 'string') {
      throw new KafkaProtocolError('ElectLeaders topic name must be a string');
    }
    for (const partition of topic.partitions) {
      validateInt32(partition, 'ElectLeaders partition index');
    }
    if (flexible) {
      output.writeCompactString(topic.topic)
        .writeCompactArray(topic.partitions, (partition, nested) => nested.writeInt32(partition))
        .writeTaggedFields();
    } else {
      output.writeString(topic.topic)
        .writeArray(topic.partitions, (partition, nested) => nested.writeInt32(partition));
    }
  };
  if (flexible) {
    encoder.writeCompactNullableArray(topicPartitions, writeTopic);
  } else {
    encoder.writeNullableArray(topicPartitions, writeTopic);
  }
  encoder.writeInt32(timeoutMs);
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeElectLeadersRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaElectLeadersRequest & { readonly electionType: number; readonly topicPartitions: readonly KafkaElectLeadersTopicPartitions[] | null; readonly timeoutMs: number } {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const decoder = new KafkaDecoder(body);
  const electionType = apiVersion >= 1 ? decoder.readInt8() : preferredLeaderElection;
  const readTopic = (input: KafkaDecoder): KafkaElectLeadersTopicPartitions => {
    const topic = flexible ? input.readCompactString() : input.readString();
    const partitions = flexible
      ? input.readCompactArray((nested) => nested.readInt32(), true)
      : input.readArray((nested) => nested.readInt32(), true);
    if (flexible) {
      input.readTaggedFields();
    }
    if (partitions === null) {
      throw new KafkaProtocolError('ElectLeaders request has a null partition list');
    }
    return { topic, partitions };
  };
  const topicPartitions = flexible
    ? decoder.readCompactArray(readTopic, true)
    : decoder.readArray(readTopic, true);
  const timeoutMs = decoder.readInt32();
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`ElectLeaders v${apiVersion} request`);
  return { electionType, topicPartitions, timeoutMs };
}

export function encodeElectLeadersResponse(
  apiVersion: number,
  response: KafkaElectLeadersResponse,
): Uint8Array {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  if (apiVersion >= 1) {
    encoder.writeInt16(response.errorCode);
  }
  const writeTopic = (topic: KafkaElectLeadersTopicResult, output: KafkaEncoder): void => {
    const writePartition = (partition: KafkaElectLeadersPartitionResult, nested: KafkaEncoder): void => {
      nested.writeInt32(partition.partitionIndex).writeInt16(partition.errorCode);
      if (flexible) {
        nested.writeCompactNullableString(partition.errorMessage).writeTaggedFields();
      } else {
        nested.writeNullableString(partition.errorMessage);
      }
    };
    if (flexible) {
      output.writeCompactString(topic.name)
        .writeCompactArray(topic.partitions, writePartition)
        .writeTaggedFields();
    } else {
      output.writeString(topic.name).writeArray(topic.partitions, writePartition);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(response.results, writeTopic).writeTaggedFields();
  } else {
    encoder.writeArray(response.results, writeTopic);
  }
  return encoder.toUint8Array();
}

export function decodeElectLeadersResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaElectLeadersResponse {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = apiVersion >= 1 ? decoder.readInt16() : 0;
  const readTopic = (input: KafkaDecoder): KafkaElectLeadersTopicResult => {
    const name = flexible ? input.readCompactString() : input.readString();
    const partitions = flexible
      ? input.readCompactArray((nested) => {
        const partitionIndex = nested.readInt32();
        const partitionErrorCode = nested.readInt16();
        const errorMessage = nested.readCompactNullableString();
        nested.readTaggedFields();
        return { partitionIndex, errorCode: partitionErrorCode, errorMessage };
      }, true)
      : input.readArray((nested) => ({
        partitionIndex: nested.readInt32(),
        errorCode: nested.readInt16(),
        errorMessage: nested.readNullableString(),
      }), true);
    if (partitions === null) {
      throw new KafkaProtocolError('ElectLeaders response has a null partition result list');
    }
    if (flexible) {
      input.readTaggedFields();
    }
    return { name, partitions };
  };
  const results = flexible ? decoder.readCompactArray(readTopic, true) : decoder.readArray(readTopic, true);
  if (results === null) {
    throw new KafkaProtocolError('ElectLeaders response has a null result list');
  }
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`ElectLeaders v${apiVersion} response`);
  return { throttleTimeMs, errorCode, results };
}
