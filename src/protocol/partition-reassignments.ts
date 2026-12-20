import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const alterPartitionReassignmentsApiKey = 45;
export const alterPartitionReassignmentsMinVersion = 0;
export const alterPartitionReassignmentsMaxVersion = 1;
export const listPartitionReassignmentsApiKey = 46;
export const listPartitionReassignmentsMinVersion = 0;
export const listPartitionReassignmentsMaxVersion = 0;

export interface KafkaReassignablePartition {
  readonly partitionIndex: number;
  readonly replicas: readonly number[] | null;
}

export interface KafkaReassignableTopic {
  readonly name: string;
  readonly partitions: readonly KafkaReassignablePartition[];
}

export interface KafkaAlterPartitionReassignmentsRequest {
  readonly timeoutMs?: number;
  readonly allowReplicationFactorChange?: boolean;
  readonly topics: readonly KafkaReassignableTopic[];
}

export interface KafkaReassignablePartitionResult {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaReassignableTopicResult {
  readonly name: string;
  readonly partitions: readonly KafkaReassignablePartitionResult[];
}

export interface KafkaAlterPartitionReassignmentsResponse {
  readonly throttleTimeMs: number;
  readonly allowReplicationFactorChange: boolean;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly responses: readonly KafkaReassignableTopicResult[];
}

export interface KafkaListPartitionReassignmentsRequest {
  readonly timeoutMs?: number;
  readonly topics?: readonly {
    readonly name: string;
    readonly partitionIndexes: readonly number[];
  }[] | null;
}

export interface KafkaOngoingPartitionReassignment {
  readonly partitionIndex: number;
  readonly replicas: readonly number[];
  readonly addingReplicas: readonly number[];
  readonly removingReplicas: readonly number[];
}

export interface KafkaOngoingTopicReassignment {
  readonly name: string;
  readonly partitions: readonly KafkaOngoingPartitionReassignment[];
}

export interface KafkaListPartitionReassignmentsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly topics: readonly KafkaOngoingTopicReassignment[];
}

function assertVersion(apiVersion: number, maximum: number, apiName: string): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > maximum) {
    throw new KafkaProtocolError(`${apiName} API version ${apiVersion} is not supported`);
  }
}

function validateInt32(value: number, label: string): void {
  if (!Number.isSafeInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${label} must be an INT32`);
  }
}

function writeInt32Array(output: KafkaEncoder, values: readonly number[], label: string): void {
  for (const value of values) {
    validateInt32(value, label);
  }
  output.writeCompactArray(values, (value, nested) => nested.writeInt32(value));
}

function readInt32Array(input: KafkaDecoder, label: string): readonly number[] {
  const values = input.readCompactArray((nested) => nested.readInt32(), true);
  if (values === null) {
    throw new KafkaProtocolError(`${label} must not be null`);
  }
  return values;
}

export function encodeAlterPartitionReassignmentsRequest(
  apiVersion: number,
  request: KafkaAlterPartitionReassignmentsRequest,
): Uint8Array {
  assertVersion(apiVersion, alterPartitionReassignmentsMaxVersion, 'AlterPartitionReassignments');
  const timeoutMs = request.timeoutMs ?? 60_000;
  validateInt32(timeoutMs, 'AlterPartitionReassignments timeout');
  const encoder = new KafkaEncoder().writeInt32(timeoutMs);
  if (apiVersion >= 1) {
    encoder.writeBoolean(request.allowReplicationFactorChange ?? true);
  }
  encoder.writeCompactArray(request.topics, (topic, topicOutput) => {
    topicOutput.writeCompactString(topic.name)
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        validateInt32(partition.partitionIndex, 'AlterPartitionReassignments partition index');
        partitionOutput.writeInt32(partition.partitionIndex)
          .writeCompactNullableArray(partition.replicas, (replica, replicaOutput) => {
            validateInt32(replica, 'AlterPartitionReassignments broker ID');
            replicaOutput.writeInt32(replica);
          })
          .writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeAlterPartitionReassignmentsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterPartitionReassignmentsRequest & {
  readonly timeoutMs: number;
  readonly allowReplicationFactorChange: boolean;
  readonly topics: readonly KafkaReassignableTopic[];
} {
  assertVersion(apiVersion, alterPartitionReassignmentsMaxVersion, 'AlterPartitionReassignments');
  const decoder = new KafkaDecoder(body);
  const timeoutMs = decoder.readInt32();
  const allowReplicationFactorChange = apiVersion >= 1 ? decoder.readBoolean() : true;
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const replicas = partitionInput.readCompactArray((replicaInput) => replicaInput.readInt32(), true);
      partitionInput.readTaggedFields();
      return { partitionIndex, replicas };
    }, true);
    topicInput.readTaggedFields();
    if (partitions === null) {
      throw new KafkaProtocolError('AlterPartitionReassignments topic has a null partition list');
    }
    return { name, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`AlterPartitionReassignments v${apiVersion} request`);
  return { timeoutMs, allowReplicationFactorChange, topics };
}

export function encodeAlterPartitionReassignmentsResponse(
  apiVersion: number,
  response: KafkaAlterPartitionReassignmentsResponse,
): Uint8Array {
  assertVersion(apiVersion, alterPartitionReassignmentsMaxVersion, 'AlterPartitionReassignments');
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  if (apiVersion >= 1) {
    encoder.writeBoolean(response.allowReplicationFactorChange);
  }
  encoder.writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactArray(response.responses, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name)
        .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
          partitionOutput.writeInt32(partition.partitionIndex)
            .writeInt16(partition.errorCode)
            .writeCompactNullableString(partition.errorMessage)
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeAlterPartitionReassignmentsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterPartitionReassignmentsResponse {
  assertVersion(apiVersion, alterPartitionReassignmentsMaxVersion, 'AlterPartitionReassignments');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const allowReplicationFactorChange = apiVersion >= 1 ? decoder.readBoolean() : true;
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const responses = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partition = {
        partitionIndex: partitionInput.readInt32(),
        errorCode: partitionInput.readInt16(),
        errorMessage: partitionInput.readCompactNullableString(),
      };
      partitionInput.readTaggedFields();
      return partition;
    }, true);
    topicInput.readTaggedFields();
    if (partitions === null) {
      throw new KafkaProtocolError('AlterPartitionReassignments response has a null partition list');
    }
    return { name, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`AlterPartitionReassignments v${apiVersion} response`);
  return { throttleTimeMs, allowReplicationFactorChange, errorCode, errorMessage, responses };
}

export function encodeListPartitionReassignmentsRequest(
  request: KafkaListPartitionReassignmentsRequest = {},
): Uint8Array {
  const timeoutMs = request.timeoutMs ?? 60_000;
  const topics = request.topics ?? null;
  validateInt32(timeoutMs, 'ListPartitionReassignments timeout');
  const encoder = new KafkaEncoder().writeInt32(timeoutMs)
    .writeCompactNullableArray(topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name)
        .writeCompactArray(topic.partitionIndexes, (partitionIndex, partitionOutput) => {
          validateInt32(partitionIndex, 'ListPartitionReassignments partition index');
          partitionOutput.writeInt32(partitionIndex);
        })
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeListPartitionReassignmentsRequest(
  body: Uint8Array,
): KafkaListPartitionReassignmentsRequest & {
  readonly timeoutMs: number;
  readonly topics: readonly { readonly name: string; readonly partitionIndexes: readonly number[] }[] | null;
} {
  const decoder = new KafkaDecoder(body);
  const timeoutMs = decoder.readInt32();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitionIndexes = readInt32Array(topicInput, 'ListPartitionReassignments partition list');
    topicInput.readTaggedFields();
    return { name, partitionIndexes };
  }, true);
  decoder.readTaggedFields();
  decoder.expectEnd('ListPartitionReassignments v0 request');
  return { timeoutMs, topics };
}

export function encodeListPartitionReassignmentsResponse(
  response: KafkaListPartitionReassignmentsResponse,
): Uint8Array {
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactArray(response.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name)
        .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
          partitionOutput.writeInt32(partition.partitionIndex);
          writeInt32Array(partitionOutput, partition.replicas, 'ListPartitionReassignments replica ID');
          writeInt32Array(partitionOutput, partition.addingReplicas, 'ListPartitionReassignments adding replica ID');
          writeInt32Array(partitionOutput, partition.removingReplicas, 'ListPartitionReassignments removing replica ID');
          partitionOutput.writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeListPartitionReassignmentsResponse(
  body: Uint8Array,
): KafkaListPartitionReassignmentsResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const replicas = readInt32Array(partitionInput, 'ListPartitionReassignments replicas');
      const addingReplicas = readInt32Array(partitionInput, 'ListPartitionReassignments adding replicas');
      const removingReplicas = readInt32Array(partitionInput, 'ListPartitionReassignments removing replicas');
      partitionInput.readTaggedFields();
      return { partitionIndex, replicas, addingReplicas, removingReplicas };
    }, true);
    topicInput.readTaggedFields();
    if (partitions === null) {
      throw new KafkaProtocolError('ListPartitionReassignments response has a null partition list');
    }
    return { name, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('ListPartitionReassignments v0 response');
  return { throttleTimeMs, errorCode, errorMessage, topics };
}
