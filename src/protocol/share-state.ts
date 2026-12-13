import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const initializeShareGroupStateApiKey = 83;
export const readShareGroupStateApiKey = 84;
export const writeShareGroupStateApiKey = 85;
export const deleteShareGroupStateApiKey = 86;
export const readShareGroupStateSummaryApiKey = 87;
export const readShareGroupStateSummaryMinVersion = 0;
export const readShareGroupStateSummaryMaxVersion = 1;

export interface KafkaShareStateRpcBatch {
  readonly firstOffset: bigint;
  readonly lastOffset: bigint;
  readonly deliveryState: 0 | 2 | 3 | 4;
  readonly deliveryCount: number;
}

export interface KafkaShareStateTopic<Partition> {
  readonly topicId: string;
  readonly partitions: readonly Partition[];
}

export interface KafkaShareStateIdentity {
  readonly partition: number;
}

export interface KafkaShareStateInitializePartition extends KafkaShareStateIdentity {
  readonly stateEpoch: number;
  readonly startOffset: bigint;
}

export interface KafkaShareStateReadPartition extends KafkaShareStateIdentity {
  readonly leaderEpoch: number;
}

export interface KafkaShareStateSummaryRequestPartition extends KafkaShareStateIdentity {
  readonly leaderEpoch: number;
}

export interface KafkaShareStateWritePartition extends KafkaShareStateIdentity {
  readonly stateEpoch: number;
  readonly leaderEpoch: number;
  readonly startOffset: bigint;
  readonly deliveryCompleteCount: number;
  readonly stateBatches: readonly KafkaShareStateRpcBatch[];
}

export type KafkaShareStateDeletePartition = KafkaShareStateIdentity;

export interface KafkaShareStateInitializeRequest {
  readonly groupId: string;
  readonly topics: readonly KafkaShareStateTopic<KafkaShareStateInitializePartition>[];
}

export interface KafkaShareStateReadRequest {
  readonly groupId: string;
  readonly topics: readonly KafkaShareStateTopic<KafkaShareStateReadPartition>[];
}

export interface KafkaShareStateSummaryRequest {
  readonly groupId: string;
  readonly topics: readonly KafkaShareStateTopic<KafkaShareStateSummaryRequestPartition>[];
}

export interface KafkaShareStateWriteRequest {
  readonly groupId: string;
  readonly topics: readonly KafkaShareStateTopic<KafkaShareStateWritePartition>[];
}

export interface KafkaShareStateDeleteRequest {
  readonly groupId: string;
  readonly topics: readonly KafkaShareStateTopic<KafkaShareStateDeletePartition>[];
}

export interface KafkaShareStatePartitionResult {
  readonly partition: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaShareStateReadPartitionResult extends KafkaShareStatePartitionResult {
  readonly stateEpoch: number;
  readonly startOffset: bigint;
  readonly stateBatches: readonly KafkaShareStateRpcBatch[];
}

export interface KafkaShareStateTopicResult<Partition extends KafkaShareStatePartitionResult> {
  readonly topicId: string;
  readonly partitions: readonly Partition[];
}

export interface KafkaShareStateInitializeResponse {
  readonly results: readonly KafkaShareStateTopicResult<KafkaShareStatePartitionResult>[];
}

export interface KafkaShareStateReadResponse {
  readonly results: readonly KafkaShareStateTopicResult<KafkaShareStateReadPartitionResult>[];
}

export interface KafkaShareStateSummaryPartitionResult extends KafkaShareStatePartitionResult {
  readonly stateEpoch: number;
  readonly leaderEpoch: number;
  readonly startOffset: bigint;
  readonly deliveryCompleteCount: number;
}

export interface KafkaShareStateSummaryResponse {
  readonly results: readonly KafkaShareStateTopicResult<KafkaShareStateSummaryPartitionResult>[];
}

export interface KafkaShareStateWriteResponse {
  readonly results: readonly KafkaShareStateTopicResult<KafkaShareStatePartitionResult>[];
}

export interface KafkaShareStateDeleteResponse {
  readonly results: readonly KafkaShareStateTopicResult<KafkaShareStatePartitionResult>[];
}

export function encodeShareStateInitializeRequest(request: KafkaShareStateInitializeRequest): Uint8Array {
  return encodeRequest(request.groupId, request.topics, (partition, output) => {
    output.writeInt32(partition.partition)
      .writeInt32(partition.stateEpoch)
      .writeInt64(partition.startOffset)
      .writeTaggedFields();
  });
}

export function decodeShareStateInitializeRequest(body: Uint8Array): KafkaShareStateInitializeRequest {
  return decodeRequest(body, (input) => {
    const partition = {
      partition: input.readInt32(),
      stateEpoch: input.readInt32(),
      startOffset: input.readInt64(),
    };
    input.readTaggedFields();
    return partition;
  });
}

export function encodeShareStateInitializeResponse(response: KafkaShareStateInitializeResponse): Uint8Array {
  return encodePartitionResults(response.results);
}

export function decodeShareStateInitializeResponse(body: Uint8Array): KafkaShareStateInitializeResponse {
  return { results: decodePartitionResults(body) };
}

export function encodeShareStateReadRequest(request: KafkaShareStateReadRequest): Uint8Array {
  return encodeRequest(request.groupId, request.topics, (partition, output) => {
    output.writeInt32(partition.partition)
      .writeInt32(partition.leaderEpoch)
      .writeTaggedFields();
  });
}

export function decodeShareStateReadRequest(body: Uint8Array): KafkaShareStateReadRequest {
  return decodeRequest(body, (input) => {
    const partition = { partition: input.readInt32(), leaderEpoch: input.readInt32() };
    input.readTaggedFields();
    return partition;
  });
}

export function encodeShareStateReadResponse(response: KafkaShareStateReadResponse): Uint8Array {
  const encoder = new KafkaEncoder().writeCompactArray(response.results, (topic, topicOutput) => {
    topicOutput.writeRawBytes(encodeKafkaUuid(topic.topicId, 'Kafka share state topic ID'))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partition)
          .writeInt16(partition.errorCode)
          .writeCompactNullableString(partition.errorMessage)
          .writeInt32(partition.stateEpoch)
          .writeInt64(partition.startOffset)
          .writeCompactArray(partition.stateBatches, writeStateBatch)
          .writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeShareStateReadResponse(body: Uint8Array): KafkaShareStateReadResponse {
  const decoder = new KafkaDecoder(body);
  const results = readRequiredArray(decoder.readCompactArray((input) => {
    const topicId = decodeKafkaUuid(input.readRawBytesView(16), 'Kafka share state topic ID');
    const partitions = readRequiredArray(input.readCompactArray((partitionInput) => {
      const partition = {
        partition: partitionInput.readInt32(),
        errorCode: partitionInput.readInt16(),
        errorMessage: partitionInput.readCompactNullableString(),
        stateEpoch: partitionInput.readInt32(),
        startOffset: partitionInput.readInt64(),
        stateBatches: readStateBatches(partitionInput),
      };
      partitionInput.readTaggedFields();
      return partition;
    }), 'share state partition results');
    input.readTaggedFields();
    return { topicId, partitions };
  }), 'share state results');
  decoder.readTaggedFields();
  decoder.expectEnd('ReadShareGroupState v0 response');
  return { results };
}

export function encodeShareStateSummaryRequest(
  apiVersion: number,
  request: KafkaShareStateSummaryRequest,
): Uint8Array {
  assertReadShareGroupStateSummaryVersion(apiVersion);
  return encodeRequest(request.groupId, request.topics, (partition, output) => {
    output.writeInt32(partition.partition)
      .writeInt32(partition.leaderEpoch)
      .writeTaggedFields();
  });
}

export function decodeShareStateSummaryRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareStateSummaryRequest {
  assertReadShareGroupStateSummaryVersion(apiVersion);
  return decodeRequest(body, (input) => {
    const partition = { partition: input.readInt32(), leaderEpoch: input.readInt32() };
    input.readTaggedFields();
    return partition;
  });
}

export function encodeShareStateSummaryResponse(
  apiVersion: number,
  response: KafkaShareStateSummaryResponse,
): Uint8Array {
  assertReadShareGroupStateSummaryVersion(apiVersion);
  const encoder = new KafkaEncoder().writeCompactArray(response.results, (topic, topicOutput) => {
    topicOutput.writeRawBytes(encodeKafkaUuid(topic.topicId, 'Kafka share state topic ID'))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partition)
          .writeInt16(partition.errorCode)
          .writeCompactNullableString(partition.errorMessage)
          .writeInt32(partition.stateEpoch)
          .writeInt32(partition.leaderEpoch)
          .writeInt64(partition.startOffset);
        if (apiVersion >= 1) {
          partitionOutput.writeInt32(partition.deliveryCompleteCount);
        }
        partitionOutput.writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeShareStateSummaryResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareStateSummaryResponse {
  assertReadShareGroupStateSummaryVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const results = readRequiredArray(decoder.readCompactArray((input) => {
    const topicId = decodeKafkaUuid(input.readRawBytesView(16), 'Kafka share state topic ID');
    const partitions = readRequiredArray(input.readCompactArray((partitionInput) => {
      const partition = {
        partition: partitionInput.readInt32(),
        errorCode: partitionInput.readInt16(),
        errorMessage: partitionInput.readCompactNullableString(),
        stateEpoch: partitionInput.readInt32(),
        leaderEpoch: partitionInput.readInt32(),
        startOffset: partitionInput.readInt64(),
        deliveryCompleteCount: apiVersion >= 1 ? partitionInput.readInt32() : -1,
      };
      partitionInput.readTaggedFields();
      return partition;
    }), 'share state summary partition results');
    input.readTaggedFields();
    return { topicId, partitions };
  }), 'share state summary results');
  decoder.readTaggedFields();
  decoder.expectEnd(`ReadShareGroupStateSummary v${apiVersion} response`);
  return { results };
}

export function encodeShareStateWriteRequest(
  apiVersion: number,
  request: KafkaShareStateWriteRequest,
): Uint8Array {
  assertWriteStateVersion(apiVersion);
  return encodeRequest(request.groupId, request.topics, (partition, output) => {
    output.writeInt32(partition.partition)
      .writeInt32(partition.stateEpoch)
      .writeInt32(partition.leaderEpoch)
      .writeInt64(partition.startOffset);
    if (apiVersion >= 1) {
      output.writeInt32(partition.deliveryCompleteCount);
    }
    output.writeCompactArray(partition.stateBatches, writeStateBatch)
      .writeTaggedFields();
  });
}

export function decodeShareStateWriteRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaShareStateWriteRequest {
  assertWriteStateVersion(apiVersion);
  return decodeRequest(body, (input) => {
    const partition = {
      partition: input.readInt32(),
      stateEpoch: input.readInt32(),
      leaderEpoch: input.readInt32(),
      startOffset: input.readInt64(),
      deliveryCompleteCount: apiVersion >= 1 ? input.readInt32() : -1,
      stateBatches: readStateBatches(input),
    };
    input.readTaggedFields();
    return partition;
  });
}

export function encodeShareStateWriteResponse(response: KafkaShareStateWriteResponse): Uint8Array {
  return encodePartitionResults(response.results);
}

export function decodeShareStateWriteResponse(body: Uint8Array): KafkaShareStateWriteResponse {
  return { results: decodePartitionResults(body) };
}

export function encodeShareStateDeleteRequest(request: KafkaShareStateDeleteRequest): Uint8Array {
  return encodeRequest(request.groupId, request.topics, (partition, output) => {
    output.writeInt32(partition.partition).writeTaggedFields();
  });
}

export function decodeShareStateDeleteRequest(body: Uint8Array): KafkaShareStateDeleteRequest {
  return decodeRequest(body, (input) => {
    const partition = { partition: input.readInt32() };
    input.readTaggedFields();
    return partition;
  });
}

export function encodeShareStateDeleteResponse(response: KafkaShareStateDeleteResponse): Uint8Array {
  return encodePartitionResults(response.results);
}

export function decodeShareStateDeleteResponse(body: Uint8Array): KafkaShareStateDeleteResponse {
  return { results: decodePartitionResults(body) };
}

function encodeRequest<Partition>(
  groupId: string,
  topics: readonly KafkaShareStateTopic<Partition>[],
  writePartition: (partition: Partition, output: KafkaEncoder) => void,
): Uint8Array {
  const encoder = new KafkaEncoder().writeCompactString(groupId)
    .writeCompactArray(topics, (topic, output) => {
      output.writeRawBytes(encodeKafkaUuid(topic.topicId, 'Kafka share state topic ID'))
        .writeCompactArray(topic.partitions, writePartition)
        .writeTaggedFields();
    }).writeTaggedFields();
  return encoder.toUint8Array();
}

function decodeRequest<Partition>(
  body: Uint8Array,
  readPartition: (input: KafkaDecoder) => Partition,
): KafkaShareStateRequest<Partition> {
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readCompactString();
  const topics = readRequiredArray(decoder.readCompactArray((input) => {
    const topicId = decodeKafkaUuid(input.readRawBytesView(16), 'Kafka share state topic ID');
    const partitions = readRequiredArray(input.readCompactArray(readPartition), 'share state partitions');
    input.readTaggedFields();
    return { topicId, partitions };
  }), 'share state topics');
  decoder.readTaggedFields();
  decoder.expectEnd('share state request');
  return { groupId, topics };
}

interface KafkaShareStateRequest<Partition> {
  readonly groupId: string;
  readonly topics: readonly KafkaShareStateTopic<Partition>[];
}

function encodePartitionResults(
  results: readonly KafkaShareStateTopicResult<KafkaShareStatePartitionResult>[],
): Uint8Array {
  return new KafkaEncoder().writeCompactArray(results, (topic, topicOutput) => {
    topicOutput.writeRawBytes(encodeKafkaUuid(topic.topicId, 'Kafka share state topic ID'))
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partition)
          .writeInt16(partition.errorCode)
          .writeCompactNullableString(partition.errorMessage)
          .writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeTaggedFields().toUint8Array();
}

function decodePartitionResults(
  body: Uint8Array,
): KafkaShareStateTopicResult<KafkaShareStatePartitionResult>[] {
  const decoder = new KafkaDecoder(body);
  const results = readRequiredArray(decoder.readCompactArray((input) => {
    const topicId = decodeKafkaUuid(input.readRawBytesView(16), 'Kafka share state topic ID');
    const partitions = readRequiredArray(input.readCompactArray((partitionInput) => {
      const result = {
        partition: partitionInput.readInt32(),
        errorCode: partitionInput.readInt16(),
        errorMessage: partitionInput.readCompactNullableString(),
      };
      partitionInput.readTaggedFields();
      return result;
    }), 'share state partition results');
    input.readTaggedFields();
    return { topicId, partitions };
  }), 'share state results');
  decoder.readTaggedFields();
  decoder.expectEnd('share state response');
  return results;
}

function writeStateBatch(batch: KafkaShareStateRpcBatch, output: KafkaEncoder): void {
  if (batch.firstOffset < 0n || batch.lastOffset < batch.firstOffset ||
    (batch.deliveryState !== 0 && batch.deliveryState !== 2 && batch.deliveryState !== 3 && batch.deliveryState !== 4) ||
    !Number.isInteger(batch.deliveryCount) || batch.deliveryCount < 0 || batch.deliveryCount > 0x7fff) {
    throw new KafkaProtocolError('Kafka share state batch contains invalid values');
  }
  output.writeInt64(batch.firstOffset)
    .writeInt64(batch.lastOffset)
    .writeInt8(batch.deliveryState)
    .writeInt16(batch.deliveryCount)
    .writeTaggedFields();
}

function readStateBatches(input: KafkaDecoder): KafkaShareStateRpcBatch[] {
  const batches = input.readCompactArray((batchInput) => {
    const batch = {
      firstOffset: batchInput.readInt64(),
      lastOffset: batchInput.readInt64(),
      deliveryState: batchInput.readInt8(),
      deliveryCount: batchInput.readInt16(),
    };
    batchInput.readTaggedFields();
    if (batch.firstOffset < 0n || batch.lastOffset < batch.firstOffset ||
      (batch.deliveryState !== 0 && batch.deliveryState !== 2 && batch.deliveryState !== 3 && batch.deliveryState !== 4) ||
      batch.deliveryCount < 0) {
      throw new KafkaProtocolError('Kafka share state batch contains invalid values');
    }
    return batch as KafkaShareStateRpcBatch;
  });
  return readRequiredArray(batches, 'share state batches');
}

function readRequiredArray<Value>(value: Value[] | null, label: string): Value[] {
  if (value === null) {
    throw new KafkaProtocolError('Kafka ' + label + ' cannot be null');
  }
  return value;
}

function assertWriteStateVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 1) {
    throw new KafkaProtocolError('WriteShareGroupState API version ' + apiVersion + ' is not supported');
  }
}

function assertReadShareGroupStateSummaryVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) ||
    apiVersion < readShareGroupStateSummaryMinVersion ||
    apiVersion > readShareGroupStateSummaryMaxVersion) {
    throw new KafkaProtocolError(`ReadShareGroupStateSummary API version ${apiVersion} is not supported`);
  }
}
