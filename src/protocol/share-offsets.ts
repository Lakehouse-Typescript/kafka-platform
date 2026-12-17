import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const describeShareGroupOffsetsApiKey = 90;
export const describeShareGroupOffsetsMinVersion = 0;
export const describeShareGroupOffsetsMaxVersion = 1;
export const alterShareGroupOffsetsApiKey = 91;
export const alterShareGroupOffsetsMinVersion = 0;
export const alterShareGroupOffsetsMaxVersion = 0;
export const deleteShareGroupOffsetsApiKey = 92;
export const deleteShareGroupOffsetsMinVersion = 0;
export const deleteShareGroupOffsetsMaxVersion = 0;

export interface KafkaDescribeShareGroupOffsetsRequestPartition {
  readonly partitionIndex: number;
}

export interface KafkaDescribeShareGroupOffsetsRequestTopic {
  readonly topicName: string;
  readonly partitions: readonly KafkaDescribeShareGroupOffsetsRequestPartition[];
}

export interface KafkaDescribeShareGroupOffsetsRequestGroup {
  readonly groupId: string;
  readonly topics: readonly KafkaDescribeShareGroupOffsetsRequestTopic[] | null;
}

export interface KafkaDescribeShareGroupOffsetsRequest {
  readonly groups: readonly KafkaDescribeShareGroupOffsetsRequestGroup[];
}

export interface KafkaDescribeShareGroupOffsetsResponsePartition {
  readonly partitionIndex: number;
  readonly startOffset: bigint;
  readonly leaderEpoch: number;
  readonly lag?: bigint;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaDescribeShareGroupOffsetsResponseTopic {
  readonly topicName: string;
  readonly topicId: string;
  readonly partitions: readonly KafkaDescribeShareGroupOffsetsResponsePartition[];
}

export interface KafkaDescribeShareGroupOffsetsResponseGroup {
  readonly groupId: string;
  readonly topics: readonly KafkaDescribeShareGroupOffsetsResponseTopic[];
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaDescribeShareGroupOffsetsResponse {
  readonly throttleTimeMs: number;
  readonly groups: readonly KafkaDescribeShareGroupOffsetsResponseGroup[];
}

export interface KafkaAlterShareGroupOffsetsRequestPartition {
  readonly partitionIndex: number;
  readonly startOffset: bigint;
}

export interface KafkaAlterShareGroupOffsetsRequestTopic {
  readonly topicName: string;
  readonly partitions: readonly KafkaAlterShareGroupOffsetsRequestPartition[];
}

export interface KafkaAlterShareGroupOffsetsRequest {
  readonly groupId: string;
  readonly topics: readonly KafkaAlterShareGroupOffsetsRequestTopic[];
}

export interface KafkaAlterShareGroupOffsetsResponsePartition {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaAlterShareGroupOffsetsResponseTopic {
  readonly topicName: string;
  readonly topicId: string;
  readonly partitions: readonly KafkaAlterShareGroupOffsetsResponsePartition[];
}

export interface KafkaAlterShareGroupOffsetsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly responses: readonly KafkaAlterShareGroupOffsetsResponseTopic[];
}

export interface KafkaDeleteShareGroupOffsetsRequestTopic {
  readonly topicName: string;
}

export interface KafkaDeleteShareGroupOffsetsRequest {
  readonly groupId: string;
  readonly topics: readonly KafkaDeleteShareGroupOffsetsRequestTopic[];
}

export interface KafkaDeleteShareGroupOffsetsResponseTopic {
  readonly topicName: string;
  readonly topicId: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaDeleteShareGroupOffsetsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly responses: readonly KafkaDeleteShareGroupOffsetsResponseTopic[];
}

function assertVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < describeShareGroupOffsetsMinVersion ||
    apiVersion > describeShareGroupOffsetsMaxVersion) {
    throw new KafkaProtocolError('DescribeShareGroupOffsets API version ' + apiVersion + ' is not supported');
  }
}

function assertInt32(value: number, label: string): void {
  if (!Number.isSafeInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(label + ' must be an INT32');
  }
}

function assertInt16(value: number, label: string): void {
  if (!Number.isInteger(value) || value < -0x8000 || value > 0x7fff) {
    throw new KafkaProtocolError(label + ' must be an INT16');
  }
}

function assertRequest(request: KafkaDescribeShareGroupOffsetsRequest): void {
  for (const group of request.groups) {
    if (typeof group.groupId !== 'string') {
      throw new KafkaProtocolError('DescribeShareGroupOffsets group ID must be a string');
    }
    for (const topic of group.topics ?? []) {
      if (typeof topic.topicName !== 'string') {
        throw new KafkaProtocolError('DescribeShareGroupOffsets topic name must be a string');
      }
      for (const partition of topic.partitions) {
        assertInt32(partition.partitionIndex, 'DescribeShareGroupOffsets partition index');
      }
    }
  }
}

export function encodeDescribeShareGroupOffsetsRequest(
  apiVersion: number,
  request: KafkaDescribeShareGroupOffsetsRequest,
): Uint8Array {
  assertVersion(apiVersion);
  assertRequest(request);
  return new KafkaEncoder().writeCompactArray(request.groups, (group, output) => {
    output.writeCompactString(group.groupId)
      .writeCompactNullableArray(group.topics, (topic, topicOutput) => {
        topicOutput.writeCompactString(topic.topicName)
          .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
            partitionOutput.writeInt32(partition.partitionIndex);
          })
          .writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeTaggedFields().toUint8Array();
}

export function decodeDescribeShareGroupOffsetsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeShareGroupOffsetsRequest {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const groups = decoder.readCompactArray((input) => {
    const groupId = input.readCompactString();
    const topics = input.readCompactArray((topicInput) => {
      const topicName = topicInput.readCompactString();
      const partitions = topicInput.readCompactArray((partitionInput) => {
        const partitionIndex = partitionInput.readInt32();
        return { partitionIndex };
      });
      topicInput.readTaggedFields();
      return { topicName, partitions };
    }, true);
    input.readTaggedFields();
    return { groupId, topics };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeShareGroupOffsets v' + apiVersion + ' request');
  const request = { groups };
  assertRequest(request);
  return request;
}

export function encodeDescribeShareGroupOffsetsResponse(
  apiVersion: number,
  response: KafkaDescribeShareGroupOffsetsResponse,
): Uint8Array {
  assertVersion(apiVersion);
  assertInt32(response.throttleTimeMs, 'DescribeShareGroupOffsets throttle time');
  return new KafkaEncoder().writeInt32(response.throttleTimeMs)
    .writeCompactArray(response.groups, (group, output) => {
      output.writeCompactString(group.groupId)
        .writeCompactArray(group.topics, (topic, topicOutput) => {
          topicOutput.writeCompactString(topic.topicName)
            .writeRawBytes(encodeKafkaUuid(topic.topicId, 'DescribeShareGroupOffsets topic ID'))
            .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
              assertInt32(partition.partitionIndex, 'DescribeShareGroupOffsets partition index');
              assertInt32(partition.leaderEpoch, 'DescribeShareGroupOffsets leader epoch');
              assertInt16(partition.errorCode, 'DescribeShareGroupOffsets partition error code');
              partitionOutput.writeInt32(partition.partitionIndex)
                .writeInt64(partition.startOffset)
                .writeInt32(partition.leaderEpoch);
              if (apiVersion >= 1) {
                partitionOutput.writeInt64(partition.lag ?? -1n);
              }
              partitionOutput.writeInt16(partition.errorCode)
                .writeCompactNullableString(partition.errorMessage)
                .writeTaggedFields();
            })
            .writeTaggedFields();
        })
        .writeInt16(group.errorCode)
        .writeCompactNullableString(group.errorMessage)
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeDescribeShareGroupOffsetsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeShareGroupOffsetsResponse {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const groups = decoder.readCompactArray((input) => {
    const groupId = input.readCompactString();
    const topics = input.readCompactArray((topicInput) => {
      const topicName = topicInput.readCompactString();
      const topicId = decodeKafkaUuid(topicInput.readRawBytesView(16), 'DescribeShareGroupOffsets topic ID');
      const partitions = topicInput.readCompactArray((partitionInput) => {
        const partitionIndex = partitionInput.readInt32();
        const startOffset = partitionInput.readInt64();
        const leaderEpoch = partitionInput.readInt32();
        const lag = apiVersion >= 1 ? partitionInput.readInt64() : undefined;
        const errorCode = partitionInput.readInt16();
        const errorMessage = partitionInput.readCompactNullableString();
        partitionInput.readTaggedFields();
        return {
          partitionIndex,
          startOffset,
          leaderEpoch,
          ...(lag === undefined ? {} : { lag }),
          errorCode,
          errorMessage,
        };
      });
      topicInput.readTaggedFields();
      return { topicName, topicId, partitions };
    });
    const errorCode = input.readInt16();
    const errorMessage = input.readCompactNullableString();
    input.readTaggedFields();
    return { groupId, topics, errorCode, errorMessage };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeShareGroupOffsets v' + apiVersion + ' response');
  return { throttleTimeMs, groups };
}

function assertShareGroupOffsetAdminVersion(apiVersion: number, apiName: string): void {
  if (!Number.isInteger(apiVersion) || apiVersion !== 0) {
    throw new KafkaProtocolError(apiName + ' API version ' + apiVersion + ' is not supported');
  }
}

function assertInt64(value: bigint, label: string): void {
  if (value < -(1n << 63n) || value > (1n << 63n) - 1n) {
    throw new KafkaProtocolError(label + ' must be an INT64');
  }
}

function assertAlterShareGroupOffsetsRequest(request: KafkaAlterShareGroupOffsetsRequest): void {
  if (typeof request.groupId !== 'string') {
    throw new KafkaProtocolError('AlterShareGroupOffsets group ID must be a string');
  }
  for (const topic of request.topics) {
    if (typeof topic.topicName !== 'string') {
      throw new KafkaProtocolError('AlterShareGroupOffsets topic name must be a string');
    }
    for (const partition of topic.partitions) {
      assertInt32(partition.partitionIndex, 'AlterShareGroupOffsets partition index');
      assertInt64(partition.startOffset, 'AlterShareGroupOffsets start offset');
    }
  }
}

export function encodeAlterShareGroupOffsetsRequest(
  apiVersion: number,
  request: KafkaAlterShareGroupOffsetsRequest,
): Uint8Array {
  assertShareGroupOffsetAdminVersion(apiVersion, 'AlterShareGroupOffsets');
  assertAlterShareGroupOffsetsRequest(request);
  return new KafkaEncoder().writeCompactString(request.groupId)
    .writeCompactArray(request.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.topicName)
        .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
          partitionOutput.writeInt32(partition.partitionIndex)
            .writeInt64(partition.startOffset)
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeAlterShareGroupOffsetsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterShareGroupOffsetsRequest {
  assertShareGroupOffsetAdminVersion(apiVersion, 'AlterShareGroupOffsets');
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readCompactString();
  const topics = decoder.readCompactArray((input) => {
    const topicName = input.readCompactString();
    const partitions = input.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const startOffset = partitionInput.readInt64();
      partitionInput.readTaggedFields();
      return { partitionIndex, startOffset };
    });
    input.readTaggedFields();
    return { topicName, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('AlterShareGroupOffsets v0 request');
  const request = { groupId, topics };
  assertAlterShareGroupOffsetsRequest(request);
  return request;
}

function assertAlterShareGroupOffsetsResponse(response: KafkaAlterShareGroupOffsetsResponse): void {
  assertInt32(response.throttleTimeMs, 'AlterShareGroupOffsets throttle time');
  assertInt16(response.errorCode, 'AlterShareGroupOffsets error code');
  for (const topic of response.responses) {
    if (typeof topic.topicName !== 'string') {
      throw new KafkaProtocolError('AlterShareGroupOffsets response topic name must be a string');
    }
    for (const partition of topic.partitions) {
      assertInt32(partition.partitionIndex, 'AlterShareGroupOffsets response partition index');
      assertInt16(partition.errorCode, 'AlterShareGroupOffsets response partition error code');
    }
  }
}

export function encodeAlterShareGroupOffsetsResponse(
  apiVersion: number,
  response: KafkaAlterShareGroupOffsetsResponse,
): Uint8Array {
  assertShareGroupOffsetAdminVersion(apiVersion, 'AlterShareGroupOffsets');
  assertAlterShareGroupOffsetsResponse(response);
  return new KafkaEncoder().writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactArray(response.responses, (topic, output) => {
      output.writeCompactString(topic.topicName)
        .writeRawBytes(encodeKafkaUuid(topic.topicId, 'AlterShareGroupOffsets topic ID'))
        .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
          partitionOutput.writeInt32(partition.partitionIndex)
            .writeInt16(partition.errorCode)
            .writeCompactNullableString(partition.errorMessage)
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeAlterShareGroupOffsetsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterShareGroupOffsetsResponse {
  assertShareGroupOffsetAdminVersion(apiVersion, 'AlterShareGroupOffsets');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const responses = decoder.readCompactArray((input) => {
    const topicName = input.readCompactString();
    const topicId = decodeKafkaUuid(input.readRawBytesView(16), 'AlterShareGroupOffsets topic ID');
    const partitions = input.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const partitionErrorCode = partitionInput.readInt16();
      const partitionErrorMessage = partitionInput.readCompactNullableString();
      partitionInput.readTaggedFields();
      return { partitionIndex, errorCode: partitionErrorCode, errorMessage: partitionErrorMessage };
    });
    input.readTaggedFields();
    return { topicName, topicId, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('AlterShareGroupOffsets v0 response');
  const response = { throttleTimeMs, errorCode, errorMessage, responses };
  assertAlterShareGroupOffsetsResponse(response);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('AlterShareGroupOffsets response contains invalid throttle time');
  }
  return response;
}

function assertDeleteShareGroupOffsetsRequest(request: KafkaDeleteShareGroupOffsetsRequest): void {
  if (typeof request.groupId !== 'string') {
    throw new KafkaProtocolError('DeleteShareGroupOffsets group ID must be a string');
  }
  for (const topic of request.topics) {
    if (typeof topic.topicName !== 'string') {
      throw new KafkaProtocolError('DeleteShareGroupOffsets topic name must be a string');
    }
  }
}

export function encodeDeleteShareGroupOffsetsRequest(
  apiVersion: number,
  request: KafkaDeleteShareGroupOffsetsRequest,
): Uint8Array {
  assertShareGroupOffsetAdminVersion(apiVersion, 'DeleteShareGroupOffsets');
  assertDeleteShareGroupOffsetsRequest(request);
  return new KafkaEncoder().writeCompactString(request.groupId)
    .writeCompactArray(request.topics, (topic, output) => {
      output.writeCompactString(topic.topicName).writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeDeleteShareGroupOffsetsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaDeleteShareGroupOffsetsRequest {
  assertShareGroupOffsetAdminVersion(apiVersion, 'DeleteShareGroupOffsets');
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readCompactString();
  const topics = decoder.readCompactArray((input) => {
    const topicName = input.readCompactString();
    input.readTaggedFields();
    return { topicName };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('DeleteShareGroupOffsets v0 request');
  const request = { groupId, topics };
  assertDeleteShareGroupOffsetsRequest(request);
  return request;
}

function assertDeleteShareGroupOffsetsResponse(response: KafkaDeleteShareGroupOffsetsResponse): void {
  assertInt32(response.throttleTimeMs, 'DeleteShareGroupOffsets throttle time');
  assertInt16(response.errorCode, 'DeleteShareGroupOffsets error code');
  for (const topic of response.responses) {
    if (typeof topic.topicName !== 'string') {
      throw new KafkaProtocolError('DeleteShareGroupOffsets response topic name must be a string');
    }
    assertInt16(topic.errorCode, 'DeleteShareGroupOffsets response topic error code');
  }
}

export function encodeDeleteShareGroupOffsetsResponse(
  apiVersion: number,
  response: KafkaDeleteShareGroupOffsetsResponse,
): Uint8Array {
  assertShareGroupOffsetAdminVersion(apiVersion, 'DeleteShareGroupOffsets');
  assertDeleteShareGroupOffsetsResponse(response);
  return new KafkaEncoder().writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactArray(response.responses, (topic, output) => {
      output.writeCompactString(topic.topicName)
        .writeRawBytes(encodeKafkaUuid(topic.topicId, 'DeleteShareGroupOffsets topic ID'))
        .writeInt16(topic.errorCode)
        .writeCompactNullableString(topic.errorMessage)
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeDeleteShareGroupOffsetsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDeleteShareGroupOffsetsResponse {
  assertShareGroupOffsetAdminVersion(apiVersion, 'DeleteShareGroupOffsets');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const responses = decoder.readCompactArray((input) => {
    const topicName = input.readCompactString();
    const topicId = decodeKafkaUuid(input.readRawBytesView(16), 'DeleteShareGroupOffsets topic ID');
    const topicErrorCode = input.readInt16();
    const topicErrorMessage = input.readCompactNullableString();
    input.readTaggedFields();
    return { topicName, topicId, errorCode: topicErrorCode, errorMessage: topicErrorMessage };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('DeleteShareGroupOffsets v0 response');
  const response = { throttleTimeMs, errorCode, errorMessage, responses };
  assertDeleteShareGroupOffsetsResponse(response);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('DeleteShareGroupOffsets response contains invalid throttle time');
  }
  return response;
}
