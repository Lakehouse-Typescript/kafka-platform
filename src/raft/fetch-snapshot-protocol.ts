import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';

export const fetchSnapshotApiKey = 59;
export const fetchSnapshotMinVersion = 0;
export const fetchSnapshotMaxVersion = 1;
export const snapshotNotFoundErrorCode = 98;
export const positionOutOfRangeErrorCode = 99;

export interface KafkaFetchSnapshotId {
  readonly endOffset: bigint;
  readonly epoch: number;
}

export interface KafkaFetchSnapshotPartitionRequest {
  readonly partitionIndex: number;
  readonly currentLeaderEpoch: number;
  readonly snapshotId: KafkaFetchSnapshotId;
  readonly position: bigint;
  readonly replicaDirectoryId?: string;
}

export interface KafkaFetchSnapshotTopicRequest {
  readonly name: string;
  readonly partitions: readonly KafkaFetchSnapshotPartitionRequest[];
}

export interface KafkaFetchSnapshotRequest {
  readonly clusterId: string | null;
  readonly replicaId: number;
  readonly maxBytes: number;
  readonly topics: readonly KafkaFetchSnapshotTopicRequest[];
}

export interface KafkaFetchSnapshotNodeEndpoint {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaFetchSnapshotPartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly snapshotId: KafkaFetchSnapshotId;
  readonly currentLeaderId: number;
  readonly currentLeaderEpoch: number;
  readonly size: bigint;
  readonly position: bigint;
  readonly records: Uint8Array | null;
}

export interface KafkaFetchSnapshotTopicResponse {
  readonly name: string;
  readonly partitions: readonly KafkaFetchSnapshotPartitionResponse[];
}

export interface KafkaFetchSnapshotResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly topics: readonly KafkaFetchSnapshotTopicResponse[];
  readonly nodeEndpoints?: readonly KafkaFetchSnapshotNodeEndpoint[];
}

export function encodeFetchSnapshotRequest(
  apiVersion: number,
  request: KafkaFetchSnapshotRequest,
): Uint8Array {
  assertVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(request.replicaId)
    .writeInt32(request.maxBytes)
    .writeCompactArray(request.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name)
        .writeCompactArray(topic.partitions, (partition, output) => {
          const partitionTags = new Map<number, Uint8Array>();
          if (apiVersion >= 1 && partition.replicaDirectoryId !== undefined) {
            partitionTags.set(0, uuidBytes(partition.replicaDirectoryId, 'Kafka replica directory ID'));
          }
          output.writeInt32(partition.partitionIndex)
            .writeInt32(partition.currentLeaderEpoch)
            .writeInt64(partition.snapshotId.endOffset)
            .writeInt32(partition.snapshotId.epoch)
            .writeTaggedFields()
            .writeInt64(partition.position)
            .writeTaggedFields(partitionTags);
        })
        .writeTaggedFields();
    });
  const tags = new Map<number, Uint8Array>();
  if (request.clusterId !== null) {
    tags.set(0, new KafkaEncoder().writeCompactNullableString(request.clusterId).toUint8Array());
  }
  encoder.writeTaggedFields(tags);
  return encoder.toUint8Array();
}

export function decodeFetchSnapshotRequest(
  apiVersion: number,
  bytes: Uint8Array,
): KafkaFetchSnapshotRequest {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(bytes);
  const replicaId = decoder.readInt32();
  const maxBytes = decoder.readInt32();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const currentLeaderEpoch = partitionInput.readInt32();
      const snapshotId = {
        endOffset: partitionInput.readInt64(),
        epoch: partitionInput.readInt32(),
      };
      partitionInput.readTaggedFields();
      const position = partitionInput.readInt64();
      const tags = partitionInput.readTaggedFields();
      const replicaDirectoryIdTag = tags.get(0);
      return {
        partitionIndex,
        currentLeaderEpoch,
        snapshotId,
        position,
        ...(apiVersion >= 1 && replicaDirectoryIdTag !== undefined
          ? { replicaDirectoryId: decodeUuid(replicaDirectoryIdTag, 'Kafka replica directory ID') }
          : {}),
      };
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  const tags = decoder.readTaggedFields();
  decoder.expectEnd('FetchSnapshot request');
  const clusterIdTag = tags.get(0);
  let clusterId: string | null = null;
  if (clusterIdTag !== undefined) {
    const clusterIdDecoder = new KafkaDecoder(clusterIdTag);
    clusterId = clusterIdDecoder.readCompactNullableString();
    clusterIdDecoder.expectEnd('FetchSnapshot cluster ID tag');
  }
  return { clusterId, replicaId, maxBytes, topics };
}

export function encodeFetchSnapshotResponse(
  apiVersion: number,
  response: KafkaFetchSnapshotResponse,
): Uint8Array {
  assertVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactArray(response.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name)
        .writeCompactArray(topic.partitions, (partition, output) => {
          const tags = new Map<number, Uint8Array>();
          tags.set(0, new KafkaEncoder()
            .writeInt32(partition.currentLeaderId)
            .writeInt32(partition.currentLeaderEpoch)
            .writeTaggedFields()
            .toUint8Array());
          output.writeInt32(partition.partitionIndex)
            .writeInt16(partition.errorCode)
            .writeInt64(partition.snapshotId.endOffset)
            .writeInt32(partition.snapshotId.epoch)
            .writeTaggedFields()
            .writeInt64(partition.size)
            .writeInt64(partition.position)
            .writeCompactNullableBytes(partition.records)
            .writeTaggedFields(tags);
        })
        .writeTaggedFields();
    });
  const tags = new Map<number, Uint8Array>();
  if (apiVersion >= 1 && response.nodeEndpoints !== undefined) {
    tags.set(0, new KafkaEncoder()
      .writeCompactArray(response.nodeEndpoints, (endpoint, output) => {
        output.writeInt32(endpoint.nodeId)
          .writeCompactString(endpoint.host)
          .writeUInt16(endpoint.port)
          .writeTaggedFields();
      })
      .toUint8Array());
  }
  encoder.writeTaggedFields(tags);
  return encoder.toUint8Array();
}

export function decodeFetchSnapshotResponse(
  apiVersion: number,
  bytes: Uint8Array,
): KafkaFetchSnapshotResponse {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(bytes);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const partitionErrorCode = partitionInput.readInt16();
      const snapshotId = {
        endOffset: partitionInput.readInt64(),
        epoch: partitionInput.readInt32(),
      };
      partitionInput.readTaggedFields();
      const size = partitionInput.readInt64();
      const position = partitionInput.readInt64();
      const records = partitionInput.readCompactNullableBytes();
      const tags = partitionInput.readTaggedFields();
      const leaderTag = tags.get(0);
      const currentLeader = leaderTag === undefined
        ? { leaderId: -1, leaderEpoch: -1 }
        : decodeCurrentLeader(leaderTag);
      return {
        partitionIndex,
        errorCode: partitionErrorCode,
        snapshotId,
        currentLeaderId: currentLeader.leaderId,
        currentLeaderEpoch: currentLeader.leaderEpoch,
        size,
        position,
        records,
      };
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  const tags = decoder.readTaggedFields();
  decoder.expectEnd('FetchSnapshot response');
  const nodeEndpointsTag = tags.get(0);
  const nodeEndpoints = apiVersion >= 1 && nodeEndpointsTag !== undefined
    ? decodeNodeEndpoints(nodeEndpointsTag)
    : undefined;
  return {
    throttleTimeMs,
    errorCode,
    topics,
    ...(nodeEndpoints === undefined ? {} : { nodeEndpoints }),
  };
}

function decodeCurrentLeader(bytes: Uint8Array): { readonly leaderId: number; readonly leaderEpoch: number } {
  const decoder = new KafkaDecoder(bytes);
  const leaderId = decoder.readInt32();
  const leaderEpoch = decoder.readInt32();
  decoder.readTaggedFields();
  decoder.expectEnd('FetchSnapshot current leader tag');
  return { leaderId, leaderEpoch };
}

function decodeNodeEndpoints(bytes: Uint8Array): readonly KafkaFetchSnapshotNodeEndpoint[] {
  const decoder = new KafkaDecoder(bytes);
  const endpoints = decoder.readCompactArray((input) => {
    const nodeId = input.readInt32();
    const host = input.readCompactString();
    const port = input.readUInt16();
    input.readTaggedFields();
    return { nodeId, host, port };
  });
  decoder.expectEnd('FetchSnapshot node endpoints tag');
  return endpoints;
}

function uuidBytes(value: string, label: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError(`${label} must be a 16-byte base64url UUID`);
  }
  return bytes;
}

function decodeUuid(bytes: Uint8Array, label: string): string {
  if (bytes.byteLength !== 16) {
    throw new KafkaProtocolError(`${label} must be a 16-byte UUID`);
  }
  return Buffer.from(bytes).toString('base64url');
}

function assertVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < fetchSnapshotMinVersion || apiVersion > fetchSnapshotMaxVersion) {
    throw new KafkaProtocolError(`FetchSnapshot API version ${apiVersion} is not supported`);
  }
}
