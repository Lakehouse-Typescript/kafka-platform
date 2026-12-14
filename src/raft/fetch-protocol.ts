import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';

export const raftFetchApiKey = 1;
export const raftFetchApiVersion = 12;
export const metadataTopicId = 'AAAAAAAAAAAAAAAAAAAAAQ';

export interface KafkaRaftFetchPartitionRequest {
  readonly partitionIndex: number;
  readonly currentLeaderEpoch: number;
  readonly fetchOffset: bigint;
  readonly lastFetchedEpoch: number;
  readonly logStartOffset: bigint;
  readonly maxBytes: number;
  readonly replicaDirectoryId?: string;
  readonly highWatermark?: bigint;
}

export interface KafkaRaftFetchTopicRequest {
  readonly name: string;
  readonly partitions: readonly KafkaRaftFetchPartitionRequest[];
}

export interface KafkaRaftFetchRequest {
  readonly clusterId: string | null;
  readonly replicaId: number;
  readonly maxWaitMs: number;
  readonly minBytes: number;
  readonly maxBytes: number;
  readonly isolationLevel: number;
  readonly sessionId: number;
  readonly sessionEpoch: number;
  readonly topics: readonly KafkaRaftFetchTopicRequest[];
}

export interface KafkaRaftFetchPartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly highWatermark: bigint;
  readonly lastStableOffset: bigint;
  readonly logStartOffset: bigint;
  readonly currentLeaderId: number;
  readonly currentLeaderEpoch: number;
  readonly preferredReadReplica: number;
  readonly records: Uint8Array | null;
  readonly divergingEpoch?: { readonly epoch: number; readonly endOffset: bigint };
  readonly snapshotId?: { readonly endOffset: bigint; readonly epoch: number };
}

export interface KafkaRaftFetchTopicResponse {
  readonly name: string;
  readonly partitions: readonly KafkaRaftFetchPartitionResponse[];
}

export interface KafkaRaftFetchResponse {
  readonly errorCode: number;
  readonly sessionId: number;
  readonly topics: readonly KafkaRaftFetchTopicResponse[];
}

export function encodeRaftFetchRequestV12(request: KafkaRaftFetchRequest): Uint8Array {
  const encoder = new KafkaEncoder()
    .writeInt32(request.replicaId)
    .writeInt32(request.maxWaitMs)
    .writeInt32(request.minBytes)
    .writeInt32(request.maxBytes)
    .writeInt8(request.isolationLevel)
    .writeInt32(request.sessionId)
    .writeInt32(request.sessionEpoch)
    .writeCompactArray(request.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, output) => {
        output.writeInt32(partition.partitionIndex)
          .writeInt32(partition.currentLeaderEpoch)
          .writeInt64(partition.fetchOffset)
          .writeInt32(partition.lastFetchedEpoch)
          .writeInt64(partition.logStartOffset)
          .writeInt32(partition.maxBytes)
          .writeTaggedFields();
      }).writeTaggedFields();
    })
    .writeCompactArray([], () => undefined)
    .writeCompactString('');
  const taggedFields = new Map<number, Uint8Array>();
  if (request.clusterId !== null) {
    taggedFields.set(0, new KafkaEncoder().writeCompactNullableString(request.clusterId).toUint8Array());
  }
  encoder.writeTaggedFields(taggedFields);
  return encoder.toUint8Array();
}

export function decodeRaftFetchRequestV12(bytes: Uint8Array): KafkaRaftFetchRequest {
  const decoder = new KafkaDecoder(bytes);
  const replicaId = decoder.readInt32();
  const maxWaitMs = decoder.readInt32();
  const minBytes = decoder.readInt32();
  const maxBytes = decoder.readInt32();
  const isolationLevel = decoder.readInt8();
  const sessionId = decoder.readInt32();
  const sessionEpoch = decoder.readInt32();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const currentLeaderEpoch = partitionInput.readInt32();
      const fetchOffset = partitionInput.readInt64();
      const lastFetchedEpoch = partitionInput.readInt32();
      const logStartOffset = partitionInput.readInt64();
      const partitionMaxBytes = partitionInput.readInt32();
      partitionInput.readTaggedFields();
      return {
        partitionIndex,
        currentLeaderEpoch,
        fetchOffset,
        lastFetchedEpoch,
        logStartOffset,
        maxBytes: partitionMaxBytes,
      };
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  decoder.readCompactArray((forgottenTopicInput) => {
    const name = forgottenTopicInput.readCompactString();
    const partitions = forgottenTopicInput.readCompactArray((partitionInput) => partitionInput.readInt32());
    forgottenTopicInput.readTaggedFields();
    return { name, partitions };
  });
  decoder.readCompactString();
  const taggedFields = decoder.readTaggedFields();
  decoder.expectEnd('Fetch v12 request');
  let clusterId: string | null = null;
  const clusterIdField = taggedFields.get(0);
  if (clusterIdField) {
    const clusterIdDecoder = new KafkaDecoder(clusterIdField);
    clusterId = clusterIdDecoder.readCompactNullableString();
    clusterIdDecoder.expectEnd('Fetch cluster ID tagged field');
  }
  return {
    clusterId,
    replicaId,
    maxWaitMs,
    minBytes,
    maxBytes,
    isolationLevel,
    sessionId,
    sessionEpoch,
    topics,
  };
}

export function encodeRaftFetchResponseV12(response: KafkaRaftFetchResponse): Uint8Array {
  const encoder = new KafkaEncoder()
    .writeInt32(0)
    .writeInt16(response.errorCode)
    .writeInt32(response.sessionId)
    .writeCompactArray(response.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, output) => {
        const partitionTags = new Map<number, Uint8Array>();
        if (partition.divergingEpoch) {
          partitionTags.set(0, new KafkaEncoder()
            .writeInt32(partition.divergingEpoch.epoch)
            .writeInt64(partition.divergingEpoch.endOffset)
            .writeTaggedFields()
            .toUint8Array());
        }
        if (partition.currentLeaderId >= 0 && partition.currentLeaderEpoch >= 0) {
          partitionTags.set(1, new KafkaEncoder()
            .writeInt32(partition.currentLeaderId)
            .writeInt32(partition.currentLeaderEpoch)
            .writeTaggedFields()
            .toUint8Array());
        }
        if (partition.snapshotId !== undefined) {
          partitionTags.set(2, new KafkaEncoder()
            .writeInt64(partition.snapshotId.endOffset)
            .writeInt32(partition.snapshotId.epoch)
            .writeTaggedFields()
            .toUint8Array());
        }
        output.writeInt32(partition.partitionIndex)
          .writeInt16(partition.errorCode)
          .writeInt64(partition.highWatermark)
          .writeInt64(partition.lastStableOffset)
          .writeInt64(partition.logStartOffset)
          .writeCompactNullableArray(null, () => undefined)
          .writeInt32(partition.preferredReadReplica)
          .writeNullableBytes(partition.records)
          .writeTaggedFields(partitionTags);
      }).writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeRaftFetchResponseV12(bytes: Uint8Array): KafkaRaftFetchResponse {
  const decoder = new KafkaDecoder(bytes);
  decoder.readInt32();
  const errorCode = decoder.readInt16();
  const sessionId = decoder.readInt32();
  const topics = decoder.readCompactArray((topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const partitionError = partitionInput.readInt16();
      const highWatermark = partitionInput.readInt64();
      const lastStableOffset = partitionInput.readInt64();
      const logStartOffset = partitionInput.readInt64();
      partitionInput.readCompactArray((abortedInput) => ({
        producerId: abortedInput.readInt64(),
        firstOffset: abortedInput.readInt64(),
      }), true);
      const preferredReadReplica = partitionInput.readInt32();
      const records = partitionInput.readNullableBytes();
      const taggedFields = partitionInput.readTaggedFields();
      const divergenceField = taggedFields.get(0);
      const leaderField = taggedFields.get(1);
      const snapshotField = taggedFields.get(2);
      const divergingEpoch = divergenceField
        ? decodeDivergingEpoch(divergenceField)
        : undefined;
      const currentLeader = leaderField
        ? decodeCurrentLeader(leaderField)
        : undefined;
      const snapshotId = snapshotField
        ? decodeSnapshotId(snapshotField)
        : undefined;
      return {
        partitionIndex,
        errorCode: partitionError,
        highWatermark,
        lastStableOffset,
        logStartOffset,
        preferredReadReplica,
        records,
        currentLeaderId: currentLeader?.leaderId ?? -1,
        currentLeaderEpoch: currentLeader?.leaderEpoch ?? -1,
        ...(divergingEpoch === undefined ? {} : { divergingEpoch }),
        ...(snapshotId === undefined ? {} : { snapshotId }),
      };
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('Fetch v12 response');
  return { errorCode, sessionId, topics };
}

function decodeDivergingEpoch(bytes: Uint8Array): { readonly epoch: number; readonly endOffset: bigint } {
  const decoder = new KafkaDecoder(bytes);
  const epoch = decoder.readInt32();
  const endOffset = decoder.readInt64();
  decoder.readTaggedFields();
  decoder.expectEnd('Fetch diverging epoch tag');
  return { epoch, endOffset };
}

function decodeCurrentLeader(bytes: Uint8Array): { readonly leaderId: number; readonly leaderEpoch: number } {
  const decoder = new KafkaDecoder(bytes);
  const leaderId = decoder.readInt32();
  const leaderEpoch = decoder.readInt32();
  decoder.readTaggedFields();
  decoder.expectEnd('Fetch current leader tag');
  return { leaderId, leaderEpoch };
}

function decodeSnapshotId(bytes: Uint8Array): { readonly endOffset: bigint; readonly epoch: number } {
  const decoder = new KafkaDecoder(bytes);
  const endOffset = decoder.readInt64();
  const epoch = decoder.readInt32();
  decoder.readTaggedFields();
  decoder.expectEnd('Fetch snapshot ID tag');
  return { endOffset, epoch };
}
