import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const offsetDeleteApiKey = 47;
export const offsetDeleteApiVersion = 0;

export interface KafkaOffsetDeleteRequestTopic {
  readonly name: string;
  readonly partitions: readonly number[];
}

export interface KafkaOffsetDeleteRequestOptions {
  readonly groupId: string;
  readonly topics: readonly KafkaOffsetDeleteRequestTopic[];
}

export interface KafkaOffsetDeletePartitionResult {
  readonly partitionIndex: number;
  readonly errorCode: number;
}

export interface KafkaOffsetDeleteTopicResult {
  readonly name: string;
  readonly partitions: readonly KafkaOffsetDeletePartitionResult[];
}

export interface KafkaOffsetDeleteResponse {
  readonly errorCode: number;
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaOffsetDeleteTopicResult[];
}

export function encodeOffsetDeleteRequestV0(options: KafkaOffsetDeleteRequestOptions): Uint8Array {
  const encoder = new KafkaEncoder().writeString(options.groupId);
  encoder.writeArray(options.topics, (topic, output) => {
    output.writeString(topic.name).writeArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition);
    });
  });
  return encoder.toUint8Array();
}

export function decodeOffsetDeleteRequestV0(body: Uint8Array): KafkaOffsetDeleteRequestOptions {
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readString();
  const topics = decoder.readArray((input) => {
    const name = input.readString();
    const partitions = input.readArray((partition) => partition.readInt32(), true);
    if (!partitions) {
      throw new KafkaProtocolError('OffsetDelete request has a null partition list');
    }
    return { name, partitions };
  }, true);
  decoder.expectEnd('OffsetDelete v0 request');
  if (!topics) {
    throw new KafkaProtocolError('OffsetDelete request has a null topic list');
  }
  return { groupId, topics };
}

export function encodeOffsetDeleteResponseV0(response: KafkaOffsetDeleteResponse): Uint8Array {
  const encoder = new KafkaEncoder().writeInt16(response.errorCode).writeInt32(response.throttleTimeMs);
  encoder.writeArray(response.topics, (topic, output) => {
    output.writeString(topic.name).writeArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex).writeInt16(partition.errorCode);
    });
  });
  return encoder.toUint8Array();
}

export function decodeOffsetDeleteResponseV0(body: Uint8Array): KafkaOffsetDeleteResponse {
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readArray((input) => {
    const name = input.readString();
    const partitions = input.readArray((partition) => ({
      partitionIndex: partition.readInt32(),
      errorCode: partition.readInt16(),
    }), true);
    if (!partitions) {
      throw new KafkaProtocolError('OffsetDelete response has a null partition list');
    }
    return { name, partitions };
  }, true);
  decoder.expectEnd('OffsetDelete v0 response');
  if (!topics || throttleTimeMs < 0) {
    throw new KafkaProtocolError('OffsetDelete response contains invalid top-level fields');
  }
  return { errorCode, throttleTimeMs, topics };
}
