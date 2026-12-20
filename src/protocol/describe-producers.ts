import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeProducersApiKey = 61;
export const describeProducersApiMinVersion = 0;
export const describeProducersApiMaxVersion = 0;

export interface KafkaDescribeProducersRequestTopic {
  readonly name: string;
  readonly partitionIndexes: readonly number[];
}

export interface KafkaDescribeProducersRequest {
  readonly topics: readonly KafkaDescribeProducersRequestTopic[];
}

export interface KafkaDescribedProducer {
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly lastSequence: number;
  readonly lastTimestamp: bigint;
  readonly coordinatorEpoch: number;
  readonly currentTxnStartOffset: bigint;
}

export interface KafkaDescribeProducersPartition {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage?: string | null;
  readonly activeProducers: readonly KafkaDescribedProducer[];
}

export interface KafkaDescribeProducersTopic {
  readonly name: string;
  readonly partitions: readonly KafkaDescribeProducersPartition[];
}

export interface KafkaDescribeProducersResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaDescribeProducersTopic[];
}

function assertVersion(apiVersion: number): void {
  if (apiVersion !== 0) {
    throw new KafkaProtocolError(`DescribeProducers API version ${apiVersion} is not supported`);
  }
}

export function encodeDescribeProducersRequest(
  apiVersion: number,
  request: KafkaDescribeProducersRequest,
): Uint8Array {
  assertVersion(apiVersion);
  const encoder = new KafkaEncoder();
  encoder.writeCompactArray(request.topics, (topic, output) => {
    output.writeCompactString(topic.name)
      .writeCompactArray(topic.partitionIndexes, (partitionIndex, nested) => {
        nested.writeInt32(partitionIndex);
      })
      .writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeDescribeProducersRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeProducersRequest {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const topics = decoder.readCompactArray((input) => {
    const name = input.readCompactString();
    const partitionIndexes = input.readCompactArray((nested) => nested.readInt32(), true);
    input.readTaggedFields();
    if (partitionIndexes === null) {
      throw new KafkaProtocolError('DescribeProducers request has a null partition list');
    }
    return { name, partitionIndexes };
  }, true);
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeProducers request');
  if (topics === null) {
    throw new KafkaProtocolError('DescribeProducers request has a null topic list');
  }
  return { topics };
}

export function encodeDescribeProducersResponse(
  apiVersion: number,
  response: KafkaDescribeProducersResponse,
): Uint8Array {
  assertVersion(apiVersion);
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  encoder.writeCompactArray(response.topics, (topic, output) => {
    output.writeCompactString(topic.name)
      .writeCompactArray(topic.partitions, (partition, nested) => {
        nested.writeInt32(partition.partitionIndex)
          .writeInt16(partition.errorCode)
          .writeCompactNullableString(partition.errorMessage ?? null)
          .writeCompactArray(partition.activeProducers, (producer, producerOutput) => {
            producerOutput.writeInt64(producer.producerId)
              .writeInt32(producer.producerEpoch)
              .writeInt32(producer.lastSequence)
              .writeInt64(producer.lastTimestamp)
              .writeInt32(producer.coordinatorEpoch)
              .writeInt64(producer.currentTxnStartOffset)
              .writeTaggedFields();
          })
          .writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeDescribeProducersResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeProducersResponse {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readCompactArray((input) => {
    const name = input.readCompactString();
    const partitions = input.readCompactArray((nested) => {
      const partitionIndex = nested.readInt32();
      const errorCode = nested.readInt16();
      const errorMessage = nested.readCompactNullableString();
      const activeProducers = nested.readCompactArray((producerInput) => {
        const producer = {
          producerId: producerInput.readInt64(),
          producerEpoch: producerInput.readInt32(),
          lastSequence: producerInput.readInt32(),
          lastTimestamp: producerInput.readInt64(),
          coordinatorEpoch: producerInput.readInt32(),
          currentTxnStartOffset: producerInput.readInt64(),
        };
        producerInput.readTaggedFields();
        return producer;
      }, true);
      nested.readTaggedFields();
      if (activeProducers === null) {
        throw new KafkaProtocolError('DescribeProducers response has a null producer list');
      }
      return { partitionIndex, errorCode, errorMessage, activeProducers };
    }, true);
    input.readTaggedFields();
    if (partitions === null) {
      throw new KafkaProtocolError('DescribeProducers response has a null partition list');
    }
    return { name, partitions };
  }, true);
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeProducers response');
  if (throttleTimeMs < 0 || topics === null) {
    throw new KafkaProtocolError('DescribeProducers response has invalid throttle time or topic list');
  }
  return { throttleTimeMs, topics };
}
