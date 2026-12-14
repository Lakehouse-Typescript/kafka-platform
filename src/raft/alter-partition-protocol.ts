import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';

export const alterPartitionApiKey = 56;

export interface KafkaAlterPartitionBrokerState {
  readonly brokerId: number;
  readonly brokerEpoch: bigint;
}

export interface KafkaAlterPartitionRequest {
  readonly brokerId: number;
  readonly brokerEpoch: bigint;
  readonly topics: readonly {
    readonly topicId: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly leaderEpoch: number;
      readonly newIsr: readonly number[];
      readonly newIsrWithEpochs?: readonly KafkaAlterPartitionBrokerState[];
      readonly leaderRecoveryState: number;
      readonly partitionEpoch: number;
    }[];
  }[];
}

export interface KafkaAlterPartitionPartitionResponse {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly isr: readonly number[];
  readonly leaderRecoveryState: number;
  readonly partitionEpoch: number;
}

export interface KafkaAlterPartitionResponse {
  readonly throttleTimeMs?: number;
  readonly errorCode?: number;
  readonly topics: readonly {
    readonly topicId: string;
    readonly partitions: readonly KafkaAlterPartitionPartitionResponse[];
  }[];
}

function uuidBytes(value: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError('Kafka AlterPartition topic ID must be a 16-byte base64url UUID');
  }
  return bytes;
}

function readUuid(decoder: KafkaDecoder): string {
  return Buffer.from(decoder.readRawBytes(16)).toString('base64url');
}

export function encodeAlterPartitionRequestV2(request: KafkaAlterPartitionRequest): Uint8Array {
  return encodeAlterPartitionRequest(2, request);
}

export function encodeAlterPartitionRequestV3(request: KafkaAlterPartitionRequest): Uint8Array {
  return encodeAlterPartitionRequest(3, request);
}

function encodeAlterPartitionRequest(
  apiVersion: 2 | 3,
  request: KafkaAlterPartitionRequest,
): Uint8Array {
  if (apiVersion === 3 && request.topics.some(({ partitions }) => partitions.some(({ newIsr, newIsrWithEpochs }) =>
    newIsrWithEpochs === undefined || newIsrWithEpochs.length !== newIsr.length ||
    newIsrWithEpochs.some(({ brokerId }, index) => brokerId !== newIsr[index])))) {
    throw new KafkaProtocolError('AlterPartition v3 requires broker epochs for every ISR member in order');
  }
  const encoder = new KafkaEncoder()
    .writeInt32(request.brokerId)
    .writeInt64(request.brokerEpoch)
    .writeCompactArray(request.topics, (topic, topicEncoder) => {
      topicEncoder.writeRawBytes(uuidBytes(topic.topicId))
        .writeCompactArray(topic.partitions, (partition, partitionEncoder) => {
          partitionEncoder.writeInt32(partition.partitionIndex)
            .writeInt32(partition.leaderEpoch);
          if (apiVersion === 3) {
            partitionEncoder.writeCompactArray(partition.newIsrWithEpochs!, (broker, output) => {
              output.writeInt32(broker.brokerId)
                .writeInt64(broker.brokerEpoch)
                .writeTaggedFields();
            });
          } else {
            partitionEncoder.writeCompactArray(partition.newIsr, (replica, output) => output.writeInt32(replica));
          }
          partitionEncoder.writeInt8(partition.leaderRecoveryState)
            .writeInt32(partition.partitionEpoch)
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeAlterPartitionRequestV2(body: Uint8Array): KafkaAlterPartitionRequest {
  return decodeAlterPartitionRequest(2, body);
}

export function decodeAlterPartitionRequestV3(body: Uint8Array): KafkaAlterPartitionRequest {
  return decodeAlterPartitionRequest(3, body);
}

function decodeAlterPartitionRequest(
  apiVersion: 2 | 3,
  body: Uint8Array,
): KafkaAlterPartitionRequest {
  const decoder = new KafkaDecoder(body);
  const brokerId = decoder.readInt32();
  const brokerEpoch = decoder.readInt64();
  const topics = decoder.readCompactArray((topicInput) => {
    const topicId = readUuid(topicInput);
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const leaderEpoch = partitionInput.readInt32();
      const newIsrWithEpochs = apiVersion === 3
        ? partitionInput.readCompactArray((input) => {
          const broker = { brokerId: input.readInt32(), brokerEpoch: input.readInt64() };
          input.readTaggedFields();
          return broker;
        })
        : undefined;
      const newIsr = apiVersion === 3
        ? newIsrWithEpochs!.map(({ brokerId }) => brokerId)
        : partitionInput.readCompactArray((input) => input.readInt32());
      const partition = {
        partitionIndex,
        leaderEpoch,
        newIsr,
        ...(newIsrWithEpochs === undefined ? {} : { newIsrWithEpochs }),
        leaderRecoveryState: partitionInput.readInt8(),
        partitionEpoch: partitionInput.readInt32(),
      };
      partitionInput.readTaggedFields();
      return partition;
    });
    topicInput.readTaggedFields();
    return { topicId, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`AlterPartition v${apiVersion} request`);
  return { brokerId, brokerEpoch, topics };
}

export function encodeAlterPartitionResponseV2(response: KafkaAlterPartitionResponse): Uint8Array {
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs ?? 0)
    .writeInt16(response.errorCode ?? 0)
    .writeCompactArray(response.topics, (topic, topicEncoder) => {
      topicEncoder.writeRawBytes(uuidBytes(topic.topicId))
        .writeCompactArray(topic.partitions, (partition, partitionEncoder) => {
          partitionEncoder.writeInt32(partition.partitionIndex)
            .writeInt16(partition.errorCode)
            .writeInt32(partition.leaderId)
            .writeInt32(partition.leaderEpoch)
            .writeCompactArray(partition.isr, (replica, output) => output.writeInt32(replica))
            .writeInt8(partition.leaderRecoveryState)
            .writeInt32(partition.partitionEpoch)
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeAlterPartitionResponseV2(body: Uint8Array): KafkaAlterPartitionResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const topics = decoder.readCompactArray((topicInput) => {
    const topicId = readUuid(topicInput);
    const partitions = topicInput.readCompactArray((partitionInput) => {
      const partition = {
        partitionIndex: partitionInput.readInt32(),
        errorCode: partitionInput.readInt16(),
        leaderId: partitionInput.readInt32(),
        leaderEpoch: partitionInput.readInt32(),
        isr: partitionInput.readCompactArray((input) => input.readInt32()),
        leaderRecoveryState: partitionInput.readInt8(),
        partitionEpoch: partitionInput.readInt32(),
      };
      partitionInput.readTaggedFields();
      return partition;
    });
    topicInput.readTaggedFields();
    return { topicId, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('AlterPartition v2 response');
  return { throttleTimeMs, errorCode, topics };
}
