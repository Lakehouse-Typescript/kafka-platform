import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const describeQuorumApiKey = 55;
export const describeQuorumMinVersion = 0;
export const describeQuorumMaxVersion = 2;

const noDirectoryId = 'AAAAAAAAAAAAAAAAAAAAAA';

export interface KafkaDescribeQuorumPartitionRequest {
  readonly partitionIndex: number;
}

export interface KafkaDescribeQuorumTopicRequest {
  readonly name: string;
  readonly partitions: readonly KafkaDescribeQuorumPartitionRequest[];
}

export interface KafkaDescribeQuorumRequest {
  readonly topics: readonly KafkaDescribeQuorumTopicRequest[];
}

export interface KafkaDescribeQuorumReplicaState {
  readonly replicaId: number;
  readonly replicaDirectoryId?: string;
  readonly logEndOffset: bigint;
  readonly lastFetchTimestamp?: bigint;
  readonly lastCaughtUpTimestamp?: bigint;
}

export interface KafkaDescribeQuorumPartition {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly errorMessage?: string | null;
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly highWatermark: bigint;
  readonly currentVoters: readonly KafkaDescribeQuorumReplicaState[];
  readonly observers: readonly KafkaDescribeQuorumReplicaState[];
}

export interface KafkaDescribeQuorumTopic {
  readonly name: string;
  readonly partitions: readonly KafkaDescribeQuorumPartition[];
}

export interface KafkaDescribeQuorumListener {
  readonly name: string;
  readonly host: string;
  readonly port: number;
}

export interface KafkaDescribeQuorumNode {
  readonly nodeId: number;
  readonly listeners: readonly KafkaDescribeQuorumListener[];
}

export interface KafkaDescribeQuorumResponse {
  readonly errorCode: number;
  readonly errorMessage?: string | null;
  readonly topics: readonly KafkaDescribeQuorumTopic[];
  readonly nodes?: readonly KafkaDescribeQuorumNode[];
}

function assertVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < describeQuorumMinVersion ||
    apiVersion > describeQuorumMaxVersion) {
    throw new KafkaProtocolError(`DescribeQuorum API version ${apiVersion} is not supported`);
  }
}

function readRequiredCompactArray<Value>(
  decoder: KafkaDecoder,
  label: string,
  readValue: (input: KafkaDecoder) => Value,
): Value[] {
  const values = decoder.readCompactArray(readValue, true);
  if (values === null) {
    throw new KafkaProtocolError(`${label} must not be null`);
  }
  return values;
}

export function encodeDescribeQuorumRequest(
  apiVersion: number,
  request: KafkaDescribeQuorumRequest,
): Uint8Array {
  assertVersion(apiVersion);
  return new KafkaEncoder()
    .writeCompactArray(request.topics, (topic, topicOutput) => {
      topicOutput.writeCompactString(topic.name)
        .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
          partitionOutput.writeInt32(partition.partitionIndex).writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeDescribeQuorumRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeQuorumRequest {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const topics = readRequiredCompactArray(decoder, 'DescribeQuorum topics', (topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = readRequiredCompactArray(topicInput, 'DescribeQuorum partitions', (partitionInput) => {
      const partition = { partitionIndex: partitionInput.readInt32() };
      partitionInput.readTaggedFields();
      return partition;
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`DescribeQuorum v${apiVersion} request`);
  return { topics };
}

function writeReplicaState(
  apiVersion: number,
  replica: KafkaDescribeQuorumReplicaState,
  output: KafkaEncoder,
): void {
  output.writeInt32(replica.replicaId);
  if (apiVersion >= 2) {
    output.writeRawBytes(encodeKafkaUuid(replica.replicaDirectoryId ?? noDirectoryId, 'Replica directory ID'));
  }
  output.writeInt64(replica.logEndOffset);
  if (apiVersion >= 1) {
    output.writeInt64(replica.lastFetchTimestamp ?? -1n)
      .writeInt64(replica.lastCaughtUpTimestamp ?? -1n);
  }
  output.writeTaggedFields();
}

function readReplicaState(apiVersion: number, input: KafkaDecoder): KafkaDescribeQuorumReplicaState {
  const replicaId = input.readInt32();
  const replicaDirectoryId = apiVersion >= 2
    ? decodeKafkaUuid(input.readRawBytesView(16), 'Replica directory ID')
    : undefined;
  const logEndOffset = input.readInt64();
  const lastFetchTimestamp = apiVersion >= 1 ? input.readInt64() : undefined;
  const lastCaughtUpTimestamp = apiVersion >= 1 ? input.readInt64() : undefined;
  input.readTaggedFields();
  return {
    replicaId,
    ...(replicaDirectoryId === undefined ? {} : { replicaDirectoryId }),
    logEndOffset,
    ...(lastFetchTimestamp === undefined ? {} : { lastFetchTimestamp }),
    ...(lastCaughtUpTimestamp === undefined ? {} : { lastCaughtUpTimestamp }),
  };
}

export function encodeDescribeQuorumResponse(
  apiVersion: number,
  response: KafkaDescribeQuorumResponse,
): Uint8Array {
  assertVersion(apiVersion);
  const encoder = new KafkaEncoder().writeInt16(response.errorCode);
  if (apiVersion >= 2) {
    encoder.writeCompactNullableString(response.errorMessage ?? null);
  }
  encoder.writeCompactArray(response.topics, (topic, topicOutput) => {
    topicOutput.writeCompactString(topic.name)
      .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partitionIndex)
          .writeInt16(partition.errorCode);
        if (apiVersion >= 2) {
          partitionOutput.writeCompactNullableString(partition.errorMessage ?? null);
        }
        partitionOutput.writeInt32(partition.leaderId)
          .writeInt32(partition.leaderEpoch)
          .writeInt64(partition.highWatermark)
          .writeCompactArray(partition.currentVoters, (replica, output) => {
            writeReplicaState(apiVersion, replica, output);
          })
          .writeCompactArray(partition.observers, (replica, output) => {
            writeReplicaState(apiVersion, replica, output);
          })
          .writeTaggedFields();
      })
      .writeTaggedFields();
  });
  if (apiVersion >= 2) {
    encoder.writeCompactArray(response.nodes ?? [], (node, nodeOutput) => {
      nodeOutput.writeInt32(node.nodeId)
        .writeCompactArray(node.listeners, (listener, listenerOutput) => {
          listenerOutput.writeCompactString(listener.name)
            .writeCompactString(listener.host)
            .writeUInt16(listener.port)
            .writeTaggedFields();
        })
        .writeTaggedFields();
    });
  }
  encoder.writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeDescribeQuorumResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeQuorumResponse {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const errorMessage = apiVersion >= 2 ? decoder.readCompactNullableString() : null;
  const topics = readRequiredCompactArray(decoder, 'DescribeQuorum response topics', (topicInput) => {
    const name = topicInput.readCompactString();
    const partitions = readRequiredCompactArray(topicInput, 'DescribeQuorum response partitions', (partitionInput) => {
      const partitionIndex = partitionInput.readInt32();
      const partitionErrorCode = partitionInput.readInt16();
      const partitionErrorMessage = apiVersion >= 2 ? partitionInput.readCompactNullableString() : null;
      const leaderId = partitionInput.readInt32();
      const leaderEpoch = partitionInput.readInt32();
      const highWatermark = partitionInput.readInt64();
      const currentVoters = readRequiredCompactArray(partitionInput, 'DescribeQuorum current voters', (input) =>
        readReplicaState(apiVersion, input));
      const observers = readRequiredCompactArray(partitionInput, 'DescribeQuorum observers', (input) =>
        readReplicaState(apiVersion, input));
      partitionInput.readTaggedFields();
      return {
        partitionIndex,
        errorCode: partitionErrorCode,
        ...(apiVersion >= 2 ? { errorMessage: partitionErrorMessage } : {}),
        leaderId,
        leaderEpoch,
        highWatermark,
        currentVoters,
        observers,
      };
    });
    topicInput.readTaggedFields();
    return { name, partitions };
  });
  const nodes = apiVersion >= 2
    ? readRequiredCompactArray(decoder, 'DescribeQuorum nodes', (nodeInput) => {
      const nodeId = nodeInput.readInt32();
      const listeners = readRequiredCompactArray(nodeInput, 'DescribeQuorum listeners', (listenerInput) => {
        const listener = {
          name: listenerInput.readCompactString(),
          host: listenerInput.readCompactString(),
          port: listenerInput.readUInt16(),
        };
        listenerInput.readTaggedFields();
        return listener;
      });
      nodeInput.readTaggedFields();
      return { nodeId, listeners };
    })
    : [];
  decoder.readTaggedFields();
  decoder.expectEnd(`DescribeQuorum v${apiVersion} response`);
  return {
    errorCode,
    ...(apiVersion >= 2 ? { errorMessage } : {}),
    topics,
    ...(apiVersion >= 2 ? { nodes } : {}),
  };
}
