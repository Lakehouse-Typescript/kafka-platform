import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const consumerGroupHeartbeatApiKey = 68;

export interface KafkaConsumerGroupTopicPartitions {
  readonly topicId: string;
  readonly partitions: readonly number[];
}

export interface KafkaConsumerGroupHeartbeatRequest {
  readonly groupId: string;
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly instanceId: string | null;
  readonly rackId: string | null;
  readonly rebalanceTimeoutMs: number;
  readonly subscribedTopicNames: readonly string[] | null;
  readonly subscribedTopicRegex: string | null;
  readonly serverAssignor: string | null;
  readonly topicPartitions: readonly KafkaConsumerGroupTopicPartitions[] | null;
}

export interface KafkaConsumerGroupAssignment {
  readonly topicPartitions: readonly KafkaConsumerGroupTopicPartitions[];
}

export interface KafkaConsumerGroupHeartbeatResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly memberId: string | null;
  readonly memberEpoch: number;
  readonly heartbeatIntervalMs: number;
  readonly assignment: KafkaConsumerGroupAssignment | null;
}

export function encodeConsumerGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaConsumerGroupHeartbeatRequest,
): Uint8Array {
  assertConsumerGroupHeartbeatVersion(apiVersion);
  if (apiVersion < 1 && request.subscribedTopicRegex != null) {
    throw new KafkaProtocolError('ConsumerGroupHeartbeat regex subscriptions require v1 or later');
  }
  const encoder = new KafkaEncoder()
    .writeCompactString(request.groupId)
    .writeCompactString(request.memberId)
    .writeInt32(request.memberEpoch)
    .writeCompactNullableString(request.instanceId)
    .writeCompactNullableString(request.rackId)
    .writeInt32(request.rebalanceTimeoutMs)
    .writeCompactNullableArray(request.subscribedTopicNames, (topic, output) => {
      output.writeCompactString(topic);
    });
  if (apiVersion >= 1) {
    encoder.writeCompactNullableString(request.subscribedTopicRegex);
  }
  encoder.writeCompactNullableString(request.serverAssignor)
    .writeCompactNullableArray(request.topicPartitions, writeTopicPartitions)
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeConsumerGroupHeartbeatRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaConsumerGroupHeartbeatRequest {
  assertConsumerGroupHeartbeatVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readCompactString();
  const memberId = decoder.readCompactString();
  const memberEpoch = decoder.readInt32();
  const instanceId = decoder.readCompactNullableString();
  const rackId = decoder.readCompactNullableString();
  const rebalanceTimeoutMs = decoder.readInt32();
  const subscribedTopicNames = decoder.readCompactArray((input) => input.readCompactString(), true);
  const subscribedTopicRegex = apiVersion >= 1 ? decoder.readCompactNullableString() : null;
  const serverAssignor = decoder.readCompactNullableString();
  const topicPartitions = decoder.readCompactArray(readTopicPartitions, true);
  decoder.readTaggedFields();
  decoder.expectEnd(`ConsumerGroupHeartbeat v${apiVersion} request`);
  return {
    groupId,
    memberId,
    memberEpoch,
    instanceId,
    rackId,
    rebalanceTimeoutMs,
    subscribedTopicNames,
    subscribedTopicRegex,
    serverAssignor,
    topicPartitions,
  };
}

export function encodeConsumerGroupHeartbeatResponse(
  apiVersion: number,
  response: KafkaConsumerGroupHeartbeatResponse,
): Uint8Array {
  assertConsumerGroupHeartbeatVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactNullableString(response.memberId)
    .writeInt32(response.memberEpoch)
    .writeInt32(response.heartbeatIntervalMs);
  if (response.assignment === null) {
    encoder.writeInt8(-1);
  } else {
    encoder.writeInt8(1)
      .writeCompactArray(response.assignment.topicPartitions, writeTopicPartitions)
      .writeTaggedFields();
  }
  encoder.writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeConsumerGroupHeartbeatResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaConsumerGroupHeartbeatResponse {
  assertConsumerGroupHeartbeatVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const memberId = decoder.readCompactNullableString();
  const memberEpoch = decoder.readInt32();
  const heartbeatIntervalMs = decoder.readInt32();
  const assignmentPresence = decoder.readInt8();
  let assignment: KafkaConsumerGroupAssignment | null;
  if (assignmentPresence === -1) {
    assignment = null;
  } else if (assignmentPresence === 1) {
    assignment = { topicPartitions: decoder.readCompactArray(readTopicPartitions) };
    decoder.readTaggedFields();
  } else {
    throw new KafkaProtocolError('ConsumerGroupHeartbeat response has an invalid assignment presence value');
  }
  decoder.readTaggedFields();
  decoder.expectEnd(`ConsumerGroupHeartbeat v${apiVersion} response`);
  if (throttleTimeMs < 0 || heartbeatIntervalMs < 0) {
    throw new KafkaProtocolError('ConsumerGroupHeartbeat response contains a negative throttle or heartbeat interval');
  }
  return {
    throttleTimeMs,
    errorCode,
    errorMessage,
    memberId,
    memberEpoch,
    heartbeatIntervalMs,
    assignment,
  };
}

function writeTopicPartitions(
  topic: KafkaConsumerGroupTopicPartitions,
  output: KafkaEncoder,
): void {
  output.writeRawBytes(uuidBytes(topic.topicId))
    .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition);
    })
    .writeTaggedFields();
}

function readTopicPartitions(input: KafkaDecoder): KafkaConsumerGroupTopicPartitions {
  const topic = {
    topicId: uuidString(input.readRawBytesView(16)),
    partitions: input.readCompactArray((partition) => partition.readInt32()),
  };
  input.readTaggedFields();
  return topic;
}

function uuidBytes(value: string): Uint8Array {
  return encodeKafkaUuid(value, 'ConsumerGroupHeartbeat topic ID');
}

function uuidString(value: Uint8Array): string {
  return decodeKafkaUuid(value, 'ConsumerGroupHeartbeat topic ID');
}

function assertConsumerGroupHeartbeatVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 1) {
    throw new KafkaProtocolError(`ConsumerGroupHeartbeat API version ${apiVersion} is not supported`);
  }
}
