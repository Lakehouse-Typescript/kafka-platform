import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import {
  decodeOffsetCommitResponse as decodeOffsetCommitResponseProtocol,
  decodeOffsetFetchResponse as decodeOffsetFetchResponseProtocol,
  encodeOffsetCommitRequest as encodeOffsetCommitRequestProtocol,
  encodeOffsetFetchRequest as encodeOffsetFetchRequestProtocol,
} from './offset.js';
export {
  decodeFetchRequest,
  decodeFetchRequestV4,
  decodeFetchRequestV5,
  decodeFetchResponse,
  decodeFetchResponseV4,
  decodeFetchResponseV5,
  encodeFetchRequest,
  encodeFetchRequestV4,
  encodeFetchRequestV5,
  encodeFetchResponse,
  encodeFetchResponseV4,
  encodeFetchResponseV5,
  fetchApiKey,
  fetchApiMaxVersion,
  fetchApiMinVersion,
} from './fetch.js';
export type {
  KafkaFetchCurrentLeader,
  KafkaFetchDivergingEpoch,
  KafkaFetchPartition,
  KafkaFetchNodeEndpoint,
  KafkaFetchRequest,
  KafkaFetchRequestOptions,
  KafkaFetchRequestPartition,
  KafkaFetchRequestTopic,
  KafkaFetchResponse,
  KafkaFetchResponseOptions,
  KafkaFetchResponsePartition,
  KafkaFetchResponsePartitionInput,
  KafkaFetchResponseTopic,
  KafkaFetchResponseTopicInput,
  KafkaFetchSnapshotId,
  KafkaFetchTopic,
  KafkaForgottenFetchTopic,
} from './fetch.js';

export const findCoordinatorApiKey = 10;
export const joinGroupApiKey = 11;
export const heartbeatApiKey = 12;
export const leaveGroupApiKey = 13;
export const syncGroupApiKey = 14;
export const offsetCommitApiKey = 8;
export const offsetFetchApiKey = 9;

export interface KafkaCoordinator {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaGroupMember {
  readonly memberId: string;
  readonly metadata: Uint8Array;
  readonly groupInstanceId?: string | null;
}

export interface KafkaJoinGroupResponse {
  readonly throttleTimeMs?: number;
  readonly errorCode: number;
  readonly generationId: number;
  readonly protocolType?: string | null;
  readonly protocolName: string | null;
  readonly leader: string;
  readonly memberId: string;
  readonly skipAssignment?: boolean;
  readonly members: readonly KafkaGroupMember[];
}

export interface KafkaJoinGroupRequest {
  readonly groupId: string;
  readonly sessionTimeoutMs: number;
  readonly rebalanceTimeoutMs?: number;
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
  readonly protocolType: string;
  readonly protocols: readonly KafkaGroupMemberProtocol[];
  readonly reason?: string | null;
}

export interface KafkaGroupMemberProtocol {
  readonly name: string;
  readonly metadata: Uint8Array;
}

export interface KafkaHeartbeatRequest {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
}

export interface KafkaHeartbeatResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
}

export interface KafkaSyncGroupRequest {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
  readonly protocolType?: string | null;
  readonly protocolName?: string | null;
  readonly assignments: readonly { readonly memberId: string; readonly assignment: Uint8Array }[];
}

export interface KafkaSyncGroupResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly protocolType: string | null;
  readonly protocolName: string | null;
  readonly assignment: Uint8Array;
}

export interface KafkaTopicPartitions {
  readonly topic: string;
  readonly topicId?: string;
  readonly partitions: readonly number[];
}

export interface KafkaGroupSubscription {
  readonly topics: readonly string[];
}

export interface KafkaConsumerSubscriptionDetails extends KafkaGroupSubscription {
  readonly version: number;
  readonly userData: Uint8Array | null;
  readonly ownedPartitions: readonly KafkaTopicPartitions[];
  readonly generationId: number | null;
  readonly rackId: string | null;
}

export interface KafkaConsumerAssignmentDetails {
  readonly version: number;
  readonly topics: readonly KafkaTopicPartitions[];
  readonly userData: Uint8Array | null;
}

export interface KafkaLeaveGroupMember {
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
  readonly reason?: string | null;
}

export interface KafkaLeaveGroupMemberResponse {
  readonly memberId: string;
  readonly groupInstanceId: string | null;
  readonly errorCode: number;
}

export interface KafkaLeaveGroupResponse {
  readonly errorCode: number;
  readonly throttleTimeMs: number;
  readonly members: readonly KafkaLeaveGroupMemberResponse[];
}

export interface KafkaOffsetFetchPartition {
  readonly partitionIndex: number;
  readonly committedOffset: bigint;
  readonly committedLeaderEpoch?: number;
  readonly metadata: string | null;
  readonly errorCode: number;
}

export interface KafkaOffsetFetchTopic {
  readonly name: string;
  readonly topicId?: string;
  readonly partitions: readonly KafkaOffsetFetchPartition[];
}

export interface KafkaOffsetFetchResponse {
  readonly errorCode: number;
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaOffsetFetchTopic[];
  readonly groups?: readonly {
    readonly groupId: string;
    readonly errorCode: number;
    readonly topics: readonly KafkaOffsetFetchTopic[];
  }[];
}

export function encodeFindCoordinatorRequestV0(groupId: string): Uint8Array {
  return new KafkaEncoder().writeString(groupId).toUint8Array();
}

export interface KafkaFindCoordinatorRequest {
  readonly keys: readonly string[];
  readonly keyType: number;
}

export interface KafkaFindCoordinatorCoordinator extends KafkaCoordinator {
  readonly key: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export type KafkaFindCoordinatorResponse =
  | {
    readonly apiVersion: 0;
    readonly errorCode: number;
    readonly coordinator: KafkaCoordinator;
  }
  | {
    readonly apiVersion: 1 | 2 | 3;
    readonly throttleTimeMs: number;
    readonly errorCode: number;
    readonly errorMessage: string | null;
    readonly coordinator: KafkaCoordinator;
  }
  | {
    readonly apiVersion: 4 | 5 | 6;
    readonly throttleTimeMs: number;
    readonly coordinators: readonly KafkaFindCoordinatorCoordinator[];
  };

const findCoordinatorMaxVersion = 6;

export function encodeFindCoordinatorRequest(apiVersion: number, request: KafkaFindCoordinatorRequest): Uint8Array {
  assertFindCoordinatorVersion(apiVersion);
  if (!Number.isInteger(request.keyType) || request.keyType < 0 || (apiVersion === 0 && request.keyType !== 0) ||
    request.keyType > (apiVersion >= 6 ? 2 : 1) ||
    request.keys.some((key) => key.length === 0) || (apiVersion < 4 && request.keys.length !== 1)) {
    throw new KafkaProtocolError(`FindCoordinator v${apiVersion} request contains invalid keys or key type`);
  }
  const encoder = new KafkaEncoder();
  if (apiVersion >= 4) {
    encoder.writeInt8(request.keyType)
      .writeCompactArray(request.keys, (key, output) => output.writeCompactString(key))
      .writeTaggedFields();
    return encoder.toUint8Array();
  }
  if (apiVersion >= 3) {
    encoder.writeCompactString(request.keys[0]!);
  } else {
    encoder.writeString(request.keys[0]!);
  }
  if (apiVersion >= 1) {
    encoder.writeInt8(request.keyType);
  }
  if (apiVersion >= 3) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeFindCoordinatorRequest(apiVersion: number, body: Uint8Array): KafkaFindCoordinatorRequest {
  assertFindCoordinatorVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  if (apiVersion >= 4) {
    const keyType = decoder.readInt8();
    const keys = readRequiredFindCoordinatorArray(decoder.readCompactArray((input) => input.readCompactString()));
    decoder.readTaggedFields();
    decoder.expectEnd(`FindCoordinator v${apiVersion} request`);
    return { keys, keyType };
  }
  let keys: string[];
  if (apiVersion >= 3) {
    keys = [decoder.readCompactString()];
  } else {
    keys = [decoder.readString()];
  }
  const keyType = apiVersion >= 1 ? decoder.readInt8() : 0;
  if (apiVersion >= 3) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`FindCoordinator v${apiVersion} request`);
  return { keys, keyType };
}

export function encodeFindCoordinatorRequestV1(key: string, keyType: 0 | 1): Uint8Array {
  return encodeFindCoordinatorRequest(1, { keys: [key], keyType });
}

export function decodeFindCoordinatorRequestV1(body: Uint8Array): {
  readonly key: string;
  readonly keyType: 0 | 1;
} {
  const request = decodeFindCoordinatorRequest(1, body);
  if (request.keyType !== 0 && request.keyType !== 1) {
    throw new KafkaProtocolError('FindCoordinator v1 request contains an invalid key type');
  }
  return { key: request.keys[0]!, keyType: request.keyType };
}

export function decodeFindCoordinatorResponseV0(body: Uint8Array): {
  readonly errorCode: number;
  readonly coordinator: KafkaCoordinator;
} {
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const coordinator = {
    nodeId: decoder.readInt32(),
    host: decoder.readString(),
    port: decoder.readInt32(),
  };
  decoder.expectEnd('FindCoordinator v0 response');
  if (errorCode === 0 && (coordinator.nodeId < 0 || coordinator.host.length === 0 ||
    coordinator.port < 1 || coordinator.port > 65535)) {
    throw new KafkaProtocolError('FindCoordinator response contains an invalid broker address');
  }
  return { errorCode, coordinator };
}

export function encodeFindCoordinatorResponseV1(
  errorCode: number,
  coordinator: KafkaCoordinator,
  errorMessage: string | null = null,
  throttleTimeMs = 0,
): Uint8Array {
  return encodeFindCoordinatorResponse(1, {
    apiVersion: 1,
    throttleTimeMs,
    errorCode,
    errorMessage,
    coordinator,
  });
}

export function decodeFindCoordinatorResponseV1(body: Uint8Array): {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly coordinator: KafkaCoordinator;
} {
  const response = decodeFindCoordinatorResponse(1, body);
  if (response.apiVersion !== 1) {
    throw new KafkaProtocolError('FindCoordinator v1 response has an invalid version');
  }
  return response;
}

export function encodeFindCoordinatorResponse(apiVersion: number, response: KafkaFindCoordinatorResponse): Uint8Array {
  assertFindCoordinatorVersion(apiVersion);
  if (response.apiVersion !== apiVersion) {
    throw new KafkaProtocolError(`FindCoordinator response version ${response.apiVersion} does not match ${apiVersion}`);
  }
  if (response.apiVersion === 0) {
    return new KafkaEncoder()
      .writeInt16(response.errorCode)
      .writeInt32(response.coordinator.nodeId)
      .writeString(response.coordinator.host)
      .writeInt32(response.coordinator.port)
      .toUint8Array();
  }
  if (response.apiVersion === 1 || response.apiVersion === 2 || response.apiVersion === 3) {
    if (!Number.isSafeInteger(response.throttleTimeMs) || response.throttleTimeMs < 0) {
      throw new KafkaProtocolError(`FindCoordinator v${apiVersion} response has an invalid throttle time`);
    }
    const encoder = new KafkaEncoder()
      .writeInt32(response.throttleTimeMs)
      .writeInt16(response.errorCode);
    if (response.apiVersion === 3) {
      encoder.writeCompactNullableString(response.errorMessage)
        .writeInt32(response.coordinator.nodeId)
        .writeCompactString(response.coordinator.host)
        .writeInt32(response.coordinator.port)
        .writeTaggedFields();
    } else {
      encoder.writeNullableString(response.errorMessage)
        .writeInt32(response.coordinator.nodeId)
        .writeString(response.coordinator.host)
        .writeInt32(response.coordinator.port);
    }
    return encoder.toUint8Array();
  }
  if (!Number.isSafeInteger(response.throttleTimeMs) || response.throttleTimeMs < 0) {
    throw new KafkaProtocolError(`FindCoordinator v${apiVersion} response has an invalid throttle time`);
  }
  if (response.apiVersion === 4 || response.apiVersion === 5 || response.apiVersion === 6) {
    return new KafkaEncoder()
      .writeInt32(response.throttleTimeMs)
      .writeCompactArray(response.coordinators, (coordinator, output) => {
        output.writeCompactString(coordinator.key)
          .writeInt32(coordinator.nodeId)
          .writeCompactString(coordinator.host)
          .writeInt32(coordinator.port)
          .writeInt16(coordinator.errorCode)
          .writeCompactNullableString(coordinator.errorMessage)
          .writeTaggedFields();
      })
      .writeTaggedFields()
      .toUint8Array();
  }
  throw new KafkaProtocolError(`FindCoordinator API version ${apiVersion} is not supported`);
}

export function decodeFindCoordinatorResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaFindCoordinatorResponse {
  assertFindCoordinatorVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  if (apiVersion === 0) {
    const errorCode = decoder.readInt16();
    const coordinator = readFindCoordinatorBroker(decoder);
    decoder.expectEnd('FindCoordinator v0 response');
    validateFindCoordinatorBroker(errorCode, coordinator);
    return { apiVersion: 0, errorCode, coordinator };
  }
  const throttleTimeMs = decoder.readInt32();
  if (apiVersion >= 4) {
    const coordinators = readRequiredFindCoordinatorArray(decoder.readCompactArray((input) => {
      const key = input.readCompactString();
      const coordinator = readFindCoordinatorBroker(input, true);
      const errorCode = input.readInt16();
      const errorMessage = input.readCompactNullableString();
      input.readTaggedFields();
      validateFindCoordinatorBroker(errorCode, coordinator);
      return { key, ...coordinator, errorCode, errorMessage };
    }));
    decoder.readTaggedFields();
    decoder.expectEnd(`FindCoordinator v${apiVersion} response`);
    if (throttleTimeMs < 0) {
      throw new KafkaProtocolError(`FindCoordinator v${apiVersion} response has a negative throttle time`);
    }
    return { apiVersion: apiVersion as 4 | 5 | 6, throttleTimeMs, coordinators };
  }
  const errorCode = decoder.readInt16();
  const errorMessage = apiVersion >= 3
    ? decoder.readCompactNullableString()
    : decoder.readNullableString();
  const coordinator = readFindCoordinatorBroker(decoder, apiVersion >= 3);
  if (apiVersion >= 3) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`FindCoordinator v${apiVersion} response`);
  validateFindCoordinatorBroker(errorCode, coordinator);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError(`FindCoordinator v${apiVersion} response has a negative throttle time`);
  }
  return {
    apiVersion: apiVersion as 1 | 2 | 3,
    throttleTimeMs,
    errorCode,
    errorMessage,
    coordinator,
  };
}

function assertFindCoordinatorVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > findCoordinatorMaxVersion) {
    throw new KafkaProtocolError(`FindCoordinator API version ${apiVersion} is not supported`);
  }
}

function readRequiredFindCoordinatorArray<Value>(values: Value[] | null): Value[] {
  if (values === null) {
    throw new KafkaProtocolError('FindCoordinator collection is null');
  }
  return values;
}

function readFindCoordinatorBroker(input: KafkaDecoder, compact = false): KafkaCoordinator {
  return {
    nodeId: input.readInt32(),
    host: compact ? input.readCompactString() : input.readString(),
    port: input.readInt32(),
  };
}

function validateFindCoordinatorBroker(errorCode: number, coordinator: KafkaCoordinator): void {
  if (errorCode === 0 && (coordinator.nodeId < 0 || coordinator.host.length === 0 ||
    coordinator.port < 1 || coordinator.port > 65535)) {
    throw new KafkaProtocolError('FindCoordinator response contains an invalid broker address');
  }
}

export function encodeConsumerSubscriptionV0(
  topics: readonly string[],
  userData: Uint8Array | null = null,
): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(0)
    .writeArray([...topics].sort(), (topic, output) => output.writeString(topic))
    .writeNullableBytes(userData)
    .toUint8Array();
}

export function encodeConsumerSubscriptionV1(
  topics: readonly string[],
  userData: Uint8Array | null,
  ownedPartitions: readonly KafkaTopicPartitions[],
): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(1)
    .writeArray([...topics].sort(), (topic, output) => output.writeString(topic))
    .writeNullableBytes(userData)
    .writeArray([...ownedPartitions].sort((left, right) => left.topic.localeCompare(right.topic)), (topic, output) => {
      output.writeString(topic.topic)
        .writeArray([...topic.partitions].sort((left, right) => left - right), (partition, item) => item.writeInt32(partition));
    })
    .toUint8Array();
}

export function encodeConsumerSubscriptionV3(
  topics: readonly string[],
  userData: Uint8Array | null,
  ownedPartitions: readonly KafkaTopicPartitions[],
  generationId: number,
  rackId: string | null,
): Uint8Array {
  if (!Number.isInteger(generationId) || generationId < -1 || generationId > 0x7fff_ffff) {
    throw new KafkaProtocolError('Consumer subscription generation ID must be a Kafka group generation');
  }
  return new KafkaEncoder()
    .writeInt16(3)
    .writeArray([...topics].sort(), (topic, output) => output.writeString(topic))
    .writeNullableBytes(userData)
    .writeArray([...ownedPartitions].sort((left, right) => left.topic.localeCompare(right.topic)), (topic, output) => {
      output.writeString(topic.topic)
        .writeArray([...topic.partitions].sort((left, right) => left - right), (partition, item) => item.writeInt32(partition));
    })
    .writeInt32(generationId)
    .writeNullableString(rackId)
    .toUint8Array();
}

export function decodeConsumerSubscription(bytes: Uint8Array): KafkaGroupSubscription {
  const { topics } = decodeConsumerSubscriptionDetails(bytes);
  return { topics };
}

export function decodeConsumerSubscriptionDetails(bytes: Uint8Array): KafkaConsumerSubscriptionDetails {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version < 0 || version > 3) {
    throw new KafkaProtocolError(`Unsupported consumer subscription version ${version}`);
  }
  const topics = decoder.readArray((input) => input.readString());
  const userData = decoder.readNullableBytes();
  let ownedPartitions: KafkaTopicPartitions[] = [];
  if (version >= 1) {
    const decodedOwnedPartitions = decoder.readArray((input) => {
      const topic = input.readString();
      const partitions = input.readArray((partition) => partition.readInt32());
      return { topic, partitions };
    });
    ownedPartitions = decodedOwnedPartitions;
  }
  let generationId: number | null = null;
  if (version >= 2) {
    generationId = decoder.readInt32();
  }
  let rackId: string | null = null;
  if (version >= 3) {
    rackId = decoder.readNullableString();
  }
  decoder.expectEnd('consumer subscription');
  return { version, topics, userData, ownedPartitions, generationId, rackId };
}

export function encodeConsumerAssignmentV0(topics: readonly KafkaTopicPartitions[]): Uint8Array {
  return encodeConsumerAssignment(0, topics);
}

export function encodeConsumerAssignment(
  version: number,
  topics: readonly KafkaTopicPartitions[],
  userData: Uint8Array | null = null,
): Uint8Array {
  if (!Number.isInteger(version) || version < 0 || version > 3) {
    throw new KafkaProtocolError(`Unsupported consumer assignment version ${version}`);
  }
  return new KafkaEncoder()
    .writeInt16(version)
    .writeArray(topics, (topic, output) => {
      output.writeString(topic.topic)
        .writeArray(topic.partitions, (partition, partitionOutput) => {
          if (!Number.isSafeInteger(partition) || partition < 0) {
            throw new KafkaProtocolError('Consumer assignment partition must be non-negative');
          }
          partitionOutput.writeInt32(partition);
        });
    })
    .writeNullableBytes(userData)
    .toUint8Array();
}

export function decodeConsumerAssignment(bytes: Uint8Array): readonly KafkaTopicPartitions[] {
  return decodeConsumerAssignmentDetails(bytes).topics;
}

export function decodeConsumerAssignmentDetails(bytes: Uint8Array): KafkaConsumerAssignmentDetails {
  const decoder = new KafkaDecoder(bytes);
  const version = decoder.readInt16();
  if (version < 0 || version > 3) {
    throw new KafkaProtocolError(`Unsupported consumer assignment version ${version}`);
  }
  const topics = decoder.readArray((input) => ({
    topic: input.readString(),
    partitions: input.readArray((partition) => partition.readInt32()),
  }));
  const userData = decoder.readNullableBytes();
  decoder.expectEnd('consumer assignment');
  for (const topic of topics) {
    if (topic.partitions.some((partition) => partition < 0)) {
      throw new KafkaProtocolError('Consumer assignment contains a negative partition');
    }
  }
  return { version, topics, userData };
}

export const joinGroupApiMinVersion = 0;
export const joinGroupApiMaxVersion = 9;
export const heartbeatApiMinVersion = 0;
export const heartbeatApiMaxVersion = 4;
export const syncGroupApiMinVersion = 0;
export const syncGroupApiMaxVersion = 5;

function validateClassicGroupVersion(apiName: string, apiVersion: number, maximum: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > maximum) {
    throw new KafkaProtocolError(`${apiName} API version ${apiVersion} is not supported`);
  }
}

function classicGroupString(output: KafkaEncoder, value: string, apiVersion: number, flexibleVersion: number): void {
  if (apiVersion >= flexibleVersion) {
    output.writeCompactString(value);
  } else {
    output.writeString(value);
  }
}

function classicGroupNullableString(
  output: KafkaEncoder,
  value: string | null,
  apiVersion: number,
  flexibleVersion: number,
): void {
  if (apiVersion >= flexibleVersion) {
    output.writeCompactNullableString(value);
  } else {
    output.writeNullableString(value);
  }
}

function classicGroupBytes(output: KafkaEncoder, value: Uint8Array, apiVersion: number, flexibleVersion: number): void {
  if (apiVersion >= flexibleVersion) {
    output.writeCompactBytes(value);
  } else {
    output.writeBytes(value);
  }
}

function classicGroupArray<T>(
  output: KafkaEncoder,
  values: readonly T[],
  apiVersion: number,
  flexibleVersion: number,
  writeValue: (value: T, encoder: KafkaEncoder) => void,
): void {
  if (apiVersion >= flexibleVersion) {
    output.writeCompactArray(values, writeValue);
  } else {
    output.writeArray(values, writeValue);
  }
}

function readClassicGroupString(input: KafkaDecoder, apiVersion: number, flexibleVersion: number): string {
  return apiVersion >= flexibleVersion ? input.readCompactString() : input.readString();
}

function readClassicGroupNullableString(
  input: KafkaDecoder,
  apiVersion: number,
  flexibleVersion: number,
): string | null {
  return apiVersion >= flexibleVersion ? input.readCompactNullableString() : input.readNullableString();
}

function readClassicGroupBytes(input: KafkaDecoder, apiVersion: number, flexibleVersion: number): Uint8Array {
  return apiVersion >= flexibleVersion ? input.readCompactBytes() : input.readBytes();
}

function readClassicGroupArray<T>(
  input: KafkaDecoder,
  apiVersion: number,
  flexibleVersion: number,
  readValue: (decoder: KafkaDecoder) => T,
): T[] {
  return apiVersion >= flexibleVersion ? input.readCompactArray(readValue) : input.readArray(readValue);
}

export function encodeJoinGroupRequest(apiVersion: number, request: KafkaJoinGroupRequest): Uint8Array {
  validateClassicGroupVersion('JoinGroup', apiVersion, joinGroupApiMaxVersion);
  if (apiVersion < 5 && request.groupInstanceId != null) {
    throw new KafkaProtocolError('JoinGroup static membership requires v5 or later');
  }
  if (request.protocolType.length === 0 || request.protocols.length === 0 ||
    request.protocols.some(({ name }) => name.length === 0)) {
    throw new KafkaProtocolError('JoinGroup request must include a protocol type and at least one named protocol');
  }
  const flexibleVersion = 6;
  const encoder = new KafkaEncoder();
  classicGroupString(encoder, request.groupId, apiVersion, flexibleVersion);
  encoder.writeInt32(request.sessionTimeoutMs);
  if (apiVersion >= 1) {
    encoder.writeInt32(request.rebalanceTimeoutMs ?? request.sessionTimeoutMs);
  }
  classicGroupString(encoder, request.memberId, apiVersion, flexibleVersion);
  if (apiVersion >= 5) {
    classicGroupNullableString(encoder, request.groupInstanceId ?? null, apiVersion, flexibleVersion);
  }
  classicGroupString(encoder, request.protocolType, apiVersion, flexibleVersion);
  classicGroupArray(encoder, request.protocols, apiVersion, flexibleVersion, (protocol, output) => {
    classicGroupString(output, protocol.name, apiVersion, flexibleVersion);
    classicGroupBytes(output, protocol.metadata, apiVersion, flexibleVersion);
    if (apiVersion >= flexibleVersion) {
      output.writeTaggedFields();
    }
  });
  if (apiVersion >= 8) {
    classicGroupNullableString(encoder, request.reason ?? null, apiVersion, flexibleVersion);
  }
  if (apiVersion >= flexibleVersion) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeJoinGroupRequest(apiVersion: number, body: Uint8Array): KafkaJoinGroupRequest {
  validateClassicGroupVersion('JoinGroup', apiVersion, joinGroupApiMaxVersion);
  const flexibleVersion = 6;
  const decoder = new KafkaDecoder(body);
  const groupId = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const sessionTimeoutMs = decoder.readInt32();
  const rebalanceTimeoutMs = apiVersion >= 1 ? decoder.readInt32() : sessionTimeoutMs;
  const memberId = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const groupInstanceId = apiVersion >= 5
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : undefined;
  const protocolType = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const protocols = readClassicGroupArray(decoder, apiVersion, flexibleVersion, (input) => {
    const name = readClassicGroupString(input, apiVersion, flexibleVersion);
    const metadata = readClassicGroupBytes(input, apiVersion, flexibleVersion);
    if (apiVersion >= flexibleVersion) {
      input.readTaggedFields();
    }
    return { name, metadata };
  });
  const reason = apiVersion >= 8
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : undefined;
  if (apiVersion >= flexibleVersion) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`JoinGroup v${apiVersion} request`);
  if (protocols.length === 0 || protocols.some(({ name }) => name.length === 0)) {
    throw new KafkaProtocolError(`JoinGroup v${apiVersion} request has no supported protocols`);
  }
  return {
    groupId,
    sessionTimeoutMs,
    rebalanceTimeoutMs,
    memberId,
    ...(groupInstanceId === undefined ? {} : { groupInstanceId }),
    protocolType,
    protocols,
    ...(reason === undefined ? {} : { reason }),
  };
}

export function encodeJoinGroupResponse(apiVersion: number, response: KafkaJoinGroupResponse): Uint8Array {
  validateClassicGroupVersion('JoinGroup', apiVersion, joinGroupApiMaxVersion);
  const flexibleVersion = 6;
  const encoder = new KafkaEncoder();
  if (apiVersion >= 2) {
    encoder.writeInt32(response.throttleTimeMs ?? 0);
  }
  encoder.writeInt16(response.errorCode).writeInt32(response.generationId);
  if (apiVersion >= 7) {
    classicGroupNullableString(encoder, response.protocolType ?? null, apiVersion, flexibleVersion);
    classicGroupNullableString(encoder, response.protocolName, apiVersion, flexibleVersion);
  } else {
    classicGroupString(encoder, response.protocolName ?? '', apiVersion, flexibleVersion);
  }
  classicGroupString(encoder, response.leader, apiVersion, flexibleVersion);
  if (apiVersion >= 9) {
    encoder.writeBoolean(response.skipAssignment ?? false);
  }
  classicGroupString(encoder, response.memberId, apiVersion, flexibleVersion);
  classicGroupArray(encoder, response.members, apiVersion, flexibleVersion, (member, output) => {
    classicGroupString(output, member.memberId, apiVersion, flexibleVersion);
    if (apiVersion >= 5) {
      classicGroupNullableString(output, member.groupInstanceId ?? null, apiVersion, flexibleVersion);
    }
    classicGroupBytes(output, member.metadata, apiVersion, flexibleVersion);
    if (apiVersion >= flexibleVersion) {
      output.writeTaggedFields();
    }
  });
  if (apiVersion >= flexibleVersion) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeJoinGroupResponse(apiVersion: number, body: Uint8Array): KafkaJoinGroupResponse {
  validateClassicGroupVersion('JoinGroup', apiVersion, joinGroupApiMaxVersion);
  const flexibleVersion = 6;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 2 ? decoder.readInt32() : 0;
  const errorCode = decoder.readInt16();
  const generationId = decoder.readInt32();
  const protocolType = apiVersion >= 7
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : undefined;
  const protocolName = apiVersion >= 7
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const leader = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const skipAssignment = apiVersion >= 9 ? decoder.readBoolean() : undefined;
  const memberId = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const members = readClassicGroupArray(decoder, apiVersion, flexibleVersion, (input) => {
    const memberId = readClassicGroupString(input, apiVersion, flexibleVersion);
    const groupInstanceId = apiVersion >= 5
      ? readClassicGroupNullableString(input, apiVersion, flexibleVersion)
      : undefined;
    const metadata = readClassicGroupBytes(input, apiVersion, flexibleVersion);
    if (apiVersion >= flexibleVersion) {
      input.readTaggedFields();
    }
    return { memberId, ...(groupInstanceId === undefined ? {} : { groupInstanceId }), metadata };
  });
  if (apiVersion >= flexibleVersion) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`JoinGroup v${apiVersion} response`);
  return {
    throttleTimeMs,
    errorCode,
    generationId,
    ...(protocolType === undefined ? {} : { protocolType }),
    protocolName,
    leader,
    memberId,
    ...(skipAssignment === undefined ? {} : { skipAssignment }),
    members,
  };
}

export function encodeJoinGroupRequestV1(options: {
  readonly groupId: string;
  readonly sessionTimeoutMs: number;
  readonly rebalanceTimeoutMs: number;
  readonly memberId: string;
  readonly protocolName: string;
  readonly metadata: Uint8Array;
}): Uint8Array {
  return encodeJoinGroupRequest(1, {
    groupId: options.groupId,
    sessionTimeoutMs: options.sessionTimeoutMs,
    rebalanceTimeoutMs: options.rebalanceTimeoutMs,
    memberId: options.memberId,
    protocolType: 'consumer',
    protocols: [{ name: options.protocolName, metadata: options.metadata }],
  });
}

export function decodeJoinGroupResponseV1(body: Uint8Array): KafkaJoinGroupResponse {
  return decodeJoinGroupResponse(1, body);
}

export function encodeSyncGroupRequest(apiVersion: number, request: KafkaSyncGroupRequest): Uint8Array {
  validateClassicGroupVersion('SyncGroup', apiVersion, syncGroupApiMaxVersion);
  if (apiVersion < 3 && request.groupInstanceId != null) {
    throw new KafkaProtocolError('SyncGroup static membership requires v3 or later');
  }
  const flexibleVersion = 4;
  const encoder = new KafkaEncoder();
  classicGroupString(encoder, request.groupId, apiVersion, flexibleVersion);
  encoder.writeInt32(request.generationId);
  classicGroupString(encoder, request.memberId, apiVersion, flexibleVersion);
  if (apiVersion >= 3) {
    classicGroupNullableString(encoder, request.groupInstanceId ?? null, apiVersion, flexibleVersion);
  }
  if (apiVersion >= 5) {
    classicGroupNullableString(encoder, request.protocolType ?? null, apiVersion, flexibleVersion);
    classicGroupNullableString(encoder, request.protocolName ?? null, apiVersion, flexibleVersion);
  }
  classicGroupArray(encoder, request.assignments, apiVersion, flexibleVersion, (entry, output) => {
    classicGroupString(output, entry.memberId, apiVersion, flexibleVersion);
    classicGroupBytes(output, entry.assignment, apiVersion, flexibleVersion);
    if (apiVersion >= flexibleVersion) {
      output.writeTaggedFields();
    }
  });
  if (apiVersion >= flexibleVersion) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeSyncGroupRequest(apiVersion: number, body: Uint8Array): KafkaSyncGroupRequest {
  validateClassicGroupVersion('SyncGroup', apiVersion, syncGroupApiMaxVersion);
  const flexibleVersion = 4;
  const decoder = new KafkaDecoder(body);
  const groupId = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const generationId = decoder.readInt32();
  const memberId = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const groupInstanceId = apiVersion >= 3
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : undefined;
  const protocolType = apiVersion >= 5
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : undefined;
  const protocolName = apiVersion >= 5
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : undefined;
  const assignments = readClassicGroupArray(decoder, apiVersion, flexibleVersion, (input) => {
    const memberId = readClassicGroupString(input, apiVersion, flexibleVersion);
    const assignment = readClassicGroupBytes(input, apiVersion, flexibleVersion);
    if (apiVersion >= flexibleVersion) {
      input.readTaggedFields();
    }
    return { memberId, assignment };
  });
  if (apiVersion >= flexibleVersion) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`SyncGroup v${apiVersion} request`);
  return {
    groupId,
    generationId,
    memberId,
    ...(groupInstanceId === undefined ? {} : { groupInstanceId }),
    ...(protocolType === undefined ? {} : { protocolType }),
    ...(protocolName === undefined ? {} : { protocolName }),
    assignments,
  };
}

export function encodeSyncGroupResponse(apiVersion: number, response: KafkaSyncGroupResponse): Uint8Array {
  validateClassicGroupVersion('SyncGroup', apiVersion, syncGroupApiMaxVersion);
  const flexibleVersion = 4;
  const encoder = new KafkaEncoder();
  if (apiVersion >= 1) {
    encoder.writeInt32(response.throttleTimeMs);
  }
  encoder.writeInt16(response.errorCode);
  if (apiVersion >= 5) {
    classicGroupNullableString(encoder, response.protocolType, apiVersion, flexibleVersion);
    classicGroupNullableString(encoder, response.protocolName, apiVersion, flexibleVersion);
  }
  classicGroupBytes(encoder, response.assignment, apiVersion, flexibleVersion);
  if (apiVersion >= flexibleVersion) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeSyncGroupResponse(apiVersion: number, body: Uint8Array): KafkaSyncGroupResponse {
  validateClassicGroupVersion('SyncGroup', apiVersion, syncGroupApiMaxVersion);
  const flexibleVersion = 4;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 1 ? decoder.readInt32() : 0;
  const errorCode = decoder.readInt16();
  const protocolType = apiVersion >= 5
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : null;
  const protocolName = apiVersion >= 5
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : null;
  const assignment = readClassicGroupBytes(decoder, apiVersion, flexibleVersion);
  if (apiVersion >= flexibleVersion) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`SyncGroup v${apiVersion} response`);
  return { throttleTimeMs, errorCode, protocolType, protocolName, assignment };
}

export function encodeSyncGroupRequestV0(options: {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
  readonly assignments: readonly { readonly memberId: string; readonly assignment: Uint8Array }[];
}): Uint8Array {
  return encodeSyncGroupRequest(0, options);
}

export function decodeSyncGroupResponseV0(body: Uint8Array): {
  readonly errorCode: number;
  readonly assignment: Uint8Array;
} {
  const response = decodeSyncGroupResponse(0, body);
  return { errorCode: response.errorCode, assignment: response.assignment };
}

export function encodeHeartbeatRequest(apiVersion: number, request: KafkaHeartbeatRequest): Uint8Array {
  validateClassicGroupVersion('Heartbeat', apiVersion, heartbeatApiMaxVersion);
  if (apiVersion < 3 && request.groupInstanceId != null) {
    throw new KafkaProtocolError('Heartbeat static membership requires v3 or later');
  }
  const flexibleVersion = 4;
  const encoder = new KafkaEncoder();
  classicGroupString(encoder, request.groupId, apiVersion, flexibleVersion);
  encoder.writeInt32(request.generationId);
  classicGroupString(encoder, request.memberId, apiVersion, flexibleVersion);
  if (apiVersion >= 3) {
    classicGroupNullableString(encoder, request.groupInstanceId ?? null, apiVersion, flexibleVersion);
  }
  if (apiVersion >= flexibleVersion) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeHeartbeatRequest(apiVersion: number, body: Uint8Array): KafkaHeartbeatRequest {
  validateClassicGroupVersion('Heartbeat', apiVersion, heartbeatApiMaxVersion);
  const flexibleVersion = 4;
  const decoder = new KafkaDecoder(body);
  const groupId = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const generationId = decoder.readInt32();
  const memberId = readClassicGroupString(decoder, apiVersion, flexibleVersion);
  const groupInstanceId = apiVersion >= 3
    ? readClassicGroupNullableString(decoder, apiVersion, flexibleVersion)
    : undefined;
  if (apiVersion >= flexibleVersion) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`Heartbeat v${apiVersion} request`);
  return { groupId, generationId, memberId, ...(groupInstanceId === undefined ? {} : { groupInstanceId }) };
}

export function encodeHeartbeatResponse(
  apiVersion: number,
  response: KafkaHeartbeatResponse,
): Uint8Array {
  validateClassicGroupVersion('Heartbeat', apiVersion, heartbeatApiMaxVersion);
  const encoder = new KafkaEncoder();
  if (apiVersion >= 1) {
    encoder.writeInt32(response.throttleTimeMs);
  }
  encoder.writeInt16(response.errorCode);
  if (apiVersion >= 4) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeHeartbeatResponse(apiVersion: number, body: Uint8Array): KafkaHeartbeatResponse {
  validateClassicGroupVersion('Heartbeat', apiVersion, heartbeatApiMaxVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 1 ? decoder.readInt32() : 0;
  const errorCode = decoder.readInt16();
  if (apiVersion >= 4) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`Heartbeat v${apiVersion} response`);
  return { throttleTimeMs, errorCode };
}

export function encodeHeartbeatRequestV0(options: {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
}): Uint8Array {
  return encodeHeartbeatRequest(0, options);
}

export function decodeHeartbeatResponseV0(body: Uint8Array): number {
  return decodeHeartbeatResponse(0, body).errorCode;
}

export function encodeLeaveGroupRequestV0(options: {
  readonly groupId: string;
  readonly memberId: string;
}): Uint8Array {
  return encodeLeaveGroupRequest(0, options);
}

export function decodeLeaveGroupResponseV0(body: Uint8Array): number {
  return decodeLeaveGroupResponse(0, body).errorCode;
}

export function encodeLeaveGroupRequest(apiVersion: number, options: {
  readonly groupId: string;
  readonly memberId?: string;
  readonly members?: readonly KafkaLeaveGroupMember[];
}): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`LeaveGroup request version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 4;
  if (apiVersion < 3 && options.members?.some((member) => member.groupInstanceId != null)) {
    throw new KafkaProtocolError('LeaveGroup static membership requires v3 or later');
  }
  const members = options.members ?? (options.memberId === undefined
    ? undefined
    : [{ memberId: options.memberId }]);
  const encoder = new KafkaEncoder();
  if (flexible) {
    encoder.writeCompactString(options.groupId);
  } else {
    encoder.writeString(options.groupId);
  }
  const writeMember = (member: KafkaLeaveGroupMember, output: KafkaEncoder): void => {
    if (flexible) {
      output.writeCompactString(member.memberId).writeCompactNullableString(member.groupInstanceId ?? null);
      if (apiVersion >= 5) {
        output.writeCompactNullableString(member.reason ?? null);
      }
      output.writeTaggedFields();
    } else {
      output.writeString(member.memberId).writeNullableString(member.groupInstanceId ?? null);
    }
  };
  if (apiVersion < 3) {
    let member: KafkaLeaveGroupMember | undefined;
    if (options.memberId !== undefined) {
      member = { memberId: options.memberId };
    } else if (members?.length === 1) {
      member = members[0];
    }
    if (!member || (members && members.length !== 1)) {
      throw new KafkaProtocolError(`LeaveGroup v${apiVersion} requires exactly one member`);
    }
    if (flexible) {
      writeMember(member, encoder);
    } else {
      encoder.writeString(member.memberId);
    }
  } else {
    if (!members) {
      throw new KafkaProtocolError(`LeaveGroup v${apiVersion} requires a member list`);
    }
    if (flexible) {
      encoder.writeCompactArray(members, writeMember).writeTaggedFields();
    } else {
      encoder.writeArray(members, writeMember);
    }
  }
  return encoder.toUint8Array();
}

export function decodeLeaveGroupRequest(apiVersion: number, body: Uint8Array): {
  readonly groupId: string;
  readonly members: readonly KafkaLeaveGroupMember[];
} {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`LeaveGroup request version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 4;
  const decoder = new KafkaDecoder(body);
  const groupId = flexible ? decoder.readCompactString() : decoder.readString();
  let members: KafkaLeaveGroupMember[];
  if (apiVersion < 3) {
    members = [{ memberId: decoder.readString() }];
  } else {
    const readMember = (input: KafkaDecoder): KafkaLeaveGroupMember => {
      const member: KafkaLeaveGroupMember = {
        memberId: flexible ? input.readCompactString() : input.readString(),
        groupInstanceId: flexible ? input.readCompactNullableString() : input.readNullableString(),
        ...(apiVersion >= 5
          ? { reason: flexible ? input.readCompactNullableString() : input.readNullableString() }
          : {}),
      };
      if (flexible) {
        input.readTaggedFields();
      }
      return member;
    };
    members = flexible ? decoder.readCompactArray(readMember) : decoder.readArray(readMember);
    if (flexible) {
      decoder.readTaggedFields();
    }
  }
  decoder.expectEnd(`LeaveGroup v${apiVersion} request`);
  return { groupId, members };
}

export function encodeLeaveGroupResponse(apiVersion: number, response: {
  readonly errorCode: number;
  readonly throttleTimeMs?: number;
  readonly members?: readonly KafkaLeaveGroupMemberResponse[];
}): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`LeaveGroup response version ${apiVersion} is not supported`);
  }
  const throttleTimeMs = response.throttleTimeMs ?? 0;
  if (!Number.isSafeInteger(throttleTimeMs) || throttleTimeMs < 0 || throttleTimeMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('LeaveGroup response throttle time is outside its valid range');
  }
  const members = response.members ?? [];
  const encoder = new KafkaEncoder();
  if (apiVersion >= 1) {
    encoder.writeInt32(throttleTimeMs);
  }
  if (apiVersion < 3) {
    let errorCode = response.errorCode;
    if (errorCode === 0 && members.length === 1) {
      errorCode = members[0]!.errorCode;
    }
    return encoder.writeInt16(errorCode).toUint8Array();
  }
  const flexible = apiVersion >= 4;
  encoder.writeInt16(response.errorCode);
  const writeMember = (member: KafkaLeaveGroupMemberResponse, output: KafkaEncoder): void => {
    if (flexible) {
      output.writeCompactString(member.memberId)
        .writeCompactNullableString(member.groupInstanceId)
        .writeInt16(member.errorCode)
        .writeTaggedFields();
    } else {
      output.writeString(member.memberId)
        .writeNullableString(member.groupInstanceId)
        .writeInt16(member.errorCode);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(members, writeMember).writeTaggedFields();
  } else {
    encoder.writeArray(members, writeMember);
  }
  return encoder.toUint8Array();
}

export function decodeLeaveGroupResponse(apiVersion: number, body: Uint8Array): KafkaLeaveGroupResponse {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`LeaveGroup response version ${apiVersion} is not supported`);
  }
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 1 ? decoder.readInt32() : 0;
  const errorCode = decoder.readInt16();
  let members: KafkaLeaveGroupMemberResponse[] = [];
  if (apiVersion >= 3) {
    const flexible = apiVersion >= 4;
    const readMember = (input: KafkaDecoder): KafkaLeaveGroupMemberResponse => {
      const member = {
        memberId: flexible ? input.readCompactString() : input.readString(),
        groupInstanceId: flexible ? input.readCompactNullableString() : input.readNullableString(),
        errorCode: input.readInt16(),
      };
      if (flexible) {
        input.readTaggedFields();
      }
      return member;
    };
    members = flexible ? decoder.readCompactArray(readMember) : decoder.readArray(readMember);
    if (flexible) {
      decoder.readTaggedFields();
    }
  }
  decoder.expectEnd(`LeaveGroup v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('LeaveGroup response contains a negative throttle time');
  }
  return { errorCode, throttleTimeMs, members };
}

export function encodeOffsetFetchRequestV1(options: {
  readonly groupId: string;
  readonly topics: readonly KafkaTopicPartitions[];
}): Uint8Array {
  return encodeOffsetFetchRequest(1, options);
}

export function encodeOffsetFetchRequest(apiVersion: number, options: {
  readonly groupId?: string;
  readonly topics?: readonly KafkaTopicPartitions[] | null;
  readonly groups?: readonly {
    readonly groupId: string;
    readonly memberId?: string | null;
    readonly memberEpoch?: number;
    readonly topics: readonly KafkaTopicPartitions[] | null;
  }[];
  readonly requireStable?: boolean;
}): Uint8Array {
  const topics = options.topics?.map((topic) => ({
    name: topic.topic,
    ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
    partitions: topic.partitions,
  }));
  const groups = options.groups?.map((group) => ({
    groupId: group.groupId,
    ...(group.memberId === undefined ? {} : { memberId: group.memberId }),
    ...(group.memberEpoch === undefined ? {} : { memberEpoch: group.memberEpoch }),
    topics: group.topics === null
      ? null
      : group.topics.map((topic) => ({
        name: topic.topic,
        ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
        partitions: topic.partitions,
      })),
  }));
  return encodeOffsetFetchRequestProtocol(apiVersion, {
    ...(options.groupId === undefined ? {} : { groupId: options.groupId }),
    ...(options.topics === undefined ? {} : { topics: topics ?? null }),
    ...(groups === undefined ? {} : { groups }),
    ...(options.requireStable === undefined ? {} : { requireStable: options.requireStable }),
  });
}

export function decodeOffsetFetchResponseV1(body: Uint8Array): readonly KafkaOffsetFetchTopic[] {
  return decodeOffsetFetchResponse(1, body).topics;
}

export function decodeOffsetFetchResponse(apiVersion: number, body: Uint8Array): KafkaOffsetFetchResponse {
  const response = decodeOffsetFetchResponseProtocol(apiVersion, body);
  const toTopics = (topics: typeof response.topics): KafkaOffsetFetchTopic[] => topics.map((topic) => ({
    name: topic.name ?? topic.topicId ?? '',
    ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
    partitions: topic.partitions,
  }));
  return {
    errorCode: response.errorCode,
    throttleTimeMs: response.throttleTimeMs,
    topics: toTopics(response.topics),
    ...(response.groups.length === 0 ? {} : {
      groups: response.groups.map((group) => ({
        groupId: group.groupId,
        errorCode: group.errorCode,
        topics: toTopics(group.topics),
      })),
    }),
  };
}

export interface KafkaOffsetCommitRequestOptions {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
  readonly retentionTimeMs?: bigint;
  readonly topics: readonly {
    readonly name: string;
    readonly topicId?: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly offset: bigint;
      readonly committedLeaderEpoch?: number;
      readonly metadata?: string | null;
    }[];
  }[];
}

export interface KafkaOffsetCommitResponseTopic {
  readonly name: string;
  readonly topicId?: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

export interface KafkaOffsetCommitResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaOffsetCommitResponseTopic[];
}

export function encodeOffsetCommitRequest(apiVersion: number, options: KafkaOffsetCommitRequestOptions): Uint8Array {
  return encodeOffsetCommitRequestProtocol(apiVersion, {
    groupId: options.groupId,
    generationId: options.generationId,
    memberId: options.memberId,
    ...(options.groupInstanceId === undefined ? {} : { groupInstanceId: options.groupInstanceId }),
    ...(options.retentionTimeMs === undefined ? {} : { retentionTimeMs: options.retentionTimeMs }),
    topics: options.topics.map((topic) => ({
      name: topic.name,
      ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
      partitions: topic.partitions.map((partition) => ({
        partitionIndex: partition.partitionIndex,
        committedOffset: partition.offset,
        ...(partition.committedLeaderEpoch === undefined ? {} : {
          committedLeaderEpoch: partition.committedLeaderEpoch,
        }),
        ...(partition.metadata === undefined ? {} : { committedMetadata: partition.metadata }),
      })),
    })),
  });
}

export function encodeOffsetCommitRequestV2(options: {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
  readonly retentionTimeMs?: bigint;
  readonly topics: readonly {
    readonly name: string;
    readonly partitions: readonly { readonly partitionIndex: number; readonly offset: bigint }[];
  }[];
}): Uint8Array {
  return encodeOffsetCommitRequest(2, options);
}

export function decodeOffsetCommitResponse(apiVersion: number, body: Uint8Array): KafkaOffsetCommitResponse {
  const response = decodeOffsetCommitResponseProtocol(apiVersion, body);
  return {
    throttleTimeMs: response.throttleTimeMs,
    topics: response.topics.map((topic) => ({
      name: topic.name ?? topic.topicId ?? '',
      ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
      partitions: topic.partitions,
    })),
  };
}

export function decodeOffsetCommitResponseV2(body: Uint8Array): readonly KafkaOffsetCommitResponseTopic[] {
  return decodeOffsetCommitResponse(2, body).topics;
}

export function brokerError(errorCode: number, operation: string): KafkaBrokerError {
  return new KafkaBrokerError(errorCode, `Kafka ${operation} failed with error code ${errorCode}`);
}

export {
  decodeListOffsetsRequest,
  decodeListOffsetsRequestV1,
  decodeListOffsetsResponse,
  decodeListOffsetsResponseV1,
  encodeListOffsetsRequest,
  encodeListOffsetsRequestV1,
  encodeListOffsetsResponse,
  encodeListOffsetsResponseV1,
  listOffsetsApiKey,
} from './list-offsets.js';
export type {
  KafkaListOffsetsRequest,
  KafkaListOffsetsRequestPartition,
  KafkaListOffsetsRequestTopic,
  KafkaListOffsetsResponse,
  KafkaListOffsetsPartitionResponse,
  KafkaListOffsetsTopicResponse,
} from './list-offsets.js';

export type KafkaListOffsetsPartition = import('./list-offsets.js').KafkaListOffsetsPartitionResponse;
export type KafkaListOffsetsTopic = import('./list-offsets.js').KafkaListOffsetsTopicResponse;
