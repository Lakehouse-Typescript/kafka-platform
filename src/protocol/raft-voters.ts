import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const addRaftVoterApiKey = 80;
export const addRaftVoterMinVersion = 0;
export const addRaftVoterMaxVersion = 1;
export const removeRaftVoterApiKey = 81;
export const removeRaftVoterMinVersion = 0;
export const removeRaftVoterMaxVersion = 0;
export const updateRaftVoterApiKey = 82;
export const updateRaftVoterMinVersion = 0;
export const updateRaftVoterMaxVersion = 0;

export interface KafkaRaftVoterListener {
  readonly name: string;
  readonly host: string;
  readonly port: number;
}

export interface KafkaAddRaftVoterRequest {
  readonly clusterId: string | null;
  readonly timeoutMs: number;
  readonly voterId: number;
  readonly voterDirectoryId: string;
  readonly listeners: readonly KafkaRaftVoterListener[];
  readonly ackWhenCommitted?: boolean;
}

export interface KafkaRemoveRaftVoterRequest {
  readonly clusterId: string | null;
  readonly voterId: number;
  readonly voterDirectoryId: string;
}

export interface KafkaUpdateRaftVoterRequest {
  readonly clusterId: string | null;
  readonly currentLeaderEpoch: number;
  readonly voterId: number;
  readonly voterDirectoryId: string;
  readonly listeners: readonly KafkaRaftVoterListener[];
  readonly minSupportedKRaftVersion: number;
  readonly maxSupportedKRaftVersion: number;
}

export interface KafkaUpdateRaftVoterCurrentLeader {
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly host: string;
  readonly port: number;
}

export interface KafkaUpdateRaftVoterResponse {
  readonly throttleTimeMs?: number;
  readonly errorCode: number;
  readonly currentLeader: KafkaUpdateRaftVoterCurrentLeader;
}

export interface KafkaRaftVoterResponse {
  readonly throttleTimeMs?: number;
  readonly errorCode: number;
  readonly errorMessage?: string | null;
}

export type KafkaAddRaftVoterResponse = KafkaRaftVoterResponse;
export type KafkaRemoveRaftVoterResponse = KafkaRaftVoterResponse;

function assertApiVersion(apiVersion: number, apiName: string, maximum: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > maximum) {
    throw new KafkaProtocolError(`${apiName} API version ${apiVersion} is not supported`);
  }
}

function assertVoterId(voterId: number): void {
  if (!Number.isSafeInteger(voterId) || voterId < 0 || voterId > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka voter ID must be a non-negative INT32');
  }
}

function assertKRaftVersionRange(minimum: number, maximum: number): void {
  if (!Number.isSafeInteger(minimum) || minimum < 0 || maximum > 0x7fff ||
    !Number.isSafeInteger(maximum) || maximum < minimum) {
    throw new KafkaProtocolError('Kafka voter KRaft version range must be a valid non-negative INT16 range');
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

function validateListeners(listeners: readonly KafkaRaftVoterListener[]): void {
  if (listeners.length === 0) {
    throw new KafkaProtocolError('Kafka voter must advertise at least one listener');
  }
  const names = new Set<string>();
  for (const listener of listeners) {
    if (!listener.name || !listener.host || !Number.isSafeInteger(listener.port) || listener.port < 1 ||
      listener.port > 0xffff || names.has(listener.name)) {
      throw new KafkaProtocolError('Kafka voter listener names must be unique and listener addresses must be valid');
    }
    names.add(listener.name);
  }
}

export function encodeAddRaftVoterRequest(
  apiVersion: number,
  request: KafkaAddRaftVoterRequest,
): Uint8Array {
  assertApiVersion(apiVersion, 'AddRaftVoter', addRaftVoterMaxVersion);
  assertVoterId(request.voterId);
  validateListeners(request.listeners);
  const encoder = new KafkaEncoder()
    .writeCompactNullableString(request.clusterId)
    .writeInt32(request.timeoutMs)
    .writeInt32(request.voterId)
    .writeRawBytes(encodeKafkaUuid(request.voterDirectoryId, 'Kafka voter directory ID'))
    .writeCompactArray(request.listeners, (listener, output) => {
      output.writeCompactString(listener.name)
        .writeCompactString(listener.host)
        .writeUInt16(listener.port)
        .writeTaggedFields();
    });
  if (apiVersion >= 1) {
    encoder.writeBoolean(request.ackWhenCommitted ?? true);
  }
  return encoder.writeTaggedFields().toUint8Array();
}

export function decodeAddRaftVoterRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAddRaftVoterRequest {
  assertApiVersion(apiVersion, 'AddRaftVoter', addRaftVoterMaxVersion);
  const decoder = new KafkaDecoder(body);
  const clusterId = decoder.readCompactNullableString();
  const timeoutMs = decoder.readInt32();
  const voterId = decoder.readInt32();
  const voterDirectoryId = decodeKafkaUuid(decoder.readRawBytesView(16), 'Kafka voter directory ID');
  const listeners = readRequiredCompactArray(decoder, 'Kafka voter listeners', (input) => {
    const listener = {
      name: input.readCompactString(),
      host: input.readCompactString(),
      port: input.readUInt16(),
    };
    input.readTaggedFields();
    return listener;
  });
  const ackWhenCommitted = apiVersion >= 1 ? decoder.readBoolean() : undefined;
  decoder.readTaggedFields();
  decoder.expectEnd(`AddRaftVoter v${apiVersion} request`);
  assertVoterId(voterId);
  validateListeners(listeners);
  return {
    clusterId,
    timeoutMs,
    voterId,
    voterDirectoryId,
    listeners,
    ...(ackWhenCommitted === undefined ? {} : { ackWhenCommitted }),
  };
}

export function encodeRemoveRaftVoterRequest(request: KafkaRemoveRaftVoterRequest): Uint8Array {
  assertVoterId(request.voterId);
  return new KafkaEncoder()
    .writeCompactNullableString(request.clusterId)
    .writeInt32(request.voterId)
    .writeRawBytes(encodeKafkaUuid(request.voterDirectoryId, 'Kafka voter directory ID'))
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeRemoveRaftVoterRequest(body: Uint8Array): KafkaRemoveRaftVoterRequest {
  const decoder = new KafkaDecoder(body);
  const request = {
    clusterId: decoder.readCompactNullableString(),
    voterId: decoder.readInt32(),
    voterDirectoryId: decodeKafkaUuid(decoder.readRawBytesView(16), 'Kafka voter directory ID'),
  };
  decoder.readTaggedFields();
  decoder.expectEnd('RemoveRaftVoter v0 request');
  assertVoterId(request.voterId);
  return request;
}

export function encodeAddRaftVoterResponse(
  apiVersion: number,
  response: KafkaAddRaftVoterResponse,
): Uint8Array {
  assertApiVersion(apiVersion, 'AddRaftVoter', addRaftVoterMaxVersion);
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs ?? 0)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage ?? null)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeAddRaftVoterResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaAddRaftVoterResponse {
  assertApiVersion(apiVersion, 'AddRaftVoter', addRaftVoterMaxVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  decoder.readTaggedFields();
  decoder.expectEnd(`AddRaftVoter v${apiVersion} response`);
  return { throttleTimeMs, errorCode, errorMessage };
}

export function encodeRemoveRaftVoterResponse(response: KafkaRemoveRaftVoterResponse): Uint8Array {
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs ?? 0)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage ?? null)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeRemoveRaftVoterResponse(body: Uint8Array): KafkaRemoveRaftVoterResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  decoder.readTaggedFields();
  decoder.expectEnd('RemoveRaftVoter v0 response');
  return { throttleTimeMs, errorCode, errorMessage };
}

export function encodeUpdateRaftVoterRequest(
  apiVersion: number,
  request: KafkaUpdateRaftVoterRequest,
): Uint8Array {
  assertApiVersion(apiVersion, 'UpdateRaftVoter', updateRaftVoterMaxVersion);
  assertVoterId(request.voterId);
  if (!Number.isSafeInteger(request.currentLeaderEpoch) || request.currentLeaderEpoch < -1 ||
    request.currentLeaderEpoch > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka voter current leader epoch must be -1 or a non-negative INT32');
  }
  assertKRaftVersionRange(request.minSupportedKRaftVersion, request.maxSupportedKRaftVersion);
  validateListeners(request.listeners);
  return new KafkaEncoder()
    .writeCompactNullableString(request.clusterId)
    .writeInt32(request.currentLeaderEpoch)
    .writeInt32(request.voterId)
    .writeRawBytes(encodeKafkaUuid(request.voterDirectoryId, 'Kafka voter directory ID'))
    .writeCompactArray(request.listeners, (listener, output) => {
      output.writeCompactString(listener.name)
        .writeCompactString(listener.host)
        .writeUInt16(listener.port)
        .writeTaggedFields();
    })
    .writeInt16(request.minSupportedKRaftVersion)
    .writeInt16(request.maxSupportedKRaftVersion)
    .writeTaggedFields()
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeUpdateRaftVoterRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaUpdateRaftVoterRequest {
  assertApiVersion(apiVersion, 'UpdateRaftVoter', updateRaftVoterMaxVersion);
  const decoder = new KafkaDecoder(body);
  const clusterId = decoder.readCompactNullableString();
  const currentLeaderEpoch = decoder.readInt32();
  const voterId = decoder.readInt32();
  const voterDirectoryId = decodeKafkaUuid(decoder.readRawBytesView(16), 'Kafka voter directory ID');
  const listeners = readRequiredCompactArray(decoder, 'Kafka voter listeners', (input) => {
    const listener = {
      name: input.readCompactString(),
      host: input.readCompactString(),
      port: input.readUInt16(),
    };
    input.readTaggedFields();
    return listener;
  });
  const minSupportedKRaftVersion = decoder.readInt16();
  const maxSupportedKRaftVersion = decoder.readInt16();
  decoder.readTaggedFields();
  decoder.readTaggedFields();
  decoder.expectEnd(`UpdateRaftVoter v${apiVersion} request`);
  return {
    clusterId,
    currentLeaderEpoch,
    voterId,
    voterDirectoryId,
    listeners,
    minSupportedKRaftVersion,
    maxSupportedKRaftVersion,
  };
}

export function encodeUpdateRaftVoterResponse(
  apiVersion: number,
  response: KafkaUpdateRaftVoterResponse,
): Uint8Array {
  assertApiVersion(apiVersion, 'UpdateRaftVoter', updateRaftVoterMaxVersion);
  const leader = new KafkaEncoder()
    .writeInt32(response.currentLeader.leaderId)
    .writeInt32(response.currentLeader.leaderEpoch)
    .writeCompactString(response.currentLeader.host)
    .writeInt32(response.currentLeader.port)
    .writeTaggedFields()
    .toUint8Array();
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs ?? 0)
    .writeInt16(response.errorCode)
    .writeTaggedFields(new Map([[0, leader]]))
    .toUint8Array();
}

export function decodeUpdateRaftVoterResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaUpdateRaftVoterResponse {
  assertApiVersion(apiVersion, 'UpdateRaftVoter', updateRaftVoterMaxVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const taggedFields = decoder.readTaggedFields();
  const leaderBytes = taggedFields.get(0);
  if (leaderBytes === undefined) {
    throw new KafkaProtocolError('UpdateRaftVoter response is missing the current leader');
  }
  const leaderDecoder = new KafkaDecoder(leaderBytes);
  const currentLeader = {
    leaderId: leaderDecoder.readInt32(),
    leaderEpoch: leaderDecoder.readInt32(),
    host: leaderDecoder.readCompactString(),
    port: leaderDecoder.readInt32(),
  };
  leaderDecoder.readTaggedFields();
  leaderDecoder.expectEnd('UpdateRaftVoter current leader');
  decoder.expectEnd(`UpdateRaftVoter v${apiVersion} response`);
  return { throttleTimeMs, errorCode, currentLeader };
}
