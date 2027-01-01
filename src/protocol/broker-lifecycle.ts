import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const brokerRegistrationApiKey = 62;
export const brokerRegistrationMinVersion = 0;
export const brokerRegistrationMaxVersion = 4;
export const brokerHeartbeatApiKey = 63;
export const brokerHeartbeatMinVersion = 0;
export const brokerHeartbeatMaxVersion = 2;
export const unregisterBrokerApiKey = 64;
export const unregisterBrokerMinVersion = 0;
export const unregisterBrokerMaxVersion = 0;

export interface KafkaBrokerRegistrationEndpoint {
  readonly name: string;
  readonly host: string;
  readonly port: number;
  readonly securityProtocol: number;
}

export interface KafkaBrokerFeature {
  readonly name: string;
  readonly minSupportedVersion: number;
  readonly maxSupportedVersion: number;
}

export interface KafkaBrokerRegistrationRequest {
  readonly brokerId: number;
  readonly clusterId: string;
  readonly incarnationId: string;
  readonly listeners: readonly KafkaBrokerRegistrationEndpoint[];
  readonly features: readonly KafkaBrokerFeature[];
  readonly rack: string | null;
  readonly isMigratingZkBroker: boolean;
  readonly logDirs: readonly string[];
  readonly previousBrokerEpoch: bigint;
}

export interface KafkaBrokerRegistrationResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly brokerEpoch: bigint;
}

export interface KafkaBrokerHeartbeatRequest {
  readonly brokerId: number;
  readonly brokerEpoch: bigint;
  readonly currentMetadataOffset: bigint;
  readonly wantFence: boolean;
  readonly wantShutDown: boolean;
  readonly offlineLogDirs: readonly string[];
  readonly cordonedLogDirs: readonly string[] | null;
}

export interface KafkaBrokerHeartbeatResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly isCaughtUp: boolean;
  readonly isFenced: boolean;
  readonly shouldShutDown: boolean;
}

export interface KafkaUnregisterBrokerRequest {
  readonly brokerId: number;
}

export interface KafkaUnregisterBrokerResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

function uuidBytes(value: string, label: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError(`${label} must be a 16-byte base64url UUID`);
  }
  return bytes;
}

function readUuid(decoder: KafkaDecoder): string {
  return Buffer.from(decoder.readRawBytesView(16)).toString('base64url');
}

function validateApiVersion(apiVersion: number, minVersion: number, maxVersion: number, name: string): void {
  if (!Number.isSafeInteger(apiVersion) || apiVersion < minVersion || apiVersion > maxVersion) {
    throw new KafkaProtocolError(`${name} API version ${apiVersion} is not supported`);
  }
}

function encodeUuidArray(values: readonly string[], label: string): Uint8Array {
  return new KafkaEncoder().writeCompactArray(values, (value, output) => {
    output.writeRawBytes(uuidBytes(value, label));
  }).toUint8Array();
}

function decodeUuidArray(bytes: Uint8Array, label: string): string[] {
  const decoder = new KafkaDecoder(bytes);
  const values = decoder.readCompactArray((input) => readUuid(input));
  decoder.expectEnd(label);
  return values;
}

export function encodeBrokerRegistrationRequest(
  apiVersion: number,
  request: KafkaBrokerRegistrationRequest,
): Uint8Array {
  validateApiVersion(apiVersion, brokerRegistrationMinVersion, brokerRegistrationMaxVersion, 'BrokerRegistration');
  if (!Number.isSafeInteger(request.brokerId) || request.brokerId < 0 || request.clusterId.length === 0 ||
    request.listeners.length === 0 ||
    (apiVersion >= 2 && request.logDirs.length === 0) ||
    (apiVersion >= 3 && request.previousBrokerEpoch < -1n)) {
    throw new KafkaProtocolError('BrokerRegistration request contains invalid broker identity or capabilities');
  }
  for (const feature of request.features) {
    if (feature.name.length === 0 || !Number.isSafeInteger(feature.minSupportedVersion) ||
      feature.minSupportedVersion < 0 || feature.minSupportedVersion > 0x7fff ||
      !Number.isSafeInteger(feature.maxSupportedVersion) ||
      feature.maxSupportedVersion < feature.minSupportedVersion || feature.maxSupportedVersion > 0x7fff) {
      throw new KafkaProtocolError('BrokerRegistration request contains an invalid feature range');
    }
  }
  // Match the Java builder for controllers predating the zero minimum.
  const features = apiVersion < 4 ? request.features.filter((feature) => feature.minSupportedVersion !== 0) : request.features;
  const output = new KafkaEncoder()
    .writeInt32(request.brokerId)
    .writeCompactString(request.clusterId)
    .writeRawBytes(uuidBytes(request.incarnationId, 'Kafka broker incarnation ID'))
    .writeCompactArray(request.listeners, (listener, encoder) => {
      if (listener.name.length === 0 || listener.host.length === 0 ||
        !Number.isSafeInteger(listener.port) || listener.port < 0 || listener.port > 0xffff ||
        !Number.isSafeInteger(listener.securityProtocol) || listener.securityProtocol < 0 ||
        listener.securityProtocol > 3) {
        throw new KafkaProtocolError('BrokerRegistration request contains an invalid listener');
      }
      encoder.writeCompactString(listener.name)
        .writeCompactString(listener.host)
        .writeUInt16(listener.port)
        .writeInt16(listener.securityProtocol)
        .writeTaggedFields();
    })
    .writeCompactArray(features, (feature, encoder) => {
      encoder.writeCompactString(feature.name)
        .writeInt16(feature.minSupportedVersion)
        .writeInt16(feature.maxSupportedVersion)
        .writeTaggedFields();
    })
    .writeCompactNullableString(request.rack);
  if (apiVersion >= 1) {
    output.writeBoolean(request.isMigratingZkBroker);
  }
  if (apiVersion >= 2) {
    output.writeCompactArray(request.logDirs, (directoryId, encoder) => {
      encoder.writeRawBytes(uuidBytes(directoryId, 'Kafka log directory ID'));
    });
  }
  if (apiVersion >= 3) {
    output.writeInt64(request.previousBrokerEpoch);
  }
  return output.writeTaggedFields().toUint8Array();
}

export function decodeBrokerRegistrationRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaBrokerRegistrationRequest {
  validateApiVersion(apiVersion, brokerRegistrationMinVersion, brokerRegistrationMaxVersion, 'BrokerRegistration');
  const decoder = new KafkaDecoder(body);
  const brokerId = decoder.readInt32();
  const clusterId = decoder.readCompactString();
  const incarnationId = readUuid(decoder);
  const listeners = decoder.readCompactArray((input) => {
    const listener = {
      name: input.readCompactString(),
      host: input.readCompactString(),
      port: input.readUInt16(),
      securityProtocol: input.readInt16(),
    };
    input.readTaggedFields();
    return listener;
  });
  const features = decoder.readCompactArray((input) => {
    const feature = {
      name: input.readCompactString(),
      minSupportedVersion: input.readInt16(),
      maxSupportedVersion: input.readInt16(),
    };
    input.readTaggedFields();
    return feature;
  });
  const rack = decoder.readCompactNullableString();
  const isMigratingZkBroker = apiVersion >= 1 ? decoder.readBoolean() : false;
  const logDirs = apiVersion >= 2 ? decoder.readCompactArray((input) => readUuid(input)) : [];
  const previousBrokerEpoch = apiVersion >= 3 ? decoder.readInt64() : -1n;
  decoder.readTaggedFields();
  decoder.expectEnd(`BrokerRegistration v${apiVersion} request`);
  if (brokerId < 0 || clusterId.length === 0 || listeners.length === 0 ||
    (apiVersion >= 2 && logDirs.length === 0) || previousBrokerEpoch < -1n ||
    listeners.some(({ name, host, port, securityProtocol }) => name.length === 0 || host.length === 0 ||
      port < 0 || securityProtocol < 0 || securityProtocol > 3) ||
    features.some(({ name, minSupportedVersion, maxSupportedVersion }) => name.length === 0 ||
      minSupportedVersion < 0 || maxSupportedVersion < minSupportedVersion)) {
    throw new KafkaProtocolError('BrokerRegistration request contains invalid broker identity or capabilities');
  }
  if (new Set(listeners.map(({ name }) => name)).size !== listeners.length ||
    new Set(features.map(({ name }) => name)).size !== features.length || new Set(logDirs).size !== logDirs.length) {
    throw new KafkaProtocolError('BrokerRegistration request repeats a listener, feature, or log directory');
  }
  return {
    brokerId,
    clusterId,
    incarnationId,
    listeners,
    features,
    rack,
    isMigratingZkBroker,
    logDirs,
    previousBrokerEpoch,
  };
}

export function encodeBrokerRegistrationResponse(response: KafkaBrokerRegistrationResponse): Uint8Array {
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeInt64(response.brokerEpoch)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeBrokerRegistrationResponse(body: Uint8Array): KafkaBrokerRegistrationResponse {
  const decoder = new KafkaDecoder(body);
  const response = {
    throttleTimeMs: decoder.readInt32(),
    errorCode: decoder.readInt16(),
    brokerEpoch: decoder.readInt64(),
  };
  decoder.readTaggedFields();
  decoder.expectEnd('BrokerRegistration response');
  if (response.throttleTimeMs < 0 || response.brokerEpoch < -1n) {
    throw new KafkaProtocolError('BrokerRegistration response contains invalid fields');
  }
  return response;
}

export function encodeBrokerHeartbeatRequest(
  apiVersion: number,
  request: KafkaBrokerHeartbeatRequest,
): Uint8Array {
  validateApiVersion(apiVersion, brokerHeartbeatMinVersion, brokerHeartbeatMaxVersion, 'BrokerHeartbeat');
  if (!Number.isSafeInteger(request.brokerId) || request.brokerId < 0 || request.brokerEpoch < 0n ||
    request.currentMetadataOffset < -1n) {
    throw new KafkaProtocolError('BrokerHeartbeat request contains invalid broker identity or metadata offset');
  }
  const output = new KafkaEncoder()
    .writeInt32(request.brokerId)
    .writeInt64(request.brokerEpoch)
    .writeInt64(request.currentMetadataOffset)
    .writeBoolean(request.wantFence)
    .writeBoolean(request.wantShutDown);
  const fields = new Map<number, Uint8Array>();
  if (apiVersion >= 1) {
    fields.set(0, encodeUuidArray(request.offlineLogDirs, 'Kafka offline log directory ID'));
  }
  if (apiVersion >= 2 && request.cordonedLogDirs !== null) {
    const encoded = new KafkaEncoder().writeCompactNullableArray(request.cordonedLogDirs, (value, encoder) => {
      encoder.writeRawBytes(uuidBytes(value, 'Kafka cordoned log directory ID'));
    }).toUint8Array();
    fields.set(1, encoded);
  }
  return output.writeTaggedFields(fields).toUint8Array();
}

export function decodeBrokerHeartbeatRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaBrokerHeartbeatRequest {
  validateApiVersion(apiVersion, brokerHeartbeatMinVersion, brokerHeartbeatMaxVersion, 'BrokerHeartbeat');
  const decoder = new KafkaDecoder(body);
  const brokerId = decoder.readInt32();
  const brokerEpoch = decoder.readInt64();
  const currentMetadataOffset = decoder.readInt64();
  const wantFence = decoder.readBoolean();
  const wantShutDown = decoder.readBoolean();
  const fields = decoder.readTaggedFields();
  const offlineLogDirsTag = fields.get(0);
  const cordonedLogDirsTag = fields.get(1);
  const offlineLogDirs = apiVersion >= 1 && offlineLogDirsTag
    ? decodeUuidArray(offlineLogDirsTag, 'BrokerHeartbeat offline log directories')
    : [];
  let cordonedLogDirs: readonly string[] | null = null;
  if (apiVersion >= 2 && cordonedLogDirsTag) {
    const input = new KafkaDecoder(cordonedLogDirsTag);
    cordonedLogDirs = input.readCompactArray((nested) => readUuid(nested), true);
    input.expectEnd('BrokerHeartbeat cordoned log directories');
  }
  decoder.expectEnd(`BrokerHeartbeat v${apiVersion} request`);
  if (brokerId < 0 || brokerEpoch < 0n || currentMetadataOffset < -1n) {
    throw new KafkaProtocolError('BrokerHeartbeat request contains invalid broker identity or metadata offset');
  }
  return {
    brokerId,
    brokerEpoch,
    currentMetadataOffset,
    wantFence,
    wantShutDown,
    offlineLogDirs,
    cordonedLogDirs,
  };
}

export function encodeBrokerHeartbeatResponse(response: KafkaBrokerHeartbeatResponse): Uint8Array {
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeBoolean(response.isCaughtUp)
    .writeBoolean(response.isFenced)
    .writeBoolean(response.shouldShutDown)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeBrokerHeartbeatResponse(body: Uint8Array): KafkaBrokerHeartbeatResponse {
  const decoder = new KafkaDecoder(body);
  const response = {
    throttleTimeMs: decoder.readInt32(),
    errorCode: decoder.readInt16(),
    isCaughtUp: decoder.readBoolean(),
    isFenced: decoder.readBoolean(),
    shouldShutDown: decoder.readBoolean(),
  };
  decoder.readTaggedFields();
  decoder.expectEnd('BrokerHeartbeat response');
  if (response.throttleTimeMs < 0) {
    throw new KafkaProtocolError('BrokerHeartbeat response contains a negative throttle time');
  }
  return response;
}

export function encodeUnregisterBrokerRequest(
  apiVersion: number,
  request: KafkaUnregisterBrokerRequest,
): Uint8Array {
  validateApiVersion(apiVersion, unregisterBrokerMinVersion, unregisterBrokerMaxVersion, 'UnregisterBroker');
  if (!Number.isSafeInteger(request.brokerId) || request.brokerId < -0x8000_0000 ||
    request.brokerId > 0x7fff_ffff) {
    throw new KafkaProtocolError('UnregisterBroker broker ID must be an INT32');
  }
  return new KafkaEncoder().writeInt32(request.brokerId).writeTaggedFields().toUint8Array();
}

export function decodeUnregisterBrokerRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaUnregisterBrokerRequest {
  validateApiVersion(apiVersion, unregisterBrokerMinVersion, unregisterBrokerMaxVersion, 'UnregisterBroker');
  const decoder = new KafkaDecoder(body);
  const request = { brokerId: decoder.readInt32() };
  decoder.readTaggedFields();
  decoder.expectEnd('UnregisterBroker request');
  return request;
}

export function encodeUnregisterBrokerResponse(response: KafkaUnregisterBrokerResponse): Uint8Array {
  if (!Number.isSafeInteger(response.throttleTimeMs) || response.throttleTimeMs < 0 ||
    response.throttleTimeMs > 0x7fff_ffff || !Number.isSafeInteger(response.errorCode) ||
    response.errorCode < -0x8000 || response.errorCode > 0x7fff) {
    throw new KafkaProtocolError('UnregisterBroker response contains invalid fields');
  }
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeUnregisterBrokerResponse(body: Uint8Array): KafkaUnregisterBrokerResponse {
  const decoder = new KafkaDecoder(body);
  const response = {
    throttleTimeMs: decoder.readInt32(),
    errorCode: decoder.readInt16(),
    errorMessage: decoder.readCompactNullableString(),
  };
  decoder.readTaggedFields();
  decoder.expectEnd('UnregisterBroker response');
  if (response.throttleTimeMs < 0) {
    throw new KafkaProtocolError('UnregisterBroker response contains an invalid throttle time');
  }
  return response;
}
