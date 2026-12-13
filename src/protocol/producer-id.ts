import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const initProducerIdApiKey = 22;
export const initProducerIdApiVersion = 0;
export const initProducerIdApiMinVersion = 0;
export const initProducerIdApiMaxVersion = 6;
export const initProducerIdFlexibleVersion = 2;
export const allocateProducerIdsApiKey = 67;
export const allocateProducerIdsApiVersion = 0;

export interface KafkaAllocateProducerIdsRequest {
  readonly brokerId: number;
  readonly brokerEpoch: bigint;
}

export interface KafkaAllocateProducerIdsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly producerIdStart: bigint;
  readonly producerIdLen: number;
}

export function encodeAllocateProducerIdsRequest(request: KafkaAllocateProducerIdsRequest): Uint8Array {
  if (!Number.isSafeInteger(request.brokerId) || request.brokerId < 0 || request.brokerId > 0x7fff_ffff ||
    request.brokerEpoch < -1n || request.brokerEpoch > 0x7fff_ffff_ffff_ffffn) {
    throw new KafkaProtocolError('AllocateProducerIds request has an invalid broker identity');
  }
  return new KafkaEncoder()
    .writeInt32(request.brokerId)
    .writeInt64(request.brokerEpoch)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeAllocateProducerIdsRequest(body: Uint8Array): KafkaAllocateProducerIdsRequest {
  const decoder = new KafkaDecoder(body);
  const request = {
    brokerId: decoder.readInt32(),
    brokerEpoch: decoder.readInt64(),
  };
  decoder.readTaggedFields();
  decoder.expectEnd('AllocateProducerIds v0 request');
  if (request.brokerId < 0 || request.brokerEpoch < -1n) {
    throw new KafkaProtocolError('AllocateProducerIds v0 request has an invalid broker identity');
  }
  return request;
}

export function encodeAllocateProducerIdsResponse(
  response: KafkaAllocateProducerIdsResponse,
): Uint8Array {
  if (!Number.isSafeInteger(response.throttleTimeMs) || response.throttleTimeMs < 0 ||
    response.throttleTimeMs > 0x7fff_ffff || !Number.isSafeInteger(response.errorCode) ||
    response.errorCode < -0x8000 || response.errorCode > 0x7fff ||
    response.producerIdStart < -1n || response.producerIdStart > 0x7fff_ffff_ffff_ffffn ||
    !Number.isSafeInteger(response.producerIdLen) || response.producerIdLen < 0 ||
    response.producerIdLen > 0x7fff_ffff) {
    throw new KafkaProtocolError('AllocateProducerIds response contains invalid fields');
  }
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeInt64(response.producerIdStart)
    .writeInt32(response.producerIdLen)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeAllocateProducerIdsResponse(body: Uint8Array): KafkaAllocateProducerIdsResponse {
  const decoder = new KafkaDecoder(body);
  const response = {
    throttleTimeMs: decoder.readInt32(),
    errorCode: decoder.readInt16(),
    producerIdStart: decoder.readInt64(),
    producerIdLen: decoder.readInt32(),
  };
  decoder.readTaggedFields();
  decoder.expectEnd('AllocateProducerIds v0 response');
  if (response.throttleTimeMs < 0 || response.producerIdStart < -1n || response.producerIdLen < 0 ||
    (response.errorCode === 0 && (response.producerIdStart < 0n || response.producerIdLen === 0))) {
    throw new KafkaProtocolError('AllocateProducerIds v0 response contains invalid fields');
  }
  return response;
}

export interface KafkaInitProducerIdRequestV0 {
  readonly transactionalId: string | null;
  readonly transactionTimeoutMs: number;
}

export interface KafkaInitProducerIdRequest extends KafkaInitProducerIdRequestV0 {
  readonly producerId?: bigint;
  readonly producerEpoch?: number;
  readonly enable2Pc?: boolean;
  readonly keepPreparedTxn?: boolean;
}

export interface KafkaInitProducerIdResponseV0 {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly producerId: bigint;
  readonly producerEpoch: number;
}

export interface KafkaInitProducerIdResponse extends KafkaInitProducerIdResponseV0 {
  readonly ongoingTxnProducerId?: bigint;
  readonly ongoingTxnProducerEpoch?: number;
}

export function encodeInitProducerIdRequestV0(
  request: KafkaInitProducerIdRequestV0 = { transactionalId: null, transactionTimeoutMs: 60_000 },
): Uint8Array {
  return encodeInitProducerIdRequest(0, request);
}

export function decodeInitProducerIdRequestV0(body: Uint8Array): KafkaInitProducerIdRequestV0 {
  return decodeInitProducerIdRequest(0, body);
}

export function encodeInitProducerIdRequest(
  apiVersion: number,
  request: KafkaInitProducerIdRequest = { transactionalId: null, transactionTimeoutMs: 60_000 },
): Uint8Array {
  validateInitProducerIdVersion(apiVersion);
  validateInitProducerIdRequest(request);
  const flexible = apiVersion >= initProducerIdFlexibleVersion;
  const encoder = new KafkaEncoder();
  if (flexible) {
    encoder.writeCompactNullableString(request.transactionalId);
  } else {
    encoder.writeNullableString(request.transactionalId);
  }
  encoder.writeInt32(request.transactionTimeoutMs);
  if (apiVersion >= 3) {
    encoder.writeInt64(request.producerId ?? -1n)
      .writeInt16(request.producerEpoch ?? -1);
  }
  if (apiVersion >= 6) {
    encoder.writeBoolean(request.enable2Pc ?? false)
      .writeBoolean(request.keepPreparedTxn ?? false);
  }
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeInitProducerIdRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaInitProducerIdRequest {
  validateInitProducerIdVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const flexible = apiVersion >= initProducerIdFlexibleVersion;
  const transactionalId = flexible ? decoder.readCompactNullableString() : decoder.readNullableString();
  const transactionTimeoutMs = decoder.readInt32();
  const producerId = apiVersion >= 3 ? decoder.readInt64() : -1n;
  const producerEpoch = apiVersion >= 3 ? decoder.readInt16() : -1;
  const enable2Pc = apiVersion >= 6 ? decoder.readBoolean() : false;
  const keepPreparedTxn = apiVersion >= 6 ? decoder.readBoolean() : false;
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`InitProducerId v${apiVersion} request`);
  const request = { transactionalId, transactionTimeoutMs, producerId, producerEpoch, enable2Pc, keepPreparedTxn };
  validateInitProducerIdRequest(request);
  return request;
}

export function encodeInitProducerIdResponseV0(
  response: KafkaInitProducerIdResponseV0,
): Uint8Array {
  return encodeInitProducerIdResponse(0, response);
}

export function decodeInitProducerIdResponseV0(body: Uint8Array): KafkaInitProducerIdResponseV0 {
  const response = decodeInitProducerIdResponse(0, body);
  return {
    throttleTimeMs: response.throttleTimeMs,
    errorCode: response.errorCode,
    producerId: response.producerId,
    producerEpoch: response.producerEpoch,
  };
}

export function encodeInitProducerIdResponse(
  apiVersion: number,
  response: KafkaInitProducerIdResponse,
): Uint8Array {
  validateInitProducerIdVersion(apiVersion);
  validateInitProducerIdResponse(response);
  const flexible = apiVersion >= initProducerIdFlexibleVersion;
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeInt64(response.producerId)
    .writeInt16(response.producerEpoch);
  if (apiVersion >= 6) {
    encoder.writeInt64(response.ongoingTxnProducerId ?? -1n)
      .writeInt16(response.ongoingTxnProducerEpoch ?? -1);
  }
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeInitProducerIdResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaInitProducerIdResponse {
  validateInitProducerIdVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const response = {
    throttleTimeMs: decoder.readInt32(),
    errorCode: decoder.readInt16(),
    producerId: decoder.readInt64(),
    producerEpoch: decoder.readInt16(),
    ...(apiVersion >= 6 ? {
      ongoingTxnProducerId: decoder.readInt64(),
      ongoingTxnProducerEpoch: decoder.readInt16(),
    } : {}),
  };
  if (apiVersion >= initProducerIdFlexibleVersion) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`InitProducerId v${apiVersion} response`);
  validateInitProducerIdResponse(response);
  return response;
}

function validateInitProducerIdVersion(apiVersion: number): void {
  if (!Number.isSafeInteger(apiVersion) || apiVersion < initProducerIdApiMinVersion ||
    apiVersion > initProducerIdApiMaxVersion) {
    throw new KafkaProtocolError(`InitProducerId API version ${apiVersion} is not supported`);
  }
}

function validateInitProducerIdRequest(request: KafkaInitProducerIdRequest): void {
  if (!Number.isSafeInteger(request.transactionTimeoutMs) || request.transactionTimeoutMs < -0x8000_0000 ||
    request.transactionTimeoutMs > 0x7fff_ffff || request.transactionalId === '' ||
    (request.transactionalId !== null && request.transactionTimeoutMs <= 0) ||
    (request.transactionalId !== null && typeof request.transactionalId !== 'string')) {
    throw new KafkaProtocolError('InitProducerId request contains invalid fields');
  }
  const producerId = request.producerId ?? -1n;
  const producerEpoch = request.producerEpoch ?? -1;
  if ((producerId === -1n) !== (producerEpoch === -1) || producerId < -1n ||
    producerId > 0x7fff_ffff_ffff_ffffn || !Number.isSafeInteger(producerEpoch) ||
    producerEpoch < -1 || producerEpoch > 0x7fff ||
    (request.enable2Pc !== undefined && typeof request.enable2Pc !== 'boolean') ||
    (request.keepPreparedTxn !== undefined && typeof request.keepPreparedTxn !== 'boolean')) {
    throw new KafkaProtocolError('InitProducerId request contains an invalid producer identity or flag');
  }
}

function validateInitProducerIdResponse(response: KafkaInitProducerIdResponse): void {
  const ongoingProducerId = response.ongoingTxnProducerId ?? -1n;
  const ongoingProducerEpoch = response.ongoingTxnProducerEpoch ?? -1;
  if (!Number.isSafeInteger(response.throttleTimeMs) || response.throttleTimeMs < 0 ||
    response.throttleTimeMs > 0x7fff_ffff || !Number.isSafeInteger(response.errorCode) ||
    response.errorCode < -0x8000 || response.errorCode > 0x7fff ||
    (response.producerId === -1n) !== (response.producerEpoch === -1) ||
    response.producerId < -1n || response.producerId > 0x7fff_ffff_ffff_ffffn ||
    !Number.isSafeInteger(response.producerEpoch) || response.producerEpoch < -1 || response.producerEpoch > 0x7fff ||
    (ongoingProducerId === -1n) !== (ongoingProducerEpoch === -1) || ongoingProducerId < -1n ||
    ongoingProducerId > 0x7fff_ffff_ffff_ffffn || !Number.isSafeInteger(ongoingProducerEpoch) ||
    ongoingProducerEpoch < -1 || ongoingProducerEpoch > 0x7fff) {
    throw new KafkaProtocolError('InitProducerId response contains invalid fields');
  }
}
