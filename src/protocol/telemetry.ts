import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const getTelemetrySubscriptionsApiKey = 71;
export const getTelemetrySubscriptionsMinVersion = 0;
export const getTelemetrySubscriptionsMaxVersion = 0;
export const pushTelemetryApiKey = 72;
export const pushTelemetryMinVersion = 0;
export const pushTelemetryMaxVersion = 0;

export interface KafkaGetTelemetrySubscriptionsRequest {
  readonly clientInstanceId: string;
}

export interface KafkaGetTelemetrySubscriptionsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly clientInstanceId: string;
  readonly subscriptionId: number;
  readonly acceptedCompressionTypes: readonly number[];
  readonly pushIntervalMs: number;
  readonly telemetryMaxBytes: number;
  readonly deltaTemporality: boolean;
  readonly requestedMetrics: readonly string[];
}

export interface KafkaPushTelemetryRequest {
  readonly clientInstanceId: string;
  readonly subscriptionId: number;
  readonly terminating: boolean;
  readonly compressionType: number;
  readonly metrics: Uint8Array;
}

export interface KafkaPushTelemetryResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
}

function assertVersion(name: string, apiVersion: number): void {
  if (apiVersion !== 0) {
    throw new KafkaProtocolError(`${name} API version ${apiVersion} is not supported`);
  }
}

function validateInt32(name: string, value: number): void {
  if (!Number.isSafeInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be an INT32`);
  }
}

function validateErrorCode(name: string, value: number): void {
  if (!Number.isSafeInteger(value) || value < -0x8000 || value > 0x7fff) {
    throw new KafkaProtocolError(`${name} must be an INT16`);
  }
}

export function encodeGetTelemetrySubscriptionsRequest(
  apiVersion: number,
  request: KafkaGetTelemetrySubscriptionsRequest,
): Uint8Array {
  assertVersion('GetTelemetrySubscriptions', apiVersion);
  return new KafkaEncoder()
    .writeRawBytes(encodeKafkaUuid(request.clientInstanceId, 'Client telemetry instance ID'))
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeGetTelemetrySubscriptionsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaGetTelemetrySubscriptionsRequest {
  assertVersion('GetTelemetrySubscriptions', apiVersion);
  const input = new KafkaDecoder(body);
  const clientInstanceId = decodeKafkaUuid(input.readRawBytesView(16), 'Client telemetry instance ID');
  input.readTaggedFields();
  input.expectEnd('GetTelemetrySubscriptions request');
  return { clientInstanceId };
}

export function encodeGetTelemetrySubscriptionsResponse(
  apiVersion: number,
  response: KafkaGetTelemetrySubscriptionsResponse,
): Uint8Array {
  assertVersion('GetTelemetrySubscriptions', apiVersion);
  validateInt32('GetTelemetrySubscriptions throttle time', response.throttleTimeMs);
  validateErrorCode('GetTelemetrySubscriptions error code', response.errorCode);
  validateInt32('GetTelemetrySubscriptions subscription ID', response.subscriptionId);
  validateInt32('GetTelemetrySubscriptions push interval', response.pushIntervalMs);
  validateInt32('GetTelemetrySubscriptions maximum telemetry size', response.telemetryMaxBytes);
  for (const compressionType of response.acceptedCompressionTypes) {
    if (!Number.isSafeInteger(compressionType) || compressionType < -0x80 || compressionType > 0x7f) {
      throw new KafkaProtocolError('GetTelemetrySubscriptions compression types must be INT8 values');
    }
  }
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeRawBytes(encodeKafkaUuid(response.clientInstanceId, 'Client telemetry instance ID'))
    .writeInt32(response.subscriptionId)
    .writeCompactArray(response.acceptedCompressionTypes, (compressionType, output) => {
      output.writeInt8(compressionType);
    })
    .writeInt32(response.pushIntervalMs)
    .writeInt32(response.telemetryMaxBytes)
    .writeBoolean(response.deltaTemporality)
    .writeCompactArray(response.requestedMetrics, (metric, output) => {
      output.writeCompactString(metric);
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeGetTelemetrySubscriptionsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaGetTelemetrySubscriptionsResponse {
  assertVersion('GetTelemetrySubscriptions', apiVersion);
  const input = new KafkaDecoder(body);
  const throttleTimeMs = input.readInt32();
  const errorCode = input.readInt16();
  const clientInstanceId = decodeKafkaUuid(input.readRawBytesView(16), 'Client telemetry instance ID');
  const subscriptionId = input.readInt32();
  const acceptedCompressionTypes = input.readCompactArray((entry) => entry.readInt8(), true);
  const pushIntervalMs = input.readInt32();
  const telemetryMaxBytes = input.readInt32();
  const deltaTemporality = input.readBoolean();
  const requestedMetrics = input.readCompactArray((entry) => entry.readCompactString(), true);
  input.readTaggedFields();
  input.expectEnd('GetTelemetrySubscriptions response');
  if (throttleTimeMs < 0 || acceptedCompressionTypes === null || pushIntervalMs < 0 ||
    telemetryMaxBytes < 0 || requestedMetrics === null) {
    throw new KafkaProtocolError('GetTelemetrySubscriptions response contains invalid fields');
  }
  return {
    throttleTimeMs,
    errorCode,
    clientInstanceId,
    subscriptionId,
    acceptedCompressionTypes,
    pushIntervalMs,
    telemetryMaxBytes,
    deltaTemporality,
    requestedMetrics,
  };
}

export function encodePushTelemetryRequest(
  apiVersion: number,
  request: KafkaPushTelemetryRequest,
): Uint8Array {
  assertVersion('PushTelemetry', apiVersion);
  validateInt32('PushTelemetry subscription ID', request.subscriptionId);
  if (!Number.isSafeInteger(request.compressionType) || request.compressionType < -0x80 ||
    request.compressionType > 0x7f) {
    throw new KafkaProtocolError('PushTelemetry compression type must be an INT8');
  }
  return new KafkaEncoder()
    .writeRawBytes(encodeKafkaUuid(request.clientInstanceId, 'Client telemetry instance ID'))
    .writeInt32(request.subscriptionId)
    .writeBoolean(request.terminating)
    .writeInt8(request.compressionType)
    .writeCompactBytes(request.metrics)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodePushTelemetryRequest(apiVersion: number, body: Uint8Array): KafkaPushTelemetryRequest {
  assertVersion('PushTelemetry', apiVersion);
  const input = new KafkaDecoder(body);
  const clientInstanceId = decodeKafkaUuid(input.readRawBytesView(16), 'Client telemetry instance ID');
  const subscriptionId = input.readInt32();
  const terminating = input.readBoolean();
  const compressionType = input.readInt8();
  const metrics = input.readCompactBytes();
  input.readTaggedFields();
  input.expectEnd('PushTelemetry request');
  return {
    clientInstanceId,
    subscriptionId,
    terminating,
    compressionType,
    metrics,
  };
}

export function encodePushTelemetryResponse(
  apiVersion: number,
  response: KafkaPushTelemetryResponse,
): Uint8Array {
  assertVersion('PushTelemetry', apiVersion);
  validateInt32('PushTelemetry throttle time', response.throttleTimeMs);
  validateErrorCode('PushTelemetry error code', response.errorCode);
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodePushTelemetryResponse(apiVersion: number, body: Uint8Array): KafkaPushTelemetryResponse {
  assertVersion('PushTelemetry', apiVersion);
  const input = new KafkaDecoder(body);
  const throttleTimeMs = input.readInt32();
  const errorCode = input.readInt16();
  input.readTaggedFields();
  input.expectEnd('PushTelemetry response');
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('PushTelemetry response contains a negative throttle time');
  }
  return { throttleTimeMs, errorCode };
}
