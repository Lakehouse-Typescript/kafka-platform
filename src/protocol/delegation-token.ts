import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const createDelegationTokenApiKey = 38;
export const renewDelegationTokenApiKey = 39;
export const expireDelegationTokenApiKey = 40;
export const describeDelegationTokenApiKey = 41;

export const createDelegationTokenMinVersion = 1;
export const createDelegationTokenMaxVersion = 3;
export const renewDelegationTokenMinVersion = 1;
export const renewDelegationTokenMaxVersion = 2;
export const expireDelegationTokenMinVersion = 1;
export const expireDelegationTokenMaxVersion = 2;
export const describeDelegationTokenMinVersion = 1;
export const describeDelegationTokenMaxVersion = 3;

export interface KafkaDelegationTokenPrincipal {
  readonly principalType: string;
  readonly principalName: string;
}

export interface KafkaCreateDelegationTokenRequest {
  readonly ownerPrincipalType?: string | null;
  readonly ownerPrincipalName?: string | null;
  readonly renewers: readonly KafkaDelegationTokenPrincipal[];
  readonly maxLifetimeMs: bigint;
}

export interface KafkaCreateDelegationTokenResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly principalType: string;
  readonly principalName: string;
  readonly requesterPrincipalType?: string;
  readonly requesterPrincipalName?: string;
  readonly issueTimestampMs: bigint;
  readonly expiryTimestampMs: bigint;
  readonly maxTimestampMs: bigint;
  readonly tokenId: string;
  readonly hmac: Uint8Array;
}

export interface KafkaRenewDelegationTokenRequest {
  readonly hmac: Uint8Array;
  readonly renewPeriodMs: bigint;
}

export interface KafkaRenewDelegationTokenResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly expiryTimestampMs: bigint;
}

export interface KafkaExpireDelegationTokenRequest {
  readonly hmac: Uint8Array;
  readonly expiryTimePeriodMs: bigint;
}

export interface KafkaExpireDelegationTokenResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly expiryTimestampMs: bigint;
}

export interface KafkaDescribedDelegationToken extends KafkaDelegationTokenPrincipal {
  readonly requesterPrincipalType?: string;
  readonly requesterPrincipalName?: string;
  readonly issueTimestamp: bigint;
  readonly expiryTimestamp: bigint;
  readonly maxTimestamp: bigint;
  readonly tokenId: string;
  readonly hmac: Uint8Array;
  readonly renewers: readonly KafkaDelegationTokenPrincipal[];
}

export interface KafkaDescribeDelegationTokenRequest {
  readonly owners: readonly KafkaDelegationTokenPrincipal[] | null;
}

export interface KafkaDescribeDelegationTokenResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly tokens: readonly KafkaDescribedDelegationToken[];
}

const firstFlexibleVersion = 2;

function validateVersion(name: string, version: number, minimum: number, maximum: number): void {
  if (!Number.isInteger(version) || version < minimum || version > maximum) {
    throw new KafkaProtocolError(`${name} API version ${version} is not supported`);
  }
}

function flexible(version: number): boolean {
  return version >= firstFlexibleVersion;
}

function writeString(output: KafkaEncoder, version: number, value: string): void {
  if (flexible(version)) {
    output.writeCompactString(value);
  } else {
    output.writeString(value);
  }
}

function readString(input: KafkaDecoder, version: number): string {
  return flexible(version) ? input.readCompactString() : input.readString();
}

function writeNullableString(output: KafkaEncoder, version: number, value: string | null): void {
  if (flexible(version)) {
    output.writeCompactNullableString(value);
  } else {
    output.writeNullableString(value);
  }
}

function readNullableString(input: KafkaDecoder, version: number): string | null {
  return flexible(version) ? input.readCompactNullableString() : input.readNullableString();
}

function writeBytes(output: KafkaEncoder, version: number, value: Uint8Array): void {
  if (flexible(version)) {
    output.writeCompactBytes(value);
  } else {
    output.writeBytes(value);
  }
}

function readBytes(input: KafkaDecoder, version: number): Uint8Array {
  return flexible(version) ? input.readCompactBytes() : input.readBytes();
}

function writeArray<Value>(
  output: KafkaEncoder,
  version: number,
  values: readonly Value[],
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (flexible(version)) {
    output.writeCompactArray(values, writeValue);
  } else {
    output.writeArray(values, writeValue);
  }
}

function writeNullableArray<Value>(
  output: KafkaEncoder,
  version: number,
  values: readonly Value[] | null,
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (flexible(version)) {
    output.writeCompactNullableArray(values, writeValue);
  } else {
    output.writeNullableArray(values, writeValue);
  }
}

function readArray<Value>(
  input: KafkaDecoder,
  version: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] {
  return flexible(version) ? input.readCompactArray(readValue) : input.readArray(readValue);
}

function readNullableArray<Value>(
  input: KafkaDecoder,
  version: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] | null {
  return flexible(version)
    ? input.readCompactArray(readValue, true)
    : input.readArray(readValue, true);
}

function writePrincipal(output: KafkaEncoder, version: number, value: KafkaDelegationTokenPrincipal): void {
  writeString(output, version, value.principalType);
  writeString(output, version, value.principalName);
}

function readPrincipal(input: KafkaDecoder, version: number): KafkaDelegationTokenPrincipal {
  return { principalType: readString(input, version), principalName: readString(input, version) };
}

function writePrincipalEntry(output: KafkaEncoder, version: number, value: KafkaDelegationTokenPrincipal): void {
  writePrincipal(output, version, value);
  writeTags(output, version);
}

function readPrincipalEntry(input: KafkaDecoder, version: number): KafkaDelegationTokenPrincipal {
  const principal = readPrincipal(input, version);
  readTags(input, version);
  return principal;
}

function writeTags(output: KafkaEncoder, version: number): void {
  if (flexible(version)) {
    output.writeTaggedFields();
  }
}

function readTags(input: KafkaDecoder, version: number): void {
  if (flexible(version)) {
    input.readTaggedFields();
  }
}

function validateThrottleTime(value: number): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError('Delegation token throttle time must be a non-negative INT32');
  }
}

export function encodeCreateDelegationTokenRequest(
  version: number,
  request: KafkaCreateDelegationTokenRequest,
): Uint8Array {
  validateVersion('CreateDelegationToken', version, createDelegationTokenMinVersion, createDelegationTokenMaxVersion);
  if (version < 3 && (request.ownerPrincipalType != null || request.ownerPrincipalName != null)) {
    throw new KafkaProtocolError('CreateDelegationToken owner requires v3 or later');
  }
  const encoder = new KafkaEncoder();
  if (version >= 3) {
    writeNullableString(encoder, version, request.ownerPrincipalType ?? null);
    writeNullableString(encoder, version, request.ownerPrincipalName ?? null);
  }
  writeArray(encoder, version, request.renewers, (renewer, output) => writePrincipalEntry(output, version, renewer));
  encoder.writeInt64(request.maxLifetimeMs);
  writeTags(encoder, version);
  return encoder.toUint8Array();
}

export function decodeCreateDelegationTokenRequest(
  version: number,
  body: Uint8Array,
): KafkaCreateDelegationTokenRequest {
  validateVersion('CreateDelegationToken', version, createDelegationTokenMinVersion, createDelegationTokenMaxVersion);
  const decoder = new KafkaDecoder(body);
  const ownerPrincipalType = version >= 3 ? readNullableString(decoder, version) : undefined;
  const ownerPrincipalName = version >= 3 ? readNullableString(decoder, version) : undefined;
  const renewers = readArray(decoder, version, (input) => readPrincipalEntry(input, version));
  const maxLifetimeMs = decoder.readInt64();
  readTags(decoder, version);
  decoder.expectEnd(`CreateDelegationToken v${version} request`);
  return {
    ...(ownerPrincipalType === undefined ? {} : { ownerPrincipalType }),
    ...(ownerPrincipalName === undefined ? {} : { ownerPrincipalName }),
    renewers,
    maxLifetimeMs,
  };
}

export function encodeCreateDelegationTokenResponse(
  version: number,
  response: KafkaCreateDelegationTokenResponse,
): Uint8Array {
  validateVersion('CreateDelegationToken', version, createDelegationTokenMinVersion, createDelegationTokenMaxVersion);
  validateThrottleTime(response.throttleTimeMs);
  const encoder = new KafkaEncoder().writeInt16(response.errorCode);
  writeString(encoder, version, response.principalType);
  writeString(encoder, version, response.principalName);
  if (version >= 3) {
    writeString(encoder, version, response.requesterPrincipalType ?? '');
    writeString(encoder, version, response.requesterPrincipalName ?? '');
  }
  encoder.writeInt64(response.issueTimestampMs)
    .writeInt64(response.expiryTimestampMs)
    .writeInt64(response.maxTimestampMs);
  writeString(encoder, version, response.tokenId);
  writeBytes(encoder, version, response.hmac);
  encoder.writeInt32(response.throttleTimeMs);
  writeTags(encoder, version);
  return encoder.toUint8Array();
}

export function decodeCreateDelegationTokenResponse(
  version: number,
  body: Uint8Array,
): KafkaCreateDelegationTokenResponse {
  validateVersion('CreateDelegationToken', version, createDelegationTokenMinVersion, createDelegationTokenMaxVersion);
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const principalType = readString(decoder, version);
  const principalName = readString(decoder, version);
  const requesterPrincipalType = version >= 3 ? readString(decoder, version) : undefined;
  const requesterPrincipalName = version >= 3 ? readString(decoder, version) : undefined;
  const issueTimestampMs = decoder.readInt64();
  const expiryTimestampMs = decoder.readInt64();
  const maxTimestampMs = decoder.readInt64();
  const tokenId = readString(decoder, version);
  const hmac = readBytes(decoder, version);
  const throttleTimeMs = decoder.readInt32();
  readTags(decoder, version);
  decoder.expectEnd(`CreateDelegationToken v${version} response`);
  validateThrottleTime(throttleTimeMs);
  return {
    throttleTimeMs,
    errorCode,
    principalType,
    principalName,
    ...(requesterPrincipalType === undefined ? {} : { requesterPrincipalType }),
    ...(requesterPrincipalName === undefined ? {} : { requesterPrincipalName }),
    issueTimestampMs,
    expiryTimestampMs,
    maxTimestampMs,
    tokenId,
    hmac,
  };
}

function encodeHmacPeriodRequest(version: number, hmac: Uint8Array, periodMs: bigint): Uint8Array {
  const encoder = new KafkaEncoder();
  writeBytes(encoder, version, hmac);
  encoder.writeInt64(periodMs);
  writeTags(encoder, version);
  return encoder.toUint8Array();
}

function decodeHmacPeriodRequest(
  version: number,
  body: Uint8Array,
  apiName: string,
): { readonly hmac: Uint8Array; readonly periodMs: bigint } {
  const decoder = new KafkaDecoder(body);
  const hmac = readBytes(decoder, version);
  const periodMs = decoder.readInt64();
  readTags(decoder, version);
  decoder.expectEnd(`${apiName} v${version} request`);
  return { hmac, periodMs };
}

export function encodeRenewDelegationTokenRequest(
  version: number,
  request: KafkaRenewDelegationTokenRequest,
): Uint8Array {
  validateVersion('RenewDelegationToken', version, renewDelegationTokenMinVersion, renewDelegationTokenMaxVersion);
  return encodeHmacPeriodRequest(version, request.hmac, request.renewPeriodMs);
}

export function decodeRenewDelegationTokenRequest(version: number, body: Uint8Array): KafkaRenewDelegationTokenRequest {
  validateVersion('RenewDelegationToken', version, renewDelegationTokenMinVersion, renewDelegationTokenMaxVersion);
  const request = decodeHmacPeriodRequest(version, body, 'RenewDelegationToken');
  return { hmac: request.hmac, renewPeriodMs: request.periodMs };
}

export function encodeExpireDelegationTokenRequest(
  version: number,
  request: KafkaExpireDelegationTokenRequest,
): Uint8Array {
  validateVersion('ExpireDelegationToken', version, expireDelegationTokenMinVersion, expireDelegationTokenMaxVersion);
  return encodeHmacPeriodRequest(version, request.hmac, request.expiryTimePeriodMs);
}

export function decodeExpireDelegationTokenRequest(version: number, body: Uint8Array): KafkaExpireDelegationTokenRequest {
  validateVersion('ExpireDelegationToken', version, expireDelegationTokenMinVersion, expireDelegationTokenMaxVersion);
  const request = decodeHmacPeriodRequest(version, body, 'ExpireDelegationToken');
  return { hmac: request.hmac, expiryTimePeriodMs: request.periodMs };
}

function encodeHmacPeriodResponse(version: number, response: KafkaRenewDelegationTokenResponse): Uint8Array {
  validateThrottleTime(response.throttleTimeMs);
  const encoder = new KafkaEncoder().writeInt16(response.errorCode)
    .writeInt64(response.expiryTimestampMs)
    .writeInt32(response.throttleTimeMs);
  writeTags(encoder, version);
  return encoder.toUint8Array();
}

function decodeHmacPeriodResponse(version: number, body: Uint8Array, apiName: string): {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly expiryTimestampMs: bigint;
} {
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const expiryTimestampMs = decoder.readInt64();
  const throttleTimeMs = decoder.readInt32();
  readTags(decoder, version);
  decoder.expectEnd(`${apiName} v${version} response`);
  validateThrottleTime(throttleTimeMs);
  return { throttleTimeMs, errorCode, expiryTimestampMs };
}

export function encodeRenewDelegationTokenResponse(
  version: number,
  response: KafkaRenewDelegationTokenResponse,
): Uint8Array {
  validateVersion('RenewDelegationToken', version, renewDelegationTokenMinVersion, renewDelegationTokenMaxVersion);
  return encodeHmacPeriodResponse(version, response);
}

export function decodeRenewDelegationTokenResponse(version: number, body: Uint8Array): KafkaRenewDelegationTokenResponse {
  validateVersion('RenewDelegationToken', version, renewDelegationTokenMinVersion, renewDelegationTokenMaxVersion);
  return decodeHmacPeriodResponse(version, body, 'RenewDelegationToken');
}

export function encodeExpireDelegationTokenResponse(
  version: number,
  response: KafkaExpireDelegationTokenResponse,
): Uint8Array {
  validateVersion('ExpireDelegationToken', version, expireDelegationTokenMinVersion, expireDelegationTokenMaxVersion);
  return encodeHmacPeriodResponse(version, response);
}

export function decodeExpireDelegationTokenResponse(version: number, body: Uint8Array): KafkaExpireDelegationTokenResponse {
  validateVersion('ExpireDelegationToken', version, expireDelegationTokenMinVersion, expireDelegationTokenMaxVersion);
  return decodeHmacPeriodResponse(version, body, 'ExpireDelegationToken');
}

export function encodeDescribeDelegationTokenRequest(
  version: number,
  request: KafkaDescribeDelegationTokenRequest,
): Uint8Array {
  validateVersion('DescribeDelegationToken', version,
    describeDelegationTokenMinVersion, describeDelegationTokenMaxVersion);
  const encoder = new KafkaEncoder();
  writeNullableArray(encoder, version, request.owners,
    (owner, output) => writePrincipalEntry(output, version, owner));
  writeTags(encoder, version);
  return encoder.toUint8Array();
}

export function decodeDescribeDelegationTokenRequest(
  version: number,
  body: Uint8Array,
): KafkaDescribeDelegationTokenRequest {
  validateVersion('DescribeDelegationToken', version,
    describeDelegationTokenMinVersion, describeDelegationTokenMaxVersion);
  const decoder = new KafkaDecoder(body);
  const owners = readNullableArray(decoder, version, (input) => readPrincipalEntry(input, version));
  readTags(decoder, version);
  decoder.expectEnd(`DescribeDelegationToken v${version} request`);
  return { owners };
}

export function encodeDescribeDelegationTokenResponse(
  version: number,
  response: KafkaDescribeDelegationTokenResponse,
): Uint8Array {
  validateVersion('DescribeDelegationToken', version,
    describeDelegationTokenMinVersion, describeDelegationTokenMaxVersion);
  validateThrottleTime(response.throttleTimeMs);
  const encoder = new KafkaEncoder().writeInt16(response.errorCode);
  writeArray(encoder, version, response.tokens, (token, output) => {
    writePrincipal(output, version, token);
    if (version >= 3) {
      writeString(output, version, token.requesterPrincipalType ?? '');
      writeString(output, version, token.requesterPrincipalName ?? '');
    }
    output.writeInt64(token.issueTimestamp)
      .writeInt64(token.expiryTimestamp)
      .writeInt64(token.maxTimestamp);
    writeString(output, version, token.tokenId);
    writeBytes(output, version, token.hmac);
    writeArray(output, version, token.renewers, (renewer, nested) => writePrincipalEntry(nested, version, renewer));
    writeTags(output, version);
  });
  encoder.writeInt32(response.throttleTimeMs);
  writeTags(encoder, version);
  return encoder.toUint8Array();
}

export function decodeDescribeDelegationTokenResponse(
  version: number,
  body: Uint8Array,
): KafkaDescribeDelegationTokenResponse {
  validateVersion('DescribeDelegationToken', version,
    describeDelegationTokenMinVersion, describeDelegationTokenMaxVersion);
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const tokens = readArray(decoder, version, (input) => {
    const principal = readPrincipal(input, version);
    const requesterPrincipalType = version >= 3 ? readString(input, version) : undefined;
    const requesterPrincipalName = version >= 3 ? readString(input, version) : undefined;
    const issueTimestamp = input.readInt64();
    const expiryTimestamp = input.readInt64();
    const maxTimestamp = input.readInt64();
    const tokenId = readString(input, version);
    const hmac = readBytes(input, version);
    const renewers = readArray(input, version, (nested) => readPrincipalEntry(nested, version));
    readTags(input, version);
    return {
      ...principal,
      ...(requesterPrincipalType === undefined ? {} : { requesterPrincipalType }),
      ...(requesterPrincipalName === undefined ? {} : { requesterPrincipalName }),
      issueTimestamp,
      expiryTimestamp,
      maxTimestamp,
      tokenId,
      hmac,
      renewers,
    };
  });
  const throttleTimeMs = decoder.readInt32();
  readTags(decoder, version);
  decoder.expectEnd(`DescribeDelegationToken v${version} response`);
  validateThrottleTime(throttleTimeMs);
  return { throttleTimeMs, errorCode, tokens };
}
