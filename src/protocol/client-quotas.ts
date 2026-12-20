import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeClientQuotasApiKey = 48;
export const alterClientQuotasApiKey = 49;
export const clientQuotasMinVersion = 0;
export const clientQuotasMaxVersion = 1;

export interface KafkaClientQuotaEntityComponent {
  readonly entityType: string;
  readonly entityName: string | null;
}

export interface KafkaDescribeClientQuotasFilterComponent {
  readonly entityType: string;
  readonly matchType: number;
  readonly match: string | null;
}

export interface KafkaDescribeClientQuotasRequest {
  readonly components: readonly KafkaDescribeClientQuotasFilterComponent[];
  readonly strict: boolean;
}

export interface KafkaClientQuotaValue {
  readonly key: string;
  readonly value: number;
}

export interface KafkaClientQuotaEntry {
  readonly entity: readonly KafkaClientQuotaEntityComponent[];
  readonly values: readonly KafkaClientQuotaValue[];
}

export interface KafkaDescribeClientQuotasResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly entries: readonly KafkaClientQuotaEntry[] | null;
}

export interface KafkaClientQuotaOperation {
  readonly key: string;
  readonly value: number;
  readonly remove: boolean;
}

export interface KafkaAlterClientQuotasEntry {
  readonly entity: readonly KafkaClientQuotaEntityComponent[];
  readonly ops: readonly KafkaClientQuotaOperation[];
}

export interface KafkaAlterClientQuotasRequest {
  readonly entries: readonly KafkaAlterClientQuotasEntry[];
  readonly validateOnly: boolean;
}

export interface KafkaAlterClientQuotasResult {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly entity: readonly KafkaClientQuotaEntityComponent[];
}

export interface KafkaAlterClientQuotasResponse {
  readonly throttleTimeMs: number;
  readonly entries: readonly KafkaAlterClientQuotasResult[];
}

function assertVersion(apiVersion: number, apiName: string): void {
  if (!Number.isInteger(apiVersion) || apiVersion < clientQuotasMinVersion || apiVersion > clientQuotasMaxVersion) {
    throw new KafkaProtocolError(`${apiName} API version ${apiVersion} is not supported`);
  }
}

function isFlexible(apiVersion: number): boolean {
  return apiVersion >= 1;
}

function writeString(output: KafkaEncoder, apiVersion: number, value: string): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactString(value);
  } else {
    output.writeString(value);
  }
}

function writeNullableString(output: KafkaEncoder, apiVersion: number, value: string | null): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactNullableString(value);
  } else {
    output.writeNullableString(value);
  }
}

function readString(input: KafkaDecoder, apiVersion: number): string {
  return isFlexible(apiVersion) ? input.readCompactString() : input.readString();
}

function readNullableString(input: KafkaDecoder, apiVersion: number): string | null {
  return isFlexible(apiVersion) ? input.readCompactNullableString() : input.readNullableString();
}

function writeArray<Value>(
  output: KafkaEncoder,
  apiVersion: number,
  values: readonly Value[],
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactArray(values, writeValue);
  } else {
    output.writeArray(values, writeValue);
  }
}

function writeNullableArray<Value>(
  output: KafkaEncoder,
  apiVersion: number,
  values: readonly Value[] | null,
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (isFlexible(apiVersion)) {
    output.writeCompactNullableArray(values, writeValue);
  } else {
    output.writeNullableArray(values, writeValue);
  }
}

function readArray<Value>(
  input: KafkaDecoder,
  apiVersion: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] {
  const values = isFlexible(apiVersion)
    ? input.readCompactArray(readValue, true)
    : input.readArray(readValue, true);
  if (values === null) {
    throw new KafkaProtocolError('Client quota protocol array must not be null');
  }
  return values;
}

function readNullableArray<Value>(
  input: KafkaDecoder,
  apiVersion: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] | null {
  return isFlexible(apiVersion)
    ? input.readCompactArray(readValue, true)
    : input.readArray(readValue, true);
}

function writeTags(output: KafkaEncoder, apiVersion: number): void {
  if (isFlexible(apiVersion)) {
    output.writeTaggedFields();
  }
}

function readTags(input: KafkaDecoder, apiVersion: number): void {
  if (isFlexible(apiVersion)) {
    input.readTaggedFields();
  }
}

function writeEntityComponent(
  component: KafkaClientQuotaEntityComponent,
  output: KafkaEncoder,
  apiVersion: number,
): void {
  writeString(output, apiVersion, component.entityType);
  writeNullableString(output, apiVersion, component.entityName);
  writeTags(output, apiVersion);
}

function readEntityComponent(input: KafkaDecoder, apiVersion: number): KafkaClientQuotaEntityComponent {
  const component = {
    entityType: readString(input, apiVersion),
    entityName: readNullableString(input, apiVersion),
  };
  readTags(input, apiVersion);
  return component;
}

export function encodeDescribeClientQuotasRequest(
  apiVersion: number,
  request: KafkaDescribeClientQuotasRequest,
): Uint8Array {
  assertVersion(apiVersion, 'DescribeClientQuotas');
  const encoder = new KafkaEncoder();
  writeArray(encoder, apiVersion, request.components, (component, output) => {
    writeString(output, apiVersion, component.entityType);
    output.writeInt8(component.matchType);
    writeNullableString(output, apiVersion, component.match);
    writeTags(output, apiVersion);
  });
  encoder.writeBoolean(request.strict);
  writeTags(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeDescribeClientQuotasRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeClientQuotasRequest {
  assertVersion(apiVersion, 'DescribeClientQuotas');
  const decoder = new KafkaDecoder(body);
  const components = readArray(decoder, apiVersion, (input) => {
    const component = {
      entityType: readString(input, apiVersion),
      matchType: input.readInt8(),
      match: readNullableString(input, apiVersion),
    };
    readTags(input, apiVersion);
    return component;
  });
  const strict = decoder.readBoolean();
  readTags(decoder, apiVersion);
  decoder.expectEnd(`DescribeClientQuotas v${apiVersion} request`);
  return { components, strict };
}

export function encodeDescribeClientQuotasResponse(
  apiVersion: number,
  response: KafkaDescribeClientQuotasResponse,
): Uint8Array {
  assertVersion(apiVersion, 'DescribeClientQuotas');
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode);
  writeNullableString(encoder, apiVersion, response.errorMessage);
  writeNullableArray(encoder, apiVersion, response.entries, (entry, output) => {
    writeArray(output, apiVersion, entry.entity, (component, componentOutput) =>
      writeEntityComponent(component, componentOutput, apiVersion));
    writeArray(output, apiVersion, entry.values, (quota, quotaOutput) => {
      writeString(quotaOutput, apiVersion, quota.key);
      quotaOutput.writeFloat64(quota.value);
      writeTags(quotaOutput, apiVersion);
    });
    writeTags(output, apiVersion);
  });
  writeTags(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeDescribeClientQuotasResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeClientQuotasResponse {
  assertVersion(apiVersion, 'DescribeClientQuotas');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = readNullableString(decoder, apiVersion);
  const entries = readNullableArray(decoder, apiVersion, (input) => {
    const entity = readArray(input, apiVersion, (component) => readEntityComponent(component, apiVersion));
    const values = readArray(input, apiVersion, (quota) => {
      const value = { key: readString(quota, apiVersion), value: quota.readFloat64() };
      readTags(quota, apiVersion);
      return value;
    });
    readTags(input, apiVersion);
    return { entity, values };
  });
  readTags(decoder, apiVersion);
  decoder.expectEnd(`DescribeClientQuotas v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('DescribeClientQuotas response has a negative throttle time');
  }
  return { throttleTimeMs, errorCode, errorMessage, entries };
}

export function encodeAlterClientQuotasRequest(
  apiVersion: number,
  request: KafkaAlterClientQuotasRequest,
): Uint8Array {
  assertVersion(apiVersion, 'AlterClientQuotas');
  const encoder = new KafkaEncoder();
  writeArray(encoder, apiVersion, request.entries, (entry, output) => {
    writeArray(output, apiVersion, entry.entity, (component, componentOutput) =>
      writeEntityComponent(component, componentOutput, apiVersion));
    writeArray(output, apiVersion, entry.ops, (operation, operationOutput) => {
      writeString(operationOutput, apiVersion, operation.key);
      operationOutput.writeFloat64(operation.value).writeBoolean(operation.remove);
      writeTags(operationOutput, apiVersion);
    });
    writeTags(output, apiVersion);
  });
  encoder.writeBoolean(request.validateOnly);
  writeTags(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeAlterClientQuotasRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterClientQuotasRequest {
  assertVersion(apiVersion, 'AlterClientQuotas');
  const decoder = new KafkaDecoder(body);
  const entries = readArray(decoder, apiVersion, (input) => {
    const entity = readArray(input, apiVersion, (component) => readEntityComponent(component, apiVersion));
    const ops = readArray(input, apiVersion, (operation) => {
      const value = {
        key: readString(operation, apiVersion),
        value: operation.readFloat64(),
        remove: operation.readBoolean(),
      };
      readTags(operation, apiVersion);
      return value;
    });
    readTags(input, apiVersion);
    return { entity, ops };
  });
  const validateOnly = decoder.readBoolean();
  readTags(decoder, apiVersion);
  decoder.expectEnd(`AlterClientQuotas v${apiVersion} request`);
  return { entries, validateOnly };
}

export function encodeAlterClientQuotasResponse(
  apiVersion: number,
  response: KafkaAlterClientQuotasResponse,
): Uint8Array {
  assertVersion(apiVersion, 'AlterClientQuotas');
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  writeArray(encoder, apiVersion, response.entries, (entry, output) => {
    output.writeInt16(entry.errorCode);
    writeNullableString(output, apiVersion, entry.errorMessage);
    writeArray(output, apiVersion, entry.entity, (component, componentOutput) =>
      writeEntityComponent(component, componentOutput, apiVersion));
    writeTags(output, apiVersion);
  });
  writeTags(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeAlterClientQuotasResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterClientQuotasResponse {
  assertVersion(apiVersion, 'AlterClientQuotas');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const entries = readArray(decoder, apiVersion, (input) => {
    const errorCode = input.readInt16();
    const errorMessage = readNullableString(input, apiVersion);
    const entity = readArray(input, apiVersion, (component) => readEntityComponent(component, apiVersion));
    readTags(input, apiVersion);
    return { errorCode, errorMessage, entity };
  });
  readTags(decoder, apiVersion);
  decoder.expectEnd(`AlterClientQuotas v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('AlterClientQuotas response has a negative throttle time');
  }
  return { throttleTimeMs, entries };
}
