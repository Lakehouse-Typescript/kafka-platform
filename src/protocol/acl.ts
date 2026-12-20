import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeAclsApiKey = 29;
export const createAclsApiKey = 30;
export const deleteAclsApiKey = 31;
export const aclsMinVersion = 1;
export const aclsMaxVersion = 3;

export interface KafkaAclBinding {
  readonly resourceType: number;
  readonly resourceName: string;
  readonly patternType: number;
  readonly principal: string;
  readonly host: string;
  readonly operation: number;
  readonly permissionType: number;
}

export interface KafkaAclFilter {
  readonly resourceType: number;
  readonly resourceName: string | null;
  readonly patternType: number;
  readonly principal: string | null;
  readonly host: string | null;
  readonly operation: number;
  readonly permissionType: number;
}

export interface KafkaDescribeAclsRequest {
  readonly filter: KafkaAclFilter;
}

export interface KafkaCreateAclsRequest {
  readonly creations: readonly KafkaAclBinding[];
}

export interface KafkaDeleteAclsRequest {
  readonly filters: readonly KafkaAclFilter[];
}

export interface KafkaAclCreationResult {
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export type KafkaAclDescription = KafkaAclBinding;

export interface KafkaDescribeAclsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly resources: readonly {
    readonly resourceType: number;
    readonly resourceName: string;
    readonly patternType: number;
    readonly acls: readonly Omit<KafkaAclBinding, 'resourceType' | 'resourceName' | 'patternType'>[];
  }[];
}

export interface KafkaCreateAclsResponse {
  readonly throttleTimeMs: number;
  readonly results: readonly KafkaAclCreationResult[];
}

export interface KafkaDeleteAclsMatchingResult {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly acl: KafkaAclBinding;
}

export interface KafkaDeleteAclsFilterResult {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly matchingAcls: readonly KafkaDeleteAclsMatchingResult[];
}

export interface KafkaDeleteAclsResponse {
  readonly throttleTimeMs: number;
  readonly filterResults: readonly KafkaDeleteAclsFilterResult[];
}

function assertVersion(apiVersion: number, api: string): void {
  if (!Number.isInteger(apiVersion) || apiVersion < aclsMinVersion || apiVersion > aclsMaxVersion) {
    throw new KafkaProtocolError(`${api} API version ${apiVersion} is not supported`);
  }
}

function flexible(apiVersion: number): boolean {
  return apiVersion >= 2;
}

function writeString(encoder: KafkaEncoder, value: string, apiVersion: number): void {
  if (flexible(apiVersion)) {
    encoder.writeCompactString(value);
  } else {
    encoder.writeString(value);
  }
}

function writeNullableString(encoder: KafkaEncoder, value: string | null, apiVersion: number): void {
  if (flexible(apiVersion)) {
    encoder.writeCompactNullableString(value);
  } else {
    encoder.writeNullableString(value);
  }
}

function readString(decoder: KafkaDecoder, apiVersion: number): string {
  return flexible(apiVersion) ? decoder.readCompactString() : decoder.readString();
}

function readNullableString(decoder: KafkaDecoder, apiVersion: number): string | null {
  return flexible(apiVersion) ? decoder.readCompactNullableString() : decoder.readNullableString();
}

function writeArray<Value>(
  encoder: KafkaEncoder,
  values: readonly Value[],
  apiVersion: number,
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (flexible(apiVersion)) {
    encoder.writeCompactArray(values, writeValue);
  } else {
    encoder.writeArray(values, writeValue);
  }
}

function readArray<Value>(
  decoder: KafkaDecoder,
  apiVersion: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] | null {
  return flexible(apiVersion) ? decoder.readCompactArray(readValue, true) : decoder.readArray(readValue, true);
}

function writeTaggedFields(encoder: KafkaEncoder, apiVersion: number): void {
  if (flexible(apiVersion)) {
    encoder.writeTaggedFields();
  }
}

function readTaggedFields(decoder: KafkaDecoder, apiVersion: number): void {
  if (flexible(apiVersion)) {
    decoder.readTaggedFields();
  }
}

function writeFilter(filter: KafkaAclFilter, encoder: KafkaEncoder, apiVersion: number): void {
  encoder.writeInt8(filter.resourceType);
  writeNullableString(encoder, filter.resourceName, apiVersion);
  if (apiVersion >= 1) {
    encoder.writeInt8(filter.patternType);
  }
  writeNullableString(encoder, filter.principal, apiVersion);
  writeNullableString(encoder, filter.host, apiVersion);
  encoder.writeInt8(filter.operation).writeInt8(filter.permissionType);
}

function readFilter(decoder: KafkaDecoder, apiVersion: number): KafkaAclFilter {
  const resourceType = decoder.readInt8();
  const resourceName = readNullableString(decoder, apiVersion);
  const patternType = apiVersion >= 1 ? decoder.readInt8() : 3;
  const principal = readNullableString(decoder, apiVersion);
  const host = readNullableString(decoder, apiVersion);
  const operation = decoder.readInt8();
  const permissionType = decoder.readInt8();
  return { resourceType, resourceName, patternType, principal, host, operation, permissionType };
}

function writeBinding(binding: KafkaAclBinding, encoder: KafkaEncoder, apiVersion: number): void {
  encoder.writeInt8(binding.resourceType);
  writeString(encoder, binding.resourceName, apiVersion);
  if (apiVersion >= 1) {
    encoder.writeInt8(binding.patternType);
  }
  writeString(encoder, binding.principal, apiVersion);
  writeString(encoder, binding.host, apiVersion);
  encoder.writeInt8(binding.operation).writeInt8(binding.permissionType);
  writeTaggedFields(encoder, apiVersion);
}

function readBinding(decoder: KafkaDecoder, apiVersion: number): KafkaAclBinding {
  const resourceType = decoder.readInt8();
  const resourceName = readString(decoder, apiVersion);
  const patternType = apiVersion >= 1 ? decoder.readInt8() : 3;
  const principal = readString(decoder, apiVersion);
  const host = readString(decoder, apiVersion);
  const operation = decoder.readInt8();
  const permissionType = decoder.readInt8();
  readTaggedFields(decoder, apiVersion);
  return { resourceType, resourceName, patternType, principal, host, operation, permissionType };
}

export function encodeDescribeAclsRequest(
  apiVersion: number,
  request: KafkaDescribeAclsRequest,
): Uint8Array {
  assertVersion(apiVersion, 'DescribeAcls');
  const encoder = new KafkaEncoder();
  writeFilter(request.filter, encoder, apiVersion);
  writeTaggedFields(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeDescribeAclsRequest(apiVersion: number, body: Uint8Array): KafkaDescribeAclsRequest {
  assertVersion(apiVersion, 'DescribeAcls');
  const decoder = new KafkaDecoder(body);
  const filter = readFilter(decoder, apiVersion);
  readTaggedFields(decoder, apiVersion);
  decoder.expectEnd(`DescribeAcls v${apiVersion} request`);
  return { filter };
}

export function encodeDescribeAclsResponse(
  apiVersion: number,
  response: KafkaDescribeAclsResponse,
): Uint8Array {
  assertVersion(apiVersion, 'DescribeAcls');
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode);
  writeNullableString(encoder, response.errorMessage, apiVersion);
  writeArray(encoder, response.resources, apiVersion, (resource, output) => {
    output.writeInt8(resource.resourceType);
    writeString(output, resource.resourceName, apiVersion);
    if (apiVersion >= 1) {
      output.writeInt8(resource.patternType);
    }
    writeArray(output, resource.acls, apiVersion, (acl, aclOutput) => {
      writeString(aclOutput, acl.principal, apiVersion);
      writeString(aclOutput, acl.host, apiVersion);
      aclOutput.writeInt8(acl.operation).writeInt8(acl.permissionType);
      writeTaggedFields(aclOutput, apiVersion);
    });
    writeTaggedFields(output, apiVersion);
  });
  writeTaggedFields(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeDescribeAclsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeAclsResponse {
  assertVersion(apiVersion, 'DescribeAcls');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = readNullableString(decoder, apiVersion);
  const resources = readArray(decoder, apiVersion, (input) => {
    const resourceType = input.readInt8();
    const resourceName = readString(input, apiVersion);
    const patternType = apiVersion >= 1 ? input.readInt8() : 3;
    const acls = readArray(input, apiVersion, (aclInput) => {
      const principal = readString(aclInput, apiVersion);
      const host = readString(aclInput, apiVersion);
      const operation = aclInput.readInt8();
      const permissionType = aclInput.readInt8();
      readTaggedFields(aclInput, apiVersion);
      return { principal, host, operation, permissionType };
    });
    readTaggedFields(input, apiVersion);
    if (acls === null) {
      throw new KafkaProtocolError('DescribeAcls response has a null ACL list');
    }
    return { resourceType, resourceName, patternType, acls };
  });
  readTaggedFields(decoder, apiVersion);
  decoder.expectEnd(`DescribeAcls v${apiVersion} response`);
  if (throttleTimeMs < 0 || resources === null) {
    throw new KafkaProtocolError('DescribeAcls response has an invalid throttle or resource list');
  }
  return { throttleTimeMs, errorCode, errorMessage, resources };
}

export function encodeCreateAclsRequest(
  apiVersion: number,
  request: KafkaCreateAclsRequest,
): Uint8Array {
  assertVersion(apiVersion, 'CreateAcls');
  const encoder = new KafkaEncoder();
  writeArray(encoder, request.creations, apiVersion, (binding, output) => writeBinding(binding, output, apiVersion));
  writeTaggedFields(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeCreateAclsRequest(apiVersion: number, body: Uint8Array): KafkaCreateAclsRequest {
  assertVersion(apiVersion, 'CreateAcls');
  const decoder = new KafkaDecoder(body);
  const creations = readArray(decoder, apiVersion, (input) => readBinding(input, apiVersion));
  readTaggedFields(decoder, apiVersion);
  decoder.expectEnd(`CreateAcls v${apiVersion} request`);
  if (creations === null) {
    throw new KafkaProtocolError('CreateAcls request has a null creation list');
  }
  return { creations };
}

export function encodeCreateAclsResponse(
  apiVersion: number,
  response: KafkaCreateAclsResponse,
): Uint8Array {
  assertVersion(apiVersion, 'CreateAcls');
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  writeArray(encoder, response.results, apiVersion, (result, output) => {
    output.writeInt16(result.errorCode);
    writeNullableString(output, result.errorMessage, apiVersion);
    writeTaggedFields(output, apiVersion);
  });
  writeTaggedFields(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeCreateAclsResponse(apiVersion: number, body: Uint8Array): KafkaCreateAclsResponse {
  assertVersion(apiVersion, 'CreateAcls');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const results = readArray(decoder, apiVersion, (input) => {
    const errorCode = input.readInt16();
    const errorMessage = readNullableString(input, apiVersion);
    readTaggedFields(input, apiVersion);
    return { errorCode, errorMessage };
  });
  readTaggedFields(decoder, apiVersion);
  decoder.expectEnd(`CreateAcls v${apiVersion} response`);
  if (throttleTimeMs < 0 || results === null) {
    throw new KafkaProtocolError('CreateAcls response has an invalid throttle or result list');
  }
  return { throttleTimeMs, results };
}

export function encodeDeleteAclsRequest(
  apiVersion: number,
  request: KafkaDeleteAclsRequest,
): Uint8Array {
  assertVersion(apiVersion, 'DeleteAcls');
  const encoder = new KafkaEncoder();
  writeArray(encoder, request.filters, apiVersion, (filter, output) => {
    writeFilter(filter, output, apiVersion);
    writeTaggedFields(output, apiVersion);
  });
  writeTaggedFields(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeDeleteAclsRequest(apiVersion: number, body: Uint8Array): KafkaDeleteAclsRequest {
  assertVersion(apiVersion, 'DeleteAcls');
  const decoder = new KafkaDecoder(body);
  const filters = readArray(decoder, apiVersion, (input) => {
    const filter = readFilter(input, apiVersion);
    readTaggedFields(input, apiVersion);
    return filter;
  });
  readTaggedFields(decoder, apiVersion);
  decoder.expectEnd(`DeleteAcls v${apiVersion} request`);
  if (filters === null) {
    throw new KafkaProtocolError('DeleteAcls request has a null filter list');
  }
  return { filters };
}

export function encodeDeleteAclsResponse(
  apiVersion: number,
  response: KafkaDeleteAclsResponse,
): Uint8Array {
  assertVersion(apiVersion, 'DeleteAcls');
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  writeArray(encoder, response.filterResults, apiVersion, (result, output) => {
    output.writeInt16(result.errorCode);
    writeNullableString(output, result.errorMessage, apiVersion);
    writeArray(output, result.matchingAcls, apiVersion, (matching, matchingOutput) => {
      matchingOutput.writeInt16(matching.errorCode);
      writeNullableString(matchingOutput, matching.errorMessage, apiVersion);
      writeBinding(matching.acl, matchingOutput, apiVersion);
    });
    writeTaggedFields(output, apiVersion);
  });
  writeTaggedFields(encoder, apiVersion);
  return encoder.toUint8Array();
}

export function decodeDeleteAclsResponse(apiVersion: number, body: Uint8Array): KafkaDeleteAclsResponse {
  assertVersion(apiVersion, 'DeleteAcls');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const filterResults = readArray(decoder, apiVersion, (input) => {
    const errorCode = input.readInt16();
    const errorMessage = readNullableString(input, apiVersion);
    const matchingAcls = readArray(input, apiVersion, (matchingInput) => {
      const matchingErrorCode = matchingInput.readInt16();
      const matchingErrorMessage = readNullableString(matchingInput, apiVersion);
      const acl = readBinding(matchingInput, apiVersion);
      return { errorCode: matchingErrorCode, errorMessage: matchingErrorMessage, acl };
    });
    readTaggedFields(input, apiVersion);
    if (matchingAcls === null) {
      throw new KafkaProtocolError('DeleteAcls response has a null matching ACL list');
    }
    return { errorCode, errorMessage, matchingAcls };
  });
  readTaggedFields(decoder, apiVersion);
  decoder.expectEnd(`DeleteAcls v${apiVersion} response`);
  if (throttleTimeMs < 0 || filterResults === null) {
    throw new KafkaProtocolError('DeleteAcls response has an invalid throttle or filter result list');
  }
  return { throttleTimeMs, filterResults };
}
