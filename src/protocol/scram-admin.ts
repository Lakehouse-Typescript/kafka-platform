import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeUserScramCredentialsApiKey = 50;
export const alterUserScramCredentialsApiKey = 51;

export type KafkaScramMechanism = 1 | 2;
export type KafkaScramMechanismName = 'SCRAM-SHA-256' | 'SCRAM-SHA-512';

export interface KafkaScramCredentialUpsertionInput {
  readonly name: string;
  readonly mechanism: KafkaScramMechanismName;
  readonly password: string;
  readonly iterations?: number;
}

export interface KafkaScramCredentialDeletionInput {
  readonly name: string;
  readonly mechanism: KafkaScramMechanismName;
}

export interface KafkaDescribeUserScramCredentialsRequest {
  readonly users: readonly string[] | null;
}

export interface KafkaScramCredentialInfo {
  readonly mechanism: KafkaScramMechanism;
  readonly iterations: number;
}

export interface KafkaDescribeUserScramCredentialsResult {
  readonly user: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly credentialInfos: readonly KafkaScramCredentialInfo[];
}

export interface KafkaDescribeUserScramCredentialsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly results: readonly KafkaDescribeUserScramCredentialsResult[];
}

export interface KafkaScramCredentialDeletion {
  readonly name: string;
  readonly mechanism: number;
}

export interface KafkaScramCredentialUpsertion {
  readonly name: string;
  readonly mechanism: number;
  readonly iterations: number;
  readonly salt: Uint8Array;
  readonly saltedPassword: Uint8Array;
}

export interface KafkaAlterUserScramCredentialsRequest {
  readonly deletions: readonly KafkaScramCredentialDeletion[];
  readonly upsertions: readonly KafkaScramCredentialUpsertion[];
}

export interface KafkaAlterUserScramCredentialsResult {
  readonly user: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaAlterUserScramCredentialsResponse {
  readonly throttleTimeMs: number;
  readonly results: readonly KafkaAlterUserScramCredentialsResult[];
}

export function decodeDescribeUserScramCredentialsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeUserScramCredentialsRequest {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const users = decoder.readCompactArray((input) => {
    const name = input.readCompactString();
    input.readTaggedFields();
    return name;
  }, true);
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeUserScramCredentials v0 request');
  return { users };
}

export function encodeDescribeUserScramCredentialsRequest(
  apiVersion: number,
  request: KafkaDescribeUserScramCredentialsRequest,
): Uint8Array {
  assertVersion(apiVersion);
  return new KafkaEncoder()
    .writeCompactNullableArray(request.users, (name, output) => {
      output.writeCompactString(name).writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function encodeDescribeUserScramCredentialsResponse(
  apiVersion: number,
  response: KafkaDescribeUserScramCredentialsResponse,
): Uint8Array {
  assertVersion(apiVersion);
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactArray(response.results, (result, output) => {
      output.writeCompactString(result.user)
        .writeInt16(result.errorCode)
        .writeCompactNullableString(result.errorMessage)
        .writeCompactArray(result.credentialInfos, (credential, credentialOutput) => {
          credentialOutput.writeInt8(credential.mechanism)
            .writeInt32(credential.iterations)
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeDescribeUserScramCredentialsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeUserScramCredentialsResponse {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const results = decoder.readCompactArray((input) => {
    const user = input.readCompactString();
    const resultErrorCode = input.readInt16();
    const resultErrorMessage = input.readCompactNullableString();
    const credentialInfos = input.readCompactArray((credential) => {
      const mechanism = credential.readInt8();
      const iterations = credential.readInt32();
      credential.readTaggedFields();
      if (mechanism !== 1 && mechanism !== 2) {
        throw new KafkaProtocolError('DescribeUserScramCredentials response contains an invalid mechanism');
      }
      return { mechanism: mechanism as KafkaScramMechanism, iterations };
    }, true);
    input.readTaggedFields();
    if (credentialInfos === null) {
      throw new KafkaProtocolError('DescribeUserScramCredentials response has a null credential list');
    }
    return { user, errorCode: resultErrorCode, errorMessage: resultErrorMessage, credentialInfos };
  }, true);
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeUserScramCredentials v0 response');
  if (throttleTimeMs < 0 || results === null) {
    throw new KafkaProtocolError('DescribeUserScramCredentials response has an invalid throttle or result list');
  }
  return { throttleTimeMs, errorCode, errorMessage, results };
}

export function decodeAlterUserScramCredentialsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterUserScramCredentialsRequest {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const deletions = decoder.readCompactArray((input) => {
    const deletion = { name: input.readCompactString(), mechanism: input.readInt8() };
    input.readTaggedFields();
    return deletion;
  }, true);
  const upsertions = decoder.readCompactArray((input) => {
    const upsertion = {
      name: input.readCompactString(),
      mechanism: input.readInt8(),
      iterations: input.readInt32(),
      salt: input.readCompactBytes(),
      saltedPassword: input.readCompactBytes(),
    };
    input.readTaggedFields();
    return upsertion;
  }, true);
  decoder.readTaggedFields();
  decoder.expectEnd('AlterUserScramCredentials v0 request');
  if (deletions === null || upsertions === null) {
    throw new KafkaProtocolError('AlterUserScramCredentials request has a null operation list');
  }
  return { deletions, upsertions };
}

export function encodeAlterUserScramCredentialsRequest(
  apiVersion: number,
  request: KafkaAlterUserScramCredentialsRequest,
): Uint8Array {
  assertVersion(apiVersion);
  return new KafkaEncoder()
    .writeCompactArray(request.deletions, (deletion, output) => {
      output.writeCompactString(deletion.name)
        .writeInt8(deletion.mechanism)
        .writeTaggedFields();
    })
    .writeCompactArray(request.upsertions, (upsertion, output) => {
      output.writeCompactString(upsertion.name)
        .writeInt8(upsertion.mechanism)
        .writeInt32(upsertion.iterations)
        .writeCompactBytes(upsertion.salt)
        .writeCompactBytes(upsertion.saltedPassword)
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function encodeAlterUserScramCredentialsResponse(
  apiVersion: number,
  response: KafkaAlterUserScramCredentialsResponse,
): Uint8Array {
  assertVersion(apiVersion);
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeCompactArray(response.results, (result, output) => {
      output.writeCompactString(result.user)
        .writeInt16(result.errorCode)
        .writeCompactNullableString(result.errorMessage)
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeAlterUserScramCredentialsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaAlterUserScramCredentialsResponse {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const results = decoder.readCompactArray((input) => {
    const result = {
      user: input.readCompactString(),
      errorCode: input.readInt16(),
      errorMessage: input.readCompactNullableString(),
    };
    input.readTaggedFields();
    return result;
  }, true);
  decoder.readTaggedFields();
  decoder.expectEnd('AlterUserScramCredentials v0 response');
  if (throttleTimeMs < 0 || results === null) {
    throw new KafkaProtocolError('AlterUserScramCredentials response has an invalid throttle or result list');
  }
  return { throttleTimeMs, results };
}

function assertVersion(apiVersion: number): void {
  if (apiVersion !== 0) {
    throw new KafkaProtocolError(`SCRAM credential API version ${apiVersion} is not supported`);
  }
}
