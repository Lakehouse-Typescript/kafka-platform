import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeGroupsApiKey = 15;
export const listGroupsApiKey = 16;
export const deleteGroupsApiKey = 42;

function readCompactOrStandardString(decoder: KafkaDecoder, flexible: boolean): string {
  if (flexible) {
    return decoder.readCompactString();
  }
  return decoder.readString();
}

function readCompactOrStandardNullableString(
  decoder: KafkaDecoder,
  flexible: boolean,
): string | null {
  if (flexible) {
    return decoder.readCompactNullableString();
  }
  return decoder.readNullableString();
}

export interface KafkaDeletedGroup {
  readonly groupId: string;
  readonly errorCode: number;
  readonly errorMessage?: string | null;
}

export interface KafkaDeleteGroupsResponse {
  readonly throttleTimeMs: number;
  readonly results: readonly KafkaDeletedGroup[];
}

export interface KafkaDeleteGroupsRequestOptions {
  readonly groupIds: readonly string[];
}

export interface KafkaListedGroup {
  readonly groupId: string;
  readonly protocolType: string;
  readonly state?: string;
  readonly type?: string;
}

export interface KafkaListGroupsResponse {
  readonly errorCode: number;
  readonly throttleTimeMs: number;
  readonly groups: readonly KafkaListedGroup[];
}

export interface KafkaDescribedGroupMember {
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
  readonly clientId: string;
  readonly clientHost: string;
  readonly memberMetadata: Uint8Array;
  readonly memberAssignment: Uint8Array;
}

export interface KafkaDescribedGroup {
  readonly errorCode: number;
  readonly errorMessage?: string | null;
  readonly groupId: string;
  readonly groupState: string;
  readonly protocolType: string;
  readonly protocolData: string;
  readonly members: readonly KafkaDescribedGroupMember[];
  readonly authorizedOperations?: number;
}

export interface KafkaDescribeGroupsResponse {
  readonly throttleTimeMs: number;
  readonly groups: readonly KafkaDescribedGroup[];
}

export function isListGroupsFlexibleVersion(apiVersion: number): boolean {
  return apiVersion >= 3;
}

export function isDescribeGroupsFlexibleVersion(apiVersion: number): boolean {
  return apiVersion >= 5;
}

export function isDeleteGroupsFlexibleVersion(apiVersion: number): boolean {
  return apiVersion >= 2;
}

export function decodeDeleteGroupsRequest(apiVersion: number, body: Uint8Array): KafkaDeleteGroupsRequestOptions {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 3) {
    throw new KafkaProtocolError(`DeleteGroups request version ${apiVersion} is not supported`);
  }
  const decoder = new KafkaDecoder(body);
  const flexible = isDeleteGroupsFlexibleVersion(apiVersion);
  const groupIds = flexible
    ? decoder.readCompactArray((input) => input.readCompactString(), true)
    : decoder.readArray((input) => input.readString(), true);
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`DeleteGroups v${apiVersion} request`);
  if (!groupIds) {
    throw new KafkaProtocolError('DeleteGroups request has a null group list');
  }
  return { groupIds };
}

export function encodeDeleteGroupsRequest(apiVersion: number, options: KafkaDeleteGroupsRequestOptions): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 3) {
    throw new KafkaProtocolError(`DeleteGroups request version ${apiVersion} is not supported`);
  }
  const encoder = new KafkaEncoder();
  if (isDeleteGroupsFlexibleVersion(apiVersion)) {
    encoder.writeCompactArray(options.groupIds, (groupId, output) => output.writeCompactString(groupId));
    encoder.writeTaggedFields();
  } else {
    encoder.writeArray(options.groupIds, (groupId, output) => output.writeString(groupId));
  }
  return encoder.toUint8Array();
}

export function encodeDeleteGroupsResponse(
  apiVersion: number,
  results: readonly KafkaDeletedGroup[],
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 3) {
    throw new KafkaProtocolError(`DeleteGroups response version ${apiVersion} is not supported`);
  }
  const flexible = isDeleteGroupsFlexibleVersion(apiVersion);
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  const writeResult = (result: KafkaDeletedGroup, output: KafkaEncoder): void => {
    if (flexible) {
      output.writeCompactString(result.groupId).writeInt16(result.errorCode);
      if (apiVersion >= 3) {
        output.writeCompactNullableString(result.errorMessage ?? null);
      }
      output.writeTaggedFields();
    } else {
      output.writeString(result.groupId).writeInt16(result.errorCode);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(results, writeResult).writeTaggedFields();
  } else {
    encoder.writeArray(results, writeResult);
  }
  return encoder.toUint8Array();
}

export function decodeDeleteGroupsResponse(apiVersion: number, body: Uint8Array): KafkaDeleteGroupsResponse {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 3) {
    throw new KafkaProtocolError(`DeleteGroups response version ${apiVersion} is not supported`);
  }
  const flexible = isDeleteGroupsFlexibleVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const readResult = (input: KafkaDecoder): KafkaDeletedGroup => {
    const groupId = flexible ? input.readCompactString() : input.readString();
    const errorCode = input.readInt16();
    const errorMessage = apiVersion >= 3
      ? readCompactOrStandardNullableString(input, flexible)
      : undefined;
    if (flexible) {
      input.readTaggedFields();
    }
    return {
      groupId,
      errorCode,
      ...(errorMessage === undefined ? {} : { errorMessage }),
    };
  };
  const results = flexible
    ? decoder.readCompactArray(readResult, true)
    : decoder.readArray(readResult, true);
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`DeleteGroups v${apiVersion} response`);
  if (!results) {
    throw new KafkaProtocolError('DeleteGroups response has a null results list');
  }
  return { throttleTimeMs, results };
}

export function decodeListGroupsRequest(apiVersion: number, body: Uint8Array): {
  readonly statesFilter: readonly string[];
  readonly typesFilter: readonly string[];
} {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`ListGroups request version ${apiVersion} is not supported`);
  }
  const decoder = new KafkaDecoder(body);
  const statesFilter = apiVersion >= 4
    ? decoder.readCompactArray((input) => input.readCompactString())
    : [];
  const typesFilter = apiVersion >= 5
    ? decoder.readCompactArray((input) => input.readCompactString())
    : [];
  if (isListGroupsFlexibleVersion(apiVersion)) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`ListGroups v${apiVersion} request`);
  return { statesFilter, typesFilter };
}

export function encodeListGroupsRequest(apiVersion: number, options: {
  readonly statesFilter?: readonly string[];
  readonly typesFilter?: readonly string[];
} = {}): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`ListGroups request version ${apiVersion} is not supported`);
  }
  const statesFilter = options.statesFilter ?? [];
  const typesFilter = options.typesFilter ?? [];
  if ((apiVersion < 4 && statesFilter.length > 0) || (apiVersion < 5 && typesFilter.length > 0)) {
    throw new KafkaProtocolError(`ListGroups v${apiVersion} cannot encode the requested filters`);
  }
  const encoder = new KafkaEncoder();
  if (apiVersion >= 4) {
    encoder.writeCompactArray(statesFilter, (state, output) => output.writeCompactString(state));
  }
  if (apiVersion >= 5) {
    encoder.writeCompactArray(typesFilter, (type, output) => output.writeCompactString(type));
  }
  if (isListGroupsFlexibleVersion(apiVersion)) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function encodeListGroupsResponse(
  apiVersion: number,
  errorCode: number,
  groups: readonly KafkaListedGroup[],
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`ListGroups response version ${apiVersion} is not supported`);
  }
  const flexible = isListGroupsFlexibleVersion(apiVersion);
  const encoder = new KafkaEncoder();
  if (apiVersion >= 1) {
    encoder.writeInt32(throttleTimeMs);
  }
  encoder.writeInt16(errorCode);
  const writeGroup = (group: KafkaListedGroup, output: KafkaEncoder): void => {
    if (flexible) {
      output.writeCompactString(group.groupId).writeCompactString(group.protocolType);
      if (apiVersion >= 4) {
        output.writeCompactString(group.state ?? '');
      }
      if (apiVersion >= 5) {
        output.writeCompactString(group.type ?? '');
      }
      output.writeTaggedFields();
    } else {
      output.writeString(group.groupId).writeString(group.protocolType);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(groups, writeGroup).writeTaggedFields();
  } else {
    encoder.writeArray(groups, writeGroup);
  }
  return encoder.toUint8Array();
}

export function decodeListGroupsResponse(apiVersion: number, body: Uint8Array): KafkaListGroupsResponse {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`ListGroups response version ${apiVersion} is not supported`);
  }
  const flexible = isListGroupsFlexibleVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 1 ? decoder.readInt32() : 0;
  const errorCode = decoder.readInt16();
  const readGroup = (input: KafkaDecoder): KafkaListedGroup => {
    const groupId = flexible ? input.readCompactString() : input.readString();
    const protocolType = flexible ? input.readCompactString() : input.readString();
    const state = apiVersion >= 4 ? readCompactOrStandardString(input, flexible) : undefined;
    const type = apiVersion >= 5
      ? input.readCompactString()
      : undefined;
    if (flexible) {
      input.readTaggedFields();
    }
    return {
      groupId,
      protocolType,
      ...(state === undefined ? {} : { state }),
      ...(type === undefined ? {} : { type }),
    };
  };
  const groups = flexible
    ? decoder.readCompactArray(readGroup, true)
    : decoder.readArray(readGroup, true);
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`ListGroups v${apiVersion} response`);
  if (!groups) {
    throw new KafkaProtocolError('ListGroups response has a null group list');
  }
  return { errorCode, throttleTimeMs, groups };
}

export function decodeDescribeGroupsRequest(apiVersion: number, body: Uint8Array): {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations: boolean;
} {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 6) {
    throw new KafkaProtocolError(`DescribeGroups request version ${apiVersion} is not supported`);
  }
  const flexible = isDescribeGroupsFlexibleVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const groupIds = flexible
    ? decoder.readCompactArray((input) => input.readCompactString(), true)
    : decoder.readArray((input) => input.readString(), true);
  const includeAuthorizedOperations = apiVersion >= 3 ? decoder.readBoolean() : false;
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`DescribeGroups v${apiVersion} request`);
  if (!groupIds) {
    throw new KafkaProtocolError('DescribeGroups request has a null group list');
  }
  return { groupIds, includeAuthorizedOperations };
}

export function encodeDescribeGroupsRequest(apiVersion: number, options: {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations?: boolean;
}): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 6) {
    throw new KafkaProtocolError(`DescribeGroups request version ${apiVersion} is not supported`);
  }
  const flexible = isDescribeGroupsFlexibleVersion(apiVersion);
  const encoder = new KafkaEncoder();
  if (flexible) {
    encoder.writeCompactArray(options.groupIds, (groupId, output) => output.writeCompactString(groupId));
  } else {
    encoder.writeArray(options.groupIds, (groupId, output) => output.writeString(groupId));
  }
  if (apiVersion >= 3) {
    encoder.writeBoolean(options.includeAuthorizedOperations ?? false);
  }
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function encodeDescribeGroupsResponse(
  apiVersion: number,
  groups: readonly KafkaDescribedGroup[],
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 6) {
    throw new KafkaProtocolError(`DescribeGroups response version ${apiVersion} is not supported`);
  }
  const flexible = isDescribeGroupsFlexibleVersion(apiVersion);
  const encoder = new KafkaEncoder();
  if (apiVersion >= 1) {
    encoder.writeInt32(throttleTimeMs);
  }
  const writeGroup = (group: KafkaDescribedGroup, output: KafkaEncoder): void => {
    output.writeInt16(group.errorCode);
    if (apiVersion >= 6) {
      if (flexible) {
        output.writeCompactNullableString(group.errorMessage ?? null);
      } else {
        output.writeNullableString(group.errorMessage ?? null);
      }
    }
    if (flexible) {
      output.writeCompactString(group.groupId)
        .writeCompactString(group.groupState)
        .writeCompactString(group.protocolType)
        .writeCompactString(group.protocolData)
        .writeCompactArray(group.members, (member, memberOutput) => {
          memberOutput.writeCompactString(member.memberId);
          if (apiVersion >= 4) {
            memberOutput.writeCompactNullableString(member.groupInstanceId ?? null);
          }
          memberOutput.writeCompactString(member.clientId)
            .writeCompactString(member.clientHost)
            .writeCompactBytes(member.memberMetadata)
            .writeCompactBytes(member.memberAssignment)
            .writeTaggedFields();
        });
      if (apiVersion >= 3) {
        output.writeInt32(group.authorizedOperations ?? -0x8000_0000);
      }
      output.writeTaggedFields();
    } else {
      output.writeString(group.groupId)
        .writeString(group.groupState)
        .writeString(group.protocolType)
        .writeString(group.protocolData)
        .writeArray(group.members, (member, memberOutput) => {
          memberOutput.writeString(member.memberId);
          if (apiVersion >= 4) {
            memberOutput.writeNullableString(member.groupInstanceId ?? null);
          }
          memberOutput.writeString(member.clientId)
            .writeString(member.clientHost)
            .writeBytes(member.memberMetadata)
            .writeBytes(member.memberAssignment);
        });
      if (apiVersion >= 3) {
        output.writeInt32(group.authorizedOperations ?? -0x8000_0000);
      }
    }
  };
  if (flexible) {
    encoder.writeCompactArray(groups, writeGroup).writeTaggedFields();
  } else {
    encoder.writeArray(groups, writeGroup);
  }
  return encoder.toUint8Array();
}

export function decodeDescribeGroupsResponse(apiVersion: number, body: Uint8Array): KafkaDescribeGroupsResponse {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 6) {
    throw new KafkaProtocolError(`DescribeGroups response version ${apiVersion} is not supported`);
  }
  const flexible = isDescribeGroupsFlexibleVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 1 ? decoder.readInt32() : 0;
  const readGroup = (input: KafkaDecoder): KafkaDescribedGroup => {
    const errorCode = input.readInt16();
    const errorMessage = apiVersion >= 6
      ? readCompactOrStandardNullableString(input, flexible)
      : undefined;
    const groupId = flexible ? input.readCompactString() : input.readString();
    const groupState = flexible ? input.readCompactString() : input.readString();
    const protocolType = flexible ? input.readCompactString() : input.readString();
    const protocolData = flexible ? input.readCompactString() : input.readString();
    const readMember = (member: KafkaDecoder): KafkaDescribedGroupMember => {
      const memberId = flexible ? member.readCompactString() : member.readString();
      const groupInstanceId = apiVersion >= 4
        ? readCompactOrStandardNullableString(member, flexible)
        : undefined;
      const clientId = flexible ? member.readCompactString() : member.readString();
      const clientHost = flexible ? member.readCompactString() : member.readString();
      const memberMetadata = flexible ? member.readCompactBytes() : member.readBytes();
      const memberAssignment = flexible ? member.readCompactBytes() : member.readBytes();
      if (flexible) {
        member.readTaggedFields();
      }
      return {
        memberId,
        ...(apiVersion >= 4 ? { groupInstanceId: groupInstanceId ?? null } : {}),
        clientId,
        clientHost,
        memberMetadata,
        memberAssignment,
      };
    };
    const members = flexible
      ? input.readCompactArray(readMember)
      : input.readArray(readMember);
    const authorizedOperations = apiVersion >= 3 ? input.readInt32() : undefined;
    if (flexible) {
      input.readTaggedFields();
    }
    return {
      errorCode,
      ...(errorMessage === undefined ? {} : { errorMessage }),
      groupId,
      groupState,
      protocolType,
      protocolData,
      members,
      ...(authorizedOperations === undefined ? {} : { authorizedOperations }),
    };
  };
  const groups = flexible
    ? decoder.readCompactArray(readGroup, true)
    : decoder.readArray(readGroup, true);
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`DescribeGroups v${apiVersion} response`);
  if (!groups) {
    throw new KafkaProtocolError('DescribeGroups response has a null group list');
  }
  return { throttleTimeMs, groups };
}
