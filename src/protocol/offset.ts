import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const offsetCommitApiMinVersion = 2;
export const offsetCommitApiMaxVersion = 10;
export const offsetFetchApiMinVersion = 1;
export const offsetFetchApiMaxVersion = 10;

export interface KafkaOffsetCommitRequestPartition {
  readonly partitionIndex: number;
  readonly committedOffset: bigint;
  readonly committedLeaderEpoch?: number;
  readonly committedMetadata?: string | null;
}

export interface KafkaOffsetCommitRequestTopic {
  readonly name?: string | null;
  readonly topicId?: string;
  readonly partitions: readonly KafkaOffsetCommitRequestPartition[];
}

export interface KafkaOffsetCommitRequest {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
  readonly groupInstanceId?: string | null;
  readonly retentionTimeMs?: bigint;
  readonly topics: readonly KafkaOffsetCommitRequestTopic[];
}

export interface KafkaOffsetCommitResponsePartition {
  readonly partitionIndex: number;
  readonly errorCode: number;
}

export interface KafkaOffsetCommitResponseTopic {
  readonly name?: string | null;
  readonly topicId?: string;
  readonly partitions: readonly KafkaOffsetCommitResponsePartition[];
}

export interface KafkaOffsetCommitResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaOffsetCommitResponseTopic[];
}

export interface KafkaOffsetFetchRequestTopic {
  readonly name?: string | null;
  readonly topicId?: string;
  readonly partitions: readonly number[];
}

export interface KafkaOffsetFetchRequestGroup {
  readonly groupId: string;
  readonly memberId?: string | null;
  readonly memberEpoch?: number;
  readonly topics: readonly KafkaOffsetFetchRequestTopic[] | null;
}

export interface KafkaOffsetFetchRequest {
  readonly groupId?: string;
  readonly topics?: readonly KafkaOffsetFetchRequestTopic[] | null;
  readonly groups?: readonly KafkaOffsetFetchRequestGroup[];
  readonly requireStable?: boolean;
}

export interface KafkaOffsetFetchResponsePartition {
  readonly partitionIndex: number;
  readonly committedOffset: bigint;
  readonly committedLeaderEpoch?: number;
  readonly metadata: string | null;
  readonly errorCode: number;
}

export interface KafkaOffsetFetchResponseTopic {
  readonly name?: string | null;
  readonly topicId?: string;
  readonly partitions: readonly KafkaOffsetFetchResponsePartition[];
}

export interface KafkaOffsetFetchResponseGroup {
  readonly groupId: string;
  readonly topics: readonly KafkaOffsetFetchResponseTopic[];
  readonly errorCode: number;
}

export interface KafkaOffsetFetchResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly topics: readonly KafkaOffsetFetchResponseTopic[];
  readonly groups: readonly KafkaOffsetFetchResponseGroup[];
}

const firstFlexibleOffsetFetchVersion = 6;
const firstFlexibleOffsetCommitVersion = 8;
const topicIdVersion = 10;
const zeroUuid = 'AAAAAAAAAAAAAAAAAAAAAA';

function validateApiVersion(
  name: string,
  apiVersion: number,
  minimum: number,
  maximum: number,
): void {
  if (!Number.isInteger(apiVersion) || apiVersion < minimum || apiVersion > maximum) {
    throw new KafkaProtocolError(`${name} API version ${apiVersion} is not supported`);
  }
}

function isFlexible(apiVersion: number, firstFlexibleVersion: number): boolean {
  return apiVersion >= firstFlexibleVersion;
}

function uuidBytes(value: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError('Kafka topic ID must be a 16-byte base64url UUID');
  }
  return bytes;
}

function readUuid(input: KafkaDecoder): string {
  return Buffer.from(input.readRawBytesView(16)).toString('base64url');
}

function writeNameOrId(
  output: KafkaEncoder,
  apiVersion: number,
  name: string | null | undefined,
  topicId: string | undefined,
  firstFlexibleVersion: number,
): void {
  if (apiVersion >= topicIdVersion) {
    output.writeRawBytes(uuidBytes(topicId ?? zeroUuid));
  } else if (name === undefined || name === null) {
    throw new KafkaProtocolError('Kafka topic name is required before topic-ID versions');
  } else if (isFlexible(apiVersion, firstFlexibleVersion)) {
    output.writeCompactString(name);
  } else {
    output.writeString(name);
  }
}

function readNameOrId(
  input: KafkaDecoder,
  apiVersion: number,
  firstFlexibleVersion: number,
): { readonly name: string | null; readonly topicId?: string } {
  if (apiVersion >= topicIdVersion) {
    return { name: null, topicId: readUuid(input) };
  }
  return {
    name: isFlexible(apiVersion, firstFlexibleVersion)
      ? input.readCompactString()
      : input.readString(),
  };
}

function writeArray<Value>(
  output: KafkaEncoder,
  apiVersion: number,
  firstFlexibleVersion: number,
  values: readonly Value[],
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (isFlexible(apiVersion, firstFlexibleVersion)) {
    output.writeCompactArray(values, writeValue);
  } else {
    output.writeArray(values, writeValue);
  }
}

function writeNullableArray<Value>(
  output: KafkaEncoder,
  apiVersion: number,
  firstFlexibleVersion: number,
  values: readonly Value[] | null,
  writeValue: (value: Value, output: KafkaEncoder) => void,
): void {
  if (isFlexible(apiVersion, firstFlexibleVersion)) {
    output.writeCompactNullableArray(values, writeValue);
  } else {
    output.writeNullableArray(values, writeValue);
  }
}

function readArray<Value>(
  input: KafkaDecoder,
  apiVersion: number,
  firstFlexibleVersion: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] {
  return isFlexible(apiVersion, firstFlexibleVersion)
    ? input.readCompactArray(readValue)
    : input.readArray(readValue);
}

function readNullableArray<Value>(
  input: KafkaDecoder,
  apiVersion: number,
  firstFlexibleVersion: number,
  readValue: (input: KafkaDecoder) => Value,
): Value[] | null {
  return isFlexible(apiVersion, firstFlexibleVersion)
    ? input.readCompactArray(readValue, true)
    : input.readArray(readValue, true);
}

function writeTags(output: KafkaEncoder, apiVersion: number, firstFlexibleVersion: number): void {
  if (isFlexible(apiVersion, firstFlexibleVersion)) {
    output.writeTaggedFields();
  }
}

function readTags(input: KafkaDecoder, apiVersion: number, firstFlexibleVersion: number): void {
  if (isFlexible(apiVersion, firstFlexibleVersion)) {
    input.readTaggedFields();
  }
}

function validateThrottleTime(name: string, value: number): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} throttle time must be a non-negative INT32`);
  }
}

export function encodeOffsetCommitRequest(
  apiVersion: number,
  request: KafkaOffsetCommitRequest,
): Uint8Array {
  validateApiVersion('OffsetCommit', apiVersion, offsetCommitApiMinVersion, offsetCommitApiMaxVersion);
  const flexibleVersion = firstFlexibleOffsetCommitVersion;
  const encoder = new KafkaEncoder();
  if (isFlexible(apiVersion, flexibleVersion)) {
    encoder.writeCompactString(request.groupId);
  } else {
    encoder.writeString(request.groupId);
  }
  encoder.writeInt32(request.generationId);
  if (isFlexible(apiVersion, flexibleVersion)) {
    encoder.writeCompactString(request.memberId);
  } else {
    encoder.writeString(request.memberId);
  }
  if (apiVersion >= 7) {
    const groupInstanceId = request.groupInstanceId ?? null;
    if (isFlexible(apiVersion, flexibleVersion)) {
      encoder.writeCompactNullableString(groupInstanceId);
    } else {
      encoder.writeNullableString(groupInstanceId);
    }
  }
  if (apiVersion >= 2 && apiVersion <= 4) {
    encoder.writeInt64(request.retentionTimeMs ?? -1n);
  }
  if (apiVersion >= topicIdVersion && request.topics.some((topic) => topic.topicId === undefined)) {
    throw new KafkaProtocolError('OffsetCommit topic-ID versions require a topic ID for each topic');
  }
  writeArray(encoder, apiVersion, flexibleVersion, request.topics, (topic, output) => {
    writeNameOrId(output, apiVersion, topic.name, topic.topicId, flexibleVersion);
    writeArray(output, apiVersion, flexibleVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex).writeInt64(partition.committedOffset);
      if (apiVersion >= 6) {
        partitionOutput.writeInt32(partition.committedLeaderEpoch ?? -1);
      }
      const metadata = partition.committedMetadata ?? null;
      if (isFlexible(apiVersion, flexibleVersion)) {
        partitionOutput.writeCompactNullableString(metadata);
      } else {
        partitionOutput.writeNullableString(metadata);
      }
      writeTags(partitionOutput, apiVersion, flexibleVersion);
    });
    writeTags(output, apiVersion, flexibleVersion);
  });
  writeTags(encoder, apiVersion, flexibleVersion);
  return encoder.toUint8Array();
}

export function decodeOffsetCommitRequest(apiVersion: number, body: Uint8Array): KafkaOffsetCommitRequest {
  validateApiVersion('OffsetCommit', apiVersion, offsetCommitApiMinVersion, offsetCommitApiMaxVersion);
  const flexibleVersion = firstFlexibleOffsetCommitVersion;
  const decoder = new KafkaDecoder(body);
  const groupId = isFlexible(apiVersion, flexibleVersion)
    ? decoder.readCompactString()
    : decoder.readString();
  const generationId = decoder.readInt32();
  const memberId = isFlexible(apiVersion, flexibleVersion)
    ? decoder.readCompactString()
    : decoder.readString();
  let groupInstanceId: string | null | undefined;
  if (apiVersion >= 7) {
    groupInstanceId = isFlexible(apiVersion, flexibleVersion)
      ? decoder.readCompactNullableString()
      : decoder.readNullableString();
  }
  const retentionTimeMs = apiVersion >= 2 && apiVersion <= 4 ? decoder.readInt64() : undefined;
  const topics = readArray(decoder, apiVersion, flexibleVersion, (input) => {
    const identity = readNameOrId(input, apiVersion, flexibleVersion);
    const partitions = readArray(input, apiVersion, flexibleVersion, (partition) => {
      const partitionIndex = partition.readInt32();
      const committedOffset = partition.readInt64();
      const committedLeaderEpoch = apiVersion >= 6 ? partition.readInt32() : undefined;
      const committedMetadata = isFlexible(apiVersion, flexibleVersion)
        ? partition.readCompactNullableString()
        : partition.readNullableString();
      readTags(partition, apiVersion, flexibleVersion);
      return {
        partitionIndex,
        committedOffset,
        ...(committedLeaderEpoch === undefined ? {} : { committedLeaderEpoch }),
        committedMetadata,
      };
    });
    readTags(input, apiVersion, flexibleVersion);
    return { ...identity, partitions };
  });
  readTags(decoder, apiVersion, flexibleVersion);
  decoder.expectEnd(`OffsetCommit v${apiVersion} request`);
  return {
    groupId,
    generationId,
    memberId,
    ...(groupInstanceId === undefined ? {} : { groupInstanceId }),
    ...(retentionTimeMs === undefined ? {} : { retentionTimeMs }),
    topics,
  };
}

export function encodeOffsetCommitResponse(
  apiVersion: number,
  topics: readonly KafkaOffsetCommitResponseTopic[],
  throttleTimeMs = 0,
): Uint8Array {
  validateApiVersion('OffsetCommit', apiVersion, offsetCommitApiMinVersion, offsetCommitApiMaxVersion);
  validateThrottleTime('OffsetCommit', throttleTimeMs);
  const flexibleVersion = firstFlexibleOffsetCommitVersion;
  const encoder = new KafkaEncoder();
  if (apiVersion >= 3) {
    encoder.writeInt32(throttleTimeMs);
  }
  writeArray(encoder, apiVersion, flexibleVersion, topics, (topic, output) => {
    writeNameOrId(output, apiVersion, topic.name, topic.topicId, flexibleVersion);
    writeArray(output, apiVersion, flexibleVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex).writeInt16(partition.errorCode);
      writeTags(partitionOutput, apiVersion, flexibleVersion);
    });
    writeTags(output, apiVersion, flexibleVersion);
  });
  writeTags(encoder, apiVersion, flexibleVersion);
  return encoder.toUint8Array();
}

export function decodeOffsetCommitResponse(apiVersion: number, body: Uint8Array): KafkaOffsetCommitResponse {
  validateApiVersion('OffsetCommit', apiVersion, offsetCommitApiMinVersion, offsetCommitApiMaxVersion);
  const flexibleVersion = firstFlexibleOffsetCommitVersion;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 3 ? decoder.readInt32() : 0;
  const topics = readArray(decoder, apiVersion, flexibleVersion, (input) => {
    const identity = readNameOrId(input, apiVersion, flexibleVersion);
    const partitions = readArray(input, apiVersion, flexibleVersion, (partition) => {
      const result = { partitionIndex: partition.readInt32(), errorCode: partition.readInt16() };
      readTags(partition, apiVersion, flexibleVersion);
      return result;
    });
    readTags(input, apiVersion, flexibleVersion);
    return { ...identity, partitions };
  });
  readTags(decoder, apiVersion, flexibleVersion);
  decoder.expectEnd(`OffsetCommit v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('OffsetCommit response has a negative throttle time');
  }
  return { throttleTimeMs, topics };
}

export function encodeOffsetFetchRequest(
  apiVersion: number,
  request: KafkaOffsetFetchRequest,
): Uint8Array {
  validateApiVersion('OffsetFetch', apiVersion, offsetFetchApiMinVersion, offsetFetchApiMaxVersion);
  const flexibleVersion = firstFlexibleOffsetFetchVersion;
  const encoder = new KafkaEncoder();
  const writeTopic = (topic: KafkaOffsetFetchRequestTopic, output: KafkaEncoder): void => {
    writeNameOrId(output, apiVersion, topic.name, topic.topicId, flexibleVersion);
    writeArray(output, apiVersion, flexibleVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition);
    });
    writeTags(output, apiVersion, flexibleVersion);
  };
  if (apiVersion < 8) {
    if (request.groupId === undefined) {
      throw new KafkaProtocolError(`OffsetFetch v${apiVersion} requires a group ID`);
    }
    if (isFlexible(apiVersion, flexibleVersion)) {
      encoder.writeCompactString(request.groupId);
    } else {
      encoder.writeString(request.groupId);
    }
    const topics = request.topics ?? null;
    if (apiVersion === 1 && topics === null) {
      throw new KafkaProtocolError('OffsetFetch v1 requires a topic list');
    }
    writeNullableArray(encoder, apiVersion, flexibleVersion, apiVersion === 1 ? topics ?? [] : topics, writeTopic);
  } else {
    const groups = request.groups ?? (request.groupId === undefined ? [] : [{
      groupId: request.groupId,
      memberId: null,
      memberEpoch: -1,
      topics: request.topics ?? null,
    }]);
    if (apiVersion >= topicIdVersion && groups.some((group) =>
      group.topics?.some((topic) => topic.topicId === undefined))) {
      throw new KafkaProtocolError('OffsetFetch topic-ID versions require a topic ID for each topic');
    }
    writeArray(encoder, apiVersion, flexibleVersion, groups, (group, output) => {
      output.writeCompactString(group.groupId);
      if (apiVersion >= 9) {
        output.writeCompactNullableString(group.memberId ?? null)
          .writeInt32(group.memberEpoch ?? -1);
      }
      writeNullableArray(output, apiVersion, flexibleVersion, group.topics, writeTopic);
      writeTags(output, apiVersion, flexibleVersion);
    });
  }
  if (apiVersion >= 7) {
    encoder.writeBoolean(request.requireStable ?? false);
  }
  writeTags(encoder, apiVersion, flexibleVersion);
  return encoder.toUint8Array();
}

export function decodeOffsetFetchRequest(apiVersion: number, body: Uint8Array): KafkaOffsetFetchRequest {
  validateApiVersion('OffsetFetch', apiVersion, offsetFetchApiMinVersion, offsetFetchApiMaxVersion);
  const flexibleVersion = firstFlexibleOffsetFetchVersion;
  const decoder = new KafkaDecoder(body);
  const readTopic = (input: KafkaDecoder): KafkaOffsetFetchRequestTopic => {
    const identity = readNameOrId(input, apiVersion, flexibleVersion);
    const partitions = readArray(input, apiVersion, flexibleVersion, (partition) => partition.readInt32());
    readTags(input, apiVersion, flexibleVersion);
    return { ...identity, partitions };
  };
  let groupId: string | undefined;
  let topics: KafkaOffsetFetchRequestTopic[] | null | undefined;
  let groups: KafkaOffsetFetchRequestGroup[] | undefined;
  if (apiVersion < 8) {
    groupId = isFlexible(apiVersion, flexibleVersion)
      ? decoder.readCompactString()
      : decoder.readString();
    topics = apiVersion === 1
      ? readArray(decoder, apiVersion, flexibleVersion, readTopic)
      : readNullableArray(decoder, apiVersion, flexibleVersion, readTopic);
  } else {
    groups = readArray(decoder, apiVersion, flexibleVersion, (input) => {
      const requestedGroupId = input.readCompactString();
      const memberId = apiVersion >= 9 ? input.readCompactNullableString() : undefined;
      const memberEpoch = apiVersion >= 9 ? input.readInt32() : undefined;
      const groupTopics = readNullableArray(input, apiVersion, flexibleVersion, readTopic);
      readTags(input, apiVersion, flexibleVersion);
      return {
        groupId: requestedGroupId,
        ...(memberId === undefined ? {} : { memberId }),
        ...(memberEpoch === undefined ? {} : { memberEpoch }),
        topics: groupTopics,
      };
    });
  }
  const requireStable = apiVersion >= 7 ? decoder.readBoolean() : false;
  readTags(decoder, apiVersion, flexibleVersion);
  decoder.expectEnd(`OffsetFetch v${apiVersion} request`);
  return {
    ...(groupId === undefined ? {} : { groupId }),
    ...(topics === undefined ? {} : { topics }),
    ...(groups === undefined ? {} : { groups }),
    requireStable,
  };
}

export function encodeOffsetFetchResponse(
  apiVersion: number,
  topics: readonly KafkaOffsetFetchResponseTopic[],
  errorCode = 0,
  throttleTimeMs = 0,
  groups?: readonly KafkaOffsetFetchResponseGroup[],
): Uint8Array {
  validateApiVersion('OffsetFetch', apiVersion, offsetFetchApiMinVersion, offsetFetchApiMaxVersion);
  validateThrottleTime('OffsetFetch', throttleTimeMs);
  const flexibleVersion = firstFlexibleOffsetFetchVersion;
  const encoder = new KafkaEncoder();
  if (apiVersion >= 3) {
    encoder.writeInt32(throttleTimeMs);
  }
  const writeTopic = (topic: KafkaOffsetFetchResponseTopic, output: KafkaEncoder): void => {
    writeNameOrId(output, apiVersion, topic.name, topic.topicId, flexibleVersion);
    writeArray(output, apiVersion, flexibleVersion, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex)
        .writeInt64(partition.committedOffset);
      if (apiVersion >= 5) {
        partitionOutput.writeInt32(partition.committedLeaderEpoch ?? -1);
      }
      if (isFlexible(apiVersion, flexibleVersion)) {
        partitionOutput.writeCompactNullableString(partition.metadata);
      } else {
        partitionOutput.writeNullableString(partition.metadata);
      }
      partitionOutput.writeInt16(partition.errorCode);
      writeTags(partitionOutput, apiVersion, flexibleVersion);
    });
    writeTags(output, apiVersion, flexibleVersion);
  };
  if (apiVersion < 8) {
    writeArray(encoder, apiVersion, flexibleVersion, topics, writeTopic);
    if (apiVersion >= 2) {
      encoder.writeInt16(errorCode);
    }
  } else {
    const responseGroups = groups ?? [{ groupId: '', topics, errorCode }];
    writeArray(encoder, apiVersion, flexibleVersion, responseGroups, (group, output) => {
      output.writeCompactString(group.groupId);
      writeArray(output, apiVersion, flexibleVersion, group.topics, writeTopic);
      output.writeInt16(group.errorCode);
      writeTags(output, apiVersion, flexibleVersion);
    });
  }
  writeTags(encoder, apiVersion, flexibleVersion);
  return encoder.toUint8Array();
}

export function decodeOffsetFetchResponse(apiVersion: number, body: Uint8Array): KafkaOffsetFetchResponse {
  validateApiVersion('OffsetFetch', apiVersion, offsetFetchApiMinVersion, offsetFetchApiMaxVersion);
  const flexibleVersion = firstFlexibleOffsetFetchVersion;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 3 ? decoder.readInt32() : 0;
  const readTopic = (input: KafkaDecoder): KafkaOffsetFetchResponseTopic => {
    const identity = readNameOrId(input, apiVersion, flexibleVersion);
    const partitions = readArray(input, apiVersion, flexibleVersion, (partition) => {
      const partitionIndex = partition.readInt32();
      const committedOffset = partition.readInt64();
      const committedLeaderEpoch = apiVersion >= 5 ? partition.readInt32() : undefined;
      const metadata = isFlexible(apiVersion, flexibleVersion)
        ? partition.readCompactNullableString()
        : partition.readNullableString();
      const partitionErrorCode = partition.readInt16();
      readTags(partition, apiVersion, flexibleVersion);
      return {
        partitionIndex,
        committedOffset,
        ...(committedLeaderEpoch === undefined ? {} : { committedLeaderEpoch }),
        metadata,
        errorCode: partitionErrorCode,
      };
    });
    readTags(input, apiVersion, flexibleVersion);
    return { ...identity, partitions };
  };
  let errorCode = 0;
  let topics: readonly KafkaOffsetFetchResponseTopic[];
  let groups: readonly KafkaOffsetFetchResponseGroup[] = [];
  if (apiVersion < 8) {
    topics = readArray(decoder, apiVersion, flexibleVersion, readTopic);
    if (apiVersion >= 2) {
      errorCode = decoder.readInt16();
    }
  } else {
    groups = readArray(decoder, apiVersion, flexibleVersion, (input) => {
      const groupId = input.readCompactString();
      const groupTopics = readArray(input, apiVersion, flexibleVersion, readTopic);
      const groupErrorCode = input.readInt16();
      readTags(input, apiVersion, flexibleVersion);
      return { groupId, topics: groupTopics, errorCode: groupErrorCode };
    });
    const firstGroup = groups[0];
    topics = firstGroup?.topics ?? [];
    errorCode = firstGroup?.errorCode ?? 0;
  }
  readTags(decoder, apiVersion, flexibleVersion);
  decoder.expectEnd(`OffsetFetch v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('OffsetFetch response has a negative throttle time');
  }
  return { throttleTimeMs, errorCode, topics, groups };
}
