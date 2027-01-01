import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const createTopicsApiKey = 19;
export const createTopicsApiVersion = 2;
export const createPartitionsApiKey = 37;
export const createPartitionsApiVersion = 1;
export const deleteTopicsApiKey = 20;
export const deleteTopicsApiVersion = 3;
export const deleteRecordsApiKey = 21;
export const deleteRecordsApiVersion = 1;

const validTopicName = /^[a-zA-Z0-9._-]{1,249}$/u;

function validateTopicName(name: string, api: string): void {
  if (!validTopicName.test(name) || name === '.' || name === '..') {
    throw new KafkaProtocolError(`${api} contains an invalid topic name`);
  }
}

function validateTimeout(timeoutMs: number, api: string): void {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${api} timeout must be a non-negative INT32`);
  }
}

export interface KafkaCreateTopicsRequestTopic {
  readonly name: string;
  readonly numPartitions?: number;
  readonly replicationFactor?: number;
  readonly assignments?: readonly {
    readonly partitionIndex: number;
    readonly brokerIds: readonly number[];
  }[];
  readonly configs?: readonly { readonly name: string; readonly value: string | null }[];
}

export interface KafkaCreateTopicsResponseTopic {
  readonly name: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaCreateTopicsResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaCreateTopicsResponseTopic[];
}

export interface KafkaCreatePartitionsRequestTopic {
  readonly name: string;
  readonly count: number;
  readonly assignments?: readonly { readonly brokerIds: readonly number[] }[] | null;
}

export interface KafkaCreatePartitionsResponseTopic {
  readonly name: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaCreatePartitionsResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaCreatePartitionsResponseTopic[];
}

export interface KafkaDeleteTopicsResponseTopic {
  readonly name: string;
  readonly errorCode: number;
}

export interface KafkaDeleteTopicsResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaDeleteTopicsResponseTopic[];
}

export interface KafkaDeleteRecordsRequestTopic {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly offset: bigint }[];
}

export interface KafkaDeleteRecordsResponseTopic {
  readonly name: string;
  readonly partitions: readonly {
    readonly partitionIndex: number;
    readonly lowWatermark: bigint;
    readonly errorCode: number;
  }[];
}

export interface KafkaDeleteRecordsResponse {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaDeleteRecordsResponseTopic[];
}

export function createTopicsRequiredVersion(topics: readonly KafkaCreateTopicsRequestTopic[]): 2 | 4 {
  return topics.some((topic) => !topic.assignments?.length &&
    ((topic.numPartitions ?? -1) === -1 || (topic.replicationFactor ?? -1) === -1)) ? 4 : 2;
}

export function encodeCreateTopicsRequestV2(
  topics: readonly KafkaCreateTopicsRequestTopic[],
  options: { readonly timeoutMs: number; readonly validateOnly?: boolean },
): Uint8Array {
  return encodeCreateTopicsRequest(2, topics, options);
}

// Versions 2 through 4 share the same request and response layout.
export function encodeCreateTopicsRequest(
  version: 2 | 4,
  topics: readonly KafkaCreateTopicsRequestTopic[],
  options: { readonly timeoutMs: number; readonly validateOnly?: boolean },
): Uint8Array {
  validateTimeout(options.timeoutMs, 'CreateTopics');
  const seenTopics = new Set<string>();
  for (const topic of topics) {
    validateCreateTopicsTopic(topic, seenTopics);
  }
  if (version < createTopicsRequiredVersion(topics)) {
    throw new KafkaProtocolError('CreateTopics broker defaults require v4 or later');
  }
  const encoder = new KafkaEncoder().writeArray(topics, encodeCreateTopicsTopic)
    .writeInt32(options.timeoutMs).writeBoolean(options.validateOnly ?? false);
  return encoder.toUint8Array();
}

function validateCreateTopicsTopic(
  topic: KafkaCreateTopicsRequestTopic,
  seenTopics: Set<string>,
): void {
  validateTopicName(topic.name, 'CreateTopics');
  if (seenTopics.has(topic.name)) {
    throw new KafkaProtocolError(`CreateTopics contains duplicate topic ${topic.name}`);
  }
  seenTopics.add(topic.name);
  const numPartitions = topic.numPartitions ?? -1;
  const replicationFactor = topic.replicationFactor ?? -1;
  validateCreateTopicsCounts(topic.name, numPartitions, replicationFactor);
  const assignments = topic.assignments ?? [];
  validateCreateTopicsAssignments(topic.name, assignments, numPartitions);
  if (assignments.length && (numPartitions !== -1 || replicationFactor !== -1)) {
    throw new KafkaProtocolError('CreateTopics manual assignments require both counts to be -1');
  }
  validateCreateTopicsConfigs(topic.name, topic.configs ?? []);
}

function validateCreateTopicsCounts(name: string, numPartitions: number, replicationFactor: number): void {
  const invalidPartitionCount = !Number.isSafeInteger(numPartitions) ||
    (numPartitions !== -1 && numPartitions < 1) || numPartitions > 0x7fff_ffff;
  const invalidReplicationFactor = !Number.isSafeInteger(replicationFactor) ||
    (replicationFactor !== -1 && (replicationFactor < 1 || replicationFactor > 0x7fff));
  if (invalidPartitionCount || invalidReplicationFactor) {
    throw new KafkaProtocolError(`CreateTopics contains invalid counts for topic ${name}`);
  }
}

function validateCreateTopicsAssignments(
  topicName: string,
  assignments: NonNullable<KafkaCreateTopicsRequestTopic['assignments']>,
  numPartitions: number,
): void {
  const partitionIds = new Set<number>();
  for (const assignment of assignments) {
    const invalidPartition = !Number.isSafeInteger(assignment.partitionIndex) || assignment.partitionIndex < 0 ||
      assignment.partitionIndex > 0x7fff_ffff;
    const invalidBrokers = assignment.brokerIds.length === 0 ||
      assignment.brokerIds.some((brokerId) => !Number.isSafeInteger(brokerId) || brokerId < 0 ||
        brokerId > 0x7fff_ffff) || new Set(assignment.brokerIds).size !== assignment.brokerIds.length;
    if (invalidPartition || invalidBrokers || partitionIds.has(assignment.partitionIndex)) {
      throw new KafkaProtocolError(`CreateTopics contains an invalid assignment for topic ${topicName}`);
    }
    partitionIds.add(assignment.partitionIndex);
  }
  if (assignments.length > 0 && numPartitions !== -1 && numPartitions !== assignments.length) {
    throw new KafkaProtocolError(`CreateTopics assignment count does not match topic ${topicName}`);
  }
}

function validateCreateTopicsConfigs(
  topicName: string,
  configs: NonNullable<KafkaCreateTopicsRequestTopic['configs']>,
): void {
  const configNames = new Set<string>();
  const hasDuplicateOrInvalidName = configs.some(({ name }) => {
    if (!name || configNames.has(name)) {
      return true;
    }
    configNames.add(name);
    return false;
  });
  if (hasDuplicateOrInvalidName) {
    throw new KafkaProtocolError(`CreateTopics contains invalid or duplicate config names for ${topicName}`);
  }
}

function encodeCreateTopicsTopic(topic: KafkaCreateTopicsRequestTopic, output: KafkaEncoder): void {
  output.writeString(topic.name)
    .writeInt32(topic.numPartitions ?? -1)
    .writeInt16(topic.replicationFactor ?? -1)
    .writeArray(topic.assignments ?? [], (assignment, assignmentOutput) => {
      assignmentOutput.writeInt32(assignment.partitionIndex)
        .writeArray(assignment.brokerIds, (brokerId, brokerOutput) => brokerOutput.writeInt32(brokerId));
    })
    .writeArray(topic.configs ?? [], (config, configOutput) => {
      configOutput.writeString(config.name).writeNullableString(config.value);
    });
}

export function decodeCreateTopicsResponseV2(body: Uint8Array): KafkaCreateTopicsResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readArray((input) => ({
    name: input.readString(),
    errorCode: input.readInt16(),
    errorMessage: input.readNullableString(),
  }));
  decoder.expectEnd('CreateTopics v2 response');
  if (throttleTimeMs < 0 || topics.some(({ name }) => !name)) {
    throw new KafkaProtocolError('CreateTopics response contains invalid topic or throttle data');
  }
  return { throttleTimeMs, topics };
}

export function encodeCreatePartitionsRequestV1(
  topics: readonly KafkaCreatePartitionsRequestTopic[],
  options: { readonly timeoutMs: number; readonly validateOnly?: boolean },
): Uint8Array {
  validateTimeout(options.timeoutMs, 'CreatePartitions');
  const seenTopics = new Set<string>();
  const encoder = new KafkaEncoder().writeArray(topics, (topic, output) => {
    validateTopicName(topic.name, 'CreatePartitions');
    if (seenTopics.has(topic.name)) {
      throw new KafkaProtocolError(`CreatePartitions contains duplicate topic ${topic.name}`);
    }
    seenTopics.add(topic.name);
    if (!Number.isSafeInteger(topic.count) || topic.count < 1 || topic.count > 0x7fff_ffff) {
      throw new KafkaProtocolError(`CreatePartitions contains an invalid count for topic ${topic.name}`);
    }
    const assignments = topic.assignments ?? null;
    if (assignments?.length === 0) {
      throw new KafkaProtocolError(`CreatePartitions assignments for ${topic.name} must include new partitions`);
    }
    for (const assignment of assignments ?? []) {
      if (assignment.brokerIds.length === 0 ||
        assignment.brokerIds.some((brokerId) => !Number.isSafeInteger(brokerId) || brokerId < 0 ||
          brokerId > 0x7fff_ffff) || new Set(assignment.brokerIds).size !== assignment.brokerIds.length) {
        throw new KafkaProtocolError(`CreatePartitions contains an invalid assignment for topic ${topic.name}`);
      }
    }
    output.writeString(topic.name)
      .writeInt32(topic.count)
      .writeNullableArray(assignments, (assignment, assignmentOutput) => {
        assignmentOutput.writeArray(assignment.brokerIds,
          (brokerId, brokerOutput) => brokerOutput.writeInt32(brokerId));
      });
  }).writeInt32(options.timeoutMs).writeBoolean(options.validateOnly ?? false);
  return encoder.toUint8Array();
}

export function decodeCreatePartitionsResponseV1(body: Uint8Array): KafkaCreatePartitionsResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readArray((input) => ({
    name: input.readString(),
    errorCode: input.readInt16(),
    errorMessage: input.readNullableString(),
  }));
  decoder.expectEnd('CreatePartitions v1 response');
  if (throttleTimeMs < 0 || topics.some(({ name }) => !name)) {
    throw new KafkaProtocolError('CreatePartitions response contains invalid topic or throttle data');
  }
  return { throttleTimeMs, topics };
}

export function encodeDeleteTopicsRequestV1(topics: readonly string[], timeoutMs: number): Uint8Array {
  validateTimeout(timeoutMs, 'DeleteTopics');
  const seenTopics = new Set<string>();
  return new KafkaEncoder().writeArray(topics, (name, output) => {
    validateTopicName(name, 'DeleteTopics');
    if (seenTopics.has(name)) {
      throw new KafkaProtocolError(`DeleteTopics contains duplicate topic ${name}`);
    }
    seenTopics.add(name);
    output.writeString(name);
  }).writeInt32(timeoutMs).toUint8Array();
}

export function decodeDeleteTopicsResponseV1(body: Uint8Array): KafkaDeleteTopicsResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readArray((input) => ({
    name: input.readString(),
    errorCode: input.readInt16(),
  }));
  decoder.expectEnd('DeleteTopics v1 response');
  if (throttleTimeMs < 0 || topics.some(({ name }) => !name)) {
    throw new KafkaProtocolError('DeleteTopics response contains invalid topic or throttle data');
  }
  return { throttleTimeMs, topics };
}

export function encodeDeleteRecordsRequestV1(
  topics: readonly KafkaDeleteRecordsRequestTopic[],
  timeoutMs: number,
): Uint8Array {
  validateTimeout(timeoutMs, 'DeleteRecords');
  return new KafkaEncoder()
    .writeArray(topics, (topic, output) => {
      validateTopicName(topic.name, 'DeleteRecords');
      output.writeString(topic.name).writeArray(topic.partitions, (partition, partitionOutput) => {
        if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0 ||
          partition.partitionIndex > 0x7fff_ffff || partition.offset < -1n ||
          partition.offset > 0x7fff_ffff_ffff_ffffn) {
          throw new KafkaProtocolError('DeleteRecords request contains an invalid partition or offset');
        }
        partitionOutput.writeInt32(partition.partitionIndex).writeInt64(partition.offset);
      });
    })
    .writeInt32(timeoutMs)
    .toUint8Array();
}

export function decodeDeleteRecordsResponseV1(body: Uint8Array): KafkaDeleteRecordsResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readArray((input) => ({
    name: input.readString(),
    partitions: input.readArray((partition) => ({
      partitionIndex: partition.readInt32(),
      lowWatermark: partition.readInt64(),
      errorCode: partition.readInt16(),
    })),
  }));
  decoder.expectEnd('DeleteRecords v1 response');
  if (throttleTimeMs < 0 || topics.some((topic) => !topic.name || topic.partitions.some((partition) =>
    partition.partitionIndex < 0 || partition.lowWatermark < -1n))) {
    throw new KafkaProtocolError('DeleteRecords response contains invalid topic or partition data');
  }
  return { throttleTimeMs, topics };
}
