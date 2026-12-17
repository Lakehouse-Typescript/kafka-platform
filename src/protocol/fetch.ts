import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const fetchApiKey = 1;
export const fetchApiMinVersion = 4;
export const fetchApiMaxVersion = 18;
// Fetch v12 introduces flexible encoding, including COMPACT_NULLABLE_RECORDS.
const compactFetchRecordsVersion = 12;

export interface KafkaFetchRequestPartition {
  readonly partitionIndex: number;
  readonly currentLeaderEpoch: number;
  readonly fetchOffset: bigint;
  readonly lastFetchedEpoch: number;
  readonly logStartOffset: bigint;
  readonly maxBytes: number;
  readonly replicaDirectoryId?: string;
  readonly highWatermark?: bigint;
}

export interface KafkaFetchRequestTopic {
  readonly name: string | null;
  readonly topicId?: string;
  readonly partitions: readonly KafkaFetchRequestPartition[];
}

export interface KafkaForgottenFetchTopic {
  readonly name: string | null;
  readonly topicId?: string;
  readonly partitions: readonly number[];
}

export interface KafkaFetchRequest {
  readonly replicaId: number;
  readonly replicaEpoch: bigint;
  readonly maxWaitMs: number;
  readonly minBytes: number;
  readonly maxBytes: number;
  readonly isolationLevel: 0 | 1;
  readonly sessionId: number;
  readonly sessionEpoch: number;
  readonly topics: readonly KafkaFetchRequestTopic[];
  readonly forgottenTopics: readonly KafkaForgottenFetchTopic[];
  readonly rackId: string;
  readonly clusterId: string | null;
}

export type KafkaFetchRequestV4 = KafkaFetchRequest;

export interface KafkaFetchRequestOptions {
  readonly replicaId?: number;
  readonly replicaEpoch?: bigint;
  readonly maxWaitMs: number;
  readonly minBytes: number;
  readonly maxBytes: number;
  readonly isolationLevel?: 0 | 1;
  readonly sessionId?: number;
  readonly sessionEpoch?: number;
  readonly topics: readonly {
    readonly name: string | null;
    readonly topicId?: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly currentLeaderEpoch?: number;
      readonly fetchOffset: bigint;
      readonly lastFetchedEpoch?: number;
      readonly logStartOffset?: bigint;
      readonly maxBytes: number;
      readonly replicaDirectoryId?: string;
      readonly highWatermark?: bigint;
    }[];
  }[];
  readonly forgottenTopics?: readonly KafkaForgottenFetchTopic[];
  readonly rackId?: string;
  readonly clusterId?: string | null;
}

export interface KafkaFetchDivergingEpoch {
  readonly epoch: number;
  readonly endOffset: bigint;
}

export interface KafkaFetchCurrentLeader {
  readonly leaderId: number;
  readonly leaderEpoch: number;
}

export interface KafkaFetchSnapshotId {
  readonly endOffset: bigint;
  readonly epoch: number;
}

export interface KafkaFetchResponsePartition {
  readonly partitionIndex: number;
  readonly errorCode: number;
  readonly highWatermark: bigint;
  readonly lastStableOffset: bigint;
  readonly logStartOffset: bigint;
  readonly abortedTransactions: readonly { readonly producerId: bigint; readonly firstOffset: bigint }[] | null;
  readonly preferredReadReplica: number;
  readonly records: Uint8Array | null;
  readonly divergingEpoch?: KafkaFetchDivergingEpoch;
  readonly currentLeader?: KafkaFetchCurrentLeader;
  readonly snapshotId?: KafkaFetchSnapshotId;
}

export interface KafkaFetchResponseTopic {
  readonly name: string | null;
  readonly topicId?: string;
  readonly partitions: readonly KafkaFetchResponsePartition[];
}

export type KafkaFetchPartition = KafkaFetchResponsePartition;
export type KafkaFetchTopic = KafkaFetchResponseTopic;

export type KafkaFetchResponsePartitionInput = Omit<
  KafkaFetchResponsePartition,
  'logStartOffset' | 'preferredReadReplica'
> & {
  readonly logStartOffset?: bigint;
  readonly preferredReadReplica?: number;
};

export interface KafkaFetchResponseTopicInput {
  readonly name: string | null;
  readonly topicId?: string;
  readonly partitions: readonly KafkaFetchResponsePartitionInput[];
}

export interface KafkaFetchNodeEndpoint {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
  readonly rack?: string | null;
}

export interface KafkaFetchResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly sessionId: number;
  readonly topics: readonly KafkaFetchResponseTopic[];
  readonly nodeEndpoints?: readonly KafkaFetchNodeEndpoint[];
}

export interface KafkaFetchResponseOptions {
  readonly throttleTimeMs?: number;
  readonly errorCode?: number;
  readonly sessionId?: number;
  readonly nodeEndpoints?: readonly KafkaFetchNodeEndpoint[];
}

const flexibleFetchVersion = 12;
const topicIdsFetchVersion = 13;
const zeroUuid = Buffer.alloc(16).toString('base64url');

export function encodeFetchRequest(apiVersion: number, options: KafkaFetchRequestOptions): Uint8Array {
  assertFetchVersion(apiVersion, 'request');
  const flexible = apiVersion >= flexibleFetchVersion;
  const encoder = new KafkaEncoder();
  if (apiVersion <= 14) {
    encoder.writeInt32(options.replicaId ?? -1);
  }
  encoder.writeInt32(options.maxWaitMs)
    .writeInt32(options.minBytes)
    .writeInt32(options.maxBytes)
    .writeInt8(options.isolationLevel ?? 0);
  if (apiVersion >= 7) {
    encoder.writeInt32(options.sessionId ?? 0).writeInt32(options.sessionEpoch ?? -1);
  }
  const writeTopic = (topic: KafkaFetchRequestOptions['topics'][number], output: KafkaEncoder): void => {
    if (apiVersion >= topicIdsFetchVersion) {
      output.writeRawBytes(requireTopicId(topic.topicId, 'Fetch topic'));
    } else {
      writeString(output, requireName(topic.name, 'Fetch topic'), flexible);
    }
    const writePartition = (
      partition: KafkaFetchRequestOptions['topics'][number]['partitions'][number],
      partitionOutput: KafkaEncoder,
    ): void => {
      partitionOutput.writeInt32(partition.partitionIndex);
      if (apiVersion >= 9) {
        partitionOutput.writeInt32(partition.currentLeaderEpoch ?? -1);
      }
      partitionOutput.writeInt64(partition.fetchOffset);
      if (apiVersion >= flexibleFetchVersion) {
        partitionOutput.writeInt32(partition.lastFetchedEpoch ?? -1);
      }
      if (apiVersion >= 5) {
        partitionOutput.writeInt64(partition.logStartOffset ?? -1n);
      }
      partitionOutput.writeInt32(partition.maxBytes);
      if (flexible) {
        const tags = new Map<number, Uint8Array>();
        if (apiVersion >= 17 && partition.replicaDirectoryId !== undefined) {
          tags.set(0, uuidBytes(partition.replicaDirectoryId));
        }
        if (apiVersion >= 18 && partition.highWatermark !== undefined) {
          tags.set(1, new KafkaEncoder().writeInt64(partition.highWatermark).toUint8Array());
        }
        partitionOutput.writeTaggedFields(tags);
      }
    };
    writeArray(output, topic.partitions, writePartition, flexible);
    if (flexible) {
      output.writeTaggedFields();
    }
  };
  writeArray(encoder, options.topics, writeTopic, flexible);
  if (apiVersion >= 7) {
    const forgottenTopics = options.forgottenTopics ?? [];
    writeArray(encoder, forgottenTopics, (topic, output) => {
      if (apiVersion >= topicIdsFetchVersion) {
        output.writeRawBytes(requireTopicId(topic.topicId, 'Forgotten fetch topic'));
      } else {
        writeString(output, requireName(topic.name, 'Forgotten fetch topic'), flexible);
      }
      writeArray(output, topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition);
      }, flexible);
      if (flexible) {
        output.writeTaggedFields();
      }
    }, flexible);
  }
  if (apiVersion >= 11) {
    writeString(encoder, options.rackId ?? '', flexible);
  }
  if (flexible) {
    const tags = new Map<number, Uint8Array>();
    if (options.clusterId !== undefined && options.clusterId !== null) {
      tags.set(0, new KafkaEncoder().writeCompactNullableString(options.clusterId).toUint8Array());
    }
    if (apiVersion >= 15) {
      const replicaId = options.replicaId ?? -1;
      const replicaEpoch = options.replicaEpoch ?? -1n;
      if (replicaId !== -1 || replicaEpoch !== -1n) {
        const replicaState = new KafkaEncoder()
          .writeInt32(replicaId)
          .writeInt64(replicaEpoch)
          .writeTaggedFields()
          .toUint8Array();
        tags.set(1, replicaState);
      }
    }
    encoder.writeTaggedFields(tags);
  }
  return encoder.toUint8Array();
}

export function decodeFetchRequest(apiVersion: number, body: Uint8Array): KafkaFetchRequest {
  assertFetchVersion(apiVersion, 'request');
  const flexible = apiVersion >= flexibleFetchVersion;
  const decoder = new KafkaDecoder(body);
  const header = readFetchRequestHeader(decoder, apiVersion);
  const topics = readArray(decoder, (input) => decodeFetchRequestTopic(input, apiVersion, flexible), flexible);
  const forgottenTopics = apiVersion >= 7 ? readArray(
    decoder,
    (input) => decodeForgottenFetchTopic(input, apiVersion, flexible),
    flexible,
  ) : [];
  const rackId = apiVersion >= 11 ? readString(decoder, flexible) : '';
  const trailer = readFetchRequestTrailer(decoder, apiVersion, flexible, header.replicaId, header.replicaEpoch);
  decoder.expectEnd(`Fetch v${apiVersion} request`);
  const request: KafkaFetchRequest = {
    ...header,
    topics,
    forgottenTopics,
    rackId,
    ...trailer,
  };
  validateFetchRequest(apiVersion, request);
  return request;
}

function readFetchRequestHeader(decoder: KafkaDecoder, apiVersion: number): Omit<
  KafkaFetchRequest,
  'topics' | 'forgottenTopics' | 'rackId' | 'clusterId'
> {
  const replicaId = apiVersion <= 14 ? decoder.readInt32() : -1;
  return {
    replicaId,
    replicaEpoch: -1n,
    maxWaitMs: decoder.readInt32(),
    minBytes: decoder.readInt32(),
    maxBytes: decoder.readInt32(),
    isolationLevel: decoder.readInt8() as 0 | 1,
    sessionId: apiVersion >= 7 ? decoder.readInt32() : 0,
    sessionEpoch: apiVersion >= 7 ? decoder.readInt32() : -1,
  };
}

function decodeFetchRequestTopic(input: KafkaDecoder, apiVersion: number, flexible: boolean): KafkaFetchRequestTopic {
  const topicId = apiVersion >= topicIdsFetchVersion ? uuidString(input.readRawBytesView(16)) : undefined;
  const name = topicId === undefined ? readString(input, flexible) : null;
  const partitions = readArray(input, (partition) =>
    decodeFetchRequestPartition(partition, apiVersion, flexible), flexible);
  if (flexible) {
    input.readTaggedFields();
  }
  return { name, ...(topicId === undefined ? {} : { topicId }), partitions };
}

function decodeFetchRequestPartition(input: KafkaDecoder, apiVersion: number, flexible: boolean): KafkaFetchRequestPartition {
  const partitionIndex = input.readInt32();
  const currentLeaderEpoch = apiVersion >= 9 ? input.readInt32() : -1;
  const fetchOffset = input.readInt64();
  const lastFetchedEpoch = apiVersion >= flexibleFetchVersion ? input.readInt32() : -1;
  const logStartOffset = apiVersion >= 5 ? input.readInt64() : -1n;
  const maxBytes = input.readInt32();
  const tagged = flexible ? readFetchPartitionTags(input, apiVersion) : {};
  return { partitionIndex, currentLeaderEpoch, fetchOffset, lastFetchedEpoch, logStartOffset, maxBytes, ...tagged };
}

function readFetchPartitionTags(
  input: KafkaDecoder,
  apiVersion: number,
): Pick<KafkaFetchRequestPartition, 'replicaDirectoryId' | 'highWatermark'> {
  const tags = input.readTaggedFields();
  let replicaDirectoryId: string | undefined;
  let highWatermark: bigint | undefined;
  if (tags.has(0)) {
    if (apiVersion < 17) {
      throw new KafkaProtocolError(`Fetch v${apiVersion} request includes a future partition tag`);
    }
    replicaDirectoryId = uuidString(tags.get(0) ?? new Uint8Array(0));
  }
  if (tags.has(1)) {
    if (apiVersion < 18) {
      throw new KafkaProtocolError(`Fetch v${apiVersion} request includes a future high-watermark tag`);
    }
    const tagDecoder = new KafkaDecoder(tags.get(1) ?? new Uint8Array(0));
    highWatermark = tagDecoder.readInt64();
    tagDecoder.expectEnd('Fetch high-watermark tag');
  }
  return {
    ...(replicaDirectoryId === undefined ? {} : { replicaDirectoryId }),
    ...(highWatermark === undefined ? {} : { highWatermark }),
  };
}

function decodeForgottenFetchTopic(
  input: KafkaDecoder,
  apiVersion: number,
  flexible: boolean,
): KafkaForgottenFetchTopic {
  const topicId = apiVersion >= topicIdsFetchVersion ? uuidString(input.readRawBytesView(16)) : undefined;
  const name = topicId === undefined ? readString(input, flexible) : null;
  const partitions = readArray(input, (partition) => partition.readInt32(), flexible);
  if (flexible) {
    input.readTaggedFields();
  }
  return { name, ...(topicId === undefined ? {} : { topicId }), partitions };
}

function readFetchRequestTrailer(
  decoder: KafkaDecoder,
  apiVersion: number,
  flexible: boolean,
  initialReplicaId: number,
  initialReplicaEpoch: bigint,
): Pick<KafkaFetchRequest, 'replicaId' | 'replicaEpoch' | 'clusterId'> {
  let replicaId = initialReplicaId;
  let replicaEpoch = initialReplicaEpoch;
  let clusterId: string | null = null;
  if (flexible) {
    const tags = decoder.readTaggedFields();
    if (tags.has(0)) {
      const tagDecoder = new KafkaDecoder(tags.get(0) ?? new Uint8Array(0));
      clusterId = tagDecoder.readCompactNullableString();
      tagDecoder.expectEnd('Fetch cluster-ID tag');
    }
    if (tags.has(1)) {
      if (apiVersion < 15) {
        throw new KafkaProtocolError(`Fetch v${apiVersion} request includes a future replica-state tag`);
      }
      const tagDecoder = new KafkaDecoder(tags.get(1) ?? new Uint8Array(0));
      replicaId = tagDecoder.readInt32();
      replicaEpoch = tagDecoder.readInt64();
      tagDecoder.readTaggedFields();
      tagDecoder.expectEnd('Fetch replica-state tag');
    }
  }
  return { replicaId, replicaEpoch, clusterId };
}

function validateFetchRequest(apiVersion: number, request: KafkaFetchRequest): void {
  if (request.replicaId < -1 || request.replicaEpoch < -1n || request.maxWaitMs < 0 || request.minBytes < 0 ||
    request.maxBytes < 0 || (request.isolationLevel !== 0 && request.isolationLevel !== 1) ||
    request.sessionId < 0 || request.sessionEpoch < -1) {
    throw new KafkaProtocolError(`Fetch v${apiVersion} request contains invalid top-level fields`);
  }
  for (const topic of request.topics) {
    if (!isValidFetchTopic(apiVersion, topic) || topic.partitions.some((partition) =>
      partition.partitionIndex < 0 || partition.fetchOffset < 0n || partition.currentLeaderEpoch < -1 ||
      partition.lastFetchedEpoch < -1 || partition.logStartOffset < -1n || partition.maxBytes < 0)) {
      throw new KafkaProtocolError(`Fetch v${apiVersion} request contains invalid topic or partition data`);
    }
  }
  for (const topic of request.forgottenTopics) {
    if (!isValidFetchTopic(apiVersion, topic) || topic.partitions.some((partition) => partition < 0)) {
      throw new KafkaProtocolError(`Fetch v${apiVersion} request contains invalid forgotten-topic data`);
    }
  }
}

function isValidFetchTopic(
  apiVersion: number,
  topic: KafkaFetchRequestTopic | KafkaForgottenFetchTopic,
): boolean {
  return apiVersion < topicIdsFetchVersion
    ? Boolean(topic.name)
    : Boolean(topic.topicId && topic.topicId !== zeroUuid);
}

export function encodeFetchResponse(
  apiVersion: number,
  topics: readonly KafkaFetchResponseTopicInput[],
  options: KafkaFetchResponseOptions = {},
): Uint8Array {
  assertFetchVersion(apiVersion, 'response');
  const flexible = apiVersion >= flexibleFetchVersion;
  const encoder = new KafkaEncoder();
  if (apiVersion >= 1) {
    encoder.writeInt32(options.throttleTimeMs ?? 0);
  }
  if (apiVersion >= 7) {
    encoder.writeInt16(options.errorCode ?? 0).writeInt32(options.sessionId ?? 0);
  }
  writeArray(encoder, topics, (topic, output) => {
    if (apiVersion >= topicIdsFetchVersion) {
      output.writeRawBytes(requireTopicId(topic.topicId, 'Fetch response topic'));
    } else {
      writeString(output, requireName(topic.name, 'Fetch response topic'), flexible);
    }
    writeArray(output, topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex)
        .writeInt16(partition.errorCode)
        .writeInt64(partition.highWatermark);
      if (apiVersion >= 4) {
        partitionOutput.writeInt64(partition.lastStableOffset);
      }
      if (apiVersion >= 5) {
        partitionOutput.writeInt64(partition.logStartOffset ?? -1n);
      }
      if (apiVersion >= 4) {
        writeNullableArray(partitionOutput, partition.abortedTransactions, (transaction, transactionOutput) => {
          transactionOutput.writeInt64(transaction.producerId).writeInt64(transaction.firstOffset);
          if (flexible) {
            transactionOutput.writeTaggedFields();
          }
        }, flexible);
      }
      if (apiVersion >= 11) {
        partitionOutput.writeInt32(partition.preferredReadReplica ?? -1);
      }
      writeFetchRecords(partitionOutput, partition.records, apiVersion);
      if (flexible) {
        const tags = new Map<number, Uint8Array>();
        if (apiVersion >= 12 && partition.divergingEpoch !== undefined) {
          tags.set(0, new KafkaEncoder()
            .writeInt32(partition.divergingEpoch.epoch)
            .writeInt64(partition.divergingEpoch.endOffset)
            .writeTaggedFields()
            .toUint8Array());
        }
        if (apiVersion >= 12 && partition.currentLeader !== undefined) {
          tags.set(1, new KafkaEncoder()
            .writeInt32(partition.currentLeader.leaderId)
            .writeInt32(partition.currentLeader.leaderEpoch)
            .writeTaggedFields()
            .toUint8Array());
        }
        if (apiVersion >= 12 && partition.snapshotId !== undefined) {
          tags.set(2, new KafkaEncoder()
            .writeInt64(partition.snapshotId.endOffset)
            .writeInt32(partition.snapshotId.epoch)
            .writeTaggedFields()
            .toUint8Array());
        }
        partitionOutput.writeTaggedFields(tags);
      }
    }, flexible);
    if (flexible) {
      output.writeTaggedFields();
    }
  }, flexible);
  if (flexible && apiVersion >= 16 && options.nodeEndpoints !== undefined) {
    const nodeEndpoints = new KafkaEncoder();
    nodeEndpoints.writeCompactArray(options.nodeEndpoints, (endpoint, output) => {
      output.writeInt32(endpoint.nodeId)
        .writeCompactString(endpoint.host)
        .writeInt32(endpoint.port)
        .writeCompactNullableString(endpoint.rack ?? null)
        .writeTaggedFields();
    });
    encoder.writeTaggedFields(new Map([[0, nodeEndpoints.toUint8Array()]]));
  } else if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeFetchResponse(
  apiVersion: number,
  body: Uint8Array,
  options: {
    /** Return record sets as views of the input buffer. */
    readonly borrowRecordSets?: boolean;
  } = {},
): KafkaFetchResponse {
  assertFetchVersion(apiVersion, 'response');
  const flexible = apiVersion >= flexibleFetchVersion;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = apiVersion >= 1 ? decoder.readInt32() : 0;
  const errorCode = apiVersion >= 7 ? decoder.readInt16() : 0;
  const sessionId = apiVersion >= 7 ? decoder.readInt32() : 0;
  const topics = readArray(decoder, (input) => {
    const topicId = apiVersion >= topicIdsFetchVersion ? uuidString(input.readRawBytesView(16)) : undefined;
    const name = topicId === undefined ? readString(input, flexible) : null;
    const partitions = readArray(input, (partition) => {
      const partitionIndex = partition.readInt32();
      const partitionErrorCode = partition.readInt16();
      const highWatermark = partition.readInt64();
      const lastStableOffset = partition.readInt64();
      const logStartOffset = apiVersion >= 5 ? partition.readInt64() : -1n;
      const abortedTransactions = readNullableArray(partition, (transaction) => {
        const value = { producerId: transaction.readInt64(), firstOffset: transaction.readInt64() };
        if (flexible) {
          transaction.readTaggedFields();
        }
        return value;
      }, flexible);
      const preferredReadReplica = apiVersion >= 11 ? partition.readInt32() : -1;
      const records = readFetchRecords(partition, apiVersion, options.borrowRecordSets === true);
      let divergingEpoch: KafkaFetchDivergingEpoch | undefined;
      let currentLeader: KafkaFetchCurrentLeader | undefined;
      let snapshotId: KafkaFetchSnapshotId | undefined;
      if (flexible) {
        const tags = partition.readTaggedFields();
        if (tags.has(0)) {
          const tagDecoder = new KafkaDecoder(tags.get(0) ?? new Uint8Array(0));
          divergingEpoch = { epoch: tagDecoder.readInt32(), endOffset: tagDecoder.readInt64() };
          tagDecoder.readTaggedFields();
          tagDecoder.expectEnd('Fetch diverging-epoch tag');
        }
        if (tags.has(1)) {
          const tagDecoder = new KafkaDecoder(tags.get(1) ?? new Uint8Array(0));
          currentLeader = { leaderId: tagDecoder.readInt32(), leaderEpoch: tagDecoder.readInt32() };
          tagDecoder.readTaggedFields();
          tagDecoder.expectEnd('Fetch current-leader tag');
        }
        if (tags.has(2)) {
          const tagDecoder = new KafkaDecoder(tags.get(2) ?? new Uint8Array(0));
          snapshotId = { endOffset: tagDecoder.readInt64(), epoch: tagDecoder.readInt32() };
          tagDecoder.readTaggedFields();
          tagDecoder.expectEnd('Fetch snapshot-ID tag');
        }
      }
      return {
        partitionIndex,
        errorCode: partitionErrorCode,
        highWatermark,
        lastStableOffset,
        logStartOffset,
        abortedTransactions,
        preferredReadReplica,
        records,
        ...(divergingEpoch === undefined ? {} : { divergingEpoch }),
        ...(currentLeader === undefined ? {} : { currentLeader }),
        ...(snapshotId === undefined ? {} : { snapshotId }),
      };
    }, flexible);
    if (flexible) {
      input.readTaggedFields();
    }
    return { name, ...(topicId === undefined ? {} : { topicId }), partitions };
  }, flexible);
  let nodeEndpoints: readonly KafkaFetchNodeEndpoint[] | undefined;
  if (flexible) {
    const tags = decoder.readTaggedFields();
    if (tags.has(0)) {
      const tagDecoder = new KafkaDecoder(tags.get(0) ?? new Uint8Array(0));
      nodeEndpoints = tagDecoder.readCompactArray((input) => {
        const endpoint = {
          nodeId: input.readInt32(),
          host: input.readCompactString(),
          port: input.readInt32(),
          rack: input.readCompactNullableString(),
        };
        input.readTaggedFields();
        return endpoint;
      });
      tagDecoder.expectEnd('Fetch node-endpoints tag');
    }
  }
  decoder.expectEnd(`Fetch v${apiVersion} response`);
  if (throttleTimeMs < 0 || sessionId < 0) {
    throw new KafkaProtocolError(`Fetch v${apiVersion} response contains invalid top-level fields`);
  }
  return {
    throttleTimeMs,
    errorCode,
    sessionId,
    topics,
    ...(nodeEndpoints === undefined ? {} : { nodeEndpoints }),
  };
}

export function encodeFetchRequestV4(options: {
  readonly replicaId?: number;
  readonly maxWaitMs: number;
  readonly minBytes: number;
  readonly maxBytes: number;
  readonly isolationLevel?: 0 | 1;
  readonly topics: readonly {
    readonly name: string;
    readonly partitions: readonly { readonly partitionIndex: number; readonly fetchOffset: bigint; readonly maxBytes: number }[];
  }[];
}): Uint8Array {
  return encodeFetchRequest(4, options);
}

export function encodeFetchRequestV5(options: {
  readonly replicaId?: number;
  readonly maxWaitMs: number;
  readonly minBytes: number;
  readonly maxBytes: number;
  readonly isolationLevel?: 0 | 1;
  readonly topics: readonly {
    readonly name: string;
    readonly partitions: readonly {
      readonly partitionIndex: number;
      readonly fetchOffset: bigint;
      readonly logStartOffset: bigint;
      readonly maxBytes: number;
    }[];
  }[];
}): Uint8Array {
  return encodeFetchRequest(5, options);
}

export function decodeFetchRequestV4(body: Uint8Array): KafkaFetchRequest {
  return decodeFetchRequest(4, body);
}

export function decodeFetchRequestV5(body: Uint8Array): KafkaFetchRequest {
  return decodeFetchRequest(5, body);
}

export function decodeFetchResponseV4(body: Uint8Array): KafkaFetchResponse {
  return decodeFetchResponse(4, body);
}

export function decodeFetchResponseV5(body: Uint8Array): KafkaFetchResponse {
  return decodeFetchResponse(5, body);
}

export function encodeFetchResponseV4(
  topics: readonly KafkaFetchResponseTopicInput[],
): Uint8Array {
  return encodeFetchResponse(4, topics);
}

export function encodeFetchResponseV5(
  topics: readonly KafkaFetchResponseTopicInput[],
): Uint8Array {
  return encodeFetchResponse(5, topics);
}

function assertFetchVersion(apiVersion: number, direction: string): void {
  if (!Number.isInteger(apiVersion) || apiVersion < fetchApiMinVersion || apiVersion > fetchApiMaxVersion) {
    throw new KafkaProtocolError(`Fetch ${direction} version ${apiVersion} is not supported`);
  }
}

function readArray<Value>(
  decoder: KafkaDecoder,
  readValue: (input: KafkaDecoder) => Value,
  flexible: boolean,
): Value[] {
  return flexible ? decoder.readCompactArray(readValue) : decoder.readArray(readValue);
}

function writeArray<Value>(
  encoder: KafkaEncoder,
  values: readonly Value[],
  writeValue: (value: Value, output: KafkaEncoder) => void,
  flexible: boolean,
): void {
  if (flexible) {
    encoder.writeCompactArray(values, writeValue);
  } else {
    encoder.writeArray(values, writeValue);
  }
}

function readNullableArray<Value>(
  decoder: KafkaDecoder,
  readValue: (input: KafkaDecoder) => Value,
  flexible: boolean,
): Value[] | null {
  return flexible ? decoder.readCompactArray(readValue, true) : decoder.readArray(readValue, true);
}

function writeNullableArray<Value>(
  encoder: KafkaEncoder,
  values: readonly Value[] | null,
  writeValue: (value: Value, output: KafkaEncoder) => void,
  flexible: boolean,
): void {
  if (flexible) {
    encoder.writeCompactNullableArray(values, writeValue);
  } else {
    encoder.writeNullableArray(values, writeValue);
  }
}

function readFetchRecords(decoder: KafkaDecoder, apiVersion: number, borrow: boolean): Uint8Array | null {
  if (borrow) {
    return apiVersion >= compactFetchRecordsVersion
      ? decoder.readCompactNullableBytesView()
      : decoder.readNullableBytesView();
  }
  return apiVersion >= compactFetchRecordsVersion
    ? decoder.readCompactNullableBytes()
    : decoder.readNullableBytes();
}

function writeFetchRecords(encoder: KafkaEncoder, value: Uint8Array | null, apiVersion: number): void {
  if (apiVersion >= compactFetchRecordsVersion) {
    encoder.writeCompactNullableBytes(value);
  } else {
    encoder.writeNullableBytes(value);
  }
}

function readString(decoder: KafkaDecoder, flexible: boolean): string {
  return flexible ? decoder.readCompactString() : decoder.readString();
}

function writeString(encoder: KafkaEncoder, value: string, flexible: boolean): void {
  if (flexible) {
    encoder.writeCompactString(value);
  } else {
    encoder.writeString(value);
  }
}

function requireName(name: string | null, label: string): string {
  if (name === null) {
    throw new KafkaProtocolError(`${label} requires a topic name before Fetch v13`);
  }
  return name;
}

function requireTopicId(topicId: string | undefined, label: string): Uint8Array {
  if (topicId === undefined || topicId === zeroUuid) {
    throw new KafkaProtocolError(`${label} requires a non-zero Kafka topic ID`);
  }
  return uuidBytes(topicId);
}

function uuidBytes(value: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError('Kafka topic ID must be a 16-byte base64url UUID');
  }
  return bytes;
}

function uuidString(value: Uint8Array): string {
  return Buffer.from(value).toString('base64url');
}
