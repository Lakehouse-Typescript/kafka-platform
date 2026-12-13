import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { encodeRecordBatch } from './produce.js';
import { decodeKafkaUuid, encodeKafkaUuid } from './uuid.js';

export const addPartitionsToTxnApiKey = 24;
export const addPartitionsToTxnApiVersion = 0;
export const addPartitionsToTxnClientApiMaxVersion = 3;
export const addPartitionsToTxnApiMaxVersion = 5;
export const addOffsetsToTxnApiKey = 25;
export const addOffsetsToTxnApiVersion = 0;
export const addOffsetsToTxnApiMaxVersion = 4;
export const endTxnApiKey = 26;
export const endTxnApiVersion = 0;
export const endTxnApiMaxVersion = 5;
export const endTxnApiMaxVersionBeforeTransactionV2 = 4;
export const writeTxnMarkersApiKey = 27;
export const writeTxnMarkersApiMinVersion = 1;
export const writeTxnMarkersApiMaxVersion = 2;
export const txnOffsetCommitApiKey = 28;
export const txnOffsetCommitApiVersion = 0;
export const txnOffsetCommitApiMaxVersion = 6;
export const txnOffsetCommitApiMaxVersionBeforeTransactionV2 = 4;

export interface KafkaTransactionTopicPartitions {
  readonly name: string;
  readonly partitions: readonly number[];
}

export interface KafkaAddPartitionsToTxnRequestV0 {
  readonly transactionalId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly topics: readonly KafkaTransactionTopicPartitions[];
}

export interface KafkaAddPartitionsToTxnTransaction {
  readonly transactionalId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly verifyOnly: boolean;
  readonly topics: readonly KafkaTransactionTopicPartitions[];
}

export interface KafkaAddPartitionsToTxnRequestV4 {
  readonly transactions: readonly KafkaAddPartitionsToTxnTransaction[];
}

export interface KafkaAddPartitionsToTxnResultTopic {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

export interface KafkaAddPartitionsToTxnResultTransaction {
  readonly transactionalId: string;
  readonly topics: readonly KafkaAddPartitionsToTxnResultTopic[];
}

export interface KafkaAddPartitionsToTxnResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly topics: readonly KafkaAddPartitionsToTxnResultTopic[];
  readonly transactions: readonly KafkaAddPartitionsToTxnResultTransaction[];
}

export interface KafkaEndTxnRequestV0 {
  readonly transactionalId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly committed: boolean;
}

export interface KafkaWriteTxnMarkersMarker {
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly committed: boolean;
  readonly topics: readonly KafkaTransactionTopicPartitions[];
  readonly coordinatorEpoch: number;
  readonly transactionVersion?: number;
}

export interface KafkaWriteTxnMarkersRequest {
  readonly markers: readonly KafkaWriteTxnMarkersMarker[];
}

export interface KafkaWriteTxnMarkersResultTopic {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

export interface KafkaWriteTxnMarkersResultMarker {
  readonly producerId: bigint;
  readonly topics: readonly KafkaWriteTxnMarkersResultTopic[];
}

export interface KafkaWriteTxnMarkersResponse {
  readonly markers: readonly KafkaWriteTxnMarkersResultMarker[];
}

export interface KafkaAddOffsetsToTxnRequestV0 {
  readonly transactionalId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly groupId: string;
}

export interface KafkaTxnOffsetCommitPartitionV0 {
  readonly partitionIndex: number;
  readonly committedOffset: bigint;
  readonly committedLeaderEpoch?: number;
  readonly committedMetadata: string | null;
}

export interface KafkaTxnOffsetCommitTopicV0 {
  readonly name: string;
  readonly partitions: readonly KafkaTxnOffsetCommitPartitionV0[];
}

export interface KafkaTxnOffsetCommitTopicV6 {
  readonly topicId: string;
  readonly partitions: readonly KafkaTxnOffsetCommitPartitionV0[];
}

export type KafkaTxnOffsetCommitTopic = KafkaTxnOffsetCommitTopicV0 | KafkaTxnOffsetCommitTopicV6;

export interface KafkaTxnOffsetCommitResultTopicV0 {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

export interface KafkaTxnOffsetCommitResultTopicV6 {
  readonly topicId: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

export type KafkaTxnOffsetCommitResultTopic =
  KafkaTxnOffsetCommitResultTopicV0 | KafkaTxnOffsetCommitResultTopicV6;

export interface KafkaTxnOffsetCommitRequestV0 {
  readonly transactionalId: string;
  readonly groupId: string;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly generationIdOrMemberEpoch?: number;
  readonly memberId?: string;
  readonly groupInstanceId?: string | null;
  readonly topics: readonly KafkaTxnOffsetCommitTopicV0[];
}

export type KafkaTxnOffsetCommitRequest = Omit<KafkaTxnOffsetCommitRequestV0, 'topics'> & {
  readonly topics: readonly KafkaTxnOffsetCommitTopic[];
};

export type KafkaAddPartitionsToTxnRequest = KafkaAddPartitionsToTxnRequestV0 | KafkaAddPartitionsToTxnRequestV4;
export type KafkaEndTxnRequest = KafkaEndTxnRequestV0;
export type KafkaAddOffsetsToTxnRequest = KafkaAddOffsetsToTxnRequestV0;

function validateProducerIdentity(producerId: bigint, producerEpoch: number): void {
  if (producerId < 0n || producerId > 0x7fff_ffff_ffff_ffffn ||
    !Number.isSafeInteger(producerEpoch) || producerEpoch < 0 || producerEpoch > 0x7fff) {
    throw new KafkaProtocolError('Kafka transaction producer identity is outside its valid range');
  }
}

function validateTransactionTopics(
  topics: readonly KafkaTransactionTopicPartitions[],
  allowEmptyNames = false,
): void {
  if (topics.some(({ name, partitions }) => (!allowEmptyNames && name.length === 0) ||
    partitions.some((partition) => !Number.isSafeInteger(partition) || partition < 0))) {
    throw new KafkaProtocolError('Kafka transaction request contains invalid topic partitions');
  }
}

export function encodeAddPartitionsToTxnRequestV0(
  request: KafkaAddPartitionsToTxnRequestV0,
): Uint8Array {
  if (request.transactionalId.length === 0) {
    throw new KafkaProtocolError('Kafka transactional ID must not be empty');
  }
  validateProducerIdentity(request.producerId, request.producerEpoch);
  validateTransactionTopics(request.topics);
  return new KafkaEncoder()
    .writeString(request.transactionalId)
    .writeInt64(request.producerId)
    .writeInt16(request.producerEpoch)
    .writeArray(request.topics, (topic, output) => {
      output.writeString(topic.name)
        .writeArray(topic.partitions, (partition, partitionOutput) => partitionOutput.writeInt32(partition));
    })
    .toUint8Array();
}

export function decodeAddPartitionsToTxnRequestV0(body: Uint8Array): KafkaAddPartitionsToTxnRequestV0 {
  const decoder = new KafkaDecoder(body);
  const transactionalId = decoder.readString();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const topics = decoder.readArray((input) => ({
    name: input.readString(),
    partitions: input.readArray((partition) => partition.readInt32()),
  }));
  decoder.expectEnd('AddPartitionsToTxn v0 request');
  if (!transactionalId || !topics) {
    throw new KafkaProtocolError('AddPartitionsToTxn v0 request contains invalid top-level fields');
  }
  validateProducerIdentity(producerId, producerEpoch);
  validateTransactionTopics(topics);
  return { transactionalId, producerId, producerEpoch, topics };
}

export function encodeAddPartitionsToTxnResponseV0(
  topics: readonly KafkaAddPartitionsToTxnResultTopic[],
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isSafeInteger(throttleTimeMs) || throttleTimeMs < 0 || throttleTimeMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('AddPartitionsToTxn throttle time must be a non-negative INT32');
  }
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  encoder.writeArray(topics, (topic, output) => {
    output.writeString(topic.name).writeArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex).writeInt16(partition.errorCode);
    });
  });
  return encoder.toUint8Array();
}

export function decodeAddPartitionsToTxnResponseV0(body: Uint8Array): {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaAddPartitionsToTxnResultTopic[];
} {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readArray((input) => ({
    name: input.readString(),
    partitions: input.readArray((partition) => ({
      partitionIndex: partition.readInt32(),
      errorCode: partition.readInt16(),
    })),
  }));
  decoder.expectEnd('AddPartitionsToTxn v0 response');
  if (throttleTimeMs < 0 || !topics) {
    throw new KafkaProtocolError('AddPartitionsToTxn v0 response contains invalid top-level fields');
  }
  return { throttleTimeMs, topics };
}

export function encodeEndTxnRequestV0(request: KafkaEndTxnRequestV0): Uint8Array {
  if (request.transactionalId.length === 0) {
    throw new KafkaProtocolError('Kafka transactional ID must not be empty');
  }
  validateProducerIdentity(request.producerId, request.producerEpoch);
  return new KafkaEncoder()
    .writeString(request.transactionalId)
    .writeInt64(request.producerId)
    .writeInt16(request.producerEpoch)
    .writeBoolean(request.committed)
    .toUint8Array();
}

export function decodeEndTxnRequestV0(body: Uint8Array): KafkaEndTxnRequestV0 {
  const decoder = new KafkaDecoder(body);
  const transactionalId = decoder.readString();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const committed = decoder.readBoolean();
  decoder.expectEnd('EndTxn v0 request');
  if (!transactionalId) {
    throw new KafkaProtocolError('EndTxn v0 request has an empty transactional ID');
  }
  validateProducerIdentity(producerId, producerEpoch);
  return { transactionalId, producerId, producerEpoch, committed };
}

export function encodeEndTxnResponseV0(errorCode: number, throttleTimeMs = 0): Uint8Array {
  if (!Number.isSafeInteger(errorCode) || errorCode < -0x8000 || errorCode > 0x7fff ||
    !Number.isSafeInteger(throttleTimeMs) || throttleTimeMs < 0 || throttleTimeMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('EndTxn response contains an invalid error or throttle value');
  }
  return new KafkaEncoder().writeInt32(throttleTimeMs).writeInt16(errorCode).toUint8Array();
}

export function decodeEndTxnResponseV0(body: Uint8Array): {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
} {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  decoder.expectEnd('EndTxn v0 response');
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('EndTxn v0 response has a negative throttle time');
  }
  return { throttleTimeMs, errorCode };
}

export function encodeAddOffsetsToTxnRequestV0(request: KafkaAddOffsetsToTxnRequestV0): Uint8Array {
  if (!request.transactionalId || !request.groupId) {
    throw new KafkaProtocolError('AddOffsetsToTxn v0 request requires a transactional ID and group ID');
  }
  validateProducerIdentity(request.producerId, request.producerEpoch);
  return new KafkaEncoder()
    .writeString(request.transactionalId)
    .writeInt64(request.producerId)
    .writeInt16(request.producerEpoch)
    .writeString(request.groupId)
    .toUint8Array();
}

export function decodeAddOffsetsToTxnRequestV0(body: Uint8Array): KafkaAddOffsetsToTxnRequestV0 {
  const decoder = new KafkaDecoder(body);
  const transactionalId = decoder.readString();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const groupId = decoder.readString();
  decoder.expectEnd('AddOffsetsToTxn v0 request');
  if (!transactionalId || !groupId) {
    throw new KafkaProtocolError('AddOffsetsToTxn v0 request requires a transactional ID and group ID');
  }
  validateProducerIdentity(producerId, producerEpoch);
  return { transactionalId, producerId, producerEpoch, groupId };
}

export function encodeAddOffsetsToTxnResponseV0(errorCode: number, throttleTimeMs = 0): Uint8Array {
  validateTransactionResponse(errorCode, throttleTimeMs, 'AddOffsetsToTxn');
  return new KafkaEncoder().writeInt32(throttleTimeMs).writeInt16(errorCode).toUint8Array();
}

export function decodeAddOffsetsToTxnResponseV0(body: Uint8Array): {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
} {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  decoder.expectEnd('AddOffsetsToTxn v0 response');
  validateTransactionResponse(errorCode, throttleTimeMs, 'AddOffsetsToTxn');
  return { throttleTimeMs, errorCode };
}

export function encodeTxnOffsetCommitRequestV0(request: KafkaTxnOffsetCommitRequestV0): Uint8Array {
  if (!request.transactionalId || !request.groupId) {
    throw new KafkaProtocolError('TxnOffsetCommit v0 request requires a transactional ID and group ID');
  }
  validateProducerIdentity(request.producerId, request.producerEpoch);
  validateTxnOffsetTopics(request.topics, 0);
  return new KafkaEncoder()
    .writeString(request.transactionalId)
    .writeString(request.groupId)
    .writeInt64(request.producerId)
    .writeInt16(request.producerEpoch)
    .writeArray(request.topics, (topic, output) => {
      output.writeString(topic.name)
        .writeArray(topic.partitions, (partition, partitionOutput) => {
          partitionOutput.writeInt32(partition.partitionIndex)
            .writeInt64(partition.committedOffset)
            .writeNullableString(partition.committedMetadata);
        });
    })
    .toUint8Array();
}

export function decodeTxnOffsetCommitRequestV0(body: Uint8Array): KafkaTxnOffsetCommitRequestV0 {
  const decoder = new KafkaDecoder(body);
  const transactionalId = decoder.readString();
  const groupId = decoder.readString();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const topics = decoder.readArray((input) => ({
    name: input.readString(),
    partitions: input.readArray((partition) => ({
      partitionIndex: partition.readInt32(),
      committedOffset: partition.readInt64(),
      committedMetadata: partition.readNullableString(),
    })),
  }));
  decoder.expectEnd('TxnOffsetCommit v0 request');
  if (!transactionalId || !groupId || !topics) {
    throw new KafkaProtocolError('TxnOffsetCommit v0 request contains invalid top-level fields');
  }
  validateProducerIdentity(producerId, producerEpoch);
  validateTxnOffsetTopics(topics, 0, true);
  return { transactionalId, groupId, producerId, producerEpoch, topics };
}

export function encodeTxnOffsetCommitResultV0(
  topics: readonly {
    readonly name: string;
    readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
  }[],
  throttleTimeMs = 0,
): Uint8Array {
  validateTransactionResponse(0, throttleTimeMs, 'TxnOffsetCommit');
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  encoder.writeArray(topics, (topic, output) => {
    output.writeString(topic.name).writeArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex).writeInt16(partition.errorCode);
    });
  });
  return encoder.toUint8Array();
}

export function decodeTxnOffsetCommitResponseV0(body: Uint8Array): {
  readonly throttleTimeMs: number;
  readonly topics: readonly {
    readonly name: string;
    readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
  }[];
} {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readArray((input) => ({
    name: input.readString(),
    partitions: input.readArray((partition) => ({
      partitionIndex: partition.readInt32(),
      errorCode: partition.readInt16(),
    })),
  }));
  decoder.expectEnd('TxnOffsetCommit v0 response');
  if (throttleTimeMs < 0 || !topics) {
    throw new KafkaProtocolError('TxnOffsetCommit v0 response contains invalid top-level fields');
  }
  return { throttleTimeMs, topics };
}

function validateTxnOffsetTopics(
  topics: readonly KafkaTxnOffsetCommitTopic[],
  apiVersion: number,
  allowEmptyNames = false,
): void {
  for (const topic of topics) {
    if (apiVersion >= 6) {
      if (!('topicId' in topic)) {
        throw new KafkaProtocolError('TxnOffsetCommit v6 topics require a topic ID');
      }
      encodeKafkaUuid(topic.topicId, 'TxnOffsetCommit topic ID');
    } else if (!('name' in topic) || (!allowEmptyNames && topic.name.length === 0)) {
      throw new KafkaProtocolError(`TxnOffsetCommit v${apiVersion} topics require a topic name`);
    }
    if (!topic.partitions || topic.partitions.some((partition) =>
      !Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0 ||
      (partition.committedLeaderEpoch !== undefined &&
        (!Number.isSafeInteger(partition.committedLeaderEpoch) || partition.committedLeaderEpoch < -1 ||
          partition.committedLeaderEpoch > 0x7fff_ffff)))) {
      throw new KafkaProtocolError('TxnOffsetCommit request contains invalid topic partitions');
    }
  }
}

function validateTransactionResponse(errorCode: number, throttleTimeMs: number, label: string): void {
  if (!Number.isSafeInteger(errorCode) || errorCode < -0x8000 || errorCode > 0x7fff ||
    !Number.isSafeInteger(throttleTimeMs) || throttleTimeMs < 0 || throttleTimeMs > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${label} response contains an invalid error or throttle value`);
  }
}

export function encodeAddPartitionsToTxnRequest(
  apiVersion: number,
  request: KafkaAddPartitionsToTxnRequest,
): Uint8Array {
  validateTransactionApiVersion(apiVersion, addPartitionsToTxnApiMaxVersion, 'AddPartitionsToTxn');
  if (apiVersion < 3 && 'transactionalId' in request) {
    return encodeAddPartitionsToTxnRequestV0(request);
  }
  if (apiVersion === 3 && 'transactionalId' in request) {
    if (request.transactionalId.length === 0) {
      throw new KafkaProtocolError('Kafka transactional ID must not be empty');
    }
    validateProducerIdentity(request.producerId, request.producerEpoch);
    validateTransactionTopics(request.topics, true);
    return new KafkaEncoder()
      .writeCompactString(request.transactionalId)
      .writeInt64(request.producerId)
      .writeInt16(request.producerEpoch)
      .writeCompactArray(request.topics, (topic, output) => {
        output.writeCompactString(topic.name)
          .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
            partitionOutput.writeInt32(partition);
          })
          .writeTaggedFields();
      })
      .writeTaggedFields()
      .toUint8Array();
  }
  if (apiVersion < 4 || !('transactions' in request)) {
    throw new KafkaProtocolError(`AddPartitionsToTxn v${apiVersion} request requires transactions`);
  }
  const encoder = new KafkaEncoder()
    .writeCompactArray(request.transactions, (transaction, output) => {
      if (!transaction.transactionalId) {
        throw new KafkaProtocolError(`AddPartitionsToTxn v${apiVersion} transaction has an empty transactional ID`);
      }
      if (typeof transaction.verifyOnly !== 'boolean') {
        throw new KafkaProtocolError('AddPartitionsToTxn verifyOnly must be a boolean');
      }
      validateProducerIdentity(transaction.producerId, transaction.producerEpoch);
      validateTransactionTopics(transaction.topics);
      output.writeCompactString(transaction.transactionalId)
        .writeInt64(transaction.producerId)
        .writeInt16(transaction.producerEpoch)
        .writeBoolean(transaction.verifyOnly)
        .writeCompactArray(transaction.topics, (topic, topicOutput) => {
          topicOutput.writeCompactString(topic.name)
            .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
              partitionOutput.writeInt32(partition);
            })
            .writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeAddPartitionsToTxnRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAddPartitionsToTxnRequest {
  validateTransactionApiVersion(apiVersion, addPartitionsToTxnApiMaxVersion, 'AddPartitionsToTxn');
  if (apiVersion < 3) {
    return decodeAddPartitionsToTxnRequestV0(body);
  }
  if (apiVersion >= 4) {
    const decoder = new KafkaDecoder(body);
    const transactions = decoder.readCompactArray((input) => {
      const transactionalId = input.readCompactString();
      const producerId = input.readInt64();
      const producerEpoch = input.readInt16();
      const verifyOnly = input.readBoolean();
      const topics = input.readCompactArray((topicInput) => {
        const topic = {
          name: topicInput.readCompactString(),
          partitions: topicInput.readCompactArray((partition) => partition.readInt32()),
        };
        topicInput.readTaggedFields();
        return topic;
      });
      input.readTaggedFields();
      return { transactionalId, producerId, producerEpoch, verifyOnly, topics };
    });
    decoder.readTaggedFields();
    decoder.expectEnd(`AddPartitionsToTxn v${apiVersion} request`);
    if (!transactions || transactions.some((transaction) =>
      !transaction.transactionalId || transaction.topics === null ||
      transaction.topics.some((topic) => topic.partitions === null))) {
      throw new KafkaProtocolError(`AddPartitionsToTxn v${apiVersion} request contains invalid fields`);
    }
    const transactionIds = new Set<string>();
    const normalizedTransactions = transactions.map((transaction) => {
      if (transactionIds.has(transaction.transactionalId)) {
        throw new KafkaProtocolError(`AddPartitionsToTxn v${apiVersion} request repeats a transactional ID`);
      }
      transactionIds.add(transaction.transactionalId);
      validateProducerIdentity(transaction.producerId, transaction.producerEpoch);
      const topics = transaction.topics!.map((topic) => ({
        name: topic.name,
        partitions: topic.partitions!,
      }));
      validateTransactionTopics(topics);
      return {
        transactionalId: transaction.transactionalId,
        producerId: transaction.producerId,
        producerEpoch: transaction.producerEpoch,
        verifyOnly: transaction.verifyOnly,
        topics,
      };
    });
    return { transactions: normalizedTransactions };
  }
  const decoder = new KafkaDecoder(body);
  const transactionalId = decoder.readCompactString();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const topics = decoder.readCompactArray((input) => {
    const topic = {
      name: input.readCompactString(),
      partitions: input.readCompactArray((partition) => partition.readInt32()),
    };
    input.readTaggedFields();
    return topic;
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`AddPartitionsToTxn v${apiVersion} request`);
  if (!transactionalId || !topics || topics.some((topic) => topic.partitions === null)) {
    throw new KafkaProtocolError(`AddPartitionsToTxn v${apiVersion} request contains invalid fields`);
  }
  validateProducerIdentity(producerId, producerEpoch);
  const normalizedTopics = topics.map((topic) => ({ name: topic.name, partitions: topic.partitions! }));
  validateTransactionTopics(normalizedTopics, true);
  return { transactionalId, producerId, producerEpoch, topics: normalizedTopics };
}

export function encodeAddPartitionsToTxnResponse(
  apiVersion: number,
  results: readonly KafkaAddPartitionsToTxnResultTopic[] | readonly KafkaAddPartitionsToTxnResultTransaction[],
  throttleTimeMs = 0,
  errorCode = 0,
): Uint8Array {
  validateTransactionApiVersion(apiVersion, addPartitionsToTxnApiMaxVersion, 'AddPartitionsToTxn');
  if (apiVersion < 3) {
    return encodeAddPartitionsToTxnResponseV0(results as readonly KafkaAddPartitionsToTxnResultTopic[], throttleTimeMs);
  }
  validateTransactionResponse(apiVersion < 4 ? 0 : errorCode, throttleTimeMs, 'AddPartitionsToTxn');
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  if (apiVersion >= 4) {
    encoder.writeInt16(errorCode).writeCompactArray(
      results as readonly KafkaAddPartitionsToTxnResultTransaction[],
      (transaction, output) => {
        if (!transaction.transactionalId) {
          throw new KafkaProtocolError('AddPartitionsToTxn response transaction requires a transactional ID');
        }
        output.writeCompactString(transaction.transactionalId)
          .writeCompactArray(transaction.topics, (topic, topicOutput) => {
            topicOutput.writeCompactString(topic.name)
              .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
                partitionOutput.writeInt32(partition.partitionIndex)
                  .writeInt16(partition.errorCode)
                  .writeTaggedFields();
              })
              .writeTaggedFields();
          })
          .writeTaggedFields();
      },
    ).writeTaggedFields();
  } else {
    encoder.writeCompactArray(results as readonly KafkaAddPartitionsToTxnResultTopic[], (topic, output) => {
      output.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partitionIndex)
          .writeInt16(partition.errorCode)
          .writeTaggedFields();
      }).writeTaggedFields();
    }).writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeAddPartitionsToTxnResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaAddPartitionsToTxnResponse {
  validateTransactionApiVersion(apiVersion, addPartitionsToTxnApiMaxVersion, 'AddPartitionsToTxn');
  if (apiVersion < 3) {
    return {
      ...decodeAddPartitionsToTxnResponseV0(body),
      errorCode: 0,
      transactions: [],
    };
  }
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  if (apiVersion >= 4) {
    const errorCode = decoder.readInt16();
    const transactions = decoder.readCompactArray((input) => {
      const transactionalId = input.readCompactString();
      const topics = input.readCompactArray((topicInput) => {
        const name = topicInput.readCompactString();
        const partitions = topicInput.readCompactArray((partition) => {
          const result = { partitionIndex: partition.readInt32(), errorCode: partition.readInt16() };
          partition.readTaggedFields();
          return result;
        });
        topicInput.readTaggedFields();
        return { name, partitions };
      });
      input.readTaggedFields();
      return { transactionalId, topics };
    });
    decoder.readTaggedFields();
    decoder.expectEnd(`AddPartitionsToTxn v${apiVersion} response`);
    if (throttleTimeMs < 0 || !transactions || transactions.some((transaction) =>
      !transaction.transactionalId || transaction.topics === null ||
      transaction.topics.some((topic) => topic.partitions === null))) {
      throw new KafkaProtocolError(`AddPartitionsToTxn v${apiVersion} response contains invalid fields`);
    }
    return {
      throttleTimeMs,
      errorCode,
      topics: [],
      transactions: transactions.map((transaction) => ({
        transactionalId: transaction.transactionalId,
        topics: transaction.topics!.map((topic) => ({ name: topic.name, partitions: topic.partitions! })),
      })),
    };
  }
  const topics = decoder.readCompactArray((input) => {
    const name = input.readCompactString();
    const partitions = input.readCompactArray((partition) => {
      const result = { partitionIndex: partition.readInt32(), errorCode: partition.readInt16() };
      partition.readTaggedFields();
      return result;
    });
    input.readTaggedFields();
    return { name, partitions };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`AddPartitionsToTxn v${apiVersion} response`);
  if (throttleTimeMs < 0 || !topics || topics.some((topic) => topic.partitions === null)) {
    throw new KafkaProtocolError(`AddPartitionsToTxn v${apiVersion} response contains invalid fields`);
  }
  return {
    throttleTimeMs,
    errorCode: 0,
    topics: topics.map((topic) => ({ name: topic.name, partitions: topic.partitions! })),
    transactions: [],
  };
}

export function encodeAddOffsetsToTxnRequest(
  apiVersion: number,
  request: KafkaAddOffsetsToTxnRequestV0,
): Uint8Array {
  validateTransactionApiVersion(apiVersion, addOffsetsToTxnApiMaxVersion, 'AddOffsetsToTxn');
  if (apiVersion < 3) {
    return encodeAddOffsetsToTxnRequestV0(request);
  }
  if (!request.transactionalId || !request.groupId) {
    throw new KafkaProtocolError(`AddOffsetsToTxn v${apiVersion} request requires a transactional ID and group ID`);
  }
  validateProducerIdentity(request.producerId, request.producerEpoch);
  return new KafkaEncoder()
    .writeCompactString(request.transactionalId)
    .writeInt64(request.producerId)
    .writeInt16(request.producerEpoch)
    .writeCompactString(request.groupId)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeAddOffsetsToTxnRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaAddOffsetsToTxnRequestV0 {
  validateTransactionApiVersion(apiVersion, addOffsetsToTxnApiMaxVersion, 'AddOffsetsToTxn');
  if (apiVersion < 3) {
    return decodeAddOffsetsToTxnRequestV0(body);
  }
  const decoder = new KafkaDecoder(body);
  const transactionalId = decoder.readCompactString();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const groupId = decoder.readCompactString();
  decoder.readTaggedFields();
  decoder.expectEnd(`AddOffsetsToTxn v${apiVersion} request`);
  if (!transactionalId || !groupId) {
    throw new KafkaProtocolError(`AddOffsetsToTxn v${apiVersion} request requires a transactional ID and group ID`);
  }
  validateProducerIdentity(producerId, producerEpoch);
  return { transactionalId, producerId, producerEpoch, groupId };
}

export function encodeAddOffsetsToTxnResponse(
  apiVersion: number,
  errorCode: number,
  throttleTimeMs = 0,
): Uint8Array {
  validateTransactionApiVersion(apiVersion, addOffsetsToTxnApiMaxVersion, 'AddOffsetsToTxn');
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs).writeInt16(errorCode);
  validateTransactionResponse(errorCode, throttleTimeMs, 'AddOffsetsToTxn');
  if (apiVersion >= 3) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeAddOffsetsToTxnResponse(apiVersion: number, body: Uint8Array): {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
} {
  validateTransactionApiVersion(apiVersion, addOffsetsToTxnApiMaxVersion, 'AddOffsetsToTxn');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  if (apiVersion >= 3) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`AddOffsetsToTxn v${apiVersion} response`);
  validateTransactionResponse(errorCode, throttleTimeMs, 'AddOffsetsToTxn');
  return { throttleTimeMs, errorCode };
}

export function encodeEndTxnRequest(apiVersion: number, request: KafkaEndTxnRequestV0): Uint8Array {
  validateTransactionApiVersion(apiVersion, endTxnApiMaxVersion, 'EndTxn');
  if (apiVersion < 3) {
    return encodeEndTxnRequestV0(request);
  }
  if (!request.transactionalId) {
    throw new KafkaProtocolError(`EndTxn v${apiVersion} request has an empty transactional ID`);
  }
  validateProducerIdentity(request.producerId, request.producerEpoch);
  return new KafkaEncoder()
    .writeCompactString(request.transactionalId)
    .writeInt64(request.producerId)
    .writeInt16(request.producerEpoch)
    .writeBoolean(request.committed)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeEndTxnRequest(apiVersion: number, body: Uint8Array): KafkaEndTxnRequestV0 {
  validateTransactionApiVersion(apiVersion, endTxnApiMaxVersion, 'EndTxn');
  if (apiVersion < 3) {
    return decodeEndTxnRequestV0(body);
  }
  const decoder = new KafkaDecoder(body);
  const transactionalId = decoder.readCompactString();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const committed = decoder.readBoolean();
  decoder.readTaggedFields();
  decoder.expectEnd(`EndTxn v${apiVersion} request`);
  if (!transactionalId) {
    throw new KafkaProtocolError(`EndTxn v${apiVersion} request has an empty transactional ID`);
  }
  validateProducerIdentity(producerId, producerEpoch);
  return { transactionalId, producerId, producerEpoch, committed };
}

export function encodeEndTxnResponse(
  apiVersion: number,
  errorCode: number,
  throttleTimeMs = 0,
  producerId = -1n,
  producerEpoch = -1,
): Uint8Array {
  validateTransactionApiVersion(apiVersion, endTxnApiMaxVersion, 'EndTxn');
  validateTransactionResponse(errorCode, throttleTimeMs, 'EndTxn');
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs).writeInt16(errorCode);
  if (apiVersion >= 5) {
    validateEndTxnProducerIdentity(producerId, producerEpoch, errorCode === 0);
    encoder.writeInt64(producerId).writeInt16(producerEpoch);
  }
  if (apiVersion >= 3) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeEndTxnResponse(apiVersion: number, body: Uint8Array): {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly producerId: bigint;
  readonly producerEpoch: number;
} {
  validateTransactionApiVersion(apiVersion, endTxnApiMaxVersion, 'EndTxn');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const producerId = apiVersion >= 5 ? decoder.readInt64() : -1n;
  const producerEpoch = apiVersion >= 5 ? decoder.readInt16() : -1;
  if (apiVersion >= 3) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`EndTxn v${apiVersion} response`);
  validateTransactionResponse(errorCode, throttleTimeMs, 'EndTxn');
  if (apiVersion >= 5) {
    validateEndTxnProducerIdentity(producerId, producerEpoch, errorCode === 0);
  }
  return { throttleTimeMs, errorCode, producerId, producerEpoch };
}

function validateEndTxnProducerIdentity(producerId: bigint, producerEpoch: number, required: boolean): void {
  const unset = producerId === -1n && producerEpoch === -1;
  const valid = producerId >= 0n && producerId <= 0x7fff_ffff_ffff_ffffn &&
    Number.isSafeInteger(producerEpoch) && producerEpoch >= 0 && producerEpoch <= 0x7fff;
  if ((!unset && !valid) || (required && !valid)) {
    throw new KafkaProtocolError('EndTxn v5 response has an invalid producer identity');
  }
}

export function encodeTxnOffsetCommitRequest(
  apiVersion: number,
  request: KafkaTxnOffsetCommitRequest,
): Uint8Array {
  validateTransactionApiVersion(apiVersion, txnOffsetCommitApiMaxVersion, 'TxnOffsetCommit');
  if (!request.transactionalId || !request.groupId) {
    throw new KafkaProtocolError(`TxnOffsetCommit v${apiVersion} request requires a transactional ID and group ID`);
  }
  validateProducerIdentity(request.producerId, request.producerEpoch);
  validateTxnOffsetTopics(request.topics, apiVersion);
  if (apiVersion < 2) {
    return encodeTxnOffsetCommitRequestV0({
      ...request,
      topics: request.topics.map((topic) => {
        if (!('name' in topic)) {
          throw new KafkaProtocolError('TxnOffsetCommit v0 request requires topic names');
        }
        return topic;
      }),
    });
  }
  const flexible = apiVersion >= 3;
  const encoder = new KafkaEncoder();
  if (flexible) {
    encoder.writeCompactString(request.transactionalId).writeCompactString(request.groupId);
  } else {
    encoder.writeString(request.transactionalId).writeString(request.groupId);
  }
  encoder.writeInt64(request.producerId).writeInt16(request.producerEpoch);
  if (apiVersion >= 3) {
    encoder.writeInt32(request.generationIdOrMemberEpoch ?? -1)
      .writeCompactString(request.memberId ?? '')
      .writeCompactNullableString(request.groupInstanceId ?? null);
  }
  const writeTopic = (topic: KafkaTxnOffsetCommitTopic, output: KafkaEncoder): void => {
    if (apiVersion >= 6) {
      if (!('topicId' in topic)) {
        throw new KafkaProtocolError('TxnOffsetCommit v6 request requires topic IDs');
      }
      output.writeRawBytes(encodeKafkaUuid(topic.topicId, 'TxnOffsetCommit topic ID'));
    } else {
      if (!('name' in topic)) {
        throw new KafkaProtocolError(`TxnOffsetCommit v${apiVersion} request requires topic names`);
      }
      if (flexible) {
        output.writeCompactString(topic.name);
      } else {
        output.writeString(topic.name);
      }
    }
    const writePartition = (partition: KafkaTxnOffsetCommitPartitionV0, partitionOutput: KafkaEncoder): void => {
      partitionOutput.writeInt32(partition.partitionIndex).writeInt64(partition.committedOffset);
      if (apiVersion >= 2) {
        partitionOutput.writeInt32(partition.committedLeaderEpoch ?? -1);
      }
      if (flexible) {
        partitionOutput.writeCompactNullableString(partition.committedMetadata).writeTaggedFields();
      } else {
        partitionOutput.writeNullableString(partition.committedMetadata);
      }
    };
    if (flexible) {
      output.writeCompactArray(topic.partitions, writePartition).writeTaggedFields();
    } else {
      output.writeArray(topic.partitions, writePartition);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(request.topics, writeTopic).writeTaggedFields();
  } else {
    encoder.writeArray(request.topics, writeTopic);
  }
  return encoder.toUint8Array();
}

export function decodeTxnOffsetCommitRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaTxnOffsetCommitRequest {
  validateTransactionApiVersion(apiVersion, txnOffsetCommitApiMaxVersion, 'TxnOffsetCommit');
  if (apiVersion < 2) {
    return decodeTxnOffsetCommitRequestV0(body);
  }
  const flexible = apiVersion >= 3;
  const decoder = new KafkaDecoder(body);
  const transactionalId = flexible ? decoder.readCompactString() : decoder.readString();
  const groupId = flexible ? decoder.readCompactString() : decoder.readString();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const generationIdOrMemberEpoch = apiVersion >= 3 ? decoder.readInt32() : -1;
  const memberId = apiVersion >= 3 ? decoder.readCompactString() : '';
  const groupInstanceId = apiVersion >= 3 ? decoder.readCompactNullableString() : null;
  const readTopic = (input: KafkaDecoder): KafkaTxnOffsetCommitTopic & { readonly partitions: readonly KafkaTxnOffsetCommitPartitionV0[] } => {
    const identifier = apiVersion >= 6
      ? { topicId: decodeKafkaUuid(input.readRawBytesView(16), 'TxnOffsetCommit topic ID') }
      : { name: flexible ? input.readCompactString() : input.readString() };
    const partitions = flexible
      ? input.readCompactArray((partition) => {
        const value = {
          partitionIndex: partition.readInt32(),
          committedOffset: partition.readInt64(),
          committedLeaderEpoch: partition.readInt32(),
          committedMetadata: partition.readCompactNullableString(),
        };
        partition.readTaggedFields();
        return value;
      })
      : input.readArray((partition) => ({
        partitionIndex: partition.readInt32(),
        committedOffset: partition.readInt64(),
        committedLeaderEpoch: partition.readInt32(),
        committedMetadata: partition.readNullableString(),
      }));
    if (flexible) {
      input.readTaggedFields();
    }
    return { ...identifier, partitions } as KafkaTxnOffsetCommitTopic;
  };
  const topics = flexible ? decoder.readCompactArray(readTopic) : decoder.readArray(readTopic);
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`TxnOffsetCommit v${apiVersion} request`);
  if (!transactionalId || !groupId || !topics || topics.some((topic) => topic.partitions === null)) {
    throw new KafkaProtocolError(`TxnOffsetCommit v${apiVersion} request contains invalid fields`);
  }
  validateProducerIdentity(producerId, producerEpoch);
  const normalizedTopics = topics.map((topic) => ({
    ...topic,
    partitions: topic.partitions!.map((partition) => ({
      ...partition,
      ...(apiVersion < 2 ? {} : { committedLeaderEpoch: partition.committedLeaderEpoch }),
    })),
  }));
  validateTxnOffsetTopics(normalizedTopics, apiVersion, true);
  return {
    transactionalId,
    groupId,
    producerId,
    producerEpoch,
    ...(apiVersion >= 3 ? { generationIdOrMemberEpoch, memberId, groupInstanceId } : {}),
    topics: normalizedTopics,
  };
}

export function encodeTxnOffsetCommitResult(
  apiVersion: number,
  topics: readonly KafkaTxnOffsetCommitResultTopic[],
  throttleTimeMs = 0,
): Uint8Array {
  validateTransactionApiVersion(apiVersion, txnOffsetCommitApiMaxVersion, 'TxnOffsetCommit');
  if (apiVersion < 3) {
    return encodeTxnOffsetCommitResultV0(topics.map((topic) => {
      if (!('name' in topic)) {
        throw new KafkaProtocolError(`TxnOffsetCommit v${apiVersion} response requires topic names`);
      }
      return topic;
    }), throttleTimeMs);
  }
  validateTransactionResponse(0, throttleTimeMs, 'TxnOffsetCommit');
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  encoder.writeCompactArray(topics, (topic, output) => {
    if (apiVersion >= 6) {
      if (!('topicId' in topic)) {
        throw new KafkaProtocolError('TxnOffsetCommit v6 response requires topic IDs');
      }
      output.writeRawBytes(encodeKafkaUuid(topic.topicId, 'TxnOffsetCommit response topic ID'));
    } else {
      if (!('name' in topic)) {
        throw new KafkaProtocolError(`TxnOffsetCommit v${apiVersion} response requires topic names`);
      }
      output.writeCompactString(topic.name);
    }
    output.writeCompactArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt32(partition.partitionIndex)
        .writeInt16(partition.errorCode)
        .writeTaggedFields();
    }).writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeTxnOffsetCommitResponse(apiVersion: number, body: Uint8Array): {
  readonly throttleTimeMs: number;
  readonly topics: readonly KafkaTxnOffsetCommitResultTopic[];
} {
  validateTransactionApiVersion(apiVersion, txnOffsetCommitApiMaxVersion, 'TxnOffsetCommit');
  if (apiVersion < 3) {
    return decodeTxnOffsetCommitResponseV0(body);
  }
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readCompactArray((input) => {
    const identifier = apiVersion >= 6
      ? { topicId: decodeKafkaUuid(input.readRawBytesView(16), 'TxnOffsetCommit response topic ID') }
      : { name: input.readCompactString() };
    const partitions = input.readCompactArray((partition) => {
      const value = { partitionIndex: partition.readInt32(), errorCode: partition.readInt16() };
      partition.readTaggedFields();
      return value;
    });
    input.readTaggedFields();
    return { ...identifier, partitions } as KafkaTxnOffsetCommitResultTopic;
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`TxnOffsetCommit v${apiVersion} response`);
  if (throttleTimeMs < 0 || !topics || topics.some((topic) => topic.partitions === null)) {
    throw new KafkaProtocolError(`TxnOffsetCommit v${apiVersion} response contains invalid fields`);
  }
  return { throttleTimeMs, topics: topics.map((topic) => ({ ...topic, partitions: topic.partitions! })) };
}

function validateTransactionApiVersion(apiVersion: number, maximum: number, apiName: string): void {
  if (!Number.isSafeInteger(apiVersion) || apiVersion < 0 || apiVersion > maximum) {
    throw new KafkaProtocolError(`${apiName} API version ${apiVersion} is not supported`);
  }
}

export function encodeKafkaTransactionMarkerBatch(options: {
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly committed: boolean;
  readonly coordinatorEpoch?: number;
  readonly timestamp?: number;
  readonly partitionLeaderEpoch?: number;
  readonly maxBytes?: number;
}): Uint8Array {
  validateProducerIdentity(options.producerId, options.producerEpoch);
  const coordinatorEpoch = options.coordinatorEpoch ?? 0;
  if (!Number.isSafeInteger(coordinatorEpoch) || coordinatorEpoch < 0 || coordinatorEpoch > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka transaction coordinator epoch is outside its valid range');
  }
  const controlType = options.committed ? 1 : 0;
  const key = new KafkaEncoder().writeInt16(0).writeInt16(controlType).toUint8Array();
  const value = new KafkaEncoder().writeInt16(0).writeInt32(coordinatorEpoch).toUint8Array();
  return encodeRecordBatch([{
    key,
    value,
    ...(options.timestamp === undefined ? {} : { timestamp: options.timestamp }),
  }], options.maxBytes, {
    ...(options.partitionLeaderEpoch === undefined ? {} : { partitionLeaderEpoch: options.partitionLeaderEpoch }),
    producerId: options.producerId,
    producerEpoch: options.producerEpoch,
    baseSequence: -1,
    isTransactional: true,
    isControlBatch: true,
  });
}

function validateWriteTxnMarkersApiVersion(apiVersion: number): void {
  if (!Number.isSafeInteger(apiVersion) || apiVersion < writeTxnMarkersApiMinVersion ||
    apiVersion > writeTxnMarkersApiMaxVersion) {
    throw new KafkaProtocolError(`WriteTxnMarkers API version ${apiVersion} is not supported`);
  }
}

function validateWriteTxnMarkersMarker(marker: KafkaWriteTxnMarkersMarker, apiVersion: number): void {
  validateProducerIdentity(marker.producerId, marker.producerEpoch);
  validateTransactionTopics(marker.topics);
  if (!Number.isSafeInteger(marker.coordinatorEpoch) || marker.coordinatorEpoch < 0 ||
    marker.coordinatorEpoch > 0x7fff_ffff ||
    (apiVersion >= 2 && marker.transactionVersion !== undefined &&
      (!Number.isSafeInteger(marker.transactionVersion) || marker.transactionVersion < 0 ||
        marker.transactionVersion > 0x7f))) {
    throw new KafkaProtocolError('WriteTxnMarkers request contains an invalid marker version or epoch');
  }
  const partitions = new Set<string>();
  for (const topic of marker.topics) {
    for (const partition of topic.partitions) {
      const key = `${topic.name}\u0000${partition}`;
      if (partitions.has(key)) {
        throw new KafkaProtocolError('WriteTxnMarkers request repeats a topic partition');
      }
      partitions.add(key);
    }
  }
}

export function encodeWriteTxnMarkersRequest(
  apiVersion: number,
  request: KafkaWriteTxnMarkersRequest,
): Uint8Array {
  validateWriteTxnMarkersApiVersion(apiVersion);
  if (!request.markers || request.markers.some((marker) => marker === null || marker === undefined)) {
    throw new KafkaProtocolError('WriteTxnMarkers request has an invalid marker list');
  }
  const encoder = new KafkaEncoder();
  encoder.writeCompactArray(request.markers, (marker, output) => {
    validateWriteTxnMarkersMarker(marker, apiVersion);
    output.writeInt64(marker.producerId)
      .writeInt16(marker.producerEpoch)
      .writeBoolean(marker.committed)
      .writeCompactArray(marker.topics, (topic, topicOutput) => {
        topicOutput.writeCompactString(topic.name)
          .writeCompactArray(topic.partitions, (partition, partitionOutput) => partitionOutput.writeInt32(partition))
          .writeTaggedFields();
      })
      .writeInt32(marker.coordinatorEpoch);
    if (apiVersion >= 2) {
      output.writeInt8(marker.transactionVersion ?? 0);
    }
    output.writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeWriteTxnMarkersRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaWriteTxnMarkersRequest {
  validateWriteTxnMarkersApiVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const markers = decoder.readCompactArray((input) => {
    const producerId = input.readInt64();
    const producerEpoch = input.readInt16();
    const committed = input.readBoolean();
    const topics = input.readCompactArray((topicInput) => {
      const topic = {
        name: topicInput.readCompactString(),
        partitions: topicInput.readCompactArray((partition) => partition.readInt32()),
      };
      topicInput.readTaggedFields();
      return topic;
    });
    const coordinatorEpoch = input.readInt32();
    const transactionVersion = apiVersion >= 2 ? input.readInt8() : undefined;
    input.readTaggedFields();
    return {
      producerId,
      producerEpoch,
      committed,
      topics,
      coordinatorEpoch,
      ...(transactionVersion === undefined ? {} : { transactionVersion }),
    };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`WriteTxnMarkers v${apiVersion} request`);
  for (const marker of markers) {
    validateWriteTxnMarkersMarker(marker, apiVersion);
  }
  return { markers };
}

export function encodeWriteTxnMarkersResponse(
  apiVersion: number,
  response: KafkaWriteTxnMarkersResponse,
): Uint8Array {
  validateWriteTxnMarkersApiVersion(apiVersion);
  const encoder = new KafkaEncoder();
  encoder.writeCompactArray(response.markers, (marker, output) => {
    validateProducerIdentity(marker.producerId, 0);
    output.writeInt64(marker.producerId)
      .writeCompactArray(marker.topics, (topic, topicOutput) => {
        topicOutput.writeCompactString(topic.name)
          .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
            if (!Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0 ||
              !Number.isSafeInteger(partition.errorCode) || partition.errorCode < -0x8000 ||
              partition.errorCode > 0x7fff) {
              throw new KafkaProtocolError('WriteTxnMarkers response contains an invalid partition result');
            }
            partitionOutput.writeInt32(partition.partitionIndex)
              .writeInt16(partition.errorCode)
              .writeTaggedFields();
          })
          .writeTaggedFields();
      })
      .writeTaggedFields();
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeWriteTxnMarkersResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaWriteTxnMarkersResponse {
  validateWriteTxnMarkersApiVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const markers = decoder.readCompactArray((input) => {
    const producerId = input.readInt64();
    const topics = input.readCompactArray((topicInput) => {
      const name = topicInput.readCompactString();
      const partitions = topicInput.readCompactArray((partitionInput) => {
        const result = {
          partitionIndex: partitionInput.readInt32(),
          errorCode: partitionInput.readInt16(),
        };
        partitionInput.readTaggedFields();
        return result;
      });
      topicInput.readTaggedFields();
      return { name, partitions };
    });
    input.readTaggedFields();
    return { producerId, topics };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`WriteTxnMarkers v${apiVersion} response`);
  for (const marker of markers) {
    validateProducerIdentity(marker.producerId, 0);
    for (const topic of marker.topics) {
      if (topic.name.length === 0 || topic.partitions.some((partition) =>
        !Number.isSafeInteger(partition.partitionIndex) || partition.partitionIndex < 0)) {
        throw new KafkaProtocolError('WriteTxnMarkers response contains invalid topic partitions');
      }
    }
  }
  return { markers };
}
