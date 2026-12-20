import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeTransactionsApiKey = 65;
export const describeTransactionsMinVersion = 0;
export const describeTransactionsMaxVersion = 0;
export const listTransactionsApiKey = 66;
export const listTransactionsMinVersion = 0;
export const listTransactionsMaxVersion = 2;

export interface KafkaDescribeTransactionTopic {
  readonly name: string;
  readonly partitions: readonly number[];
}

export interface KafkaDescribeTransactionState {
  readonly errorCode: number;
  readonly transactionalId: string;
  readonly transactionState: string;
  readonly transactionTimeoutMs: number;
  readonly transactionStartTimeMs: bigint;
  readonly producerId: bigint;
  readonly producerEpoch: number;
  readonly topics: readonly KafkaDescribeTransactionTopic[];
}

export interface KafkaDescribeTransactionsRequest {
  readonly transactionalIds: readonly string[];
}

export interface KafkaDescribeTransactionsResponse {
  readonly throttleTimeMs: number;
  readonly transactionStates: readonly KafkaDescribeTransactionState[];
}

export interface KafkaListTransactionsRequest {
  readonly stateFilters?: readonly string[];
  readonly producerIdFilters?: readonly bigint[];
  readonly durationFilterMs?: bigint;
  readonly transactionalIdPattern?: string | null;
}

export interface KafkaListedTransaction {
  readonly transactionalId: string;
  readonly producerId: bigint;
  readonly transactionState: string;
}

export interface KafkaListTransactionsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly unknownStateFilters: readonly string[];
  readonly transactionStates: readonly KafkaListedTransaction[];
}

function assertVersion(apiVersion: number, maximum: number, apiName: string): void {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > maximum) {
    throw new KafkaProtocolError(`${apiName} API version ${apiVersion} is not supported`);
  }
}

function readRequiredCompactArray<Value>(
  decoder: KafkaDecoder,
  label: string,
  readValue: (input: KafkaDecoder) => Value,
): Value[] {
  const values = decoder.readCompactArray(readValue, true);
  if (values === null) {
    throw new KafkaProtocolError(`${label} must not be null`);
  }
  return values;
}

export function encodeDescribeTransactionsRequest(
  request: KafkaDescribeTransactionsRequest,
): Uint8Array {
  const encoder = new KafkaEncoder().writeCompactArray(request.transactionalIds, (transactionalId, output) => {
    output.writeCompactString(transactionalId);
  }).writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeDescribeTransactionsRequest(body: Uint8Array): KafkaDescribeTransactionsRequest {
  const decoder = new KafkaDecoder(body);
  const transactionalIds = readRequiredCompactArray(decoder, 'DescribeTransactions transactional IDs', (input) =>
    input.readCompactString());
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeTransactions v0 request');
  return { transactionalIds };
}

export function encodeDescribeTransactionsResponse(
  response: KafkaDescribeTransactionsResponse,
): Uint8Array {
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs)
    .writeCompactArray(response.transactionStates, (state, output) => {
      output.writeInt16(state.errorCode)
        .writeCompactString(state.transactionalId)
        .writeCompactString(state.transactionState)
        .writeInt32(state.transactionTimeoutMs)
        .writeInt64(state.transactionStartTimeMs)
        .writeInt64(state.producerId)
        .writeInt16(state.producerEpoch)
        .writeCompactArray(state.topics, (topic, topicOutput) => {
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

export function decodeDescribeTransactionsResponse(body: Uint8Array): KafkaDescribeTransactionsResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const transactionStates = readRequiredCompactArray(decoder, 'DescribeTransactions states', (input) => {
    const state: KafkaDescribeTransactionState = {
      errorCode: input.readInt16(),
      transactionalId: input.readCompactString(),
      transactionState: input.readCompactString(),
      transactionTimeoutMs: input.readInt32(),
      transactionStartTimeMs: input.readInt64(),
      producerId: input.readInt64(),
      producerEpoch: input.readInt16(),
      topics: readRequiredCompactArray(input, 'DescribeTransactions topics', (topicInput) => {
        const name = topicInput.readCompactString();
        const partitions = readRequiredCompactArray(topicInput, 'DescribeTransactions partitions', (partitionInput) =>
          partitionInput.readInt32());
        topicInput.readTaggedFields();
        return { name, partitions };
      }),
    };
    input.readTaggedFields();
    return state;
  });
  decoder.readTaggedFields();
  decoder.expectEnd('DescribeTransactions v0 response');
  return { throttleTimeMs, transactionStates };
}

export function encodeListTransactionsRequest(
  apiVersion: number,
  request: KafkaListTransactionsRequest = {},
): Uint8Array {
  assertVersion(apiVersion, listTransactionsMaxVersion, 'ListTransactions');
  const encoder = new KafkaEncoder()
    .writeCompactArray(request.stateFilters ?? [], (state, output) => output.writeCompactString(state))
    .writeCompactArray(request.producerIdFilters ?? [], (producerId, output) => output.writeInt64(producerId));
  if (apiVersion >= 1) {
    encoder.writeInt64(request.durationFilterMs ?? -1n);
  }
  if (apiVersion >= 2) {
    encoder.writeCompactNullableString(request.transactionalIdPattern ?? null);
  }
  encoder.writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeListTransactionsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaListTransactionsRequest & {
  readonly stateFilters: readonly string[];
  readonly producerIdFilters: readonly bigint[];
  readonly durationFilterMs: bigint;
  readonly transactionalIdPattern: string | null;
} {
  assertVersion(apiVersion, listTransactionsMaxVersion, 'ListTransactions');
  const decoder = new KafkaDecoder(body);
  const stateFilters = readRequiredCompactArray(decoder, 'ListTransactions state filters', (input) =>
    input.readCompactString());
  const producerIdFilters = readRequiredCompactArray(decoder, 'ListTransactions producer ID filters', (input) =>
    input.readInt64());
  const durationFilterMs = apiVersion >= 1 ? decoder.readInt64() : -1n;
  const transactionalIdPattern = apiVersion >= 2 ? decoder.readCompactNullableString() : null;
  decoder.readTaggedFields();
  decoder.expectEnd(`ListTransactions v${apiVersion} request`);
  return { stateFilters, producerIdFilters, durationFilterMs, transactionalIdPattern };
}

export function encodeListTransactionsResponse(
  response: KafkaListTransactionsResponse,
): Uint8Array {
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactArray(response.unknownStateFilters, (state, output) => output.writeCompactString(state))
    .writeCompactArray(response.transactionStates, (state, output) => {
      output.writeCompactString(state.transactionalId)
        .writeInt64(state.producerId)
        .writeCompactString(state.transactionState)
        .writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeListTransactionsResponse(body: Uint8Array): KafkaListTransactionsResponse {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const unknownStateFilters = readRequiredCompactArray(decoder, 'ListTransactions unknown state filters', (input) =>
    input.readCompactString());
  const transactionStates = readRequiredCompactArray(decoder, 'ListTransactions states', (input) => {
    const state: KafkaListedTransaction = {
      transactionalId: input.readCompactString(),
      producerId: input.readInt64(),
      transactionState: input.readCompactString(),
    };
    input.readTaggedFields();
    return state;
  });
  decoder.readTaggedFields();
  decoder.expectEnd('ListTransactions response');
  return { throttleTimeMs, errorCode, unknownStateFilters, transactionStates };
}
