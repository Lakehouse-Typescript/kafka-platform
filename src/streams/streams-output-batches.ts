import { estimateProduceMessagePayloadBytes, estimatedProduceRequestOverheadBytes } from '../client/kafka-client-shared.js';
import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaStreamsWindowJoinBatch } from './streams-window-join-runtime.js';

const defaultOutputBatchBytes = 256 * 1024;
const recordEncodingAllowanceBytes = 64;
const requestEncodingAllowanceBytes = 1024;

export function* splitKafkaStreamsOutputBatch(
  messages: KafkaStreamsWindowJoinBatch['messages'],
  maxFrameBytes?: number,
  batchSizeBytes?: number,
  bufferMemoryBytes?: number,
): Generator<KafkaStreamsWindowJoinBatch['messages']> {
  const limit = Math.min(defaultOutputBatchBytes, batchSizeBytes ?? Infinity,
    Math.max(1, (maxFrameBytes ?? Infinity) - requestEncodingAllowanceBytes),
    Math.max(1, (bufferMemoryBytes ?? Infinity) - estimatedProduceRequestOverheadBytes));
  let batch: KafkaStreamsWindowJoinBatch['messages'] = [];
  let size = 0;
  for (const message of messages) {
    const recordSize = estimateProduceMessagePayloadBytes(message) + recordEncodingAllowanceBytes;
    if (batch.length > 0 && size + recordSize > limit) {
      yield batch;
      batch = [];
      size = 0;
    }
    batch.push(message);
    size += recordSize;
  }
  if (batch.length > 0) {
    yield batch;
  }
}

export async function sendKafkaStreamsOutputBatch(
  producer: Pick<KafkaClient, 'send'>,
  batch: KafkaStreamsWindowJoinBatch,
  stateStoreName: string | undefined,
  committedChangelogOffsets: Map<string, Map<number, bigint>>,
  maxFrameBytes?: number,
  batchSizeBytes?: number,
  bufferMemoryBytes?: number,
): Promise<void> {
  for (const messages of splitKafkaStreamsOutputBatch(batch.messages, maxFrameBytes, batchSizeBytes, bufferMemoryBytes)) {
    const metadata = await producer.send({ topic: batch.topic, messages });
    if (stateStoreName === undefined) {
      continue;
    }
    const counts = new Map<number, bigint>();
    for (const message of messages) {
      if (message.partition !== undefined) {
        counts.set(message.partition, (counts.get(message.partition) ?? 0n) + 1n);
      }
    }
    const offsets = committedChangelogOffsets.get(stateStoreName) ?? new Map<number, bigint>();
    for (const result of metadata) {
      const count = counts.get(result.partition);
      if (result.baseOffset !== null && count !== undefined && count > 0n) {
        offsets.set(result.partition, result.baseOffset + count);
      }
    }
    committedChangelogOffsets.set(stateStoreName, offsets);
  }
}
