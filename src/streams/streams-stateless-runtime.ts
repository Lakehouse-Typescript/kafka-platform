import { KafkaProtocolError } from '../errors.js';
import type {
  KafkaStreamsOperation,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
} from './streams-types.js';
import { normalizeMappedRecord, requireIterable } from './streams-transform-runtime.js';

async function selectKafkaStreamsBranch(
  predicates: readonly ((
    record: KafkaStreamsRecord<unknown, unknown>,
    context: KafkaStreamsRecordContext | null,
  ) => boolean | Promise<boolean>)[],
  message: KafkaStreamsRecord<unknown, unknown>,
  context: KafkaStreamsRecordContext | null,
): Promise<number> {
  for (let index = 0; index < predicates.length; index += 1) {
    const matches = await predicates[index]!(message, context);
    if (typeof matches !== 'boolean') {
      throw new KafkaProtocolError('Kafka Streams branch predicate must return a boolean');
    }
    if (matches) {
      return index;
    }
  }
  return -1;
}

export async function processKafkaStreamsStatelessOperation(
  operation: KafkaStreamsOperation,
  messages: readonly KafkaStreamsRecord<unknown, unknown>[],
  context: KafkaStreamsRecordContext | null,
  branchResults: Map<object, readonly number[]>,
): Promise<KafkaStreamsRecord<unknown, unknown>[] | null> {
  const contextFor = (message: KafkaStreamsRecord<unknown, unknown>): KafkaStreamsRecordContext | null =>
    message.recordContext === undefined ? context : message.recordContext;
  switch (operation.kind) {
    case 'map': {
      const nextMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
      for (const message of messages) {
        const mapped = await operation.apply(message, contextFor(message));
        if (mapped !== null) {
          nextMessages.push(normalizeMappedRecord(mapped, message));
        }
      }
      return nextMessages;
    }
    case 'flat-map': {
      const nextMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
      for (const message of messages) {
        const mapped = await operation.apply(message, contextFor(message));
        for (const record of requireIterable(mapped)) {
          nextMessages.push(normalizeMappedRecord(record, message));
        }
      }
      return nextMessages;
    }
    case 'filter': {
      const nextMessages: KafkaStreamsRecord<unknown, unknown>[] = [];
      for (const message of messages) {
        const matches = await operation.apply(message, contextFor(message));
        if (typeof matches !== 'boolean') {
          throw new KafkaProtocolError('Kafka Streams filter must return a boolean');
        }
        if (matches !== operation.negate) {
          nextMessages.push(message);
        }
      }
      return nextMessages;
    }
    case 'branch': {
      let assignments = branchResults.get(operation.router);
      if (assignments === undefined) {
        const computed: number[] = [];
        for (const message of messages) {
          let selectedBranch = await selectKafkaStreamsBranch(
            operation.router.predicates,
            message,
            contextFor(message),
          );
          if (selectedBranch === -1 && operation.router.defaultBranchIndex !== null) {
            selectedBranch = operation.router.defaultBranchIndex;
          }
          computed.push(selectedBranch);
        }
        assignments = computed;
        branchResults.set(operation.router, assignments);
      } else if (assignments.length !== messages.length) {
        throw new KafkaProtocolError('Kafka Streams split branches received different record counts');
      }
      return messages.filter((_, index) => assignments![index] === operation.branchIndex);
    }
    case 'peek':
      for (const message of messages) {
        await operation.apply(message, contextFor(message));
      }
      return [...messages];
    case 'foreach':
      for (const message of messages) {
        await operation.apply(message, contextFor(message));
      }
      return [];
    default:
      return null;
  }
}
