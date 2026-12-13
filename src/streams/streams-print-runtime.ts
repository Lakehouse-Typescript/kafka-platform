import { appendFile } from 'node:fs/promises';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaStreamsRecord, KafkaStreamsRecordContext } from './streams-types.js';

type MaybePromise<Value> = Value | Promise<Value>;
type KafkaStreamsPrintAction<Key, Value> = (
  record: KafkaStreamsRecord<Key, Value>,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<void>;

function writeKafkaStreamsStdout(line: string): Promise<void> {
  return new Promise((resolve, reject) => {
    process.stdout.write(line, (error?: Error | null) => {
      if (error === undefined || error === null) {
        resolve();
      } else {
        reject(error);
      }
    });
  });
}

export interface KafkaStreamsPrintOptions<Key, Value> {
  readonly filePath?: string;
  readonly label?: string;
  readonly keyValueMapper?: (key: Key | null, value: Value | null) => MaybePromise<string>;
}

export function registerKafkaStreamsPrint<Key, Value>(
  register: (action: KafkaStreamsPrintAction<Key, Value>) => void,
  options: KafkaStreamsPrintOptions<Key, Value> = {},
): void {
  if (options === null || typeof options !== 'object') {
    throw new KafkaProtocolError('Kafka Streams print options must be an object');
  }
  if (options.filePath !== undefined &&
    (typeof options.filePath !== 'string' || options.filePath.trim().length === 0)) {
    throw new KafkaProtocolError('Kafka Streams print filePath must be a non-empty string');
  }
  if (options.label !== undefined && typeof options.label !== 'string') {
    throw new KafkaProtocolError('Kafka Streams print label must be a string');
  }
  if (options.keyValueMapper !== undefined && typeof options.keyValueMapper !== 'function') {
    throw new KafkaProtocolError('Kafka Streams print keyValueMapper must be a function');
  }
  register(async ({ key, value }) => {
    const content = options.keyValueMapper === undefined
      ? `${String(key)}, ${String(value)}`
      : await options.keyValueMapper(key, value);
    if (typeof content !== 'string') {
      throw new KafkaProtocolError('Kafka Streams print keyValueMapper must return a string');
    }
    const line = `${options.label === undefined ? '' : `[${options.label}]: `}${content}\n`;
    if (options.filePath === undefined) {
      await writeKafkaStreamsStdout(line);
    } else {
      await appendFile(options.filePath, line, 'utf8');
    }
  });
}
