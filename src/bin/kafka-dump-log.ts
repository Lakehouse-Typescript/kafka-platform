#!/usr/bin/env node
import { constants as bufferConstants } from 'node:buffer';
import { open } from 'node:fs/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import { decodeKafkaMetadataRecord } from '../protocol/metadata-record.js';
import { decodeRecordSetWithPosition, type KafkaDecodedRecord } from '../protocol/record-batch.js';
import {
  decodeKafkaVotersRecord,
  kafkaVotersControlRecordType,
} from '../storage/bootstrap-snapshot.js';
import { decodeKafkaMetadataSnapshotFile } from '../storage/metadata-snapshot.js';

const defaultMaximumMessageSize = 5 * 1024 * 1024;
const parsed = parseArgs({
  options: {
    files: { type: 'string' },
    'print-data-log': { type: 'boolean', default: false },
    'deep-iteration': { type: 'boolean', default: false },
    'cluster-metadata-decoder': { type: 'boolean', default: false },
    'skip-record-metadata': { type: 'boolean', default: false },
    'max-message-size': { type: 'string', default: String(defaultMaximumMessageSize) },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: false,
});

interface DumpOptions {
  readonly paths: readonly string[];
  readonly printDataLog: boolean;
  readonly deepIteration: boolean;
  readonly clusterMetadataDecoder: boolean;
  readonly skipRecordMetadata: boolean;
  readonly maxMessageSize: number;
}

function usage(): string {
  return [
    'Usage: kafka-dump-log --files FILE[,FILE...] [options]',
    '',
    'Example:',
    '  kafka-dump-log --files ./orders-0/00000000000000000000.log',
    '',
    'Inspect Kafka log segments and KRaft metadata snapshots offline.',
    '',
    'Options:',
    '  --files FILE[,FILE...]        Required log segments or metadata snapshots',
    '  --print-data-log              Include record payloads and headers',
    '  --deep-iteration              Print each record in every batch',
    '  --cluster-metadata-decoder    Decode KRaft metadata log records',
    '  --skip-record-metadata        Print payload fields without record metadata',
    `  --max-message-size BYTES      Maximum batch size (default: ${defaultMaximumMessageSize})`,
    '  --version                     Print the installed version',
    '  -h, --help                    Show this help',
    '',
  ].join('\n');
}

function parseOptions(): DumpOptions | undefined {
  if (parsed.values.help) {
    process.stdout.write(usage());
    return undefined;
  }
  const paths = (parsed.values.files ?? '').split(',').map((path) => path.trim()).filter(Boolean);
  if (paths.length === 0) {
    throw new KafkaProtocolError('kafka-dump-log requires --files with at least one file path');
  }
  const maxMessageSize = Number(parsed.values['max-message-size']);
  if (!Number.isSafeInteger(maxMessageSize) || maxMessageSize < 49 || maxMessageSize > bufferConstants.MAX_LENGTH - 12) {
    throw new KafkaProtocolError('--max-message-size must be an integer between 49 and the maximum buffer size');
  }
  return {
    paths,
    printDataLog: parsed.values['print-data-log'] ?? false,
    deepIteration: parsed.values['deep-iteration'] ?? false,
    clusterMetadataDecoder: parsed.values['cluster-metadata-decoder'] ?? false,
    skipRecordMetadata: parsed.values['skip-record-metadata'] ?? false,
    maxMessageSize,
  };
}

async function main(): Promise<void> {
  try {
    const options = parseOptions();
    if (!options) {
      return;
    }
    let failed = false;
    for (const path of options.paths) {
      try {
        await dumpFile(path, options);
      } catch (cause) {
        failed = true;
        process.stderr.write(`Could not dump ${path}: ${errorMessage(cause)}\n`);
      }
    }
    if (failed) {
      process.exitCode = 1;
    }
  } catch (cause) {
    process.stderr.write(`kafka-dump-log: ${errorMessage(cause)}\n`);
    process.exitCode = 1;
  }
}

async function dumpFile(path: string, options: DumpOptions): Promise<void> {
  process.stdout.write(`Dumping ${path}\n`);
  if (path.endsWith('.checkpoint')) {
    await dumpMetadataSnapshot(path);
    return;
  }
  await dumpRecordSegment(path, options);
}

async function dumpMetadataSnapshot(path: string): Promise<void> {
  const { snapshot, sizeBytes } = await decodeKafkaMetadataSnapshotFile(path);
  process.stdout.write(`Snapshot size: ${sizeBytes} bytes\n`);
  process.stdout.write(`Leader epoch: ${snapshot.leaderEpoch}\n`);
  process.stdout.write(`Last contained log timestamp: ${snapshot.lastContainedLogTimestamp}\n`);
  process.stdout.write(`KRaft version: ${snapshot.kraftVersion}\n`);
  process.stdout.write(`Controller voters: ${json(snapshot.controllerVoters)}\n`);
  process.stdout.write(`Feature levels: ${json(Object.fromEntries(snapshot.featureLevels))}\n`);
  for (const record of snapshot.records) {
    printMetadataRecord(record);
  }
}

async function dumpRecordSegment(path: string, options: DumpOptions): Promise<void> {
  const file = await open(path, 'r');
  try {
    const { size } = await file.stat();
    if (!Number.isSafeInteger(size) || size < 1) {
      throw new KafkaProtocolError('log segment has an invalid size');
    }
    let position = 0;
    while (position < size) {
      const batchBytes = await readBatch(file, position, size, options.maxMessageSize);
      const decoded = decodeRecordSetWithPosition(batchBytes, {
        includeControlRecords: true,
        skipOrdinaryRecordParsing: !shouldPrintRecords(options),
      });
      const batch = decoded.batches[0];
      if (decoded.batches.length !== 1 || !batch) {
        throw new KafkaProtocolError(`log segment has an invalid batch at byte ${position}`);
      }
      printBatch(batch, batchBytes.byteLength);
      for (const record of decoded.records) {
        if (options.clusterMetadataDecoder) {
          printClusterMetadataRecord(record);
        } else if (shouldPrintRecords(options)) {
          printDataRecord(record, options.skipRecordMetadata);
        }
      }
      position += batchBytes.byteLength;
    }
  } finally {
    await file.close();
  }
}

async function readBatch(
  file: Awaited<ReturnType<typeof open>>,
  position: number,
  fileSize: number,
  maximumMessageSize: number,
): Promise<Buffer> {
  const remaining = fileSize - position;
  if (remaining < 12) {
    throw new KafkaProtocolError(`log segment ends with an incomplete batch header at byte ${position}`);
  }
  const header = Buffer.alloc(12);
  await readExact(file, header, 0, header.byteLength, position);
  const batchLength = header.readInt32BE(8);
  if (batchLength < 49 || batchLength > maximumMessageSize || batchLength + 12 > remaining) {
    throw new KafkaProtocolError(`log segment has an invalid or oversized batch at byte ${position}`);
  }
  const bytes = Buffer.allocUnsafe(batchLength + 12);
  header.copy(bytes);
  await readExact(file, bytes, 12, batchLength, position + 12);
  return bytes;
}

async function readExact(
  file: Awaited<ReturnType<typeof open>>,
  target: Buffer,
  targetOffset: number,
  length: number,
  position: number,
): Promise<void> {
  let bytesRead = 0;
  while (bytesRead < length) {
    const result = await file.read(target, targetOffset + bytesRead, length - bytesRead, position + bytesRead);
    if (result.bytesRead === 0) {
      throw new KafkaProtocolError(`log segment ended before byte ${position + length}`);
    }
    bytesRead += result.bytesRead;
  }
}

function shouldPrintRecords(options: DumpOptions): boolean {
  return options.printDataLog || options.deepIteration || options.clusterMetadataDecoder;
}

function printBatch(batch: ReturnType<typeof decodeRecordSetWithPosition>['batches'][number], size: number): void {
  process.stdout.write(`Batch ${json({
    baseOffset: batch.baseOffset,
    leaderEpoch: batch.leaderEpoch,
    bytes: size,
    lastOffsetDelta: batch.lastOffsetDelta,
    maxTimestamp: batch.maxTimestamp,
    producerId: batch.producerId,
    producerEpoch: batch.producerEpoch,
    baseSequence: batch.baseSequence,
    records: batch.recordCount,
    transactional: batch.isTransactional,
    control: batch.isControlBatch,
    checksum: batch.checksum,
  })}\n`);
}

function printDataRecord(record: KafkaDecodedRecord, skipMetadata: boolean): void {
  const payload = {
    keySize: record.key?.byteLength ?? -1,
    valueSize: record.value?.byteLength ?? -1,
    key: displayBytes(record.key),
    value: displayBytes(record.value),
    headers: record.headers.map(({ key, value }) => ({ key, value: displayBytes(value) })),
  };
  const output = skipMetadata
    ? payload
    : {
      offset: record.offset,
      timestamp: record.timestamp,
      producerId: record.producerId,
      transactional: record.isTransactional,
      control: record.isControlBatch,
      ...payload,
    };
  process.stdout.write(`Record ${json(output)}\n`);
}

function printClusterMetadataRecord(record: KafkaDecodedRecord): void {
  if (record.isControlBatch) {
    const type = readControlRecordType(record.key);
    const value = type === kafkaVotersControlRecordType && record.value !== null
      ? decodeKafkaVotersRecord(record.value)
      : displayBytes(record.value);
    process.stdout.write(`ControlRecord ${json({ offset: record.offset, type, value })}\n`);
    return;
  }
  if (record.key !== null || record.value === null) {
    throw new KafkaProtocolError(`metadata log record at offset ${record.offset} has an invalid key or value`);
  }
  printMetadataRecord(decodeKafkaMetadataRecord(record.value), record.offset);
}

function printMetadataRecord(record: unknown, offset?: bigint): void {
  process.stdout.write(`MetadataRecord ${json({ ...(offset === undefined ? {} : { offset }), record })}\n`);
}

function readControlRecordType(key: Uint8Array | null): number | null {
  if (key === null || key.byteLength < 4) {
    return null;
  }
  const view = new DataView(key.buffer, key.byteOffset, key.byteLength);
  return view.getInt16(0, false) === 0 ? view.getInt16(2, false) : null;
}

function displayBytes(value: Uint8Array | null): { readonly utf8: string; readonly base64: string } | null {
  if (value === null) {
    return null;
  }
  return { utf8: Buffer.from(value).toString('utf8'), base64: Buffer.from(value).toString('base64') };
}

function json(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === 'bigint') {
      return item.toString();
    }
    if (item instanceof Uint8Array) {
      return { base64: Buffer.from(item).toString('base64') };
    }
    return item;
  });
}

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

await main();
