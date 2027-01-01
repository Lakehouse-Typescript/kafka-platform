#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import { KafkaClient } from '../client/kafka-client.js';
import type { KafkaShareConsumer, KafkaShareConsumerOptions } from '../client/kafka-share-consumer.js';
import {
  extractListOptions,
  loadPerfClientSettings,
  parsePerfInteger,
  PerfRequestMetrics,
} from './perf-test-utils.js';

interface ShareConsumerPerfOptions {
  readonly topic: string;
  readonly group: string;
  readonly numRecords: number;
  readonly threads: number;
  readonly fetchSizeBytes: number;
  readonly reportingIntervalMs: number;
  readonly timeoutMs: number;
  readonly dateFormat: string;
  readonly showDetailedStats: boolean;
  readonly showConsumerStats: boolean;
  readonly hideHeader: boolean;
  readonly printMetrics: boolean;
  readonly bootstrapServer: string | undefined;
  readonly commandConfig: string | undefined;
  readonly consumerConfig: string | undefined;
  readonly commandProperties: readonly string[];
}

interface ShareConsumerStats {
  records: number;
  bytes: number;
  lastReportAt: number;
  lastRecords: number;
  lastBytes: number;
}

interface ShareConsumerRuntime {
  readonly clients: readonly KafkaClient[];
  readonly consumers: readonly KafkaShareConsumer[];
  readonly clientIds: readonly string[];
  readonly metrics: PerfRequestMetrics;
  readonly maxWaitMs: number;
}

function usage(): string {
  return [
    'Usage: kafka-share-consumer-perf-test --bootstrap-server HOST:PORT --topic TOPIC (--num-records COUNT | --messages COUNT) [options]',
    '',
    'Example:',
    '  kafka-share-consumer-perf-test --bootstrap-server localhost:9092 --topic bench --num-records 1000',
    '',
    'Options:',
    '  --group ID                       Share group ID (default: perf-share-consumer)',
    '  --threads COUNT                  Share consumer members (default: 1)',
    '  --fetch-size BYTES               Maximum fetch bytes (default: 1048576)',
    '  --timeout [MS]                   Stop after this long without records (default: 10000)',
    '  --reporting-interval MS          Progress interval (default: 5000)',
    '  --show-detailed-stats            Print interval statistics',
    '  --show-consumer-stats            Print a summary for each share consumer',
    '  --hide-header                    Omit the CSV header',
    '  --date-format PATTERN            Java-style date pattern for CSV timestamps',
    '  --command-config FILE            Kafka client properties',
    '  --command-property KEY=VALUE...  Override client properties',
    '  --consumer.config FILE           Compatibility alias for --command-config',
    '  --print-metrics                  Print client request metrics after the run',
    '  --version                        Print the installed version',
    '  -h, --help                       Show this help',
    '',
  ].join('\n');
}

function normalizeOptionalTimeout(args: readonly string[]): string[] {
  const normalized: string[] = [];
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index]!;
    if (argument === '--timeout' && (index + 1 >= args.length || args[index + 1]!.startsWith('--'))) {
      normalized.push('--timeout=10000');
    } else {
      normalized.push(argument);
    }
  }
  return normalized;
}

function parseOptions(argv: readonly string[]): ShareConsumerPerfOptions | undefined {
  const extracted = extractListOptions(normalizeOptionalTimeout(argv), ['command-property']);
  const parsed = parseArgs({
    args: extracted.args,
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      topic: { type: 'string' },
      group: { type: 'string' },
      'num-records': { type: 'string' },
      messages: { type: 'string' },
      threads: { type: 'string', default: '1' },
      'fetch-size': { type: 'string', default: '1048576' },
      timeout: { type: 'string', default: '10000' },
      'reporting-interval': { type: 'string', default: '5000' },
      'date-format': { type: 'string', default: 'yyyy-MM-dd HH:mm:ss:SSS' },
      'show-detailed-stats': { type: 'boolean', default: false },
      'show-consumer-stats': { type: 'boolean', default: false },
      'hide-header': { type: 'boolean', default: false },
      'print-metrics': { type: 'boolean', default: false },
      'command-config': { type: 'string' },
      'consumer.config': { type: 'string' },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
  if (parsed.values.help) {
    process.stdout.write(usage());
    return undefined;
  }
  if (parsed.values.topic === undefined || parsed.values.topic.trim().length === 0) {
    throw new KafkaProtocolError('--topic is required and must not be blank');
  }
  if ((parsed.values['num-records'] === undefined) === (parsed.values.messages === undefined)) {
    throw new KafkaProtocolError('Choose exactly one of --num-records or --messages');
  }
  if (parsed.values.messages !== undefined) {
    process.stdout.write('Use --num-records for the record count.\n');
  }
  const numRecords = parsePerfInteger(
    parsed.values['num-records'] ?? parsed.values.messages,
    '--num-records',
    1,
    1,
    Number.MAX_SAFE_INTEGER,
  );
  const group = parsed.values.group ?? 'perf-share-consumer';
  if (group.trim().length === 0) {
    throw new KafkaProtocolError('--group must not be blank');
  }
  return {
    topic: parsed.values.topic,
    group,
    numRecords,
    threads: parsePerfInteger(parsed.values.threads, '--threads', 1, 1, 256),
    fetchSizeBytes: parsePerfInteger(parsed.values['fetch-size'], '--fetch-size', 1_048_576, 1),
    timeoutMs: parsePerfInteger(parsed.values.timeout, '--timeout', 10_000, 0, Number.MAX_SAFE_INTEGER),
    reportingIntervalMs: parsePerfInteger(
      parsed.values['reporting-interval'],
      '--reporting-interval',
      5_000,
      1,
    ),
    dateFormat: parsed.values['date-format'] ?? 'yyyy-MM-dd HH:mm:ss:SSS',
    showDetailedStats: parsed.values['show-detailed-stats'] ?? false,
    showConsumerStats: parsed.values['show-consumer-stats'] ?? false,
    hideHeader: parsed.values['hide-header'] ?? false,
    printMetrics: parsed.values['print-metrics'] ?? false,
    bootstrapServer: parsed.values['bootstrap-server'],
    commandConfig: parsed.values['command-config'],
    consumerConfig: parsed.values['consumer.config'],
    commandProperties: extracted.values.get('--command-property') ?? [],
  };
}

function formatDate(timestampMs: number, pattern: string): string {
  const date = new Date(timestampMs);
  const values: Readonly<Record<string, string>> = {
    yyyy: String(date.getFullYear()).padStart(4, '0'),
    yy: String(date.getFullYear() % 100).padStart(2, '0'),
    MM: String(date.getMonth() + 1).padStart(2, '0'),
    M: String(date.getMonth() + 1),
    dd: String(date.getDate()).padStart(2, '0'),
    d: String(date.getDate()),
    HH: String(date.getHours()).padStart(2, '0'),
    H: String(date.getHours()),
    mm: String(date.getMinutes()).padStart(2, '0'),
    m: String(date.getMinutes()),
    ss: String(date.getSeconds()).padStart(2, '0'),
    s: String(date.getSeconds()),
    SSS: String(date.getMilliseconds()).padStart(3, '0'),
    SS: String(Math.floor(date.getMilliseconds() / 10)).padStart(2, '0'),
    S: String(Math.floor(date.getMilliseconds() / 100)),
  };
  return pattern.replace(/yyyy|yy|MM|M|dd|d|HH|H|mm|m|ss|s|SSS|SS|S/gu, (token) => values[token] ?? token);
}

function formatDetailedProgress(
  startMs: number,
  endMs: number,
  stats: ShareConsumerStats,
  dateFormat: string,
  index: number,
): string {
  const elapsedMs = Math.max(1, endMs - startMs);
  const totalMb = stats.bytes / (1024 * 1024);
  const intervalMb = (stats.bytes - stats.lastBytes) / (1024 * 1024);
  const intervalRecords = stats.records - stats.lastRecords;
  return [
    formatDate(startMs, dateFormat),
    formatDate(endMs, dateFormat),
    totalMb.toFixed(4),
    (1_000 * intervalMb / elapsedMs).toFixed(4),
    (1_000 * intervalRecords / elapsedMs).toFixed(4),
    String(stats.records),
    String(endMs - startMs),
  ].join(', ') + ' for share consumer ' + index;
}

function printHeader(): void {
  process.stdout.write('start.time, end.time, data.consumed.in.MB, MB.sec, nMsg.sec, data.consumed.in.nMsg, fetch.time.ms\n');
}

function configuredAcquireMode(properties: ReadonlyMap<string, string>): 'batch_optimized' | 'record_limit' {
  const mode = properties.get('share.acquire.mode') ?? 'batch_optimized';
  if (mode !== 'batch_optimized' && mode !== 'record_limit') {
    throw new KafkaProtocolError('share.acquire.mode must be batch_optimized or record_limit');
  }
  return mode;
}

function createShareConsumerOptions(
  options: ShareConsumerPerfOptions,
  properties: ReadonlyMap<string, string>,
): { readonly options: KafkaShareConsumerOptions; readonly maxWaitMs: number } {
  const maxRecords = parsePerfInteger(properties.get('max.poll.records'), 'max.poll.records', 500, 1);
  const maxWaitMs = parsePerfInteger(properties.get('fetch.max.wait.ms'), 'fetch.max.wait.ms', 500);
  return {
    options: {
      groupId: options.group,
      acknowledgementMode: 'implicit',
      shareAcquireMode: configuredAcquireMode(properties),
      maxWaitMs,
      minBytes: parsePerfInteger(properties.get('fetch.min.bytes'), 'fetch.min.bytes', 1),
      maxBytes: options.fetchSizeBytes,
      maxRecords,
      batchSize: parsePerfInteger(properties.get('share.acquire.batch.size'), 'share.acquire.batch.size', maxRecords),
      maxPollIntervalMs: parsePerfInteger(properties.get('max.poll.interval.ms'), 'max.poll.interval.ms', 300_000, 1),
    },
    maxWaitMs,
  };
}

async function createRuntime(options: ShareConsumerPerfOptions): Promise<ShareConsumerRuntime> {
  if (options.commandConfig !== undefined && options.consumerConfig !== undefined) {
    throw new KafkaProtocolError('Choose either --command-config or --consumer.config');
  }
  if (options.consumerConfig !== undefined) {
    process.stdout.write('Use --command-config for Kafka client properties.\n');
  }
  const settings = await loadPerfClientSettings({
    bootstrapServer: options.bootstrapServer,
    commandConfig: options.commandConfig,
    legacyConfig: options.consumerConfig,
    commandProperties: options.commandProperties,
    defaultClientId: 'perf-share-consumer-client',
  });
  const consumerSettings = createShareConsumerOptions(options, settings.properties);
  const metrics = new PerfRequestMetrics();
  const clients: KafkaClient[] = [];
  const consumers: KafkaShareConsumer[] = [];
  const clientIds: string[] = [];
  const baseClientId = settings.properties.get('client.id') ?? 'perf-share-consumer-client';
  for (let index = 0; index < options.threads; index += 1) {
    const clientId = options.threads === 1 ? baseClientId : baseClientId + '-' + (index + 1);
    const client = new KafkaClient({
      ...settings.options,
      clientId,
      onRequest: metrics.observe,
    });
    clients.push(client);
    consumers.push(client.shareConsumer(consumerSettings.options));
    clientIds.push(clientId);
  }
  return {
    clients,
    consumers,
    clientIds,
    metrics,
    maxWaitMs: consumerSettings.maxWaitMs,
  };
}

async function consumeWithMember(
  consumer: KafkaShareConsumer,
  options: ShareConsumerPerfOptions,
  counts: ShareConsumerStats,
  total: { records: number; bytes: number },
  runtime: ShareConsumerRuntime,
  index: number,
  shouldStop: () => boolean,
): Promise<void> {
  let lastRecordAt = Date.now();
  while (!shouldStop() && total.records < options.numRecords && Date.now() - lastRecordAt <= options.timeoutMs) {
    const remainingTimeout = Math.max(0, options.timeoutMs - (Date.now() - lastRecordAt));
    const maxWaitMs = Math.min(100, runtime.maxWaitMs, remainingTimeout);
    const records = await consumer.poll({ maxWaitMs });
    const now = Date.now();
    if (records.length > 0) {
      lastRecordAt = now;
    }
    for (const record of records) {
      counts.records += 1;
      total.records += 1;
      const bytes = (record.key?.byteLength ?? 0) + (record.value?.byteLength ?? 0);
      counts.bytes += bytes;
      total.bytes += bytes;
      if (options.showDetailedStats && now - counts.lastReportAt >= options.reportingIntervalMs) {
        process.stdout.write(formatDetailedProgress(
          counts.lastReportAt,
          now,
          counts,
          options.dateFormat,
          index + 1,
        ) + '\n');
        counts.lastReportAt = now;
        counts.lastRecords = counts.records;
        counts.lastBytes = counts.bytes;
      }
    }
  }
  await consumer.commitSync();
}

function printMemberStats(
  options: ShareConsumerPerfOptions,
  runtime: ShareConsumerRuntime,
  memberStats: readonly ShareConsumerStats[],
  startedAt: number,
  endedAt: number,
): void {
  if (!options.showConsumerStats) {
    return;
  }
  const elapsedMs = Math.max(1, endedAt - startedAt);
  const elapsedSeconds = elapsedMs / 1_000;
  for (let index = 0; index < memberStats.length; index += 1) {
    const stats = memberStats[index]!;
    process.stdout.write(
      'Share consumer ' + (index + 1) + ' having client id ' + runtime.clientIds[index] +
      ' consumption metrics- ' + formatDate(startedAt, options.dateFormat) + ', ' +
      formatDate(endedAt, options.dateFormat) + ', ' + (stats.bytes / (1024 * 1024)).toFixed(4) +
      ', ' + (stats.bytes / (1024 * 1024) / elapsedSeconds).toFixed(4) +
      ', ' + (stats.records / elapsedSeconds).toFixed(4) +
      ', ' + stats.records + ', ' + elapsedMs + '\n',
    );
  }
}

async function runBenchmark(options: ShareConsumerPerfOptions, runtime: ShareConsumerRuntime): Promise<void> {
  const startedAt = Date.now();
  if (!options.hideHeader) {
    printHeader();
  }
  await Promise.all(runtime.consumers.map((consumer) => consumer.subscribe([options.topic])));
  const total = { records: 0, bytes: 0 };
  const memberStats = runtime.consumers.map((): ShareConsumerStats => ({
    records: 0,
    bytes: 0,
    lastReportAt: startedAt,
    lastRecords: 0,
    lastBytes: 0,
  }));
  let failed = false;
  let failure: unknown;
  const workers = runtime.consumers.map((consumer, index) => consumeWithMember(
    consumer,
    options,
    memberStats[index]!,
    total,
    runtime,
    index,
    () => failed,
  ).catch((cause: unknown) => {
    failed = true;
    failure ??= cause;
  }));
  await Promise.all(workers);
  if (failed) {
    throw failure;
  }
  const endedAt = Date.now();
  const elapsedMs = Math.max(1, endedAt - startedAt);
  const elapsedSeconds = elapsedMs / 1_000;
  if (total.records < options.numRecords) {
    process.stdout.write(
      'WARNING: Exiting before consuming the expected number of records: timeout (' +
      options.timeoutMs + ' ms) exceeded. You can use --timeout to increase the timeout.\n',
    );
  }
  if (options.showConsumerStats) {
    printMemberStats(options, runtime, memberStats, startedAt, endedAt);
  }
  const totalMb = total.bytes / (1024 * 1024);
  process.stdout.write([
    formatDate(startedAt, options.dateFormat),
    formatDate(endedAt, options.dateFormat),
    totalMb.toFixed(4),
    (totalMb / elapsedSeconds).toFixed(4),
    (total.records / elapsedSeconds).toFixed(4),
    String(total.records),
    String(elapsedMs),
  ].join(', ') + '\n');
  if (options.printMetrics) {
    runtime.metrics.print();
  }
}

async function run(options: ShareConsumerPerfOptions): Promise<void> {
  const runtime = await createRuntime(options);
  try {
    await runBenchmark(options, runtime);
  } finally {
    await Promise.all(runtime.consumers.map((consumer) => consumer.close().catch(() => undefined)));
    await Promise.all(runtime.clients.map((client) => client.disconnectAsync().catch(() => undefined)));
  }
}

async function main(): Promise<void> {
  const options = parseOptions(process.argv.slice(2));
  if (options !== undefined) {
    await run(options);
  }
}

main().catch((cause: unknown) => {
  const message = cause instanceof Error ? cause.message : String(cause);
  process.stderr.write('kafka-share-consumer-perf-test: ' + message + '\n');
  process.exitCode = 1;
});
