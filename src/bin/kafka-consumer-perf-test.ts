#!/usr/bin/env node
import { randomInt } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { performance } from 'node:perf_hooks';
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import { KafkaClient } from '../client/kafka-client.js';
import type { KafkaConsumer, KafkaConsumerOptions } from '../client/kafka-consumer.js';
import { extractListOptions, loadPerfClientSettings, parsePerfBoolean, parsePerfInteger, PerfRequestMetrics } from './perf-test-utils.js';

interface ConsumerPerfOptions {
  readonly topic: string | undefined;
  readonly include: string | undefined;
  readonly group: string;
  readonly numRecords: number;
  readonly reportingIntervalMs: number;
  readonly timeoutMs: number;
  readonly fetchSizeBytes: number;
  readonly fromLatest: boolean;
  readonly showDetailedStats: boolean;
  readonly hideHeader: boolean;
  readonly printMetrics: boolean;
  readonly dateFormat: string;
  readonly bootstrapServer: string | undefined;
  readonly commandConfig: string | undefined;
  readonly consumerConfig: string | undefined;
  readonly commandProperties: readonly string[];
}

function usage(): string {
  return [
    'Usage: kafka-consumer-perf-test --bootstrap-server HOST:PORT (--topic TOPIC | --include REGEX) (--num-records COUNT | --messages COUNT) [options]',
    '',
    'Example:',
    '  kafka-consumer-perf-test --bootstrap-server localhost:9092 --topic bench --num-records 1000',
    '',
    'Options:',
    '  --group ID                       Consumer group ID',
    '  --from-latest                    Start at the latest offset when no offset exists',
    '  --fetch-size BYTES               Maximum fetch bytes per partition (default: 1048576)',
    '  --timeout [MS]                   Stop after this long without records (default: 10000)',
    '  --reporting-interval MS          Progress interval (default: 5000)',
    '  --show-detailed-stats            Print interval statistics',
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

function parseOptions(argv: readonly string[]): ConsumerPerfOptions | undefined {
  const extracted = extractListOptions(normalizeOptionalTimeout(argv), ['command-property']);
  const parsed = parseArgs({
    args: extracted.args,
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      topic: { type: 'string' },
      include: { type: 'string' },
      group: { type: 'string' },
      'num-records': { type: 'string' },
      messages: { type: 'string' },
      'reporting-interval': { type: 'string', default: '5000' },
      timeout: { type: 'string', default: '10000' },
      'fetch-size': { type: 'string', default: '1048576' },
      'from-latest': { type: 'boolean', default: false },
      'show-detailed-stats': { type: 'boolean', default: false },
      'hide-header': { type: 'boolean', default: false },
      'print-metrics': { type: 'boolean', default: false },
      'date-format': { type: 'string', default: 'yyyy-MM-dd HH:mm:ss:SSS' },
      'command-config': { type: 'string' },
      'consumer.config': { type: 'string' },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
  if (parsed.values.help) {
    process.stdout.write(usage());
    return undefined;
  }
  if (Boolean(parsed.values.topic) === Boolean(parsed.values.include)) {
    throw new KafkaProtocolError('Choose exactly one of --topic or --include');
  }
  if (parsed.values.topic !== undefined && parsed.values.topic.trim().length === 0) {
    throw new KafkaProtocolError('--topic must not be blank');
  }
  if (parsed.values.include !== undefined) {
    if (parsed.values.include.length === 0) {
      throw new KafkaProtocolError('--include must contain a regular expression');
    }
    try {
      new RegExp('^(?:' + parsed.values.include + ')$', 'u');
    } catch (cause) {
      throw new KafkaProtocolError('--include must be a valid JavaScript-compatible regular expression', { cause });
    }
  }
  if ((parsed.values['num-records'] === undefined) === (parsed.values.messages === undefined)) {
    throw new KafkaProtocolError('Choose exactly one of --num-records or --messages');
  }
  if (parsed.values.messages !== undefined) {
    process.stdout.write('Use --num-records for the record count.\n');
  }
  const countText = parsed.values['num-records'] ?? parsed.values.messages;
  const group = parsed.values.group ?? 'perf-consumer-' + randomInt(100_000);
  if (group.trim().length === 0) {
    throw new KafkaProtocolError('--group must not be blank');
  }
  const commandProperties = extracted.values.get('--command-property') ?? [];
  return {
    topic: parsed.values.topic,
    include: parsed.values.include,
    group,
    numRecords: parsePerfInteger(countText, '--num-records', 1, 1, Number.MAX_SAFE_INTEGER),
    reportingIntervalMs: parsePerfInteger(parsed.values['reporting-interval'], '--reporting-interval', 5_000, 1),
    timeoutMs: parsePerfInteger(parsed.values.timeout, '--timeout', 10_000, 0, Number.MAX_SAFE_INTEGER),
    fetchSizeBytes: parsePerfInteger(parsed.values['fetch-size'], '--fetch-size', 1_048_576, 1),
    fromLatest: parsed.values['from-latest'] ?? false,
    showDetailedStats: parsed.values['show-detailed-stats'] ?? false,
    hideHeader: parsed.values['hide-header'] ?? false,
    printMetrics: parsed.values['print-metrics'] ?? false,
    dateFormat: parsed.values['date-format'] ?? 'yyyy-MM-dd HH:mm:ss:SSS',
    bootstrapServer: parsed.values['bootstrap-server'],
    commandConfig: parsed.values['command-config'],
    consumerConfig: parsed.values['consumer.config'],
    commandProperties,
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

function formatProgress(
  now: number,
  start: number,
  end: number,
  bytes: number,
  lastBytes: number,
  records: number,
  lastRecords: number,
  joinTimeMs: number,
  dateFormat: string,
): string {
  const intervalMs = Math.max(1, end - start);
  const totalMb = bytes / (1024 * 1024);
  const intervalMb = (bytes - lastBytes) / (1024 * 1024);
  const intervalRecords = records - lastRecords;
  const fetchTimeMs = Math.max(0, intervalMs - joinTimeMs);
  const intervalMbPerSec = (1_000 * intervalMb) / intervalMs;
  const intervalRecordsPerSec = (1_000 * intervalRecords) / intervalMs;
  const fetchMbPerSec = fetchTimeMs === 0 ? 0 : (1_000 * intervalMb) / fetchTimeMs;
  const fetchRecordsPerSec = fetchTimeMs === 0 ? 0 : (1_000 * intervalRecords) / fetchTimeMs;
  return [
    formatDate(now, dateFormat),
    '0',
    totalMb.toFixed(4),
    intervalMbPerSec.toFixed(4),
    String(records),
    intervalRecordsPerSec.toFixed(4),
    String(Math.round(joinTimeMs)),
    String(Math.round(fetchTimeMs)),
    fetchMbPerSec.toFixed(4),
    fetchRecordsPerSec.toFixed(4),
  ].join(', ');
}

function printHeader(showDetailedStats: boolean): void {
  const extraFields = ', rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec';
  const header = showDetailedStats
    ? 'time, threadId, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec'
    : 'start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec';
  process.stdout.write(header + extraFields + '\n');
}

function byteLength(value: Uint8Array | null): number {
  return value?.byteLength ?? 0;
}

async function refreshIncludedTopics(
  client: KafkaClient,
  consumer: KafkaConsumer,
  pattern: RegExp,
  currentTopics: readonly string[],
): Promise<string[]> {
  const metadata = await client.fetchMetadata();
  const matchedTopics = [...new Set(metadata.topics.flatMap(({ name }) => {
    if (name === null) {
      return [];
    }
    pattern.lastIndex = 0;
    return pattern.test(name) ? [name] : [];
  }))].sort();
  if (matchedTopics.length !== currentTopics.length ||
    matchedTopics.some((name, index) => name !== currentTopics[index])) {
    if (matchedTopics.length > 0) {
      await consumer.subscribe(matchedTopics);
    }
  }
  return matchedTopics;
}

interface RebalanceStats {
  joinStartedAt: number;
  totalJoinTimeMs: number;
  lastJoinTimeMs: number;
}

function createConsumerOptions(
  options: ConsumerPerfOptions,
  properties: ReadonlyMap<string, string>,
  rebalanceStats: RebalanceStats,
): KafkaConsumerOptions {
  const groupProtocol = properties.get('group.protocol');
  if (groupProtocol !== undefined && groupProtocol !== 'classic' && groupProtocol !== 'consumer') {
    throw new KafkaProtocolError('group.protocol must be classic or consumer');
  }
  const isolationLevel = properties.get('isolation.level') ?? 'read_uncommitted';
  if (isolationLevel !== 'read_uncommitted' && isolationLevel !== 'read_committed') {
    throw new KafkaProtocolError('isolation.level must be read_uncommitted or read_committed');
  }
  const groupInstanceId = properties.get('group.instance.id');
  const rackId = properties.get('client.rack');
  const autoCommitEnabled = parsePerfBoolean(properties.get('enable.auto.commit'), 'enable.auto.commit', true);
  const maxPollIntervalMs = parsePerfInteger(
    properties.get('max.poll.interval.ms'), 'max.poll.interval.ms', 300_000, 1,
  );
  if (groupProtocol === 'consumer' &&
    (properties.has('session.timeout.ms') || properties.has('heartbeat.interval.ms'))) {
    throw new KafkaProtocolError(
      'session.timeout.ms and heartbeat.interval.ms are broker-controlled with group.protocol=consumer',
    );
  }
  return {
    groupId: options.group,
    ...(groupProtocol === undefined ? {} : { groupProtocol }),
    ...(groupInstanceId === undefined ? {} : { groupInstanceId }),
    ...(rackId === undefined ? {} : { rackId }),
    ...(groupProtocol === 'consumer' ? {} : {
      sessionTimeoutMs: parsePerfInteger(properties.get('session.timeout.ms'), 'session.timeout.ms', 45_000, 1),
      heartbeatIntervalMs: parsePerfInteger(properties.get('heartbeat.interval.ms'), 'heartbeat.interval.ms', 3_000, 1),
    }),
    maxPollIntervalMs,
    rebalanceTimeoutMs: maxPollIntervalMs,
    maxPollRecords: parsePerfInteger(properties.get('max.poll.records'), 'max.poll.records', 500, 1),
    fetchMaxWaitMs: parsePerfInteger(properties.get('fetch.max.wait.ms'), 'fetch.max.wait.ms', 500),
    fetchMinBytes: parsePerfInteger(properties.get('fetch.min.bytes'), 'fetch.min.bytes', 1),
    fetchMaxBytes: parsePerfInteger(properties.get('fetch.max.bytes'), 'fetch.max.bytes', 50 * 1024 * 1024, 1),
    partitionFetchMaxBytes: options.fetchSizeBytes,
    autoOffsetReset: options.fromLatest ? 'latest' : 'earliest',
    isolationLevel,
    enableAutoCommit: autoCommitEnabled,
    ...(autoCommitEnabled ? {
      autoCommitIntervalMs: parsePerfInteger(properties.get('auto.commit.interval.ms'), 'auto.commit.interval.ms', 5_000, 0),
    } : {}),
    rebalanceListener: {
      onPartitionsRevoked: () => {
        rebalanceStats.joinStartedAt = performance.now();
      },
      onPartitionsAssigned: () => {
        rebalanceStats.lastJoinTimeMs = Math.max(0, performance.now() - rebalanceStats.joinStartedAt);
        rebalanceStats.totalJoinTimeMs += rebalanceStats.lastJoinTimeMs;
      },
    },
  };
}

async function runBenchmark(
  client: KafkaClient,
  consumer: KafkaConsumer,
  options: ConsumerPerfOptions,
  rebalanceStats: RebalanceStats,
  metrics: PerfRequestMetrics,
): Promise<void> {
  const startedAt = Date.now();
  let lastConsumedAt = startedAt;
  let lastReportAt = startedAt;
  let lastRecords = 0;
  let lastBytes = 0;
  let recordsRead = 0;
  let bytesRead = 0;
  let currentTopics: readonly string[] = [];
  let lastIncludeRefreshAt = 0;
  let includePattern: RegExp | undefined;
  if (options.include !== undefined) {
    includePattern = new RegExp('^(?:' + options.include + ')$', 'u');
  }
  if (!options.hideHeader) {
    printHeader(options.showDetailedStats);
  }

  if (options.topic !== undefined) {
    await consumer.subscribe([options.topic]);
    currentTopics = [options.topic];
  }
  while (recordsRead < options.numRecords && Date.now() - lastConsumedAt <= options.timeoutMs) {
    const now = Date.now();
    if (includePattern !== undefined && now - lastIncludeRefreshAt >= 5_000) {
      currentTopics = await refreshIncludedTopics(client, consumer, includePattern, currentTopics);
      lastIncludeRefreshAt = Date.now();
    }
    if (currentTopics.length === 0) {
      await sleep(100);
      continue;
    }
    const records = await consumer.poll();
    const consumedAt = Date.now();
    if (records.length > 0) {
      lastConsumedAt = consumedAt;
    }
    for (const record of records) {
      recordsRead += 1;
      bytesRead += byteLength(record.key) + byteLength(record.value);
      if (options.showDetailedStats && consumedAt - lastReportAt >= options.reportingIntervalMs) {
        process.stdout.write(formatProgress(
          consumedAt,
          lastReportAt,
          consumedAt,
          bytesRead,
          lastBytes,
          recordsRead,
          lastRecords,
          rebalanceStats.lastJoinTimeMs,
          options.dateFormat,
        ) + '\n');
        rebalanceStats.lastJoinTimeMs = 0;
        lastReportAt = consumedAt;
        lastRecords = recordsRead;
        lastBytes = bytesRead;
      }
    }
  }

  const endedAt = Date.now();
  const elapsedMs = Math.max(1, endedAt - startedAt);
  const fetchTimeMs = Math.max(0, elapsedMs - rebalanceStats.totalJoinTimeMs);
  if (recordsRead < options.numRecords) {
    process.stdout.write(
      'WARNING: Exiting before consuming the expected number of records: timeout (' +
      options.timeoutMs + ' ms) exceeded. You can use --timeout to increase the timeout.\n',
    );
  }
  if (!options.showDetailedStats) {
    const totalMb = bytesRead / (1024 * 1024);
    const elapsedSeconds = elapsedMs / 1_000;
    const fetchSeconds = fetchTimeMs / 1_000;
    process.stdout.write([
      formatDate(startedAt, options.dateFormat),
      formatDate(endedAt, options.dateFormat),
      totalMb.toFixed(4),
      (totalMb / elapsedSeconds).toFixed(4),
      String(recordsRead),
      (recordsRead / elapsedSeconds).toFixed(4),
      String(Math.round(rebalanceStats.totalJoinTimeMs)),
      String(Math.round(fetchTimeMs)),
      (fetchSeconds === 0 ? 0 : totalMb / fetchSeconds).toFixed(4),
      (fetchSeconds === 0 ? 0 : recordsRead / fetchSeconds).toFixed(4),
    ].join(', ') + '\n');
  }
  if (options.printMetrics) {
    metrics.print();
  }
}

async function run(options: ConsumerPerfOptions): Promise<void> {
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
    defaultClientId: 'perf-consumer-client',
  });
  const properties = settings.properties;
  const rebalanceStats: RebalanceStats = {
    joinStartedAt: performance.now(),
    totalJoinTimeMs: 0,
    lastJoinTimeMs: 0,
  };
  const consumerOptions = createConsumerOptions(options, properties, rebalanceStats);
  const metrics = new PerfRequestMetrics();
  const client = new KafkaClient({
    ...settings.options,
    clientId: properties.get('client.id') ?? 'perf-consumer-client',
    onRequest: metrics.observe,
  });
  const consumer = client.consumer(consumerOptions);
  try {
    await runBenchmark(client, consumer, options, rebalanceStats, metrics);
  } finally {
    await consumer.close().catch(() => undefined);
    await client.disconnectAsync().catch(() => undefined);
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
  process.stderr.write('kafka-consumer-perf-test: ' + message + '\n');
  process.exitCode = 1;
});
