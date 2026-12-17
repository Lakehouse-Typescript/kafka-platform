import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { randomUUID } from 'node:crypto';
import { KafkaBrokerServer } from '../dist/broker/server.js';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { formatKafkaStorage, generateKafkaUuid } from '../dist/storage/storage-format.js';
import { controllerTestTls } from '../test/fixtures/controller-tls.mjs';

const defaults = {
  records: 100_000,
  partitions: 1,
  'batch-size': 100,
  concurrency: 4,
  'value-bytes': 100,
  'batch-size-bytes': 16_384,
  'linger-ms': 5,
  'log-append-sync-interval-ms': 1,
  runs: 3,
  'timeout-ms': 180_000,
};

function printUsage() {
  process.stdout.write([
    'Usage: npm run benchmark:throughput -- [options]',
    '',
    'Options:',
    '  --records=N       Records per run (default: 100000)',
    '  --partitions=N    Topic partitions (default: 1)',
    '  --batch-size=N    Records per send call (default: 100)',
    '  --concurrency=N   Concurrent send calls (default: 4)',
    '  --value-bytes=N   Value size in bytes (default: 100)',
    '  --batch-size-bytes=N  Per-partition producer batch size (default: 16384)',
    '  --linger-ms=N     Producer linger in milliseconds (default: 5)',
    '  --log-append-sync-interval-ms=N Append sync batching delay (default: 1)',
    '  --runs=N          Independent broker runs (default: 3)',
    '  --timeout-ms=N    Consumer deadline per run (default: 180000)',
    '',
  ].join('\n'));
}

const argumentsList = process.argv.slice(2);
if (argumentsList.includes('--help')) {
  printUsage();
  process.exit(0);
}

const knownOptions = new Set(Object.keys(defaults).map((name) => `--${name}`));
for (const argument of argumentsList) {
  const name = argument.split('=', 1)[0];
  if (!knownOptions.has(name)) {
    throw new Error(`Unknown option ${argument}. Use --help to list options.`);
  }
}

function integerOption(name, minimum, maximum) {
  const prefix = `--${name}=`;
  const argument = argumentsList.find((value) => value.startsWith(prefix));
  const value = argument === undefined ? defaults[name] : Number(argument.slice(prefix.length));
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new Error(`--${name} must be an integer from ${minimum} to ${maximum}.`);
  }
  return value;
}

const options = {
  records: integerOption('records', 1, 10_000_000),
  partitions: integerOption('partitions', 1, 1_000),
  batchSize: integerOption('batch-size', 1, 100_000),
  concurrency: integerOption('concurrency', 1, 128),
  valueBytes: integerOption('value-bytes', 1, 1_048_576),
  batchSizeBytes: integerOption('batch-size-bytes', 1, 100 * 1024 * 1024),
  lingerMs: integerOption('linger-ms', 0, 1_000),
  logAppendSyncIntervalMs: integerOption('log-append-sync-interval-ms', 0, 1_000),
  runs: integerOption('runs', 1, 20),
  timeoutMs: integerOption('timeout-ms', 1_000, 3_600_000),
};
const batchPayloadBytes = options.batchSize * options.valueBytes;
if (batchPayloadBytes > 90 * 1024 * 1024) {
  throw new Error('A batch payload must not exceed 90 MiB.');
}
if (batchPayloadBytes * options.concurrency > 256 * 1024 * 1024) {
  throw new Error('Concurrent batch payloads must not exceed 256 MiB.');
}

async function reservePort() {
  const listener = createServer();
  await new Promise((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolve);
  });
  const address = listener.address();
  if (!address || typeof address === 'string') {
    throw new Error('Could not reserve a controller port.');
  }
  await new Promise((resolve, reject) => {
    listener.close((error) => error ? reject(error) : resolve());
  });
  return address.port;
}

async function startBroker() {
  for (let attempt = 0; attempt < 5; attempt += 1) {
    const root = await mkdtemp(join(tmpdir(), 'kafka-platform-throughput-'));
    let broker;
    try {
      const logDirectory = join(root, 'store');
      await formatKafkaStorage({
        logDirectory,
        clusterId: generateKafkaUuid(),
        nodeId: 1,
        controllerEndpoint: {
          name: 'CONTROLLER',
          host: '127.0.0.1',
          port: await reservePort(),
        },
      });
      broker = new KafkaBrokerServer({
        nodeId: 1,
        host: '127.0.0.1',
        controllerBindHost: '127.0.0.1',
        port: 0,
        logDirectory,
        logAppendSyncIntervalMs: options.logAppendSyncIntervalMs,
        controlledShutdownEnable: false,
        controllerTls: controllerTestTls,
      });
      return { root, broker, address: await broker.start() };
    } catch (cause) {
      await broker?.close().catch(() => undefined);
      await rm(root, { recursive: true, force: true });
      if (cause?.code !== 'EADDRINUSE' || attempt === 4) {
        throw cause;
      }
    }
  }
  throw new Error('Could not start the benchmark broker.');
}

function median(values) {
  if (values.length === 0) {
    return null;
  }
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0
    ? (sorted[middle - 1] + sorted[middle]) / 2
    : sorted[middle];
}

function latencyPercentiles(samples) {
  const sorted = [...samples].sort((left, right) => left - right);
  const percentile = (fraction) => Number(sorted[Math.ceil(sorted.length * fraction) - 1].toFixed(2));
  return { p50: percentile(0.5), p95: percentile(0.95), p99: percentile(0.99) };
}

async function runOnce(runNumber) {
  const { root, broker, address } = await startBroker();
  const bootstrap = `${address.host}:${address.port}`;
  const id = randomUUID().replaceAll('-', '');
  const topic = `throughput-${id}`;
  const producer = new KafkaClient({
    brokers: [bootstrap],
    clientId: `throughput-producer-${runNumber}`,
    requestTimeoutMs: 60_000,
    deliveryTimeoutMs: 180_000,
    batchSizeBytes: options.batchSizeBytes,
    lingerMs: options.lingerMs,
  });
  const consumerClient = new KafkaClient({
    brokers: [bootstrap],
    clientId: `throughput-consumer-${runNumber}`,
    requestTimeoutMs: 60_000,
  });
  let consumer;

  try {
    const created = await producer.createTopics({
      topics: [{ name: topic, numPartitions: options.partitions, replicationFactor: 1 }],
      timeoutMs: 30_000,
    });
    if (created.topics[0]?.errorCode !== 0) {
      throw new Error(`Could not create benchmark topic: ${created.topics[0]?.errorCode ?? 'missing result'}`);
    }

    const payload = Buffer.alloc(options.valueBytes, 0x61);
    let acknowledgedRecords = 0;
    const produceLatenciesMs = [];
    const latencySampleInterval = Math.max(1, Math.ceil(Math.ceil(options.records / options.batchSize) / 100_000));
    const produceStarted = performance.now();
    let nextRecord = 0;
    const produceWorker = async () => {
      while (nextRecord < options.records) {
        const start = nextRecord;
        const count = Math.min(options.batchSize, options.records - start);
        nextRecord += count;
        const messages = Array.from({ length: count }, () => ({ value: payload }));
        const sample = Math.floor(start / options.batchSize) % latencySampleInterval === 0;
        const requestStarted = sample ? performance.now() : 0;
        await producer.send({ topic, messages, acks: -1, timeoutMs: 60_000 });
        if (sample) {
          produceLatenciesMs.push(performance.now() - requestStarted);
        }
        acknowledgedRecords += count;
      }
    };
    const workerCount = Math.min(options.concurrency, Math.ceil(options.records / options.batchSize));
    await Promise.all(Array.from({ length: workerCount }, () => produceWorker()));
    const produceElapsedMs = performance.now() - produceStarted;
    if (acknowledgedRecords !== options.records) {
      throw new Error(`Producer acknowledged ${acknowledgedRecords} of ${options.records} records.`);
    }

    consumer = consumerClient.consumer({
      groupId: `throughput-group-${id}`,
      autoOffsetReset: 'earliest',
      fetchMaxWaitMs: 25,
    });
    consumer.subscribe([topic]);
    let consumedRecordCount = 0;
    const consumeStarted = performance.now();
    let firstPollElapsedMs = 0;
    let firstPollRecords = 0;
    let firstPollMeasured = false;
    const nextOffsets = Array.from({ length: options.partitions }, () => 0n);
    const deadline = Date.now() + options.timeoutMs;
    while (consumedRecordCount < options.records) {
      if (Date.now() >= deadline) {
        throw new Error(`Consumer received ${consumedRecordCount} of ${options.records} records before the deadline.`);
      }
      const pollStarted = performance.now();
      const records = await consumer.poll();
      for (const record of records) {
        if (record.topic !== topic || record.partition < 0 || record.partition >= options.partitions) {
          throw new Error(`Unexpected benchmark record location: ${record.topic}[${record.partition}].`);
        }
        if (record.value?.byteLength !== options.valueBytes) {
          throw new Error(`Expected a ${options.valueBytes}-byte value at offset ${record.offset}.`);
        }
        if (consumedRecordCount >= options.records) {
          throw new Error(`Consumer delivered more than ${options.records} records.`);
        }
        const expectedOffset = nextOffsets[record.partition];
        if (record.offset !== expectedOffset) {
          throw new Error(`Expected offset ${expectedOffset} in partition ${record.partition}, received ${record.offset}.`);
        }
        nextOffsets[record.partition] += 1n;
        consumedRecordCount += 1;
      }
      if (!firstPollMeasured) {
        firstPollMeasured = true;
        firstPollElapsedMs = performance.now() - pollStarted;
        firstPollRecords = records.length;
      }
    }
    const consumeElapsedMs = performance.now() - consumeStarted;
    const postInitialPollElapsedMs = Math.max(0, consumeElapsedMs - firstPollElapsedMs);
    const postInitialPollRecords = Math.max(0, consumedRecordCount - firstPollRecords);

    return {
      run: runNumber,
      acknowledgedRecords,
      consumedRecords: consumedRecordCount,
      produceElapsedMs: Number(produceElapsedMs.toFixed(2)),
      produceLatencyMs: latencyPercentiles(produceLatenciesMs),
      produceLatencySamples: produceLatenciesMs.length,
      consumeElapsedMs: Number(consumeElapsedMs.toFixed(2)),
      firstPollElapsedMs: Number(firstPollElapsedMs.toFixed(2)),
      firstPollRecords,
      postInitialPollElapsedMs: Number(postInitialPollElapsedMs.toFixed(2)),
      produceRecordsPerSecond: Math.round(options.records * 1_000 / produceElapsedMs),
      consumeRecordsPerSecond: Math.round(options.records * 1_000 / consumeElapsedMs),
      postInitialPollRecordsPerSecond: postInitialPollElapsedMs > 0 && postInitialPollRecords > 0
        ? Math.round(postInitialPollRecords * 1_000 / postInitialPollElapsedMs)
        : null,
    };
  } finally {
    await consumer?.close().catch(() => undefined);
    consumerClient.disconnect();
    producer.disconnect();
    await broker.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
}

const results = [];
for (let run = 1; run <= options.runs; run += 1) {
  results.push(await runOnce(run));
}

process.stdout.write(`${JSON.stringify({
  environment: {
    node: process.version,
    platform: process.platform,
    architecture: process.arch,
  },
  workload: {
    brokers: 1,
    partitions: options.partitions,
    recordsPerRun: options.records,
    valueBytes: options.valueBytes,
    batchSize: options.batchSize,
    producerBatchSizeBytes: options.batchSizeBytes,
    concurrentRequests: options.concurrency,
    lingerMs: options.lingerMs,
    acks: 'all',
    logAppendSyncIntervalMs: options.logAppendSyncIntervalMs,
    runs: options.runs,
  },
  results,
  median: {
    produceRecordsPerSecond: median(results.map(({ produceRecordsPerSecond }) => produceRecordsPerSecond)),
    produceLatencyMs: Object.fromEntries(['p50', 'p95', 'p99'].map((percentile) => [
      percentile,
      median(results.map(({ produceLatencyMs }) => produceLatencyMs[percentile])),
    ])),
    consumeRecordsPerSecond: median(results.map(({ consumeRecordsPerSecond }) => consumeRecordsPerSecond)),
    postInitialPollRecordsPerSecond: median(results
      .map(({ postInitialPollRecordsPerSecond }) => postInitialPollRecordsPerSecond)
      .filter((rate) => rate !== null)),
  },
}, null, 2)}\n`);
