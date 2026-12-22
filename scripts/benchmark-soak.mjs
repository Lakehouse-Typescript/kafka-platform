import { rm } from 'node:fs/promises';
import { performance } from 'node:perf_hooks';
import { randomUUID } from 'node:crypto';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { startBenchmarkBroker } from './benchmark-broker.mjs';

const defaults = {
  'duration-ms': 600_000,
  'records-per-cycle': 1_000,
  partitions: 4,
  'value-bytes': 100,
  'sample-interval-ms': 30_000,
  'cycle-delay-ms': 1_000,
};

const argumentsList = process.argv.slice(2);
if (argumentsList.includes('--help')) {
  process.stdout.write([
    'Usage: npm run benchmark:soak -- [options]',
    '',
    'Options:',
    '  --duration-ms=N          Soak duration (default: 600000, max: 86400000)',
    '  --records-per-cycle=N    Records per production cycle (default: 1000)',
    '  --partitions=N           Topic partitions (default: 4)',
    '  --value-bytes=N          Value size in bytes (default: 100)',
    '  --sample-interval-ms=N   Memory sample interval (default: 30000)',
    '  --cycle-delay-ms=N       Delay between cycles (default: 1000)',
    '',
  ].join('\n'));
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
  durationMs: integerOption('duration-ms', 1_000, 86_400_000),
  recordsPerCycle: integerOption('records-per-cycle', 1, 100_000),
  partitions: integerOption('partitions', 1, 1_000),
  valueBytes: integerOption('value-bytes', 1, 1_048_576),
  sampleIntervalMs: integerOption('sample-interval-ms', 1_000, 3_600_000),
  cycleDelayMs: integerOption('cycle-delay-ms', 0, 60_000),
};
const topicRetentionMs = 60_000;
const topicSegmentBytes = 1_048_576;
const topicSegmentMs = 10_000;
if (options.recordsPerCycle * options.valueBytes > 90 * 1024 * 1024) {
  throw new Error('A production cycle payload must not exceed 90 MiB.');
}

const { root, broker, address } = await startBenchmarkBroker({
  logRetentionCheckIntervalMs: 1_000,
  prefix: 'kafka-platform-soak-',
});
const bootstrap = `${address.host}:${address.port}`;
const id = randomUUID().replaceAll('-', '');
const topic = `soak-${id}`;
const producer = new KafkaClient({
  brokers: [bootstrap],
  clientId: `soak-producer-${id}`,
  requestTimeoutMs: 60_000,
  deliveryTimeoutMs: 180_000,
  batchSizeBytes: Math.max(16_384, options.recordsPerCycle * options.valueBytes),
});
const consumerClient = new KafkaClient({
  brokers: [bootstrap],
  clientId: `soak-consumer-${id}`,
  requestTimeoutMs: 60_000,
});
let consumer;

function memorySample(elapsedMs) {
  const memory = process.memoryUsage();
  const topicLogs = broker.logManager?.getTopic(topic) ?? [];
  return {
    elapsedMs: Math.round(elapsedMs),
    rssBytes: memory.rss,
    heapUsedBytes: memory.heapUsed,
    heapTotalBytes: memory.heapTotal,
    externalBytes: memory.external,
    logStartOffsets: topicLogs.map(({ logStartOffset }) => String(logStartOffset)),
    logEndOffsets: topicLogs.map(({ logEndOffset }) => String(logEndOffset)),
  };
}

try {
  const created = await producer.createTopics({
    topics: [{
      name: topic,
      numPartitions: options.partitions,
      replicationFactor: 1,
      configs: [
        { name: 'cleanup.policy', value: 'delete' },
        { name: 'retention.ms', value: String(topicRetentionMs) },
        { name: 'segment.bytes', value: String(topicSegmentBytes) },
        { name: 'segment.ms', value: String(topicSegmentMs) },
      ],
    }],
    timeoutMs: 30_000,
  });
  if (created.topics[0]?.errorCode !== 0) {
    throw new Error(`Could not create soak topic: ${created.topics[0]?.errorCode ?? 'missing result'}`);
  }
  const configNames = ['cleanup.policy', 'retention.ms', 'segment.bytes', 'segment.ms'];
  const described = await producer.describeConfigs({
    resources: [{ resourceType: 2, resourceName: topic, configurationKeys: configNames }],
  });
  const topicConfig = new Map(described.results[0]?.configs.map(({ name, value }) => [name, value]) ?? []);
  const expectedTopicConfig = new Map([
    ['cleanup.policy', 'delete'],
    ['retention.ms', String(topicRetentionMs)],
    ['segment.bytes', String(topicSegmentBytes)],
    ['segment.ms', String(topicSegmentMs)],
  ]);
  if (described.results[0]?.errorCode !== 0 ||
    [...expectedTopicConfig].some(([name, value]) => topicConfig.get(name) !== value)) {
    throw new Error(`Soak topic has an unexpected retention profile: ${JSON.stringify(Object.fromEntries(topicConfig))}`);
  }

  consumer = consumerClient.consumer({
    groupId: `soak-group-${id}`,
    autoOffsetReset: 'earliest',
    fetchMaxWaitMs: 25,
  });
  consumer.subscribe([topic]);

  const payload = Buffer.alloc(options.valueBytes, 0x61);
  const nextOffsets = Array.from({ length: options.partitions }, () => 0n);
  const memorySamples = [];
  const started = performance.now();
  let nextMemorySampleAt = options.sampleIntervalMs;
  let producedRecords = 0;
  let consumedRecords = 0;
  let cycles = 0;
  memorySamples.push(memorySample(0));

  while (performance.now() - started < options.durationMs || cycles === 0) {
    await producer.send({
      topic,
      messages: Array.from({ length: options.recordsPerCycle }, () => ({ value: payload })),
      acks: -1,
      timeoutMs: 60_000,
    });
    producedRecords += options.recordsPerCycle;

    const consumeDeadline = Date.now() + 60_000;
    while (consumedRecords < producedRecords) {
      if (Date.now() >= consumeDeadline) {
        throw new Error(`Consumer received ${consumedRecords} of ${producedRecords} records before the cycle deadline.`);
      }
      const pollSignal = AbortSignal.timeout(10_000);
      let records;
      try {
        records = await consumer.poll({ signal: pollSignal });
      } catch (cause) {
        if (pollSignal.aborted) {
          const topicLogs = broker.logManager?.getTopic(topic) ?? [];
          throw new Error(
            `Consumer poll timed out in cycle ${cycles + 1} after consuming ${consumedRecords} of ${producedRecords} records. ` +
              `Log starts ${topicLogs.map(({ logStartOffset }) => String(logStartOffset)).join(', ')}.`,
            { cause },
          );
        }
        throw cause;
      }
      for (const record of records) {
        if (record.topic !== topic || record.partition < 0 || record.partition >= options.partitions) {
          throw new Error(`Unexpected soak record location: ${record.topic}[${record.partition}].`);
        }
        if (record.value?.byteLength !== options.valueBytes) {
          throw new Error(`Expected a ${options.valueBytes}-byte value at offset ${record.offset}.`);
        }
        if (consumedRecords >= producedRecords) {
          throw new Error(`Consumer delivered more than ${producedRecords} records in cycle ${cycles + 1}.`);
        }
        const expectedOffset = nextOffsets[record.partition];
        if (record.offset !== expectedOffset) {
          throw new Error(`Expected offset ${expectedOffset} in partition ${record.partition}, received ${record.offset}.`);
        }
        nextOffsets[record.partition] += 1n;
        consumedRecords += 1;
      }
    }

    cycles += 1;
    const elapsedMs = performance.now() - started;
    if (elapsedMs >= nextMemorySampleAt || elapsedMs >= options.durationMs) {
      const sample = memorySample(elapsedMs);
      memorySamples.push(sample);
      process.stdout.write(
        `soak ${Math.round(elapsedMs / 1_000)}s · ${consumedRecords} records · ` +
          `RSS ${(sample.rssBytes / 1024 / 1024).toFixed(1)} MiB\n`,
      );
      nextMemorySampleAt = elapsedMs + options.sampleIntervalMs;
    }

    if (elapsedMs < options.durationMs && options.cycleDelayMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, options.cycleDelayMs));
    }
  }

  const finalSample = memorySample(performance.now() - started);
  if (memorySamples.at(-1)?.elapsedMs !== finalSample.elapsedMs) {
    memorySamples.push(finalSample);
  }
  if (consumedRecords !== producedRecords) {
    throw new Error(`Soak ended with ${consumedRecords} of ${producedRecords} records consumed.`);
  }
  const finalLogStarts = broker.logManager?.getTopic(topic)?.map(({ logStartOffset }) => logStartOffset) ?? [];
  if (options.durationMs >= topicRetentionMs * 2 && !finalLogStarts.some((offset) => offset > 0n)) {
    throw new Error(`Topic retention did not advance any start offsets: ${finalLogStarts.map(String).join(', ')}`);
  }
  const peakRssBytes = memorySamples.reduce((peak, { rssBytes }) => Math.max(peak, rssBytes), 0);
  process.stdout.write(`${JSON.stringify({
    status: 'passed',
    environment: {
      node: process.version,
      platform: process.platform,
      architecture: process.arch,
    },
    workload: {
      durationMs: Math.round(performance.now() - started),
      requestedDurationMs: options.durationMs,
      recordsPerCycle: options.recordsPerCycle,
      partitions: options.partitions,
      valueBytes: options.valueBytes,
      cycleDelayMs: options.cycleDelayMs,
      topicRetentionMs,
      topicSegmentBytes,
      topicSegmentMs,
      cycles,
      producedRecords,
      consumedRecords,
    },
    memory: {
      initialRssBytes: memorySamples[0]?.rssBytes,
      peakRssBytes,
      finalRssBytes: finalSample.rssBytes,
      rssChangeBytes: finalSample.rssBytes - (memorySamples[0]?.rssBytes ?? 0),
      samples: memorySamples,
    },
  }, null, 2)}\n`);
} finally {
  await consumer?.close().catch(() => undefined);
  consumerClient.disconnect();
  producer.disconnect();
  await broker.close().catch(() => undefined);
  await rm(root, { recursive: true, force: true });
}
