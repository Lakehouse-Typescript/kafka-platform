import { performance } from 'node:perf_hooks';
import { KafkaClient } from '../dist/client/kafka-client.js';

const options = { partitions: 1_000, records: 10_000, runs: 3 };
const limits = { partitions: 10_000, records: 1_000_000, runs: 20 };
for (const argument of process.argv.slice(2)) {
  if (argument === '--help') {
    process.stdout.write('Usage: npm run benchmark:producer-routing -- [--partitions=N] [--records=N] [--runs=N]\n');
    process.exit(0);
  }
  const match = /^--(partitions|records|runs)=(\d+)$/u.exec(argument);
  if (!match) {
    throw new Error(`Unknown option ${argument}. Use --help for usage.`);
  }
  const [, name, raw] = match;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1 || value > limits[name]) {
    throw new Error(`--${name} must be an integer from 1 to ${limits[name]}.`);
  }
  options[name] = value;
}

const partitions = Array.from({ length: options.partitions }, (_, partitionIndex) => ({
  partitionIndex, leaderId: 1, errorCode: 0, replicas: [1], inSyncReplicas: [1],
}));
const topic = { name: 'events', errorCode: 0, partitions };
const client = new KafkaClient({ brokers: ['localhost:9092'], metadataRefreshIntervalMs: 0 });
client.metadataValue = { brokers: [{ nodeId: 1, host: 'localhost', port: 9092 }], topics: [topic] };
client.topicMetadata = async () => topic;

async function measure(message, count) {
  const send = { topic: 'events', messages: [message] };
  const started = performance.now();
  for (let index = 0; index < count; index += 1) {
    const { recordsByPartition } = await client.preparePartitionedProduce(send, Date.now() + 60_000);
    if (recordsByPartition.size !== 1) {
      throw new Error('Expected one routed record.');
    }
  }
  return performance.now() - started;
}

const results = {};
try {
  for (const [mode, message] of [
    ['explicit', { partition: options.partitions - 1, value: 'v' }],
    ['keyed', { key: 'key', value: 'v' }],
    ['roundRobin', { value: 'v' }],
  ]) {
    await measure(message, Math.min(1_000, options.records));
    const times = [];
    for (let run = 0; run < options.runs; run += 1) {
      times.push(await measure(message, options.records));
    }
    times.sort((left, right) => left - right);
    const middle = Math.floor(times.length / 2);
    const medianMs = times.length % 2 === 0 ? (times[middle - 1] + times[middle]) / 2 : times[middle];
    results[mode] = { medianMs: Number(medianMs.toFixed(2)), recordsPerSecond: Math.round(options.records * 1_000 / medianMs) };
  }
} finally {
  client.disconnect();
}
process.stdout.write(`${JSON.stringify({ node: process.version, ...options, results }, null, 2)}\n`);
