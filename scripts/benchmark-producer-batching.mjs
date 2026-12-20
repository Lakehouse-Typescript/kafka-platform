import { performance } from 'node:perf_hooks';
import { KafkaClient } from '../dist/client/kafka-client.js';

const options = { partitions: 10_000, runs: 5 };
const limits = { partitions: 100_000, runs: 20 };
for (const argument of process.argv.slice(2)) {
  if (argument === '--help') {
    process.stdout.write('Usage: npm run benchmark:producer-batching -- [--partitions=N] [--runs=N]\n');
    process.exit(0);
  }
  const match = /^--(partitions|runs)=(\d+)$/u.exec(argument);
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

async function measure() {
  const client = new KafkaClient({
    brokers: ['localhost:9092'], lingerMs: 60_000, batchSizeBytes: 100_000_000, maxFrameBytes: 100_000_000,
  });
  client.metadataValue = { brokers: [{ nodeId: 1, host: 'localhost', port: 9092 }], topics: [topic] };
  client.topicMetadata = async () => topic;
  client.sendImmediately = async ({ messages }) => [...new Set(messages.map(({ partition }) => partition))]
    .map((partition) => ({ topic: 'events', partition, baseOffset: 0n }));
  let prepared = 0;
  let resolvePrepared;
  let rejectPrepared;
  const ready = new Promise((resolve, reject) => { resolvePrepared = resolve; rejectPrepared = reject; });
  const started = performance.now();
  try {
    const sends = partitions.map(({ partitionIndex }) => {
      const send = client.enqueueBufferedSend(
        { topic: 'events', messages: [{ partition: partitionIndex, value: 'v' }] },
        1_000,
        Date.now() + 60_000,
        () => { if (++prepared === partitions.length) {resolvePrepared();} },
      );
      void send.catch(rejectPrepared);
      return send;
    });
    await ready;
    const elapsedMs = performance.now() - started;
    await client.flushPendingBufferedProduceBatch();
    await Promise.all(sends);
    return elapsedMs;
  } finally {
    client.disconnect();
  }
}

await measure();
const times = [];
for (let run = 0; run < options.runs; run += 1) {
  times.push(await measure());
}
times.sort((left, right) => left - right);
const middle = Math.floor(times.length / 2);
const medianMs = times.length % 2 === 0 ? (times[middle - 1] + times[middle]) / 2 : times[middle];
process.stdout.write(`${JSON.stringify({ node: process.version, ...options, medianMs: Number(medianMs.toFixed(2)) }, null, 2)}\n`);
