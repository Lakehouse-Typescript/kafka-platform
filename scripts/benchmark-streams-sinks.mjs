import { performance } from 'node:perf_hooks';
import { serializeKafkaStreamsBranchSink } from '../dist/streams/streams-sink-runtime.js';

const defaults = { records: 100_000, runs: 3, destinations: 2 };
const limits = { records: 1_000_000, runs: 20, destinations: 1_000 };
const options = { ...defaults };

for (const argument of process.argv.slice(2)) {
  if (argument === '--help') {
    process.stdout.write('Usage: npm run benchmark:streams-sinks -- [--records=N] [--runs=N] [--destinations=N]\n');
    process.exit(0);
  }
  const match = /^--(records|runs|destinations)=(\d+)$/u.exec(argument);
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

const serde = { serialize: (value) => value === null ? null : Buffer.from(String(value)) };
const records = Array.from({ length: options.records }, (_, index) => ({
  key: index, value: index, timestamp: 1n, headers: [],
}));
const runtime = {
  repartitionTopics: [],
  repartitionPartitionCounts: new Map(),
  physicalTopicName: (topic) => topic,
  isInternalTopic: () => false,
};

async function measure(mode, batch) {
  let partitionCountLookups = 0;
  const branch = {
    sinkTopic: mode === 'fixed' ? 'sink-0' : null,
    ...(mode === 'dynamic' ? { sinkTopicExtractor: ({ key }) => `sink-${key % options.destinations}` } : {}),
    sinkKeySerde: serde,
    sinkValueSerde: serde,
    sinkPartitioner: (_topic, key) => [key % 8],
  };
  const start = performance.now();
  const output = await serializeKafkaStreamsBranchSink(branch, batch, null, {
    ...runtime,
    partitionCountForTopic: async () => { partitionCountLookups += 1; return 8; },
  });
  const elapsedMs = performance.now() - start;
  const outputRecords = output.reduce((count, sink) => count + sink.messages.length, 0);
  if (outputRecords !== batch.length) {
    throw new Error(`Expected ${batch.length} records, received ${outputRecords}.`);
  }
  return { elapsedMs, partitionCountLookups };
}

const results = {};
for (const mode of ['fixed', 'dynamic']) {
  await measure(mode, records.slice(0, 1_000));
  const runs = [];
  for (let run = 0; run < options.runs; run += 1) {
    runs.push(await measure(mode, records));
  }
  const times = runs.map(({ elapsedMs }) => elapsedMs).sort((left, right) => left - right);
  const middle = Math.floor(times.length / 2);
  const medianMs = times.length % 2 === 0 ? (times[middle - 1] + times[middle]) / 2 : times[middle];
  results[mode] = {
    medianMs: Number(medianMs.toFixed(2)),
    recordsPerSecond: Math.round(options.records * 1_000 / medianMs),
    partitionCountLookups: runs.map((run) => run.partitionCountLookups),
  };
}
process.stdout.write(`${JSON.stringify({ node: process.version, ...options, results }, null, 2)}\n`);
