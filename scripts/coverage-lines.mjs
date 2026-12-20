import { spawn, spawnSync } from 'node:child_process';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runWithCoverageRetry } from './coverage-retry.mjs';
import { mappedSourceLines } from './coverage-source-lines.mjs';

const root = fileURLToPath(new URL('..', import.meta.url));
const shardSize = 24;
const workerCount = 2;
const arguments_ = process.argv.slice(2);
const unknownArgument = arguments_.find((argument) => argument !== '--keep' && argument !== '--source' &&
  argument !== '--local-integration' && argument !== '--interop' && argument !== '--librdkafka' &&
  !argument.startsWith('--target='));
if (unknownArgument) {throw new Error(`Unknown coverage option: ${unknownArgument}`);}
const keepReports = arguments_.includes('--keep');
const sourceCoverage = arguments_.includes('--source');
const localIntegration = arguments_.includes('--local-integration');
const interop = arguments_.includes('--interop');
const librdkafka = arguments_.includes('--librdkafka');
if (interop && !process.env.KAFKA_JAVA_CLIENT_LIB_DIR) {
  throw new Error('Set KAFKA_JAVA_CLIENT_LIB_DIR to the Apache Kafka 4.4 libs directory for interoperability coverage.');
}
if (librdkafka && spawnSync('python3', ['-c', 'import confluent_kafka']).status !== 0) {
  throw new Error('Install Python confluent-kafka for librdkafka coverage.');
}
const targetArguments = arguments_.filter((argument) => argument.startsWith('--target='));
if (targetArguments.length > 1 || targetArguments[0] === '--target=') {
  throw new Error('Specify a single coverage target between 0 and 100.');
}
const targetArgument = targetArguments[0];
const target = targetArgument === undefined ? undefined : Number(targetArgument.slice('--target='.length));
if (target !== undefined && (!Number.isFinite(target) || target < 0 || target > 100)) {
  throw new Error('Coverage target must be between 0 and 100.');
}

async function findFiles(directory, suffix) {
  const entries = await readdir(directory, { withFileTypes: true });
  const files = await Promise.all(entries.map(async (entry) => {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) {return findFiles(path, suffix);}
    return entry.isFile() && entry.name.endsWith(suffix) ? [path] : [];
  }));
  return files.flat().sort();
}

function runShard(files, reportPath, logPath, concurrency) {
  return new Promise((resolveRun, rejectRun) => {
    const child = spawn(process.execPath, [
      ...(sourceCoverage ? ['--enable-source-maps'] : []),
      '--test', '--experimental-test-coverage', `--test-concurrency=${concurrency}`,
      ...(sourceCoverage ? [] : ['--test-coverage-include=dist/**/*.js']),
      // Node's default exclusions also match the performance CLI entry points.
      '--test-coverage-exclude=**/node_modules/**',
      '--test-reporter=spec', `--test-reporter-destination=${logPath}`,
      '--test-reporter=lcov', `--test-reporter-destination=${reportPath}`,
      ...files,
    ], {
      cwd: root,
      stdio: ['ignore', 'ignore', 'pipe'],
      ...(sourceCoverage ? { env: {
        ...process.env,
        NODE_OPTIONS: [process.env.NODE_OPTIONS, '--enable-source-maps'].filter(Boolean).join(' '),
      } } : {}),
    });
    let stderr = '';
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr = (stderr + chunk).slice(-8_192);});
    child.once('error', rejectRun);
    child.once('close', (code, signal) => {
      if (code === 0) {resolveRun();}
      else {rejectRun(new Error(`Coverage shard failed (${signal ?? code}). ${stderr}\nSee ${logPath}`));}
    });
  });
}

async function runShardWithCoverageRetry(files, reportPath, logPath) {
  await runWithCoverageRetry(
    (concurrency) => runShard(files, reportPath, logPath, concurrency),
    logPath,
    () => process.stdout.write(`Coverage reporting failed after passing tests. Retrying ${logPath}.\n`),
  );
}

function mergeLcov(text, coverage, expectedFiles, sourceLines) {
  let lines;
  let mappedLines;
  for (const line of text.split('\n')) {
    if (line.startsWith('SF:')) {
      const path = relative(root, resolve(root, line.slice(3))).split(sep).join('/');
      lines = undefined;
      mappedLines = undefined;
      if (expectedFiles.has(path)) {
        lines = coverage.get(path) ?? new Map();
        coverage.set(path, lines);
        mappedLines = sourceLines.get(path);
      }
    } else if (line.startsWith('DA:') && lines) {
      const [number, hits] = line.slice(3).split(',').map(Number);
      if (!mappedLines || mappedLines.has(number)) {
        lines.set(number, (lines.get(number) ?? 0) + hits);
      }
    } else if (line === 'end_of_record') {
      lines = undefined;
    }
  }
}

const tests = await findFiles(join(root, 'test'), '.test.mjs');
const compiledFiles = await findFiles(join(root, 'dist'), '.js');
const shipped = new Set();
const sourceLines = new Map();
if (sourceCoverage) {
  const expectedMaps = new Set(compiledFiles.map((path) => `${path}.map`));
  for (const path of await findFiles(join(root, 'dist'), '.js.map')) {
    if (!expectedMaps.delete(path)) {continue;}
    const map = JSON.parse(await readFile(path, 'utf8'));
    // Type-only modules have no executable source mappings.
    if (!map.mappings) {continue;}
    const mappedLines = mappedSourceLines(map.mappings);
    for (const [index, source] of map.sources.entries()) {
      const name = relative(root, resolve(dirname(path), map.sourceRoot || '', source)).split(sep).join('/');
      const lines = mappedLines.get(index);
      if (name.startsWith('src/') && name.endsWith('.ts') && lines?.size) {
        shipped.add(name);
        const sourceFileLines = sourceLines.get(name) ?? new Set();
        for (const line of lines) {sourceFileLines.add(line);}
        sourceLines.set(name, sourceFileLines);
      }
    }
  }
  if (expectedMaps.size > 0) {throw new Error(`Missing source map for ${[...expectedMaps][0]}`);}
} else {
  for (const path of compiledFiles) {
    shipped.add(relative(root, path).split(sep).join('/'));
  }
}
if (tests.length === 0 || shipped.size === 0) {
  throw new Error('Build the project and make sure the test files are present.');
}

const directory = await mkdtemp(join(tmpdir(), 'kafka-platform-coverage-'));
const shards = Array.from({ length: Math.ceil(tests.length / shardSize) }, (_, index) =>
  tests.slice(index * shardSize, (index + 1) * shardSize));
const integrationTests = localIntegration ? [
  'crash-recovery.integration.mjs',
  'multi-broker.integration.mjs',
  'multi-broker-tiered.integration.mjs',
  'multi-process-recovery.integration.mjs',
].map((file) => join(root, 'test/compat', file)) : [];
if (interop) {
  integrationTests.push(...[
    'kafkajs.integration.mjs',
    'kafka4-broker.integration.mjs',
    'kafka-connect.integration.mjs',
    'java-streams.integration.mjs',
    'confluent-schema-registry.integration.mjs',
  ].map((file) => join(root, 'test/compat', file)));
  if (process.env.KAFKA_TEST_BROKER) {
    integrationTests.push(...['kafka4.integration.mjs', 'typescript-streams.integration.mjs']
      .map((file) => join(root, 'test/compat', file)));
  }
}
if (librdkafka) {
  integrationTests.push(join(root, 'scripts/test-librdkafka-idempotence.mjs'));
}
let nextShard = 0;
let failure;
try {
  await Promise.all(Array.from({ length: Math.min(workerCount, shards.length) }, async () => {
    while (!failure) {
      const index = nextShard++;
      if (index >= shards.length) {return;}
      try {
        await runShardWithCoverageRetry(shards[index], join(directory, `${index}.lcov`), join(directory, `${index}.log`));
        process.stdout.write(`Coverage shard ${index + 1}/${shards.length} passed\n`);
      } catch (cause) {
        failure = cause;
      }
    }
  }));
  if (failure) {throw failure;}

  // Run integration suites one at a time to keep their timing independent of the unit shards.
  for (const [index, test] of integrationTests.entries()) {
    const reportIndex = shards.length + index;
    await runShardWithCoverageRetry([test], join(directory, `${reportIndex}.lcov`), join(directory, `${reportIndex}.log`));
    process.stdout.write(`Integration ${index + 1}/${integrationTests.length} passed\n`);
  }

  const coverage = new Map();
  for (let index = 0; index < shards.length + integrationTests.length; index += 1) {
    mergeLcov(await readFile(join(directory, `${index}.lcov`), 'utf8'), coverage, shipped, sourceLines);
  }
  const missing = [...shipped].filter((path) => !coverage.get(path)?.size);
  if (missing.length) {
    throw new Error(`No line data for ${missing.length} shipped files\n${missing.join('\n')}`);
  }
  let total = 0;
  let covered = 0;
  for (const lines of coverage.values()) {
    total += lines.size;
    covered += [...lines.values()].filter((hits) => hits > 0).length;
  }
  if (keepReports) {
    const records = [...coverage].sort(([left], [right]) => left.localeCompare(right)).map(([file, lines]) => {
      const entries = [...lines].sort(([left], [right]) => left - right);
      const hitCount = entries.filter(([, hits]) => hits > 0).length;
      return ['TN:', `SF:${file}`, ...entries.map(([line, hits]) => `DA:${line},${hits}`),
        `LF:${entries.length}`, `LH:${hitCount}`, 'end_of_record'].join('\n');
    });
    await writeFile(join(directory, 'lines.lcov'), `${records.join('\n')}\n`);
  }
  const scope = sourceCoverage ? 'TypeScript source' : 'shipped';
  process.stdout.write(`${covered}/${total} lines covered in ${coverage.size} ${scope} files (${(100 * covered / total).toFixed(2)}%)\n`);
  if (target !== undefined) {
    const remaining = Math.max(0, Math.ceil(total * target / 100) - covered);
    process.stdout.write(`Target ${target}%: ${remaining} additional lines needed\n`);
    if (remaining > 0) {process.exitCode = 1;}
  }
  if (!keepReports) {await rm(directory, { recursive: true, force: true });}
} catch (cause) {
  failure = cause;
  process.stderr.write(`${cause instanceof Error ? cause.message : String(cause)}\n`);
  process.exitCode = 1;
}
if (keepReports || failure) {process.stdout.write(`Coverage reports: ${directory}\n`);}
