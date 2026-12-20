import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/streams-reset-cli-fixture.mjs', import.meta.url).href;
const command = fileURLToPath(new URL('../dist/bin/kafka-streams-application-reset.js', import.meta.url));
const base = ['--application-id', 'app', '--input-topics', 'orders'];

function run(args, { scenario = '', calls = '' } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, command, ...args], {
      env: { ...process.env, KAFKA_STREAMS_RESET_SCENARIO: scenario, KAFKA_STREAMS_RESET_CALLS: calls },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    const timeout = setTimeout(() => child.kill('SIGKILL'), 30_000);
    child.once('error', (error) => {clearTimeout(timeout); reject(error);});
    child.once('close', (code, signal) => {
      clearTimeout(timeout);
      if (signal) {reject(new Error(`Reset stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stdout, stderr });}
    });
  });
}

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'streams-reset-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

async function checkCases(cases) {
  let next = 0;
  async function worker() {
    while (next < cases.length) {
      const [args, scenario, code, output] = cases[next++];
      const result = await run(args, { scenario });
      assert.equal(result.code, code, `${args.join(' ')} (${scenario}): ${result.stderr}`);
      assert.match(result.stdout + result.stderr, output, args.join(' '));
    }
  }
  await Promise.all(Array.from({ length: 4 }, worker));
}

test('Streams application reset rejects positional arguments', async () => {
  for (const args of [[...base, 'unexpected'], ['unexpected', ...base]]) {
    const result = await run(args);
    assert.equal(result.code, 1);
    assert.match(result.stderr, /does not accept positional arguments/u);
  }
});

test('Streams application reset previews targets and applies only selected changes', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const calls = join(root, 'calls');
  const preview = await run([...base, '--intermediate-topics', 'bridge', '--to-offset', '99',
    '--internal-topics', 'app-repartition', '--dry-run'], { calls });
  assert.equal(preview.code, 0, preview.stderr);
  assert.match(preview.stdout, /Reset preview for app/u);
  assert.match(preview.stdout, /Reset input\s+orders\s+0\s+5\s+10\s+2\s+10/u);
  assert.match(preview.stdout, /Reset intermediate\s+bridge\s+1\s+-\s+6/u);
  assert.match(preview.stdout, /DELETE-INTERNAL-TOPIC\napp-repartition\nNo Kafka state was changed/u);
  const reads = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.equal(reads.some(({ method }) => ['remove-members', 'alter-offsets', 'delete-topics'].includes(method)), false);
  assert.equal(reads.filter(({ method, request }) => method === 'bounds' && request === 'orders').length, 1);

  const executeCalls = join(root, 'execute');
  const applied = await run([...base, '--shift-by=-10', '--internal-topics', 'app-store-changelog', '--force'],
    { scenario: 'active', calls: executeCalls });
  assert.equal(applied.code, 0, applied.stderr);
  assert.match(applied.stdout, /Will remove 1 active members[\s\S]*Removed 1 active members/u);
  assert.match(applied.stdout, /Reset input\s+orders\s+0\s+5\s+2/u);
  assert.match(applied.stdout, /Reset 1 offsets for group app[\s\S]*Deleted internal topic app-store-changelog/u);
  const mutations = (await readFile(executeCalls, 'utf8')).trim().split('\n').map(JSON.parse)
    .filter(({ method }) => ['remove-members', 'alter-offsets', 'delete-topics'].includes(method));
  assert.deepEqual(mutations.map(({ method }) => method), ['remove-members', 'alter-offsets', 'delete-topics']);
  assert.deepEqual(mutations[0].request.members, [{ memberId: 'member', groupInstanceId: 'instance',
    reason: 'Kafka Streams application reset' }]);
  assert.deepEqual(mutations[1].request.topics[0].partitions.map(({ committedOffset }) => committedOffset), ['2']);
  assert.deepEqual(mutations[2].request.topics, ['app-store-changelog']);

  await checkCases([
    [[...base, '--dry-run'], '', 0, /Reset input\s+orders\s+0\s+5\s+2/u],
    [[...base, '--to-latest', '--dry-run'], '', 0, /orders\s+0\s+5\s+10/u],
    [[...base, '--to-datetime', '2025-01-01T00:00:00Z', '--dry-run'], '', 0, /orders\s+1\s+-\s+6/u],
    [[...base, '--by-duration', 'P1DT2H3M4.5S', '--dry-run'], '', 0, /orders\s+0\s+5\s+7/u],
    [['--application-id', 'app', '--dry-run'], 'no-internal', 0, /No reset actions were selected/u],
    [[...base, '--force', '--dry-run'], 'active', 0, /Would remove 1 active members/u],
  ]);
});

test('Streams application reset reads scoped CSV offsets and validates input', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const file = join(root, 'offsets.csv');
  await writeFile(file, '# offsets\ngroup,topic,partition,offset,metadata\nother,orders,0,1\napp,"orders",1,99,"a""b"\n');
  const result = await run(['--application-id', 'app', '--from-file', file, '--dry-run']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /orders\s+1\s+-\s+6\s+0\s+6/u);
  assert.doesNotMatch(result.stdout, /orders\s+0/u);

  const invalidFiles = [
    ['topic,partition,offset\norders,0,1\norders,0,2', /repeats orders:0/u],
    ['"orders,0,1', /unclosed quoted field/u],
    ['"orders"x,0,1', /expected a comma/u],
    ['ord"ers,0,1', /quote fields/u],
    ['orders,2147483648,1', /Invalid partition/u],
    ['orders,0,-1', /expected topic,partition,offset/u],
    ['orders,0', /expected topic,partition,offset/u],
    ['other,orders,0,1', /contains no rows/u],
    ['app,orders,0,1,a,b', /expected group,topic,partition,offset/u],
    ['orders,2,1', /partition orders:2 is not available/u],
    ['bridge,0,1', /outside --input-topics/u],
  ];
  const cases = [];
  for (const [index, [content, output]] of invalidFiles.entries()) {
    const path = join(root, `invalid-${index}.csv`);
    await writeFile(path, content);
    cases.push([[...base, '--from-file', path, '--dry-run'], '', 1, output]);
  }
  await checkCases(cases);
  await checkCases([
    [['--help'], '', 0, /Usage: kafka-streams-application-reset/u],
    [['--version'], '', 0, /^\d+\.\d+\.\d+/u],
    [[], '', 1, /--application-id is required/u],
    [[...base, '--input-topics', 'orders'], '', 1, /non-empty and unique/u],
    [[...base, '--intermediate-topics', 'orders'], '', 1, /both an input topic/u],
    [[...base, '--to-earliest', '--to-latest'], '', 1, /Choose one input offset target/u],
    [[...base, '--to-offset=-1'], '', 1, /must not be negative/u],
    [[...base, '--shift-by', '9223372036854775808'], '', 1, /outside the supported INT64/u],
    [[...base, '--to-datetime', 'invalid'], '', 1, /valid date and time/u],
    [[...base, '--by-duration', 'PT0S'], '', 1, /positive safe duration/u],
    [[...base, '--by-duration', '1h'], '', 1, /ISO-8601 duration/u],
    [[...base, '--timeout=0'], '', 1, /--timeout must/u],
    [[...base, '--bootstrap-server', 'localhost:9092,'], '', 1, /values must not be empty/u],
    [[...base, '--command-config', 'a', '--config-file', 'b'], '', 1, /Choose either/u],
    [[...base, '--from-file', join(root, 'missing')], '', 1, /could not be read/u],
  ]);
});

test('Streams application reset reports broker errors and preserves mutation order', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const cases = [
    ['missing-topic', /Could not load partitions/u], ['topic-error', /Could not load partitions/u],
    ['partition-error', /Could not load orders partition 1/u], ['fetch-error', /Could not fetch application offsets/u],
    ['fetch-partition-error', /Could not fetch application offset for orders:0/u],
    ['missing-bounds', /Could not load offset bounds/u], ['streams-group', /Streams rebalance protocol/u],
    ['consumer-group', /not a classic Kafka Streams consumer group/u],
    ['other-protocol', /not a classic Kafka Streams consumer group/u],
    ['describe-missing', /Could not describe application group/u], ['describe-error', /Could not describe application group/u],
    ['active', /has active members/u],
  ];
  await checkCases(cases.map(([scenario, message]) => [[...base, '--dry-run'], scenario, 1, message]));
  await checkCases([
    [[...base, '--internal-topics', 'missing', '--dry-run'], '', 1, /not an internal topic/u],
    [[...base, '--intermediate-topics', 'app-repartition', '--dry-run'], '', 1, /cannot also be selected/u],
    [[...base, '--force', '--timeout=1'], 'stuck', 1, /remained active/u],
    [[...base, '--force'], 'removal-error', 1, /Unable to remove members/u],
    [[...base, '--force'], 'member-error', 1, /Unable to remove member/u],
    [[...base, '--force', '--dry-run'], 'no-members', 0, /Reset preview/u],
  ]);
  const calls = join(root, 'partial');
  const partial = await run(base, { scenario: 'partial-offsets', calls });
  assert.equal(partial.code, 1);
  assert.match(partial.stderr, /without a topic name[\s\S]*Unable to reset[\s\S]*unexpected or duplicate[\s\S]*no offset result/u);
  assert.doesNotMatch(await readFile(calls, 'utf8'), /delete-topics/u);
  for (const scenario of ['partial-delete', 'delete-error']) {
    const result = await run(['--application-id', 'app'], { scenario });
    assert.equal(result.code, 1);
    assert.match(result.stderr, /no result for internal topic|Unable to delete internal topic/u);
    assert.match(result.stderr, /One or more internal topics could not be deleted/u);
  }
});

test('Streams reset handles group state changes and quoted CSV fields', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const file = join(root, 'offsets.csv');
  await writeFile(file, 'app,"orders" \t,1,99,\n');
  const fromFile = await run(['--application-id', 'app', '--from-file', file, '--dry-run']);
  assert.equal(fromFile.code, 0, fromFile.stderr);
  assert.match(fromFile.stdout, /orders\s+1\s+-\s+6/u);

  for (const scenario of ['no-group', 'became-empty', 'no-members']) {
    const calls = join(root, scenario);
    const result = await run([...base, '--force'], { scenario, calls });
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, /Reset 2 offsets for group app/u);
    assert.doesNotMatch(await readFile(calls, 'utf8'), /remove-members/u);
  }
});
