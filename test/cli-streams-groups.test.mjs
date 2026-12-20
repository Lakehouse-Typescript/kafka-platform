import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const command = fileURLToPath(new URL('../dist/bin/kafka-streams-groups.js', import.meta.url));
const fixture = new URL('./helpers/streams-groups-cli-fixture.mjs', import.meta.url).href;
const base = ['--bootstrap-server', 'localhost:9092'];
const group = ['--group', 'app'];

function run(args, { scenario = '', calls = '' } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, command, ...args], {
      env: { ...process.env, KAFKA_STREAMS_GROUPS_SCENARIO: scenario, KAFKA_STREAMS_GROUPS_CALLS: calls },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.once('error', reject);
    child.once('close', (code, signal) => signal
      ? reject(new Error(`Command stopped with ${signal}: ${stderr}`)) : resolve({ code, stdout, stderr }));
  });
}

async function checkCases(cases) {
  let next = 0;
  async function worker() {
    while (next < cases.length) {
      const [args, scenario, code, output] = cases[next++];
      const result = await run(args, { scenario });
      assert.equal(result.code, code, `${args.join(' ')} (${scenario}): ${result.stderr}`);
      assert.match(result.stdout + result.stderr, output);
    }
  }
  await Promise.all(Array.from({ length: 4 }, worker));
}

test('Streams groups rejects positional arguments', async () => {
  const result = await run([...base, '--list', 'unexpected']);
  assert.equal(result.code, 1);
  assert.match(result.stderr, /does not accept positional arguments/u);
});

test('Streams groups CLI validates reset targets and command scope', { timeout: 120_000 }, async () => {
  await checkCases([
    [['--help'], '', 0, /Usage: kafka-streams-groups/u],
    [['--version'], '', 0, /^\d+\.\d+\.\d+/u],
    [[], '', 1, /Choose exactly one Streams group command/u],
    [[...base, '--list', '--describe'], '', 1, /Choose exactly one/u],
    [[...base, '--list', ...group], '', 1, /--list accepts only/u],
    [[...base, '--list', '--state-filter', 'unknown'], '', 1, /--state-filter accepts/u],
    [[...base, '--describe', ...group, '--state', '--members'], '', 1, /mutually exclusive/u],
    [[...base, '--reset-offsets', ...group, '--dry-run'], '', 1, /Choose exactly one offset target/u],
    [[...base, '--reset-offsets', ...group, '--to-earliest', '--dry-run'], '', 1, /requires --all-input-topics/u],
    [[...base, '--reset-offsets', ...group, '--all-input-topics', '--by-duration', 'P1500000D', '--dry-run'], '', 1, /invalid timestamp/u],
    [[...base, '--reset-offsets', ...group, '--all-input-topics', '--to-offset=-1', '--dry-run'], '', 1, /must not be negative/u],
    [[...base, '--delete-offsets', '--all-input-topics'], '', 1, /requires exactly one --group/u],
    [['--list'], '', 1, /requires --bootstrap-server/u],
  ]);
});

test('Streams groups CLI lists, previews, and applies scoped changes', { timeout: 120_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-groups-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const calls = join(root, 'calls');
  const list = await run([...base, '--list', '--state-filter', 'empty,Empty'], { calls });
  assert.equal(list.code, 0, list.stderr);
  assert.match(list.stdout, /GROUP\s+STATE\napp\s+Empty/u);
  const preview = await run([...base, '--reset-offsets', ...group, '--all-input-topics',
    '--shift-by=-10', '--dry-run', '--export'], { calls });
  assert.equal(preview.code, 0, preview.stderr);
  assert.equal(preview.stdout, 'topic,partition,offset\norders,0,2\norders,1,2\n');
  const applied = await run([...base, '--reset-offsets', ...group, '--input-topic', 'orders',
    '--by-duration', 'PT5M', '--execute', '--delete-all-internal-topics'], { calls });
  assert.equal(applied.code, 0, applied.stderr);
  assert.match(applied.stdout, /Updated orders:0[\s\S]*Deleted internal topic app-store-changelog/u);
  const log = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(log.filter(({ method }) => ['alter-offsets', 'delete-topics'].includes(method))
    .map(({ method }) => method), ['alter-offsets', 'delete-topics']);
  assert.deepEqual(log.find(({ method }) => method === 'list-groups').request.statesFilter, ['Empty']);
  const deleted = await run([...base, '--delete-offsets', ...group, '--all-input-topics']);
  assert.equal(deleted.code, 0, deleted.stderr);
  assert.match(deleted.stdout, /Deleted offsets for orders:0[\s\S]*orders:1/u);
  const removed = await run([...base, '--delete', ...group, '--delete-all-internal-topics']);
  assert.equal(removed.code, 0, removed.stderr);
  assert.match(removed.stdout, /Deleted Streams group app[\s\S]*Deleted internal topic app-store-changelog/u);
  await checkCases([
    [[...base, '--describe', '--all-groups', '--state'], '', 0, /app\s+Empty\s+4\s+3/u],
    [[...base, '--describe', '--all-groups'], 'no-groups', 0, /No Streams groups found/u],
    [[...base, '--delete', '--all-groups'], 'no-groups', 0, /No Streams groups found/u],
    [[...base, '--delete', ...group], 'active', 1, /must be EMPTY/u],
    [[...base, '--delete', ...group], 'delete-error', 1, /Unable to delete Streams group/u],
    [[...base, '--delete-offsets', ...group, '--all-input-topics'], 'delete-offsets-error', 1, /Unable to delete offsets/u],
    [[...base, '--reset-offsets', ...group, '--input-topic', 'missing', '--to-current', '--dry-run'], '', 1, /not a source topic/u],
    [[...base, '--reset-offsets', ...group, '--all-input-topics', '--to-current', '--dry-run'], 'no-topology', 1, /no recorded source-topic topology/u],
    [[...base, '--reset-offsets', ...group, '--all-input-topics', '--to-current', '--dry-run'], 'missing-bounds', 1, /Could not load offset bounds/u],
    [[...base, '--reset-offsets', ...group, '--all-input-topics', '--to-current', '--dry-run'], 'empty-partitions', 0, /No Streams group offsets matched/u],
    [[...base, '--reset-offsets', ...group, '--all-input-topics', '--to-current', '--execute'], 'partial-alter', 1, /Unable to update orders:0[\s\S]*no offset result/u],
  ]);
});

test('Streams groups CLI reads offset CSV and reports malformed rows', { timeout: 120_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-groups-csv-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, 'offsets.csv');
  await writeFile(file, '# offsets\ntopic,partition,offset\n"orders",1,99\n');
  const args = [...base, '--reset-offsets', ...group, '--from-file', file, '--dry-run', '--export'];
  const result = await run(args);
  assert.equal(result.code, 0, result.stderr);
  assert.equal(result.stdout, 'topic,partition,offset\norders,1,10\n');
  for (const [content, message] of [
    ['ord"ers,0,1', /quote fields that contain quotes/u],
    ['orders,0,', /expected topic,partition,offset/u],
    ['"orders,0,1', /unclosed quoted field/u],
    ['"orders"x,0,1', /expected a comma/u],
    ['orders,0,1\norders,0,2', /repeats a topic partition/u],
  ]) {
    await writeFile(file, content);
    const invalid = await run(args);
    assert.equal(invalid.code, 1);
    assert.match(invalid.stderr, message);
  }
});

test('Streams groups validates internal topic selections before changing group state', { timeout: 120_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-groups-selection-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const [name, args] of [
    ['reset', ['--reset-offsets', ...group, '--all-input-topics', '--to-current', '--execute']],
    ['delete', ['--delete', ...group]],
  ]) {
    const calls = join(root, name);
    const result = await run([...base, ...args, '--delete-internal-topic', 'unknown'], { calls });
    assert.equal(result.code, 1);
    assert.match(result.stderr, /unknown is not an internal topic/u);
    const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.equal(requests.some(({ method }) => ['alter-offsets', 'delete-groups', 'delete-topics'].includes(method)), false);
  }
});

test('Streams groups deletes internal topics only for successfully deleted groups', { timeout: 120_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-groups-partial-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const [index, selection] of [
    ['--delete-all-internal-topics'],
    ['--delete-internal-topic', 'app2-store-changelog'],
  ].entries()) {
    const calls = join(root, String(index));
    const result = await run([...base, '--delete', '--all-groups', ...selection], { scenario: 'partial-groups', calls });
    assert.equal(result.code, 1);
    assert.match(result.stderr, /Unable to delete Streams group app2/u);
    const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
    const deletedTopics = requests.filter(({ method }) => method === 'delete-topics');
    assert.deepEqual(deletedTopics.map(({ request }) => request.topics),
      index === 0 ? [['app-store-changelog']] : []);
  }
});
