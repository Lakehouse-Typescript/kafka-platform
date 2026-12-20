import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = new URL('./helpers/reassignment-cli-fixture.mjs', import.meta.url).href;
const command = fileURLToPath(new URL('../dist/bin/kafka-reassign-partitions.js', import.meta.url));
const connection = ['--bootstrap-server', 'localhost:9092'];

function run(args, { scenario = '', calls = '' } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, command, ...args], {
      env: { ...process.env, KAFKA_REASSIGNMENT_SCENARIO: scenario, KAFKA_REASSIGNMENT_CALLS: calls },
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
      if (signal) {reject(new Error(`Reassignment stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stdout, stderr });}
    });
  });
}

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'reassign-partitions-'));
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

async function writePlan(root, name, partitions) {
  const path = join(root, name);
  await writeFile(path, JSON.stringify({ version: 1, partitions }));
  return path;
}

test('reassignment generation spreads replicas across racks and supports rackless placement', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const topics = join(root, 'topics.json');
  await writeFile(topics, JSON.stringify({ version: 1, topics: [{ topic: 'orders' }, { topic: 'billing' }] }));
  const generate = [...connection, '--generate', '--topics-to-move-json-file', topics, '--broker-list', '4,2,3,1'];
  const result = await run(generate);
  assert.equal(result.code, 0, result.stderr);
  const [current, proposed] = result.stdout.split('\n\n');
  assert.match(current, /^Current partition replica assignment/u);
  const plan = JSON.parse(proposed.slice(proposed.indexOf('\n') + 1));
  assert.equal(plan.version, 1);
  assert.deepEqual(plan.partitions.map(({ topic, partition }) => [topic, partition]),
    [['billing', 0], ['billing', 1], ['orders', 0], ['orders', 1]]);
  for (const { replicas, log_dirs: dirs } of plan.partitions) {
    assert.equal(new Set(replicas).size, 2);
    assert.notEqual(replicas[0] % 2, replicas[1] % 2);
    assert.deepEqual(dirs, ['any', 'any']);
  }
  const rackless = await run([...generate, '--disable-rack-aware'], { scenario: 'rack-missing' });
  assert.equal(rackless.code, 0, rackless.stderr);
  await checkCases([
    [generate, 'rack-missing', 1, /requires rack information/u],
    [[...generate.slice(0, -1), '1,7'], '', 1, /Unknown target broker IDs: 7/u],
    [[...generate.slice(0, -1), '1'], '', 1, /Cannot place replication factor 2/u],
    [[...generate.slice(0, -1), '1,1'], '', 1, /duplicate broker IDs/u],
    [[...generate.slice(0, -1), '1,,2'], '', 1, /comma-separated broker IDs/u],
    [generate, 'missing-topic', 1, /topic orders was not found/u],
    [generate, 'topic-error', 1, /Could not read metadata for topic/u],
    [generate, 'partition-error', 1, /Could not read metadata for .* partition|Could not read metadata for .*-1/u],
  ]);
});

test('reassignment execution sets throttles, moves directories and supports dry runs', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const plan = await writePlan(root, 'plan.json', [
    { topic: 'orders', partition: 0, replicas: [1, 3], log_dirs: ['any', '/target'] },
    { topic: 'orders', partition: 1, replicas: [3, 4], log_dirs: ['any', 'any'] },
  ]);
  const execute = [...connection, '--execute', '--reassignment-json-file', plan];
  const dryCalls = join(root, 'dry');
  const dry = await run([...execute, '--dry-run', '--throttle', '2048'], { calls: dryCalls });
  assert.equal(dry.code, 0, dry.stderr);
  assert.match(dry.stdout, /Dry run finished; no reassignment was submitted/u);
  assert.doesNotMatch(await readFile(dryCalls, 'utf8'), /alter-reassignments|alter-directories|configs/u);

  const calls = join(root, 'execute');
  const result = await run([...execute, '--disallow-replication-factor-change', '--throttle', '2048',
    '--replica-alter-log-dirs-throttle', '4096', '--timeout', '2000'], { calls, scenario: 'directory-delayed' });
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /inter-broker throttle limit was set to 2048/u);
  assert.match(result.stdout, /Started log directory movement for orders-0@3 to \/target/u);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(requests.filter(({ method }) => ['configs', 'alter-reassignments', 'alter-directories'].includes(method))
    .map(({ method }) => method), ['configs', 'configs', 'alter-reassignments', 'alter-directories', 'alter-directories']);
  const configs = requests.find(({ method }) => method === 'configs').request.resources;
  assert.deepEqual(configs[0].configs.map(({ value }) => value), ['0:1,0:2,1:3,1:4', '0:3']);
  const alteration = requests.find(({ method }) => method === 'alter-reassignments').request;
  assert.equal(alteration.allowReplicationFactorChange, false);
  assert.deepEqual(alteration.topics[0].partitions[0].replicas, [1, 3]);

  await checkCases([
    [execute, 'active', 1, /pass --additional/u],
    [[...execute, '--additional', '--throttle', '2048'], 'active', 0, /Successfully started partition reassignments/u],
    [[...execute, '--throttle', '1'], '', 1, /at least 1024/u],
    [[...execute, '--throttle', '9223372036854775808'], '', 1, /signed 64-bit/u],
    [[...execute, '--replica-alter-log-dirs-throttle', 'bad'], '', 1, /non-negative byte rate/u],
    [[...execute, '--timeout=-1'], '', 1, /non-negative number/u],
    [[...execute, '--throttle', '2048'], 'config-error', 1, /Could not set inter-broker throttles/u],
    [execute, 'alter-error', 1, /Partition reassignment failed/u],
    [execute, 'directory-error', 1, /Replica log directory movement failed/u],
    [execute, 'directory-missing', 1, /no response/u],
    [[...execute, '--timeout', '0'], 'directory-unavailable', 1, /Timed out waiting for log directory moves/u],
  ]);
});

test('a directory throttle leaves broker configs alone when the plan has no directory moves', async (t) => {
  const root = await workspace(t);
  const plan = await writePlan(root, 'any.json', [{ topic: 'orders', partition: 0, replicas: [1, 3] }]);
  const calls = join(root, 'calls');
  const result = await run([...connection, '--execute', '--reassignment-json-file', plan,
    '--replica-alter-log-dirs-throttle', '4096'], { calls });
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /No replica log-directory moves need a throttle/u);
  const requests = (await readFile(calls, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.equal(requests.some(({ method }) => ['configs', 'alter-directories'].includes(method)), false);
  assert.ok(requests.some(({ method }) => method === 'alter-reassignments'));
});

test('reassignment listing, verification and cancellation reflect current state', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const plan = await writePlan(root, 'plan.json', [{ topic: 'orders', partition: 0,
    replicas: [1, 3], log_dirs: ['any', '/data/3'] }]);
  const futurePlan = await writePlan(root, 'future.json', [{ topic: 'orders', partition: 0,
    replicas: [1, 3], log_dirs: ['any', '/target'] }]);
  const verify = [...connection, '--verify', '--reassignment-json-file', plan];
  const verifyFuture = [...connection, '--verify', '--reassignment-json-file', futurePlan];
  const cancel = [...connection, '--cancel', '--reassignment-json-file', futurePlan];
  const listed = await run(['--bootstrap-controller', 'localhost:9093', '--list'], { scenario: 'active' });
  assert.equal(listed.code, 0, listed.stderr);
  assert.deepEqual(JSON.parse(listed.stdout).partitions[0].adding_replicas, [3]);

  const calls = join(root, 'verify');
  const complete = await run(verify, { scenario: 'complete', calls });
  assert.equal(complete.code, 0, complete.stderr);
  assert.match(complete.stdout, /partition \[orders,0\] is completed/u);
  assert.match(complete.stdout, /on broker 3 is completed/u);
  assert.match(complete.stdout, /Cleared broker-level throttles/u);
  assert.match(await readFile(calls, 'utf8'), /"operation":1,"value":null/u);
  const kept = join(root, 'preserve');
  assert.equal((await run([...verify, '--preserve-throttles'], { scenario: 'complete', calls: kept })).code, 0);
  assert.doesNotMatch(await readFile(kept, 'utf8'), /configs/u);

  const cancelCalls = join(root, 'cancel');
  const cancelled = await run(cancel, { scenario: 'future', calls: cancelCalls });
  assert.equal(cancelled.code, 0, cancelled.stderr);
  assert.match(cancelled.stdout, /Successfully cancelled partition reassignment/u);
  assert.match(cancelled.stdout, /Started log directory movement for orders-0@3 to \/data\/3/u);
  const mutations = (await readFile(cancelCalls, 'utf8')).trim().split('\n').map(JSON.parse)
    .filter(({ method }) => ['alter-reassignments', 'alter-directories', 'configs'].includes(method));
  assert.deepEqual(mutations.map(({ method }) => method), ['alter-reassignments', 'alter-directories', 'configs']);
  assert.equal(mutations[0].request.topics[0].partitions[0].replicas, null);
  await checkCases([
    [verify, 'active', 0, /partition \[orders,0\] is in progress/u],
    [verifyFuture, 'future', 0, /on broker 3 is in progress/u],
    [verify, 'future-missing', 0, /on broker 3 is in progress/u],
    [verifyFuture, '', 1, /not at the target assignment[\s\S]*not at the target directory/u],
    [[...cancel, '--preserve-throttles'], '', 0, /None of the specified partition reassignments are active/u],
    [cancel, 'alter-error', 0, /None of the specified partition reassignments are active/u],
    [cancel, 'config-error', 1, /Could not clear reassignment throttles/u],
  ]);
});

test('reassignment commands validate action options and plan files', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const file = join(root, 'plan.json');
  const execute = [...connection, '--execute', '--reassignment-json-file', file];
  const invalid = [
    ['{', /invalid JSON/u], ['null', /must be a JSON object/u], ['{"version":2}', /supports version 1/u],
    ['{"partitions":[]}', /non-empty partitions array/u],
    ['{"partitions":[{"topic":"","partition":0,"replicas":[1]}]}', /non-empty topic name/u],
    ['{"partitions":[{"topic":"orders","partition":-1,"replicas":[1]}]}', /non-negative INT32/u],
    ['{"partitions":[{"topic":"orders","partition":0,"replicas":[]}]}', /requires replica broker IDs/u],
    ['{"partitions":[{"topic":"orders","partition":0,"replicas":[1,1]}]}', /repeats a replica broker ID/u],
    ['{"partitions":[{"topic":"orders","partition":0,"replicas":[1],"log_dirs":["relative"]}]}', /one log directory per replica/u],
    ['{"partitions":[{"topic":"orders","partition":0,"replicas":[1]},{"topic":"orders","partition":0,"replicas":[2]}]}', /repeats orders-0/u],
  ];
  for (const [content, message] of invalid) {
    await writeFile(file, content);
    const result = await run(execute);
    assert.equal(result.code, 1, content);
    assert.match(result.stderr, message, content);
  }
  await writePlan(root, 'plan.json', [{ topic: 'orders', partition: 0, replicas: [1, 9, 3] }]);
  await checkCases([
    [execute, '', 1, /unknown broker IDs: 9/u],
    [[...execute, '--disallow-replication-factor-change'], '', 1, /unknown broker IDs/u],
    [['--help'], '', 0, /Usage: kafka-reassign-partitions/u],
    [[], '', 1, /Choose exactly one/u],
    [[...connection, '--list', '--verify'], '', 1, /Choose exactly one/u],
    [[...connection, '--list', '--dry-run'], '', 1, /not valid with --list/u],
    [[...connection, '--generate'], '', 1, /--generate requires/u],
    [[...connection, '--execute'], '', 1, /--execute requires/u],
    [['--list'], '', 1, /requires --bootstrap-server/u],
    [[...connection, '--bootstrap-controller', 'localhost:9093', '--list'], '', 1, /Choose one of --bootstrap-server/u],
    [['--bootstrap-controller', 'localhost:9093', '--execute', '--reassignment-json-file', file], '', 1,
      /--bootstrap-controller supports --list and --cancel/u],
    [[...connection, '--list', 'extra'], '', 1, /does not accept positional arguments/u],
  ]);
  await writePlan(root, 'plan.json', [{ topic: 'orders', partition: 0, replicas: [1, 3, 4] }]);
  await checkCases([[[...execute, '--disallow-replication-factor-change'], '', 1, /Replication factor change/u]]);
});

test('reassignment validates topic requests and partition bounds before mutating brokers', { timeout: 120_000 }, async (t) => {
  const root = await workspace(t);
  const file = join(root, 'topics.json');
  const generate = [...connection, '--generate', '--topics-to-move-json-file', file, '--broker-list', '1,2'];
  const missing = await run(generate);
  assert.equal(missing.code, 1);
  assert.match(missing.stderr, /Could not read JSON file/u);
  for (const [content, message] of [
    ['{"topics":[]}', /non-empty topics array/u],
    ['{"topics":[{"topic":""}]}', /non-empty topic name/u],
    ['{"topics":[{"topic":"orders"},{"topic":"orders"}]}', /duplicate topic names/u],
  ]) {
    await writeFile(file, content);
    const result = await run(generate);
    assert.equal(result.code, 1, content);
    assert.match(result.stderr, message);
  }
  await writeFile(file, '{"topics":[{"topic":"orders"}]}');
  for (const [brokers, message] of [
    ['1,', /comma-separated broker IDs/u],
    ['0x1,2', /comma-separated non-negative broker IDs/u],
    ['1,1', /duplicate broker IDs/u],
  ]) {
    const result = await run([...generate.slice(0, -1), brokers]);
    assert.equal(result.code, 1, brokers);
    assert.match(result.stderr, message);
  }

  const calls = join(root, 'calls');
  const execute = [...connection, '--execute', '--reassignment-json-file', file];
  await writePlan(root, 'topics.json', [{ topic: 'orders', partition: 9, replicas: [1, 3] }]);
  const missingPartition = await run(execute, { calls });
  assert.equal(missingPartition.code, 1);
  assert.match(missingPartition.stderr, /partition orders-9 was not found/u);
  await writePlan(root, 'topics.json', [{ topic: 'orders', partition: 0, replicas: [1, 3] }]);
  const noSources = await run([...execute, '--throttle', '2048'], { scenario: 'no-source-replicas', calls });
  assert.equal(noSources.code, 1);
  assert.match(noSources.stderr, /without source replicas/u);
  const timeout = await run([...execute, '--timeout', '2147483648'], { calls });
  assert.equal(timeout.code, 1);
  assert.match(timeout.stderr, /non-negative INT32/u);
  assert.doesNotMatch(await readFile(calls, 'utf8'), /alter-reassignments|alter-directories|configs/u);
});
