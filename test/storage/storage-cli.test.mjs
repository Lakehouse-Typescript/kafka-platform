import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const execute = promisify(execFile);
const cli = fileURLToPath(new URL('../../dist/bin/kafka-storage.js', import.meta.url));
const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const directoryId = 'AgICAgICAgICAgICAgICAg';

async function run(args) {
  try {
    const result = await execute(process.execPath, [cli, ...args]);
    return { code: 0, ...result };
  } catch (error) {
    if (typeof error.code !== 'number') {throw error;}
    return { code: error.code, stdout: error.stdout, stderr: error.stderr };
  }
}

test('storage CLI accepts a cluster ID that starts with a dash', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-dash-id-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const id = Buffer.alloc(16, 0xf8).toString('base64url');
  assert.ok(id.startsWith('-'));
  for (const [index, option] of [
    ['--cluster-id', id], ['-t', id], [`--cluster-id=${id}`],
  ].entries()) {
    const directory = join(root, String(index));
    const result = await run(['format', ...option, '--log-dir', directory]);
    assert.equal(result.code, 0, result.stderr);
    assert.ok((await readFile(join(directory, 'meta.properties'), 'utf8')).includes(`cluster.id=${id}`));
  }
});

test('storage CLI reports versions, feature dependencies and command errors', async () => {
  assert.match((await run([])).stdout, /Usage: kafka-storage/u);
  assert.match((await run(['--help'])).stdout, /initial-controllers/u);
  assert.match((await run(['random-uuid'])).stdout, /^[A-Za-z0-9_-]{22}\n$/u);
  assert.match((await run(['version-mapping', '-r', '4.4'])).stdout, /metadata\.version=33/u);
  const dependencies = await run(['feature-dependencies', '-f', 'metadata.version=27',
    '-f', 'kraft.version=1', '-f', 'eligible.leader.replicas.version=1']);
  assert.equal(dependencies.code, 0);
  assert.match(dependencies.stdout, /metadata\.version=27 .*no dependencies/u);
  assert.match(dependencies.stdout, /eligible\.leader\.replicas\.version=1 requires:\n metadata\.version=23/u);
  const cases = [
    [['unknown'], /not supported/u], [['info', 'extra'], /one command/u], [['info'], /requires --config/u],
    [['format'], /requires --cluster-id/u], [['feature-dependencies'], /requires at least one/u],
    [['feature-dependencies', '-f', 'invalid'], /Invalid feature format/u],
    [['feature-dependencies', '-f', 'x=no'], /Invalid feature level/u],
    [['feature-dependencies', '-f', 'x=999999'], /Invalid feature level/u],
    [['feature-dependencies', '-f', 'missing=1'], /Unknown feature/u],
  ];
  for (const [args, message] of cases) {
    const result = await run(args);
    assert.equal(result.code, 1, args.join(' '));
    assert.match(result.stderr, message);
  }
});

test('storage CLI formats quorum layouts and validates their configuration', { timeout: 90_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const format = (name, args = []) => run(['format', '-t', clusterId, '--log-dir', join(root, name), ...args]);
  const config = async (name, properties) => {
    const path = join(root, `${name}.properties`);
    await writeFile(path, properties);
    return path;
  };
  const controller = await config('controller', 'process.roles=controller\nnode.id=1\n' +
    'controller.listener.names=CONTROLLER\nlisteners=CONTROLLER://[::1]:9093\n' +
    'controller.quorum.bootstrap.servers=[::1]:9093\nlog.dirs=' + join(root, 'configured') + '\n');
  for (const [name, args] of [
    ['standalone', ['--standalone', '--controller-host', 'localhost', '--controller-port', '9093']],
    ['initial', ['--initial-controllers', `1@[::1]:9093:${directoryId}`]],
    ['voter', ['--controller-voter', `1,${directoryId},localhost,9093`]],
    ['empty', ['--no-initial-controllers', '--feature', 'metadata.version=33']],
    ['configured', ['--config', controller, '--standalone']],
  ]) {
    const result = await format(name, args);
    assert.equal(result.code, 0, `${name} ${result.stderr}`);
    assert.match(result.stdout, /Kafka storage format completed/u);
  }
  const info = await run(['info', '--config', controller]);
  assert.equal(info.code, 0, info.stderr);
  assert.match(info.stdout, /Found log directory/u);
  const missing = await config('missing', 'process.roles=controller\nlog.dirs=' + join(root, 'missing') + '\n');
  const missingInfo = await run(['info', '--config', missing]);
  assert.equal(missingInfo.code, 1, missingInfo.stderr);
  assert.match(missingInfo.stdout, /Found problem:[\s\S]*does not exist/u);
  const broker = await config('broker', 'process.roles=broker\nlog.dirs=' + join(root, 'broker') + '\n');
  const staticConfig = await config('static', 'process.roles=controller\ncontroller.quorum.voters=1@localhost:9093\n' +
    'log.dirs=' + join(root, 'static') + '\n');
  const badListener = await config('listener', 'process.roles=controller\nlisteners=CONTROLLER://[::1\n' +
    'log.dirs=' + join(root, 'listener') + '\n');
  const cases = [
    [['--standalone', '--no-initial-controllers'], /Choose only one/u],
    [['--initial-controllers', ''], /at least one voter/u],
    [['--initial-controllers', 'bad'], /id@host:port:directory/u],
    [['--initial-controllers', `1@[::1:${directoryId}`], /id@host:port:directory/u],
    [['--initial-controllers', `1@localhost:bad:${directoryId}`], /must be an integer/u],
    [['--controller-voter', 'bad'], /nodeId,directoryId,host,port/u],
    [['--controller-port', 'bad'], /must be an integer/u],
    [['--node-id', '9007199254740992'], /must be an integer/u],
    [['--feature', 'metadata.version=33', '--release-version', '4.4'], /Choose either/u],
    [['--feature', 'metadata.version=33', '--feature', 'metadata.version=33'], /only once/u],
    [['--config', missing], /dynamic controller configuration requires/u],
    [['--config', broker], /broker-only process requires/u],
    [['--config', staticConfig, '--standalone'], /cannot combine/u],
    [['--config', badListener, '--standalone'], /invalid controller listener/u],
  ];
  for (const [args, message] of cases) {
    const result = await format('invalid', args);
    assert.equal(result.code, 1, args.join(' '));
    assert.match(result.stderr, message);
  }
});

test('storage CLI resolves broker-only quorum configuration and reports conflicting settings', { timeout: 90_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-storage-quorum-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  async function configuration(name, properties) {
    const path = join(root, `${name}.properties`);
    await writeFile(path, `${properties}\nlog.dirs=${join(root, name)}\n`);
    return path;
  }
  const staticBroker = await configuration('static-broker',
    'process.roles=broker\nnode.id=2\ncontroller.listener.names=CONTROLLER\n' +
    'controller.quorum.voters=1@localhost:9093');
  const formatted = await run(['format', '--cluster-id', clusterId, '--config', staticBroker]);
  assert.equal(formatted.code, 0, formatted.stderr);
  assert.match(formatted.stdout, /Kafka storage format completed/u);
  const info = await run(['info', '--config', staticBroker]);
  assert.equal(info.code, 0, info.stderr);
  assert.match(info.stdout, /controller.endpoint.host=localhost/u);

  const configs = [
    ['missing-roles', 'node.id=1', [], /requires KRaft process.roles/u],
    ['invalid-roles', 'process.roles=controller,controller', [], /process.roles must contain/u],
    ['conflicting-quorum', 'process.roles=controller\ncontroller.quorum.voters=1@localhost:9093\n' +
      'controller.quorum.bootstrap.servers=localhost:9093', [], /Use either controller.quorum.voters/u],
    ['no-bootstrap', 'process.roles=controller', ['--no-initial-controllers'], /requires controller.quorum.bootstrap.servers/u],
    ['broker-standalone', 'process.roles=broker\ncontroller.quorum.bootstrap.servers=localhost:9093',
      ['--standalone'], /--standalone requires a controller/u],
    ['bad-listener', 'process.roles=controller\nlisteners=CONTROLLER://localhost',
      ['--standalone'], /invalid controller listener/u],
  ];
  for (const [name, properties, args, expected] of configs) {
    const config = await configuration(name, properties);
    const result = await run(['format', '--cluster-id', clusterId, '--config', config, ...args]);
    assert.equal(result.code, 1, `${name}: ${result.stderr}`);
    assert.match(result.stderr, expected);
  }
  for (const [args, expected] of [
    [['--controller-voter', `1,${directoryId},,9093`], /nodeId,directoryId,host,port/u],
    [['--initial-controllers', `1@localhost:${directoryId}`], /id@host:port:directory/u],
    [['--initial-controllers', `1@localhost::${directoryId}`], /id@host:port:directory/u],
  ]) {
    const result = await run(['format', '--cluster-id', clusterId, '--log-dir', join(root, 'unused'), ...args]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, expected);
  }
  const emptyDirectory = await run(['format', '--cluster-id', clusterId, '--log-dir', '']);
  assert.equal(emptyDirectory.code, 1);
  assert.match(emptyDirectory.stderr, /requires at least one --log-dir/u);
});
