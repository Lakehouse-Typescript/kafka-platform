import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { access, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';

const repositoryRoot = resolve(fileURLToPath(new URL('..', import.meta.url)));
const packageManifest = JSON.parse(await readFile(join(repositoryRoot, 'package.json'), 'utf8'));
for (const [executable, target] of Object.entries(packageManifest.bin ?? {})) {
  assert.equal(typeof target, 'string', `${executable} should have a bin target`);
  assert.equal(target.startsWith('./'), false, `${executable} should use an npm-safe bin target`);
}
const temporaryDirectory = await mkdtemp(join(tmpdir(), 'kafka-platform-package-'));
const packDirectory = join(temporaryDirectory, 'pack');
const consumerDirectory = join(temporaryDirectory, 'consumer');

function runNpm(arguments_, cwd) {
  try {
    return execFileSync('npm', arguments_, {
      cwd,
      encoding: 'utf8',
      maxBuffer: 10 * 1024 * 1024,
    });
  } catch (cause) {
    if (cause.stdout) {process.stderr.write(cause.stdout);}
    if (cause.stderr) {process.stderr.write(cause.stderr);}
    throw cause;
  }
}

try {
  await Promise.all([
    mkdir(packDirectory),
    mkdir(consumerDirectory),
  ]);
  runNpm(['pack', '--silent', '--pack-destination', packDirectory], repositoryRoot);

  const tarball = (await readdir(packDirectory)).find((entry) => entry.endsWith('.tgz'));
  assert.ok(tarball, 'npm pack should create a package tarball');
  const tarballPath = join(packDirectory, tarball);

  runNpm([
    'install',
    '--silent',
    '--ignore-scripts',
    '--no-audit',
    '--no-fund',
    '--prefix',
    consumerDirectory,
    tarballPath,
  ], consumerDirectory);

  for (const executable of Object.keys(packageManifest.bin ?? {})) {
    await access(join(consumerDirectory, 'node_modules', '.bin', executable));
  }

  const smokeModule = `
import assert from 'node:assert/strict';
import * as api from ${JSON.stringify(packageManifest.name)};
import * as client from ${JSON.stringify(`${packageManifest.name}/client`)};
import * as storage from ${JSON.stringify(`${packageManifest.name}/storage`)};
import * as protocol from ${JSON.stringify(`${packageManifest.name}/protocol`)};
import * as codec from ${JSON.stringify(`${packageManifest.name}/protocol/codec`)};

assert.equal(typeof api.KafkaBrokerServer, 'function');
assert.equal(typeof api.KafkaClient, 'function');
assert.equal(typeof client.KafkaConsumer, 'function');
assert.equal(typeof storage.KafkaLogManager, 'function');
assert.equal(typeof protocol.KafkaDecoder, 'function');
assert.equal(typeof codec.KafkaEncoder, 'function');


`;
  const smokePath = join(consumerDirectory, 'package-smoke.mjs');
  await writeFile(smokePath, smokeModule);
  execFileSync(process.execPath, [smokePath], { cwd: consumerDirectory, stdio: 'inherit' });

  for (const executable of ['kafka-server', 'kafka-storage']) {
    const executablePath = join(consumerDirectory, 'node_modules', '.bin', executable);
    await access(executablePath);
    const output = execFileSync(executablePath, ['--help'], {
      cwd: consumerDirectory,
      encoding: 'utf8',
    });
    assert.match(output, new RegExp(`Usage: ${executable}`, 'u'));
  }
  process.stdout.write(`Installed package ${packageManifest.name}@${packageManifest.version} and verified its public entry points.\n`);
} finally {
  await rm(temporaryDirectory, { recursive: true, force: true });
}
