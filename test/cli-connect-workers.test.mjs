import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { chmod, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const modes = ['distributed', 'standalone', 'mirror-maker'];

function runWorker(mode, args, home, signalOnReady, timeoutAfterReadyMs) {
  const cli = fileURLToPath(new URL(`../dist/bin/connect-${mode}.js`, import.meta.url));
  return new Promise((resolve, reject) => {
    const env = { ...process.env };
    if (home === undefined) { delete env.KAFKA_CONNECT_HOME; }
    else { env.KAFKA_CONNECT_HOME = home; }
    const detached = process.platform !== 'win32';
    const child = spawn(process.execPath, [cli, ...args], { detached, env, stdio: ['ignore', 'pipe', 'pipe'] });
    const terminate = () => {
      if (detached && child.pid !== undefined) {
        try {process.kill(-child.pid, 'SIGKILL');}
        catch (cause) {if (cause.code !== 'ESRCH') {child.kill('SIGKILL');}}
      } else {
        child.kill('SIGKILL');
      }
    };
    let deadline = setTimeout(terminate, 60_000);
    deadline.unref();
    let stdout = '';
    let stderr = '';
    let signalled = false;
    child.stdout.setEncoding('utf8').on('data', (chunk) => {
      stdout += chunk;
      if (signalOnReady && !signalled && stdout.includes('ready\n')) {
        signalled = true;
        child.kill(signalOnReady);
        if (timeoutAfterReadyMs !== undefined) {
          clearTimeout(deadline);
          deadline = setTimeout(terminate, timeoutAfterReadyMs);
          deadline.unref();
        }
      }
    });
    child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
    child.once('error', (cause) => {
      clearTimeout(deadline);
      reject(cause);
    });
    child.once('close', (code, signal) => {
      clearTimeout(deadline);
      resolve({ code, signal, stdout, stderr, signalled });
    });
  });
}

test('Connect worker commands show help and report missing distribution settings', async () => {
  for (const mode of modes) {
    for (const args of [[], ['--help'], ['-h']]) {
      const result = await runWorker(mode, args);
      assert.equal(result.code, 0, result.stderr);
      assert.match(result.stdout, new RegExp(`Usage: connect-${mode} <worker-config>`, 'u'));
    }
    const missingHome = await runWorker(mode, ['worker.properties']);
    assert.equal(missingHome.code, 1);
    assert.match(missingHome.stderr, /Set KAFKA_CONNECT_HOME/u);
  }
});

test('Connect worker commands propagate launcher outcomes and signals', {
  skip: process.platform === 'win32',
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'connect-cli-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(join(root, 'bin'));
  const config = join(root, 'worker.properties');
  await writeFile(config, 'group.id=example\n');
  const launcher = join(root, 'bin', 'connect-distributed.sh');
  async function setLauncher(contents) {
    await writeFile(launcher, `#!/bin/sh\n${contents}\n`);
    await chmod(launcher, 0o755);
  }

  await setLauncher('exit 17');
  assert.equal((await runWorker('distributed', [config], root)).code, 17);
  const missingConfig = await runWorker('distributed', [join(root, 'missing.properties')], root);
  assert.equal(missingConfig.code, 1);
  assert.match(missingConfig.stderr, /not a readable file/u);

  await setLauncher('kill -TERM $$');
  assert.equal((await runWorker('distributed', [config], root)).code, 143);
  await setLauncher('kill -KILL $$');
  assert.equal((await runWorker('distributed', [config], root)).code, 1);

  await setLauncher("trap 'exit 19' INT\ntrap 'exit 23' TERM\nprintf 'ready\\n'\nwhile :; do sleep 0.1; done");
  for (const [signal, code] of [['SIGINT', 19], ['SIGTERM', 23]]) {
    const result = await runWorker('distributed', [config], root, signal);
    assert.equal(result.signalled, true);
    assert.equal(result.code, code, result.stderr);
  }

  const timedOut = await runWorker('distributed', [config], root, 'SIGSTOP', 100);
  assert.equal(timedOut.signalled, true);
  assert.equal(timedOut.signal, 'SIGKILL');

  await writeFile(launcher, '#!/missing/connect-interpreter\n');
  const failedLaunch = await runWorker('distributed', [config], root);
  assert.equal(failedLaunch.code, 1);
  assert.match(failedLaunch.stderr, /ENOENT/u);
});
