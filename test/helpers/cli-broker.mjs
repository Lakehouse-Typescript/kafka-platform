import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { KafkaBrokerServer } from '../../dist/broker/server.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';

export async function run(command, args, input = '') {
  const path = fileURLToPath(new URL(`../../dist/bin/${command}.js`, import.meta.url));
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path, ...args], { stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.stdin.on('error', (error) => {if (error.code !== 'EPIPE') {reject(error);}});
    child.stdin.end(input);
    const timeout = setTimeout(() => child.kill('SIGKILL'), 60_000);
    child.once('error', (error) => {clearTimeout(timeout); reject(error);});
    child.once('close', (code, signal) => {
      clearTimeout(timeout);
      if (signal) {reject(new Error(`${command} stopped with ${signal}: ${stderr}`));}
      else {resolve({ code, stdout, stderr });}
    });
  });
}

async function reservePort() {
  const server = createServer();
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return port;
}

export async function startBroker(t, options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-cli-integration-'));
  let broker;
  t.after(async () => {
    try {await broker?.close();}
    finally {await rm(root, { recursive: true, force: true });}
  });
  for (let attempt = 0; attempt < 5; attempt += 1) {
    const logDirectory = join(root, attempt === 0 ? 'store' : `store-retry-${attempt}`);
    await formatKafkaStorage({
      logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await reservePort() },
    });
    broker = new KafkaBrokerServer({
      host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: 0, logDirectory,
      controlledShutdownEnable: false, groupInitialRebalanceDelayMs: 0,
      ...options,
    });
    try {
      const address = await broker.start();
      return `${address.host}:${address.port}`;
    } catch (cause) {
      await broker.close().catch(() => undefined);
      broker = undefined;
      if (cause?.code !== 'EADDRINUSE' || attempt === 4) {throw cause;}
    }
  }
  throw new Error('Kafka CLI test broker failed to reserve a controller port');
}

