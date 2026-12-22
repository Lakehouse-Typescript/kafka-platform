import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaBrokerServer } from '../dist/broker/server.js';
import { formatKafkaStorage, generateKafkaUuid } from '../dist/storage/storage-format.js';
import { controllerTestTls } from '../test/fixtures/controller-tls.mjs';

async function reservePort() {
  const listener = createServer();
  await new Promise((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolve);
  });
  const address = listener.address();
  if (!address || typeof address === 'string') {
    throw new Error('Could not reserve a controller port.');
  }
  await new Promise((resolve, reject) => {
    listener.close((error) => error ? reject(error) : resolve());
  });
  return address.port;
}

export async function startBenchmarkBroker({
  logAppendSyncIntervalMs = 1,
  logRetentionCheckIntervalMs,
  prefix = 'kafka-platform-benchmark-',
} = {}) {
  for (let attempt = 0; attempt < 5; attempt += 1) {
    const root = await mkdtemp(join(tmpdir(), prefix));
    let broker;
    try {
      const logDirectory = join(root, 'store');
      await formatKafkaStorage({
        logDirectory,
        clusterId: generateKafkaUuid(),
        nodeId: 1,
        controllerEndpoint: {
          name: 'CONTROLLER',
          host: '127.0.0.1',
          port: await reservePort(),
        },
      });
      broker = new KafkaBrokerServer({
        nodeId: 1,
        host: '127.0.0.1',
        controllerBindHost: '127.0.0.1',
        port: 0,
        logDirectory,
        logAppendSyncIntervalMs,
        ...(logRetentionCheckIntervalMs !== undefined && { logRetentionCheckIntervalMs }),
        controlledShutdownEnable: false,
        controllerTls: controllerTestTls,
      });
      return { root, broker, address: await broker.start() };
    } catch (cause) {
      await broker?.close().catch(() => undefined);
      await rm(root, { recursive: true, force: true });
      if (cause?.code !== 'EADDRINUSE' || attempt === 4) {
        throw cause;
      }
    }
  }
  throw new Error('Could not start the benchmark broker.');
}
