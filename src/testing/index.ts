import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaClient, type KafkaClientOptions } from '../client/index.js';
import { KafkaBrokerServer, type KafkaBrokerServerAddress, type KafkaBrokerServerOptions } from '../broker/server.js';
import { formatKafkaStorage, generateKafkaUuid } from '../storage/storage-format.js';

export interface KafkaTestBrokerOptions {
  readonly nodeId?: number;
  readonly clusterId?: string;
  readonly brokerOptions?: Omit<KafkaBrokerServerOptions,
    'controllerBindHost' | 'controllerListeners' | 'host' | 'logDirectory' | 'nodeId' | 'port'>;
}

export interface KafkaTestBroker {
  readonly address: KafkaBrokerServerAddress;
  readonly brokers: readonly string[];
  readonly server: KafkaBrokerServer;
  client(options?: Omit<KafkaClientOptions, 'brokers' | 'controllers'>): KafkaClient;
  close(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}

async function reserveControllerPort(): Promise<number> {
  const listener = createServer();
  await new Promise<void>((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolve);
  });
  const address = listener.address();
  if (address === null || typeof address === 'string') {
    await new Promise<void>((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
    throw new Error('Test broker controller did not bind a TCP port');
  }
  await new Promise<void>((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

/** Start a single-node broker with temporary storage and an allocated client port. */
export async function createKafkaTestBroker(options: KafkaTestBrokerOptions = {}): Promise<KafkaTestBroker> {
  const nodeId = options.nodeId ?? 1;
  const clusterId = options.clusterId ?? generateKafkaUuid();
  const dataPath = await mkdtemp(join(tmpdir(), 'kafka-typescript-test-'));
  const logDirectory = join(dataPath, 'log');
  const controllerPort = await reserveControllerPort();
  let server: KafkaBrokerServer | undefined;

  try {
    await formatKafkaStorage({
      logDirectory,
      clusterId,
      nodeId,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
    });
    server = new KafkaBrokerServer({
      ...options.brokerOptions,
      nodeId,
      host: '127.0.0.1',
      port: 0,
      controllerBindHost: '127.0.0.1',
      logDirectory,
    });
    const address = await server.start();
    let closed = false;
    const result: KafkaTestBroker = {
      address,
      brokers: [`${address.host}:${address.port}`],
      server,
      client(clientOptions = {}) {
        return new KafkaClient({ ...clientOptions, brokers: [`${address.host}:${address.port}`] });
      },
      async close() {
        if (closed) {
          return;
        }
        closed = true;
        try {
          await server?.close();
        } finally {
          await rm(dataPath, { recursive: true, force: true });
        }
      },
      async [Symbol.asyncDispose]() {
        await result.close();
      },
    };
    return result;
  } catch (error) {
    await server?.close().catch(() => undefined);
    await rm(dataPath, { recursive: true, force: true });
    throw error;
  }
}
