import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaClient, type KafkaClientOptions } from '../client/index.js';
import { KafkaBrokerServer, type KafkaBrokerServerAddress, type KafkaBrokerServerOptions } from '../broker/server.js';
import {
  registerKafkaProduceFailureHook,
  type KafkaProduceFailureHook,
} from '../broker/produce-failure-hooks.js';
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
  crash(): Promise<void>;
  restart(): Promise<KafkaBrokerServerAddress>;
  close(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}

export type { KafkaProduceFailurePoint, KafkaProduceFailureHook } from '../broker/produce-failure-hooks.js';

/** Install a broker-local hook for deterministic Produce failure tests. */
export function installKafkaProduceFailureHook(
  server: KafkaBrokerServer,
  hook: KafkaProduceFailureHook,
): () => void {
  return registerKafkaProduceFailureHook(server, hook);
}

async function reservePorts(): Promise<readonly [number, number]> {
  const listeners = [createServer(), createServer()];
  try {
    const ports = await Promise.all(listeners.map((listener) => new Promise<number>((resolve, reject) => {
      listener.once('error', reject);
      listener.listen(0, '127.0.0.1', () => {
        const address = listener.address();
        if (address === null || typeof address === 'string') {
          reject(new Error('Test broker did not bind a TCP port'));
          return;
        }
        resolve(address.port);
      });
    })));
    return [ports[0]!, ports[1]!];
  } finally {
    await Promise.all(listeners.map((listener) => new Promise<void>((resolve, reject) => {
      if (!listener.listening) {
        resolve();
        return;
      }
      listener.close((error) => error ? reject(error) : resolve());
    })));
  }
}

/** Start a single-node broker with temporary storage and an allocated client port. */
export async function createKafkaTestBroker(options: KafkaTestBrokerOptions = {}): Promise<KafkaTestBroker> {
  const nodeId = options.nodeId ?? 1;
  const clusterId = options.clusterId ?? generateKafkaUuid();
  const dataPath = await mkdtemp(join(tmpdir(), 'kafka-typescript-test-'));
  const logDirectory = join(dataPath, 'log');
  const [controllerPort, brokerPort] = await reservePorts();
  let server: KafkaBrokerServer | undefined;
  const clients = new Set<KafkaClient>();
  let closeTask: Promise<void> | undefined;
  let lifecycleQueue: Promise<void> = Promise.resolve();

  function runLifecycleTask<Result>(operation: () => Promise<Result>): Promise<Result> {
    const result = lifecycleQueue.then(operation);
    lifecycleQueue = result.then(() => undefined, () => undefined);
    return result;
  }

  function createServer(): KafkaBrokerServer {
    return new KafkaBrokerServer({
      ...options.brokerOptions,
      nodeId,
      host: '127.0.0.1',
      port: brokerPort,
      controllerBindHost: '127.0.0.1',
      logDirectory,
    });
  }

  try {
    await formatKafkaStorage({
      logDirectory,
      clusterId,
      nodeId,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
    });
    server = createServer();
    const address = await server.start();
    const result: KafkaTestBroker = {
      address,
      brokers: [`${address.host}:${address.port}`],
      get server() {
        if (!server) {
          throw new Error('Test broker is stopped');
        }
        return server;
      },
      client(clientOptions = {}) {
        if (closeTask) {
          throw new Error('Test broker is closed');
        }
        const client = new KafkaClient({
          ...clientOptions,
          brokers: [`${address.host}:${address.port}`],
        });
        clients.add(client);
        return client;
      },
      crash() {
        if (closeTask) {
          return Promise.reject(new Error('Test broker is closed'));
        }
        return runLifecycleTask(async () => {
          const stoppedServer = server;
          if (!stoppedServer) {
            return;
          }
          server = undefined;
          await stoppedServer.close();
        });
      },
      restart() {
        if (closeTask) {
          return Promise.reject(new Error('Test broker is closed'));
        }
        return runLifecycleTask(async () => {
          if (server) {
            throw new Error('Test broker is already running');
          }
          const restartedServer = createServer();
          server = restartedServer;
          try {
            const restartedAddress = await restartedServer.start();
            if (restartedAddress.host !== address.host || restartedAddress.port !== address.port) {
              throw new Error('Test broker restart changed its client address');
            }
            return restartedAddress;
          } catch (error) {
            if (server === restartedServer) {
              server = undefined;
            }
            await restartedServer.close().catch(() => undefined);
            throw error;
          }
        });
      },
      async close() {
        if (!closeTask) {
          closeTask = runLifecycleTask(async () => {
            try {
              const closingClients = [...clients];
              clients.clear();
              const results = await Promise.allSettled(
                closingClients.map((client) => client.disconnectAsync()),
              );
              const errors = results.flatMap((result) =>
                result.status === 'rejected' ? [result.reason] : [],
              );
              if (errors.length > 0) {
                throw new AggregateError(
                  errors,
                  'Failed to disconnect Kafka test clients',
                );
              }
            } finally {
              const closingServer = server;
              server = undefined;
              try {
                await closingServer?.close();
              } finally {
                await rm(dataPath, { recursive: true, force: true });
              }
            }
          });
        }
        await closeTask;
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
