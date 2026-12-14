import { KafkaProtocolError } from '../errors.js';
import type { KafkaClientOptions } from '../client/kafka-client-shared.js';
import { KafkaClient } from '../client/kafka-client.js';

export type KafkaStreamsClientState = 'created' | 'rebalancing' | 'running' | 'stopping' | 'stopped' | 'failed';
export type KafkaStreamsClientProcessingGuarantee = 'at_least_once' | 'exactly_once_v2';

export interface KafkaStreamsClientInstanceIds {
  readonly adminInstanceId: string | null;
  readonly consumerInstanceIds: ReadonlyMap<string, string>;
  readonly producerInstanceIds: ReadonlyMap<string, string>;
}

export interface KafkaStreamsClientPools {
  readonly client: KafkaClient;
  readonly workerClients: readonly KafkaClient[];
  readonly producerClients: readonly KafkaClient[];
  readonly globalStoreClients: ReadonlyMap<string, KafkaClient>;
  readonly stateRestoreClient: KafkaClient | undefined;
}

export function createKafkaStreamsClientPools(options: {
  readonly clientOptions: KafkaClientOptions;
  readonly streamThreadCount: number;
  readonly processingGuarantee: KafkaStreamsClientProcessingGuarantee;
  readonly globalStoreTopics: readonly string[];
  readonly hasStateStores: boolean;
}): KafkaStreamsClientPools {
  const { clientOptions, streamThreadCount, processingGuarantee } = options;
  const clientId = clientOptions.clientId ?? 'kafka-streams';
  const client = new KafkaClient(clientOptions);
  const workerClients = Array.from({ length: streamThreadCount }, (_, index) =>
    new KafkaClient({ ...clientOptions, clientId: `${clientId}-StreamThread-${index + 1}` }));
  const producerClients = processingGuarantee === 'exactly_once_v2'
    ? []
    : Array.from({ length: streamThreadCount }, (_, index) =>
      new KafkaClient({ ...clientOptions, clientId: `${clientId}-producer-StreamThread-${index + 1}` }));
  const globalStoreClients = new Map([...new Set(options.globalStoreTopics)].map((topic, index) => [
    topic,
    new KafkaClient({ ...clientOptions, clientId: `${clientId}-GlobalThread-${index + 1}` }),
  ]));
  const stateRestoreClient = options.hasStateStores
    ? new KafkaClient({ ...clientOptions, clientId: `${clientId}-StateRestoreThread-1` })
    : undefined;

  return { client, workerClients, producerClients, globalStoreClients, stateRestoreClient };
}

type KafkaStreamsClientTelemetryRequest = readonly [string, Promise<string | null>];

export async function readKafkaStreamsClientInstanceIds(options: {
  readonly state: KafkaStreamsClientState;
  readonly clientId: string;
  readonly timeoutMs: number;
  readonly processingGuarantee: KafkaStreamsClientProcessingGuarantee;
  readonly client: KafkaClient;
  readonly workerClients: readonly KafkaClient[];
  readonly producerClients: readonly KafkaClient[];
  readonly globalStoreClients: ReadonlyMap<string, KafkaClient>;
  readonly stateRestoreClient: KafkaClient | undefined;
  readonly transactionClients: ReadonlyMap<number, { readonly client: KafkaClient }>;
}): Promise<KafkaStreamsClientInstanceIds> {
  const { state, timeoutMs, clientId } = options;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka Streams client instance ID timeout must be a non-negative INT32');
  }
  if (state === 'created') {
    throw new KafkaProtocolError('Kafka Streams must be running before client instance IDs can be retrieved');
  }
  if (state === 'stopping' || state === 'stopped' || state === 'failed') {
    throw new KafkaProtocolError('Kafka Streams client instance IDs are unavailable after shutdown');
  }

  const consumerRequests: KafkaStreamsClientTelemetryRequest[] = options.workerClients.map((workerClient, index) => [
    `${clientId}-StreamThread-${index + 1}-consumer`,
    workerClient.telemetry.clientInstanceId(timeoutMs),
  ]);
  if (options.stateRestoreClient !== undefined) {
    consumerRequests.push([
      `${clientId}-StateRestoreThread-1-restore-consumer`,
      options.stateRestoreClient.telemetry.clientInstanceId(timeoutMs),
    ]);
  }
  for (const [index, client] of [...options.globalStoreClients.values()].entries()) {
    consumerRequests.push([
      `${clientId}-GlobalThread-${index + 1}-global-consumer`,
      client.telemetry.clientInstanceId(timeoutMs),
    ]);
  }

  const producerRequests: KafkaStreamsClientTelemetryRequest[] = options.processingGuarantee === 'exactly_once_v2'
    ? [...options.transactionClients.entries()].map(([index, transaction]) => [
      `${clientId}-StreamThread-${index + 1}-producer`,
      transaction.client.telemetry.clientInstanceId(timeoutMs),
    ])
    : options.producerClients.map((producerClient, index) => [
      `${clientId}-StreamThread-${index + 1}-producer`,
      producerClient.telemetry.clientInstanceId(timeoutMs),
    ]);

  const requests = Promise.all([
    options.client.telemetry.clientInstanceId(timeoutMs),
    Promise.all(consumerRequests.map(async ([key, request]) => [key, await request] as const)),
    Promise.all(producerRequests.map(async ([key, request]) => [key, await request] as const)),
  ]);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new KafkaProtocolError(
      `Kafka Streams client instance ID request timed out after ${timeoutMs} ms`,
    )), timeoutMs);
    timer.unref?.();
  });

  try {
    const [adminInstanceId, consumerIds, producerIds] = await Promise.race([requests, timeout]);
    return Object.freeze({
      adminInstanceId,
      consumerInstanceIds: new Map(consumerIds.filter((entry): entry is readonly [string, string] =>
        entry[1] !== null)),
      producerInstanceIds: new Map(producerIds.filter((entry): entry is readonly [string, string] =>
        entry[1] !== null)),
    });
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

export async function disconnectKafkaStreamsClients(
  clients: Iterable<KafkaClient>,
  onFailure: (cause: unknown) => void,
): Promise<void> {
  for (const client of new Set(clients)) {
    try {
      await client.disconnectAsync();
    } catch (cause) {
      onFailure(cause);
    }
  }
}
