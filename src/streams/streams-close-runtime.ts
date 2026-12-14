import type { KafkaClient } from '../client/kafka-client.js';
import type { KafkaClientOptions } from '../client/kafka-client-shared.js';
import type { KafkaConsumerGroupMembershipOperation } from '../client/kafka-consumer.js';
import { emitKafkaLog } from '../observability.js';
import type { KafkaStreamsGlobalStoreRuntime } from './streams-global-store-runtime.js';
import type { KafkaStreamsGroupMembership } from './streams-group-runtime.js';
import type { KafkaStreamsProcessorRuntime } from './streams-processor-runtime.js';
import { disconnectKafkaStreamsClients } from './streams-client-runtime.js';
import { releaseKafkaStreamsStateDirectory } from './streams-state-directory-runtime.js';

type KafkaStreamsConsumer = ReturnType<KafkaClient['consumer']>;

export async function closeKafkaStreamsResources(options: {
  readonly processorRuntime: KafkaStreamsProcessorRuntime;
  readonly globalStoreRuntime: KafkaStreamsGlobalStoreRuntime;
  readonly stateRestoreConsumer: KafkaStreamsConsumer | undefined;
  readonly controlConsumer: KafkaStreamsConsumer;
  readonly groupProtocol: 'classic' | 'streams';
  readonly closeMembershipOperation: KafkaConsumerGroupMembershipOperation;
  readonly groupMembership: KafkaStreamsGroupMembership | undefined;
  readonly consumers: readonly KafkaStreamsConsumer[];
  readonly transactionClients: ReadonlyMap<number, { readonly client: KafkaClient }>;
  readonly workerClients: readonly KafkaClient[];
  readonly producerClients: readonly KafkaClient[];
  readonly globalStoreClients: ReadonlyMap<string, KafkaClient>;
  readonly stateRestoreClient: KafkaClient | undefined;
  readonly client: KafkaClient;
  readonly clientOptions: KafkaClientOptions;
  readonly stateDirectory: string;
  readonly applicationId: string;
  readonly stateDirectoryClaimToken: symbol;
}): Promise<void> {
  let failed = false;
  let failure: unknown;
  const recordFailure = (cause: unknown): void => {
    if (!failed) {
      failed = true;
      failure = cause;
    }
  };

  try {
    await options.processorRuntime.close();
  } catch (cause) {
    recordFailure(cause);
  }
  try {
    await options.globalStoreRuntime.close();
  } catch (cause) {
    recordFailure(cause);
  }
  if (options.stateRestoreConsumer !== undefined) {
    try {
      await options.stateRestoreConsumer.close();
    } catch (cause) {
      recordFailure(cause);
    }
  }
  const consumerCloseOperation = options.groupProtocol === 'classic' &&
    options.closeMembershipOperation === 'DEFAULT'
    ? 'REMAIN_IN_GROUP'
    : options.closeMembershipOperation;
  try {
    await options.groupMembership?.leave(options.closeMembershipOperation);
  } catch (cause) {
    emitKafkaLog(options.clientOptions.onLog, {
      level: 'warn',
      component: 'client',
      loggerName: 'KafkaStreams',
      message: 'Kafka Streams could not leave its group during shutdown',
      cause,
    });
  }
  try {
    await options.controlConsumer.close({ groupMembershipOperation: consumerCloseOperation });
  } catch (cause) {
    recordFailure(cause);
  }
  for (const consumer of options.consumers) {
    try {
      await consumer.close({ groupMembershipOperation: consumerCloseOperation });
    } catch (cause) {
      recordFailure(cause);
    }
  }
  await disconnectKafkaStreamsClients([
    ...[...options.transactionClients.values()].map(({ client }) => client),
    ...options.workerClients,
    ...options.producerClients,
    ...options.globalStoreClients.values(),
    ...(options.stateRestoreClient === undefined ? [] : [options.stateRestoreClient]),
    options.client,
  ], recordFailure);
  releaseKafkaStreamsStateDirectory(options.stateDirectory, options.applicationId, options.stateDirectoryClaimToken);
  if (failed) {
    throw failure;
  }
}
