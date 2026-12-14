import { KafkaProtocolError } from '../errors.js';
import { KafkaClient } from '../client/kafka-client.js';
import type { KafkaClientOptions } from '../client/kafka-client-shared.js';
import type { KafkaConsumerPartition } from '../client/kafka-consumer.js';
import { emitKafkaLog } from '../observability.js';
import type { KafkaStreamsUncaughtExceptionHandler, KafkaStreamsThreadExceptionResponse } from './kafka-streams.js';
import type { KafkaStreamsProcessingControl } from './streams-processing-control.js';
import { disconnectKafkaStreamsClients } from './streams-client-runtime.js';
import { kafkaStreamsSubscriptionPattern } from './streams-pattern.js';

type KafkaStreamsConsumer = ReturnType<KafkaClient['consumer']>;

export interface KafkaStreamsThreadFailureRuntimeOptions {
  readonly applicationId: string;
  readonly clientOptions: KafkaClientOptions;
  readonly groupProtocol: 'classic' | 'streams';
  readonly processingGuarantee: 'at_least_once' | 'exactly_once_v2';
  readonly getStreamThreadCount: () => number;
  readonly sourceTopicPatterns: readonly string[];
  readonly sourceTopics: readonly string[];
  readonly physicalTopicName: (topicName: string) => string;
  readonly consumers: KafkaStreamsConsumer[];
  readonly workerClients: KafkaClient[];
  readonly producerClients: KafkaClient[];
  readonly transactionClients: Map<number, { readonly client: KafkaClient; readonly id: string; active: boolean }>;
  readonly processingControl: KafkaStreamsProcessingControl;
  readonly getUncaughtExceptionHandler: () => KafkaStreamsUncaughtExceptionHandler | undefined;
  readonly createConsumer: (workerClient: KafkaClient, threadIndex: number) => KafkaStreamsConsumer;
  readonly consumerAssignments: () => readonly KafkaConsumerPartition[];
  readonly abortTransaction: (threadIndex: number) => Promise<void>;
  readonly createTransactionClient: (threadIndex: number) => Promise<KafkaClient>;
  readonly requestApplicationShutdown: () => void;
}

export class KafkaStreamsThreadFailureRuntime {
  constructor(private readonly options: KafkaStreamsThreadFailureRuntimeOptions) {}

  handle(cause: unknown, threadIndex: number): KafkaStreamsThreadExceptionResponse {
    return handleKafkaStreamsThreadException({
      cause,
      threadIndex,
      handler: this.options.getUncaughtExceptionHandler(),
      clientOptions: this.options.clientOptions,
      groupProtocol: this.options.groupProtocol,
      consumers: this.options.consumers,
      requestApplicationShutdown: this.options.requestApplicationShutdown,
    });
  }

  replace(threadIndex: number): Promise<KafkaStreamsConsumer> {
    return replaceKafkaStreamsThread({
      threadIndex,
      applicationId: this.options.applicationId,
      clientOptions: this.options.clientOptions,
      groupProtocol: this.options.groupProtocol,
      processingGuarantee: this.options.processingGuarantee,
      streamThreadCount: this.options.getStreamThreadCount(),
      sourceTopicPatterns: this.options.sourceTopicPatterns,
      sourceTopics: this.options.sourceTopics,
      physicalTopicName: this.options.physicalTopicName,
      consumers: this.options.consumers,
      workerClients: this.options.workerClients,
      producerClients: this.options.producerClients,
      transactionClients: this.options.transactionClients,
      processingControl: this.options.processingControl,
      createConsumer: this.options.createConsumer,
      consumerAssignments: this.options.consumerAssignments,
      abortTransaction: this.options.abortTransaction,
      createTransactionClient: this.options.createTransactionClient,
      onWarning: (message, cause) => emitKafkaLog(this.options.clientOptions.onLog, {
        level: 'warn',
        component: 'client',
        loggerName: 'KafkaStreams',
        message,
        cause,
      }),
    });
  }
}

export function handleKafkaStreamsThreadException(options: {
  readonly cause: unknown;
  readonly threadIndex: number;
  readonly handler: KafkaStreamsUncaughtExceptionHandler | undefined;
  readonly clientOptions: KafkaClientOptions;
  readonly groupProtocol: 'classic' | 'streams';
  readonly consumers: readonly KafkaStreamsConsumer[];
  readonly requestApplicationShutdown: () => void;
}): KafkaStreamsThreadExceptionResponse {
  const action = options.handler === undefined ? 'SHUTDOWN_CLIENT' : options.handler(options.cause);
  if (action !== 'REPLACE_THREAD' && action !== 'SHUTDOWN_CLIENT' && action !== 'SHUTDOWN_APPLICATION') {
    throw new KafkaProtocolError('Kafka Streams uncaught exception handler returned an unsupported action');
  }
  emitKafkaLog(options.clientOptions.onLog, {
    level: 'error',
    component: 'client',
    loggerName: 'KafkaStreams',
    message: `Kafka Streams thread ${options.threadIndex + 1} failed; handler selected ${action}`,
    cause: options.cause,
  });
  if (action === 'SHUTDOWN_APPLICATION') {
    options.requestApplicationShutdown();
    if (options.groupProtocol === 'classic') {
      for (const consumer of options.consumers) {
        consumer.enforceRebalance('Kafka Streams application shutdown requested');
      }
    }
  }
  return action;
}

export async function replaceKafkaStreamsThread(options: {
  readonly threadIndex: number;
  readonly applicationId: string;
  readonly clientOptions: KafkaClientOptions;
  readonly groupProtocol: 'classic' | 'streams';
  readonly processingGuarantee: 'at_least_once' | 'exactly_once_v2';
  readonly streamThreadCount: number;
  readonly sourceTopicPatterns: readonly string[];
  readonly sourceTopics: readonly string[];
  readonly physicalTopicName: (topicName: string) => string;
  readonly consumers: KafkaStreamsConsumer[];
  readonly workerClients: KafkaClient[];
  readonly producerClients: KafkaClient[];
  readonly transactionClients: Map<number, { readonly client: KafkaClient; readonly id: string; active: boolean }>;
  readonly processingControl: KafkaStreamsProcessingControl;
  readonly createConsumer: (workerClient: KafkaClient, threadIndex: number) => KafkaStreamsConsumer;
  readonly consumerAssignments: () => readonly KafkaConsumerPartition[];
  readonly abortTransaction: (threadIndex: number) => Promise<void>;
  readonly createTransactionClient: (threadIndex: number) => Promise<KafkaClient>;
  readonly onWarning: (message: string, cause: unknown) => void;
}): Promise<KafkaStreamsConsumer> {
  const consumer = options.consumers[options.threadIndex];
  const workerClient = options.workerClients[options.threadIndex];
  if (consumer === undefined || workerClient === undefined) {
    throw new KafkaProtocolError(`Kafka Streams thread ${options.threadIndex + 1} could not be replaced`);
  }
  const assignment = options.consumerAssignments();
  const previousProducerClient = options.producerClients[options.threadIndex];
  const transaction = options.transactionClients.get(options.threadIndex);
  try {
    await options.abortTransaction(options.threadIndex);
  } catch (cause) {
    options.onWarning(`Kafka Streams thread ${options.threadIndex + 1} transaction abort failed before replacement`, cause);
  }
  try {
    await consumer.close({ groupMembershipOperation: 'DEFAULT' });
  } catch (cause) {
    options.onWarning(`Kafka Streams thread ${options.threadIndex + 1} consumer close failed before replacement`, cause);
  }
  options.transactionClients.delete(options.threadIndex);
  await disconnectKafkaStreamsClients([
    workerClient,
    ...(previousProducerClient === undefined ? [] : [previousProducerClient]),
    ...(transaction === undefined ? [] : [transaction.client]),
  ], (cause) => options.onWarning(
    `Kafka Streams thread ${options.threadIndex + 1} client disconnect failed before replacement`,
    cause,
  ));

  const clientId = options.clientOptions.clientId ?? `${options.applicationId}-streams`;
  const replacementClient = new KafkaClient({
    ...options.clientOptions,
    clientId: `${clientId}-StreamThread-${options.threadIndex + 1}`,
  });
  const replacementConsumer = options.createConsumer(replacementClient, options.threadIndex);
  options.workerClients[options.threadIndex] = replacementClient;
  options.consumers[options.threadIndex] = replacementConsumer;
  options.processingControl.replaceConsumer(options.threadIndex, replacementConsumer);
  if (options.processingGuarantee === 'exactly_once_v2') {
    await options.createTransactionClient(options.threadIndex);
  } else {
    options.producerClients[options.threadIndex] = new KafkaClient({
      ...options.clientOptions,
      clientId: `${clientId}-producer-StreamThread-${options.threadIndex + 1}`,
    });
  }
  if (options.groupProtocol === 'streams') {
    await replacementConsumer.assign(assignment.filter(({ partition }) =>
      partition % options.streamThreadCount === options.threadIndex));
  } else if (options.sourceTopicPatterns.length > 0) {
    replacementConsumer.subscribePattern(kafkaStreamsSubscriptionPattern(
      options.sourceTopics.map(options.physicalTopicName),
      options.sourceTopicPatterns,
    ));
  } else {
    await replacementConsumer.subscribe(options.sourceTopics.map(options.physicalTopicName));
  }
  return replacementConsumer;
}
