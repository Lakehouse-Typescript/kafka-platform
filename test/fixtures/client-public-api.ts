import {
  KafkaClient,
  type KafkaAbortAdminTransactionOptions,
  type KafkaAdminClient,
  type KafkaAdminTopics,
  type KafkaAutoOffsetReset,
  type KafkaClientOptions,
  type KafkaDescribeProducersOptions,
  type KafkaDescribeProducersResponse,
  type KafkaListOffsetsOptions,
  type KafkaProduceMessage,
  type KafkaTLSOptions,
} from 'kafka-platform/client';
import {
  KafkaClient as RootKafkaClient,
  type KafkaConnectTaskId,
  type KafkaConnectTaskInfo,
  type KafkaStreamsWindowedKey,
  type KafkaAutoOffsetReset as RootAutoOffsetReset,
  type KafkaDescribeProducersOptions as RootDescribeProducersOptions,
  type KafkaListOffsetsOptions as RootListOffsetsOptions,
  type KafkaProduceMessage as RootProduceMessage,
} from 'kafka-platform';
import {
  KafkaKCoGroupedStream,
  KafkaKTimeWindowedCoGroupedStream,
  KafkaKSlidingWindowedCoGroupedStream,
  KafkaKSessionWindowedCoGroupedStream,
  type KafkaStreamsGlobalStateStore,
} from 'kafka-platform/streams';

declare const taskInfo: KafkaConnectTaskInfo;
const taskId: KafkaConnectTaskId = taskInfo.id;
declare const windowed: KafkaStreamsWindowedKey<string>;
const nextWindow: bigint = windowed.window.end;
void [taskId, nextWindow];

const tls: KafkaTLSOptions = { rejectUnauthorized: true };
const brokers = { brokers: ['localhost:9092'], tls } satisfies KafkaClientOptions;
const controllers = { controllers: ['localhost:9093'] } satisfies KafkaClientOptions;
const client = new KafkaClient(brokers);
const rootClient: RootKafkaClient = new RootKafkaClient(controllers);
const admin: KafkaAdminClient = client.admin;
const topics: KafkaAdminTopics = admin.topics;

// @ts-expect-error A bootstrap address list is required.
new KafkaClient({});
// @ts-expect-error Options must include brokers or controllers.
const missingBootstrap: KafkaClientOptions = {};

const message: KafkaProduceMessage & RootProduceMessage = { key: '42', value: 'order' };
const offsetReset: KafkaAutoOffsetReset & RootAutoOffsetReset = 'earliest';
const describe: KafkaDescribeProducersOptions & RootDescribeProducersOptions = {
  topics: [{ name: 'orders', partitionIndexes: [0] }],
  brokerId: 1,
};
const response: Promise<KafkaDescribeProducersResponse> = client.admin.topics.describeProducers(describe);
// @ts-expect-error A broker ID must be numeric.
client.admin.topics.describeProducers({ topics: [], brokerId: '1' });

const abort: KafkaAbortAdminTransactionOptions = {
  topic: 'orders',
  partition: 0,
  producerId: 1n,
  producerEpoch: 0,
  coordinatorEpoch: 0,
};
const offsets: KafkaListOffsetsOptions & RootListOffsetsOptions = {
  partitions: [{ topic: 'orders', partition: 0, timestamp: -1n }],
};

type GlobalStoreName = KafkaStreamsGlobalStateStore['name'];
const storeName: GlobalStoreName = 'orders';
void [rootClient, topics, missingBootstrap, message, offsetReset, response, abort, offsets, storeName];

// @ts-expect-error The grouped stream provides the builder and first input.
new KafkaKCoGroupedStream();
// @ts-expect-error windowedBy supplies the time windows.
new KafkaKTimeWindowedCoGroupedStream();
// @ts-expect-error windowedBy supplies the sliding windows.
new KafkaKSlidingWindowedCoGroupedStream();
// @ts-expect-error windowedBy supplies the session windows.
new KafkaKSessionWindowedCoGroupedStream();
