import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaBrokerServer } from '../dist/broker/server.js';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { controllerTestTls } from '../test/fixtures/controller-tls.mjs';
import { formatKafkaStorage, generateKafkaUuid } from '../dist/storage/storage-format.js';

const clusterId = generateKafkaUuid();
const topic = `librdkafka-idempotence-${randomUUID().replaceAll('-', '')}`;
const root = await mkdtemp(join(tmpdir(), 'kafka-librdkafka-idempotence-'));
const controllerPort = await reservePort();
const logDirectory = join(root, 'store');
let broker;
let client;
const pythonProducer = String.raw`
import os
import sys
from confluent_kafka import Consumer, Producer, TopicPartition, __version__, libversion

print(f"confluent-kafka={__version__}")
print(f"librdkafka={libversion()}")

message_count = 25_000
topic = os.environ["KAFKA_TEST_TOPIC"]
config = {
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    "client.id": "librdkafka-idempotence-interop",
    "enable.idempotence": True,
    "compression.type": "snappy",
    "acks": "all",
    "request.timeout.ms": 30_000,
    "message.timeout.ms": 120_000,
}
debug = os.environ.get("KAFKA_LIBRDKAFKA_DEBUG")
if debug:
    config["debug"] = debug
    print(f"librdkafka_debug={debug}")
if "transactional.id" in config:
    raise AssertionError("This case must use idempotence without a transactional ID")

stats = {"acknowledged": 0, "errors": 0, "first_errors": []}

def on_delivery(error, message):
    if error is None:
        stats["acknowledged"] += 1
    else:
        stats["errors"] += 1
        if len(stats["first_errors"]) < 10:
            stats["first_errors"].append(str(error))

producer = Producer(config)
metadata = producer.list_topics(topic, timeout=30)
assert topic in metadata.topics and not metadata.topics[topic].error
for sequence in range(message_count):
    while True:
        try:
            producer.produce(
                topic,
                key=str(sequence).encode(),
                value=f"message-{sequence}".encode(),
                on_delivery=on_delivery,
            )
            break
        except BufferError:
            producer.poll(0.1)
    if sequence % 1_000 == 0:
        producer.poll(0)

remaining = producer.flush(120)
print(f"acknowledged={stats['acknowledged']}/{message_count}")
print(f"delivery_errors={stats['errors']}; first_errors={stats['first_errors']}", file=sys.stderr)
if remaining or stats["errors"] or stats["acknowledged"] != message_count:
    raise SystemExit(1)

consumer = Consumer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    "group.id": "librdkafka-snappy-reader",
    "enable.auto.commit": False,
})
try:
    consumer.assign([TopicPartition(topic, 0, 0)])
    record = consumer.poll(30)
    if record is None or record.error() or record.value() != b"message-0":
        raise AssertionError(f"Unexpected first compressed record: {record}")
finally:
    consumer.close()
`;

try {
  await formatKafkaStorage({
    logDirectory,
    clusterId,
    nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort },
  });
  broker = new KafkaBrokerServer({
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: 0,
    logDirectory,
    controllerTls: controllerTestTls,
  });
  const address = await broker.start();
  client = new KafkaClient({ brokers: [`${address.host}:${address.port}`], clientId: 'librdkafka-idempotence-setup' });
  await client.connect();
  const result = await client.createTopics({
    topics: [{ name: topic, numPartitions: 1, replicationFactor: 1 }],
    timeoutMs: 30_000,
  });
  const errorCode = result.topics[0]?.errorCode;
  if (errorCode !== 0) {
    throw new Error(`Could not create test topic ${topic}: Kafka error ${errorCode ?? 'missing response'}`);
  }

  const child = spawn('python3', ['-c', pythonProducer], {
    env: {
      ...process.env,
      KAFKA_BOOTSTRAP_SERVERS: `${address.host}:${address.port}`,
      KAFKA_TEST_TOPIC: topic,
    },
    stdio: 'inherit',
  });
  const exitCode = await new Promise((resolve, reject) => {
    child.once('error', reject);
    child.once('close', resolve);
  });
  if (exitCode !== 0) {
    throw new Error(`librdkafka idempotent producer exited with code ${exitCode}`);
  }
} finally {
  client?.disconnect();
  await broker?.close();
  await rm(root, { recursive: true, force: true });
}

async function reservePort() {
  const listener = createServer();
  await new Promise((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolve);
  });
  const address = listener.address();
  if (!address || typeof address === 'string') {
    throw new Error('Could not reserve a controller port');
  }
  await new Promise((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
  return address.port;
}
