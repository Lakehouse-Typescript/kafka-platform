import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KafkaBrokerServer, formatKafkaStorage } from 'kafka-platform';
import { KafkaClient } from 'kafka-platform/client';

const logDirectory = await mkdtemp(join(tmpdir(), 'kafka-'));
const broker = new KafkaBrokerServer({
  host: '127.0.0.1', port: 0, logDirectory,
  offsetsTopicPartitions: 1,
  transactionStateTopicPartitions: 1,
});
try {
  await formatKafkaStorage({ logDirectory, clusterId: randomBytes(16).toString('base64url'), nodeId: 1 });
  const { host, port } = await broker.start();
  const kafka = new KafkaClient({ brokers: [`${host}:${port}`] });
  const consumer = kafka.consumer({ groupId: 'quickstart', autoOffsetReset: 'earliest' });
  try {
    await kafka.send({
      topic: 'orders',
      messages: [{ key: 'order-42', value: 'Order created' }],
    });
    await consumer.subscribe(['orders']);
    for (;;) {
      const records = await consumer.poll();
      if (records.length === 0) continue;
      for (const record of records) {
        console.log(record.value === null ? null : Buffer.from(record.value).toString('utf8'));
      }
      await consumer.commit();
      break;
    }
  } finally {
    await consumer.close().finally(() => kafka.disconnectAsync());
  }
} finally {
  await broker.close();
  await rm(logDirectory, { recursive: true, force: true });
}
