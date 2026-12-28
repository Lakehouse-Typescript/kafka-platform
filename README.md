# Kafka Platform — Apache Kafka broker and client for TypeScript

Run a Kafka broker in Node.js, publish messages and consume them with a TypeScript client. Use Kafka Streams for joins and windows, or connect to an existing cluster.

Node.js 22.15+ · [`kafka-platform` on npm](https://www.npmjs.com/package/kafka-platform) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="quickstart"></a>

## Quick start

```sh
npm install kafka-platform
```

Save this as `example.mjs` and run `node example.mjs`. Keep port `9093` free for the controller. The broker uses an available loopback port and a temporary log directory.

```js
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
```

The consumer prints `Order created` and commits the offset. With `autoOffsetReset: 'earliest'`, the new group reads the order sent before it subscribed. The example then closes the broker and removes its temporary files.

## Guides

[Client API](docs/client.md) · [Broker settings](docs/broker.md) · [Stream processing](docs/streams.md) · [Docker Compose with mutual TLS](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/GUIDE.md#docker-compose-with-mutual-tls) · [Contributing](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/CONTRIBUTING.md)
