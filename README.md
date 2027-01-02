# Kafka Platform - Run a Kafka broker and process streams in TypeScript

Publish and consume Kafka messages from TypeScript. Start a broker in Node.js or connect to an existing Apache Kafka cluster. Kafka Streams lets you join records and group them into time windows.

Node.js 22.15+ · [`kafka-platform` on npm](https://www.npmjs.com/package/kafka-platform) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="quickstart"></a>

## Quick start

Start a local broker, send an order and read it back with a new consumer group.

```sh
npm install kafka-platform
```

Save this as `example.mjs`. Leave port `9093` free for the controller. The broker picks a free loopback port and stores its logs in a temporary directory.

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

Run `node example.mjs`. The consumer prints `Order created` even though it subscribed after the order arrived. With `autoOffsetReset: 'earliest'`, a new group starts at the beginning of the topic.

The consumer commits its offset before the script closes the broker and removes the temporary files.

## Command line

Run `npx kafka-server --help` to see available options. Run `npx kafka-server --version` to check the installed version.

Use `npx kafka-topics --help` for topic operations, `npx kafka-console-producer --help` to send records and `npx kafka-console-consumer --help` to read them. The [table sink example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/kafka-to-lakehouse.md) follows offsets into a committed table.

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mjs). Keep port 9093 free for the controller. The consumer prints `Order created`.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `kafka-server`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

Run `npm run` to list the other tools. For example, `npm run --silent cli:kafka-topics -- --help` shows the options for `kafka-topics`.

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `kafka-server` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/kafka-server" --version
```

## Guides

[Client API](docs/client.md) · [Broker settings](docs/broker.md) · [Stream processing](docs/streams.md) · [Docker Compose with mutual TLS](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/GUIDE.md#docker-compose-with-mutual-tls) · [Contributing](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/CONTRIBUTING.md)
