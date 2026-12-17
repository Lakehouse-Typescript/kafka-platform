# kafka-platform

[![CI](https://github.com/Lakehouse-Typescript/kafka-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/kafka-platform/actions/workflows/ci.yml)

Kafka Platform provides a Kafka broker and TypeScript tools for Kafka apps.
Run one or more brokers, or connect an app to an existing Kafka cluster. The
broker uses KRaft to manage cluster metadata.

## Features

- Run a single-node or multi-node broker with local or remote storage.
- Produce and consume records, use transactions, and manage topics and groups.
- Build Kafka Streams apps with joins, windows, and state stores.
- Run Schema Registry and manage Kafka Connect through its REST API.
- Configure TLS, SASL, access control, and quotas.

See the [protocol guide](docs/protocol.md) for supported Kafka APIs. CI checks
compatibility with Apache Kafka 4.0.2 and 4.4.0.

## Quickstart

You need Node.js 22.15 or later and Docker Compose.

In a terminal, clone the repository and start a local broker:

```sh
git clone https://github.com/Lakehouse-Typescript/kafka-platform.git
cd kafka-platform
docker compose up --build
```

The broker listens at `localhost:9092` with mutual TLS. Startup generates a
local CA and client certificate in the Kafka data volume.

In another terminal, create an app and install the package:

```sh
mkdir ../kafka-platform-quickstart
docker compose cp kafka:/var/lib/kafka/tls/ca.crt ../kafka-platform-quickstart/ca.crt
docker compose cp kafka:/var/lib/kafka/tls/client.crt ../kafka-platform-quickstart/client.crt
docker compose cp kafka:/var/lib/kafka/tls/client.key ../kafka-platform-quickstart/client.key
chmod 600 ../kafka-platform-quickstart/client.key
cd ../kafka-platform-quickstart
npm init -y
npm install kafka-platform@0.4.0
```

Run the copy commands after the broker reports that it is listening. Keep
`client.key` private. These credentials are for the local quickstart.

Save this as `example.mjs` and run `node example.mjs`. The broker creates the
`orders` topic when the app first writes to it.

```js
import { readFileSync } from 'node:fs';
import { KafkaClient } from 'kafka-platform/client';

const kafka = new KafkaClient({
  brokers: ['localhost:9092'],
  tls: {
    ca: readFileSync('./ca.crt'),
    cert: readFileSync('./client.crt'),
    key: readFileSync('./client.key'),
  },
});
const consumer = kafka.consumer({
  groupId: 'quickstart',
  autoOffsetReset: 'earliest',
});

try {
  await kafka.send({
    topic: 'orders',
    messages: [{ key: 'order-42', value: 'Order created' }],
  });
  await consumer.subscribe(['orders']);
  let records = [];
  while (records.length === 0) {
    records = await consumer.poll();
  }
  for (const record of records) {
    console.log(Buffer.from(record.value ?? []).toString('utf8'));
  }
  await consumer.commit();
} finally {
  await consumer.close().finally(() => kafka.disconnect());
}
```

To stop the broker, press Ctrl+C. Run `docker compose down` to stop it and keep
its data. Add `--volumes` to remove the data too.

## Package imports

- Broker and shared APIs: `kafka-platform`
- Kafka client: `kafka-platform/client`
- Kafka Streams: `kafka-platform/streams`
- Kafka Connect client and worker launcher: `kafka-platform/connect`
- Schema Registry client: `kafka-platform/schema-registry`
- Protocol and storage APIs: `kafka-platform/protocol`, `kafka-platform/storage`

To start Schema Registry for local development, run this from an app with the
package installed:

```sh
SCHEMA_REGISTRY_STORAGE=memory npx schema-registry
```

The service listens at `0.0.0.0:8081`. See the
[Schema Registry guide](docs/schema-registry.md) for more options.

## Guides

- [Client](docs/client.md) — connect, produce, and consume.
- [Streams](docs/streams.md) — build stream-processing apps.
- [Broker](docs/broker.md) — configure and run brokers.
- [Command line](docs/cli.md) — administer Kafka from a terminal.
- [Kafka Connect](docs/connect.md) — manage connectors and MirrorMaker 2.
- [Storage](docs/storage.md) — configure local and remote log storage.
- [Security](docs/security.md) — configure TLS, SASL, and access control.
- [Protocol](docs/protocol.md) — check supported Kafka APIs.
- [API reference](docs/api.md) — find classes, methods, and types.
- [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Security policy](SECURITY.md)

## Development

Run `npm test`, `npm run lint`, and `npm run typecheck` to check the project.
Run `npm run coverage` for a local coverage report.
Run `npm run test:multi-broker` to test replication across three brokers.
Run `npm run benchmark:producer-routing -- --partitions=10000` to measure
producer routing with a large metadata snapshot. The benchmark runs in memory.

## License

[Apache License 2.0](LICENSE)
