# Kafka Platform — Apache Kafka broker and TypeScript client

Start a local Kafka broker, connect to an existing cluster, or build a streaming application with joins and windows. Use `kafka-platform` for the broker and `kafka-platform/client` for producers, consumers, and administration.

[![CI](https://github.com/Lakehouse-Typescript/kafka-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakehouse-Typescript/kafka-platform/actions/workflows/ci.yml)

Node.js 22.15.0+ · [`kafka-platform` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quickstart) · [Imports](#package-imports) · [Features](https://github.com/Lakehouse-Typescript/kafka-platform/blob/main/FEATURES.md) · [Guides](#guides) · [Development](#development) · [License](#license)

## Features

- Run a single-node or multi-node broker with local or remote storage.
- Produce and consume records, use transactions, and manage topics and groups.
- Build Kafka Streams apps with joins, windows, and state stores.
- Manage Kafka Connect through its REST API.
- Run Schema Registry and serialize records with `schema-registry-kafka`.
- Configure TLS, SASL, access control, and quotas.

See the [protocol guide](docs/protocol.md) for supported Kafka APIs. CI checks
compatibility with Apache Kafka 4.0.2 and 4.4.0.

## Quickstart

Send one order through a local broker and read it back. With Node.js 22.15
or later, install the package in a new directory.

```sh
npm install kafka-platform
```

Save the example as `example.mjs` and run `node example.mjs`. It prints
`Order created` and removes its temporary data on exit. The broker chooses a
free loopback port. Keep port 9093 free for the controller.
To run a second copy, give `formatKafkaStorage` a different
`controllerEndpoint`, such as
`{ name: 'CONTROLLER', host: '127.0.0.1', port: 19093 }`.

The producer sends the record before the consumer subscribes. With a fresh
group, `autoOffsetReset: 'earliest'` lets the consumer read that first record.
The example commits the offset after printing the message. The two internal
topics use one partition each to keep disk work small for this local run.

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

### Docker Compose with mutual TLS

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
npm install kafka-platform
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
  let records = await consumer.poll();
  while (records.length === 0) {
    records = await consumer.poll();
  }
  for (const record of records) {
    console.log(Buffer.from(record.value ?? []).toString('utf8'));
  }
  await consumer.commit();
} finally {
  await consumer.close().finally(() => kafka.disconnectAsync());
}
```

To stop the broker, press Ctrl+C. Run `docker compose down` to stop it and keep
its data. Add `--volumes` to remove the data too.

A poll may return several records. The example processes the entire first
nonempty batch before committing, so the saved offsets cover exactly the
records it handled. A null value represents a tombstone and an empty byte
array prints as an empty string.

## Package imports

- Broker and shared APIs: `kafka-platform`
- Kafka client: `kafka-platform/client`
- Kafka Streams: `kafka-platform/streams`
- Kafka Connect client and worker launcher: `kafka-platform/connect`
- Schema Registry: [schema-registry-kafka](https://www.npmjs.com/package/schema-registry-kafka)
- Protocol and storage APIs: `kafka-platform/protocol`, `kafka-platform/storage`
- Embedded single-broker test setup: `kafka-platform/testing`

Create an isolated broker for integration tests with temporary storage and an
allocated client port:

```js
import { createKafkaTestBroker } from 'kafka-platform/testing';

const kafka = await createKafkaTestBroker();
const client = kafka.client();
try {
  console.log(`Test broker ready at ${kafka.brokers[0]}`);
} finally {
  await kafka.close();
}
```

Closing the test broker disconnects clients created through `kafka.client()` and
removes the temporary storage.
For persistence recovery tests, `crash()` stops the running broker while keeping
its storage. `restart()` opens a new broker instance on the same client address
and restores the stored state. Final `close()` removes that storage.

To start Schema Registry for local development, run this with the standalone package:

```sh
npx schema-registry-kafka --storage memory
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
- [Contributing](CONTRIBUTING.md) · [Security policy](SECURITY.md)

## Distinguish a large batch from a temporary outage

A broker can decode a produce request and still reject its record batch
with `MESSAGE_TOO_LARGE` (10). Split that batch before sending it again.
For example, split a 1.4 MiB batch into two smaller batches when the topic
allows 1 MiB, accounting for encoding overhead. A single oversized record
needs a smaller payload or a higher topic limit.

`maxRequestBytes` bounds the whole incoming frame, including batches for
other partitions. Frame rejection happens before a partition response is
available. For a transient `NOT_LEADER_OR_FOLLOWER` (6), refresh metadata
and retry within the delivery deadline.

## Finish client work

Use `await kafka.disconnectAsync()` after closing consumers. It awaits
telemetry termination before disconnecting the client. The synchronous
`kafka.disconnect()` requests immediate shutdown. The owner of an embedded
broker closes that broker after its clients finish.

## Resource cleanup

Use `await using` with `KafkaBrokerServer`, `KafkaShareConsumer` and `KafkaStreams` to
call `close()` on scope exit. Use `await using` with `KafkaClient` to call
`disconnectAsync()` on scope exit.

Declare the broker before its clients. Client cleanup waits for telemetry shutdown
through `disconnectAsync()` before the broker drains.

## Narrow caught errors

Import `isKafkaBrokerError` from `kafka-platform` or `kafka-platform/errors`.
`isKafkaBrokerError(error, 3)` narrows `error.errorCode` to `3`. Pass several
values to match any of them, or just `error` to match the class.

## Development

Run the standard checks and generate a local coverage report:

```sh
npm test
npm run lint
npm run typecheck
npm run coverage
```

Use `npm run coverage:lines -- --target=99` to compare shipped line coverage
with a target. Add `--source` for mapped TypeScript lines or `--keep` to retain
the shard reports and merged `lines.lcov` file.

### Integration checks

- Add `--local-integration` to coverage for crash recovery, multi-broker, and
  multi-process suites.
- Add `--interop` for KafkaJS, Apache Kafka, Kafka Connect, Kafka Streams, and
  Confluent serializer checks. Set `KAFKA_TEST_BROKER` to include live broker
  checks.
- Set `KAFKA_JAVA_CLIENT_LIB_DIR` to Kafka 4.4's `libs` directory. Set
  `KAFKA_JAVA_CLIENT_BIN_DIR` and `KAFKA_CONNECT_HOME` to use a local Kafka
  distribution, or use Docker. Confluent serializer checks need Maven or
  `CONFLUENT_SERDES_CLASSPATH`.
- Add `--librdkafka` when Python's `confluent-kafka` package is installed to
  check native idempotent production and readback.
- Run `npm run test:multi-broker` for replication across three brokers,
  `npm run test:chaos` for process crashes and rolling restarts,
  `npm run test:kafkajs` for KafkaJS produce and consume, and
  `npm run test:java-streams` for Java Streams state restoration.

Producer routing and batching benchmarks run in memory:

```sh
npm run benchmark:producer-routing -- --partitions=10000
npm run benchmark:producer-batching -- --partitions=10000
```

### Check a state store query

Compare point, range and window reads against the same store. The fixtures
verify key order, isolate returned records and check the lifetime of window
iterators.

```sh
npm run build
node --test test/streams-query.test.mjs
```

## License

[Apache License 2.0](LICENSE)

[lh-pkg]: https://www.npmjs.com/package/kafka-platform
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
