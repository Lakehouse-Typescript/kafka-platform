# kafka-platform

[![CI](https://github.com/iceberg-capybara/kafka-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/iceberg-capybara/kafka-platform/actions/workflows/ci.yml)

Run a Kafka broker in Node.js, or use the TypeScript client with an existing
Kafka cluster. The broker stores records on disk and manages cluster metadata
with KRaft, Kafka's metadata quorum protocol. The broker, client, storage, and
protocol code are building blocks for a broader Kafka platform in TypeScript.

## What you can do

- Run a single-node or multi-node Kafka broker.
- Produce and consume records with the TypeScript client.
- Build typed Kafka Streams topologies with transforms, grouped-stream and
  grouped-table aggregations, windows, stream merges, materialized tables, and joins.
- Use producer transactions, consumer groups, share-group consumers with per-record acknowledgements, and Kafka administration APIs.
- Route rejected and over-limit share-group records to configured dead-letter topics.
- Start Apache Kafka Connect distributed and standalone workers plus
  MirrorMaker 2, and manage connectors and replication flows through the
  Connect REST API.
- Prepare Kafka Connect internal topics from distributed worker properties.
- Run Apache Kafka Connect source and sink connectors against the broker.
- Configure TLS, SASL, ACLs, quotas, replication, and storage.
- Work with Kafka protocol codecs and storage APIs directly.

The [protocol guide](docs/protocol.md) lists the API versions supported by each
listener. CI checks interoperability with Apache Kafka 4.0.2 and 4.4.0,
including multi-broker replication and crash recovery.

## Schema Registry

The Kafka platform also includes a standalone Schema Registry package at
`packages/schema-registry`. Build and typecheck it from the repository root:

```sh
npm run typecheck:schema-registry
npm run typecheck:schema-registry:local
npm run build:schema-registry
```

The regular typecheck checks the published Kafka Platform compatibility range.
The local check rebuilds this checkout and checks Schema Registry against the
current client declarations.

Start it with in-memory storage for local development:

```sh
SCHEMA_REGISTRY_STORAGE=memory npm run start:schema-registry
```

## Install the package

Use Node.js 22.15 or later. Install Kafka Platform from npm:

```sh
npm install kafka-platform@0.3.0
```

## Quickstart

This quickstart runs a broker and controller on your computer, then sends and
reads a record with the TypeScript client from an npm project.

### Prepare storage

Create a project, install the published package, and format a new data
directory. The package includes the broker and storage commands.

```sh
mkdir kafka-platform-quickstart
cd kafka-platform-quickstart
npm init -y
npm install kafka-platform@0.3.0
mkdir -p ./data/kafka
CLUSTER_ID=$(./node_modules/.bin/kafka-storage random-uuid)
./node_modules/.bin/kafka-storage format --cluster-id "$CLUSTER_ID" --log-dir ./data/kafka
```

### Create a local controller certificate

The controller listener uses mutual TLS. This self-signed certificate is for
the single-node quickstart. For a multi-node cluster, use a shared cluster CA
and issue a certificate for each controller.

```sh
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 365 \
  -keyout ./data/kafka/controller.key -out ./data/kafka/controller.crt \
  -subj '/CN=localhost' \
  -addext 'subjectAltName=IP:127.0.0.1,DNS:localhost' \
  -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign' \
  -addext 'extendedKeyUsage=serverAuth,clientAuth'
```

### Start the broker

In the first terminal, start the broker. It listens on `127.0.0.1:9092`; the
controller listens on `127.0.0.1:9093`.

```sh
./node_modules/.bin/kafka-server --log-dir ./data/kafka \
  --host 127.0.0.1 --controller-bind-host 127.0.0.1 \
  --controller-tls-cert-file ./data/kafka/controller.crt \
  --controller-tls-key-file ./data/kafka/controller.key \
  --controller-tls-ca-file ./data/kafka/controller.crt
```

### Produce and consume a record

In a second terminal, change to `kafka-platform-quickstart`, save this as
`example.mjs`, and run `node example.mjs`. The broker creates the `orders`
topic on first use.

```js
import { KafkaClient } from 'kafka-platform/client';

const kafka = new KafkaClient({ brokers: ['127.0.0.1:9092'] });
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
  for (const record of await consumer.poll()) {
    console.log(Buffer.from(record.value ?? []).toString('utf8'));
  }
  await consumer.commit();
} finally {
  await consumer.close().finally(() => kafka.disconnect());
}
```

The program prints:

```text
Order created
```

Stop the broker with Ctrl+C. Start it again with the same data directory to
recover the records and consumer offsets.

## Guides

| I want to… | Guide |
| --- | --- |
| Look up package classes, methods, and types | [TypeScript API reference](docs/api.md) |
| Contribute to the project | [Contributing](CONTRIBUTING.md) |
| Review package capabilities by release | [Changelog](CHANGELOG.md) |
| Report a potential security issue | [Security policy](SECURITY.md) |
| Connect an app, send records, or join a consumer group | [TypeScript client](docs/client.md) |
| Build and run a Kafka Streams topology | [TypeScript Streams](docs/streams.md) |
| Create, inspect, pause, or restart Kafka Connect connectors | [Kafka Connect client](docs/connect.md) |
| Configure storage, start a cluster, or embed a broker | [Run a broker](docs/broker.md) |
| Store Kafka log segments and commit lifecycle metadata | [Remote log storage](docs/storage.md) |
| Produce, consume, and benchmark records; list all group types and manage consumer, share, and Streams groups, reset classic Streams applications, inspect offsets and log directories, plan replica placement, and administer feature levels, transactions, quorum membership, leader elections, ACLs, configs, quotas, SCRAM credentials, and delegation tokens from a terminal | [Kafka command line](docs/cli.md) |
| Set up TLS, SASL including GSSAPI, ACLs, or delegation tokens | [Secure a broker](docs/security.md) |
| Inspect API versions or look up Kafka wire behavior | [Kafka protocol](docs/protocol.md) and `kafka-cluster api-versions` |

## Development

Run `npm test` to build the package and run the tests. Run `npm run lint` and
`npm run typecheck` to check the TypeScript source. With Docker running, use
`npm run test:kafka4` to exercise the TypeScript client against Apache Kafka
4.0 and Apache's Java console client against the TypeScript broker. Set
`KAFKA_JAVA_CLIENT_BIN_DIR` to a local Kafka `bin` directory to run the
broker-side check without Docker. Run `npm run test:multi-broker` to verify an
`acks=-1` write across a three-broker cluster.

Run `npm run benchmark:throughput` for three independent single-broker runs
with 100-byte records. The JSON reports cold-start consume throughput, first
poll latency, post-rebalance consume throughput, and median rates. Use
`-- --records=200000 --batch-size=200` to adjust the workload.

CI checks lint, types, and tests on Node.js 22 and 24, and verifies the packed
package on Node.js 22. It also checks client and broker interoperability with
Apache Kafka 4.0.2 and 4.4.0, including multi-broker replication and crash
recovery.

## License

[Apache License 2.0](LICENSE)
