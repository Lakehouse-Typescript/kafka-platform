# Schema Registry TypeScript

A TypeScript implementation of core Kafka Schema Registry workflows. It brings
schema providers, a REST server, durable Kafka storage, and a typed HTTP client
together in one package.

## Features

- Register and look up Avro, JSON Schema, and Protocol Buffers schemas.
- Register logical type DDL directly and render native schemas with `format=logical`.
- Manage subjects, versions, references, schema IDs, GUIDs, compatibility,
  metadata, modes, and contexts through the REST API.
- Validate JSON Schema drafts 4, 6, 7, 2019-09, and 2020-12.
- Resolve Avro, JSON Schema, and Protocol Buffers references during registration
  and compatibility checks.
- Preserve named `CHECK` rules across Avro, JSON Schema, and Protocol Buffers
  conversions, with `CASE`, `EXTRACT`, `POSITION`, `SUBSTRING`, collection quantifiers,
  typed literals, and common predicates translated to CEL.
- Add Flink and Iceberg v2 validity and evolution checks with
  `compatibilityPolicy=LOGICAL`, alongside native compatibility checks.
- Configure logical compatibility rules with `SCHEMA_LOGICAL_CHECKS`.
- Store registry state in memory or in a compacted Kafka topic.
- Use the typed `SchemaRegistryClient` for HTTP access from TypeScript.

## Requirements

Use Node.js 22.15 or later.

## Build and run

```sh
npm install
npm run build
SCHEMA_REGISTRY_STORAGE=memory npm start
```

The server listens on `0.0.0.0:8081` by default. Set `SCHEMA_REGISTRY_PORT` and
`SCHEMA_REGISTRY_HOST` to choose another address.

For Kafka-backed storage, start the server with a Kafka broker available:

```sh
SCHEMA_REGISTRY_KAFKA_BROKERS=localhost:9092 npm start
```

The default compacted topic is `_schemas`, using the standard Schema Registry
Kafka record format. Set `SCHEMA_REGISTRY_KAFKA_TOPIC` and
`SCHEMA_REGISTRY_KAFKA_REPLICATION_FACTOR` to customize its name and replication
factor. The topic uses one partition so registry updates share an ordered log.
On startup, the server imports an existing TypeScript snapshot from
`__schema_registry_typescript` when the target topic is empty. Set
`SCHEMA_REGISTRY_KAFKA_LEGACY_TOPIC` to read a snapshot from another topic. Snapshot import
preserves schema IDs and versions and upgrades the earlier TypeScript Protobuf representation to
standard `.proto` schema text.

Configure Kafka TLS and SASL through `SCHEMA_REGISTRY_KAFKA_CONFIG` with a
standard Kafka client properties file. It supports the Kafka Platform TLS and
SASL mechanisms, including PEM trust and client certificates, PLAIN, SCRAM,
OAUTHBEARER, and GSSAPI. The file can also set `bootstrap.servers` and
`client.id`. Properties-file configuration requires `kafka-platform` 0.3.0 or
later. For example:

```properties
bootstrap.servers=broker-1:9093,broker-2:9093
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="registry" password="secret";
ssl.truststore.location=/etc/kafka/ca.pem
ssl.truststore.type=PEM
```

```sh
SCHEMA_REGISTRY_KAFKA_CONFIG=/etc/kafka/client.properties npm start
```

Explicit `SCHEMA_REGISTRY_KAFKA_BROKERS`, `SCHEMA_REGISTRY_KAFKA_CLIENT_ID`,
`SCHEMA_REGISTRY_KAFKA_TLS`, and `SCHEMA_REGISTRY_KAFKA_SASL_*` variables take
precedence over the file. The individual SASL environment variables continue
to configure PLAIN and SCRAM credentials directly. Set
`SCHEMA_REGISTRY_MODE_MUTABILITY=true` to enable mode updates through the API.

## Use the client

```ts
import { SchemaRegistryClient } from 'schema-registry-typescript';

const registry = new SchemaRegistryClient({ baseUrl: 'http://localhost:8081' });
const result = await registry.registerSchema('users-value', {
  schemaType: 'AVRO',
  schema: JSON.stringify({
    type: 'record',
    name: 'User',
    fields: [{ name: 'id', type: 'string' }],
  }),
});

console.log(result.id);
```

The client accepts custom headers, Basic authentication, Bearer tokens, and a
custom `fetch` implementation.

## Development

```sh
npm run typecheck
npm run build
```

## License

Apache License 2.0. See [LICENSE](LICENSE).
