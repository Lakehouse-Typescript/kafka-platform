# Schema Registry

Kafka Platform includes schema providers, a REST server, durable Kafka storage,
and a typed HTTP client in the `kafka-platform` package.

## Features

- Register and look up Avro, JSON Schema, and Protocol Buffers schemas.
- Register logical type DDL and render native schemas with `format=logical`.
- Manage subjects, versions, references, IDs, compatibility, metadata, modes,
  and contexts through the REST API.
- Validate JSON Schema drafts 4, 6, 7, 2019-09, and 2020-12.
- Resolve Avro, JSON Schema, and Protocol Buffers references during registration
  and compatibility checks.
- Normalize Avro names, aliases, field order, and properties while preserving
  signed 64-bit defaults.
- Preserve named `CHECK` rules when converting Avro, JSON Schema, and Protocol
  Buffers. Translate common expressions, typed literals, and collection checks
  to CEL.
- Check Flink and Iceberg v2 validity and evolution with
  `compatibilityPolicy=LOGICAL`, alongside native compatibility checks.
- Configure logical compatibility rules with `SCHEMA_LOGICAL_CHECKS`.
- Store registry state in memory or in a compacted Kafka topic.
- Serve the REST API over HTTPS with optional mutual TLS and request authentication.
- Use the typed `SchemaRegistryClient` for HTTP access from TypeScript.

Use version `-1` in a reference to select the latest active version at
registration or lookup time. Registrations store the selected version.
Referenced versions remain available while active schemas use them.

Set the `confluent:version` metadata property to opt into subject version
metadata. The registry assigns the registered version and carries metadata and
rules forward when a new registration omits them.

## Requirements

Use Node.js 22.15 or later.

## Build and run

```sh
npm install
npm run build
SCHEMA_REGISTRY_STORAGE=memory npm run start:schema-registry
```

An installed `kafka-platform` package also provides the `schema-registry`
command. It listens on `0.0.0.0:8081` by default. Set
`SCHEMA_REGISTRY_PORT` and `SCHEMA_REGISTRY_HOST` to choose another address.

### HTTPS and request authentication

Set `SCHEMA_REGISTRY_HTTPS_CERT` and `SCHEMA_REGISTRY_HTTPS_KEY` to PEM files to
serve the REST API over HTTPS. To verify client certificates, set
`SCHEMA_REGISTRY_HTTPS_CA` and `SCHEMA_REGISTRY_HTTPS_CLIENT_AUTH` to `requested`
or `required`:

```sh
SCHEMA_REGISTRY_HTTPS_CERT=/etc/schema-registry/server.crt \
SCHEMA_REGISTRY_HTTPS_KEY=/etc/schema-registry/server.key \
SCHEMA_REGISTRY_HTTPS_CA=/etc/schema-registry/client-ca.crt \
SCHEMA_REGISTRY_HTTPS_CLIENT_AUTH=required \
SCHEMA_REGISTRY_STORAGE=memory npm run start:schema-registry
```

Set `SCHEMA_REGISTRY_AUTH_USERNAME` and `SCHEMA_REGISTRY_AUTH_PASSWORD` to enable
HTTP Basic authentication. `SCHEMA_REGISTRY_AUTH_REALM` sets the optional
authentication realm. Pair Basic authentication with HTTPS to encrypt credentials
in transit:

```sh
SCHEMA_REGISTRY_HTTPS_CERT=/etc/schema-registry/server.crt \
SCHEMA_REGISTRY_HTTPS_KEY=/etc/schema-registry/server.key \
SCHEMA_REGISTRY_AUTH_USERNAME=registry-client \
SCHEMA_REGISTRY_AUTH_PASSWORD=change-me \
SCHEMA_REGISTRY_STORAGE=memory npm run start:schema-registry
```

For token validation or another authentication flow, set
`SCHEMA_REGISTRY_AUTHENTICATOR_MODULE` to an absolute path, relative path, or
package name. The module exports a default authenticator or a named
`authenticator` object with an `authenticate(request)` method; the method returns
a boolean or promise. An optional `challenge` string is sent as
`WWW-Authenticate` on authentication failures. For example:

```ts
import type { SchemaRegistryAuthenticator } from 'kafka-platform/schema-registry/server';

const authenticator: SchemaRegistryAuthenticator = {
  challenge: 'Bearer realm="Schema Registry"',
  authenticate: (request) => request.headers.authorization?.startsWith('Bearer ') === true,
};

export default authenticator;
```

Use either the built-in Basic authenticator or the custom module for incoming
requests. The HTTPS listener can be used with either authentication option.

For Kafka-backed storage, start the server with a Kafka broker available:

```sh
SCHEMA_REGISTRY_KAFKA_BROKERS=localhost:9092 npm run start:schema-registry
```

The default compacted topic is `_schemas`, using the standard Schema Registry
Kafka record format. Set `SCHEMA_REGISTRY_KAFKA_TOPIC` and
`SCHEMA_REGISTRY_KAFKA_REPLICATION_FACTOR` to customize its name and replication
factor. The topic uses one partition so registry updates share an ordered log.
Registry instances coordinate writes through Kafka transactions. Each writer
replays committed records before allocating IDs, and retries when another
instance takes over the transactional writer.
Reads wait for the local replica to catch up with committed Kafka records.
When using `KafkaRegistryStore.connect`, set `readConsistency: 'local'` to
read directly from the replica cache when brief replication lag is acceptable.
The server supports the same setting through
`SCHEMA_REGISTRY_KAFKA_READ_CONSISTENCY=local`.
The default `committed` mode uses a Kafka barrier for each read and requires
permission to write to the registry topic.
On startup, the server imports an existing TypeScript snapshot from
`__schema_registry_typescript` when the target topic is empty. Set
`SCHEMA_REGISTRY_KAFKA_LEGACY_TOPIC` to read a snapshot from another topic. Snapshot import
preserves schema IDs and versions and upgrades the earlier TypeScript Protobuf representation to
standard `.proto` schema text.

Configure Kafka TLS and SASL through `SCHEMA_REGISTRY_KAFKA_CONFIG` with a
standard Kafka client properties file. It supports the Kafka Platform TLS and
SASL mechanisms, including PEM trust and client certificates, PLAIN, SCRAM,
OAUTHBEARER, and GSSAPI. The file can also set `bootstrap.servers` and
`client.id`. For example:

```properties
bootstrap.servers=broker-1:9093,broker-2:9093
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="registry" password="secret";
ssl.truststore.location=/etc/kafka/ca.pem
ssl.truststore.type=PEM
```

```sh
SCHEMA_REGISTRY_KAFKA_CONFIG=/etc/kafka/client.properties npm run start:schema-registry
```

Explicit `SCHEMA_REGISTRY_KAFKA_BROKERS`, `SCHEMA_REGISTRY_KAFKA_CLIENT_ID`,
`SCHEMA_REGISTRY_KAFKA_TLS`, and `SCHEMA_REGISTRY_KAFKA_SASL_*` variables take
precedence over the file. The individual SASL environment variables continue
to configure PLAIN and SCRAM credentials directly. Set
`SCHEMA_REGISTRY_MODE_MUTABILITY=true` to enable mode updates through the API.

## Use the client

```ts
import { SchemaRegistryClient } from 'kafka-platform/schema-registry';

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

Run the Confluent Java serializer interoperability check with a JDK and Maven.
The check covers Avro, JSON Schema, Protobuf, and referenced schemas.
Maven resolves the pinned serializer dependencies on the first run. Set
`CONFLUENT_SERDES_CLASSPATH` to use an existing dependency classpath.

```sh
npm run test:confluent-serdes
```

## License

Apache License 2.0. See [LICENSE](../LICENSE).
