# Kafka Connect client

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `KafkaConnectRestClient` to manage connectors through a Kafka Connect
worker's REST API. It works alongside `KafkaClient`, so an application can
administer its Kafka cluster and its connector workers from the same TypeScript
project.

```ts
import { KafkaConnectRestClient } from 'kafka-platform/connect';

const connect = new KafkaConnectRestClient({
  baseUrl: process.env.KAFKA_CONNECT_URL ?? 'http://127.0.0.1:8083',
});

const connector = await connect.createConnector({
  name: 'orders-source',
  config: {
    'connector.class': 'com.example.OrdersSourceConnector',
    'tasks.max': '1',
    'topic': 'orders',
  },
});

console.log(connector.name);
console.log(await connect.getConnectorStatus(connector.name));
```

The client accepts a worker base URL, optional default HTTP headers, and an
optional `fetch` implementation. Pass an `AbortSignal` in a request's options
to cancel it. Non-success HTTP responses throw `KafkaConnectRestError`, which
includes the status, method, URL, and decoded response body.

Read worker metadata and health directly:

```ts
const worker = await connect.getWorkerInfo();
const health = await connect.getWorkerHealth();
console.log(worker.kafka_cluster_id, health.status, health.message);
```

`getWorkerHealth()` returns typed `healthy`, `starting`, and `unhealthy` states
from the worker's health endpoint.

## Connector operations

```ts
const plugins = await connect.listConnectorPlugins();
const allPlugins = await connect.listConnectorPlugins({ connectorsOnly: false });
const pluginConfig = await connect.getConnectorPluginConfig(
  'org.apache.kafka.connect.file.FileStreamSourceConnector',
);
const expanded = await connect.listConnectorsExpanded({ expand: ['info', 'status'] });
const config = await connect.getConnectorConfig('orders-source');
const status = await connect.getConnectorStatus('orders-source');
const tasks = await connect.listConnectorTasks('orders-source');
const task = await connect.getConnectorTaskStatus('orders-source', 0);
const offsets = await connect.getConnectorOffsets('orders-source');
const topics = await connect.getConnectorTopics('orders-source');

await connect.pauseConnector('orders-source');
await connect.resumeConnector('orders-source');
await connect.stopConnector('orders-source');
await connect.restartConnector('orders-source', {
  includeTasks: true,
  onlyFailed: true,
});
await connect.restartTask('orders-source', 0);
await connect.patchConnectorConfig('orders-source', { 'tasks.max': '2' });
await connect.alterConnectorOffsets('orders-source', offsets);
await connect.resetConnectorOffsets('orders-source');
await connect.resetConnectorTopics('orders-source');
await connect.deleteConnector('orders-source');

const loggers = await connect.getLoggerLevels();
const connectLogger = await connect.getLoggerLevel('org.apache.kafka.connect');
await connect.setLoggerLevel('org.apache.kafka.connect', 'DEBUG', { scope: 'cluster' });
```

Use `replaceConnectorConfig` to apply a complete connector configuration.
`validateConnectorConfig` asks a worker to validate a plugin configuration
before creating or updating a connector. `getConnectorPluginConfig` retrieves a
plugin's configuration definition. By default, `listConnectorPlugins` returns
connectors; pass `{ connectorsOnly: false }` to include converters, header
converters, transformations, and predicates. `listConnectorsExpanded` returns
connector info, status, or both for every connector. Offset changes return the
worker's message response; pass `null` for an offset to clear one partition.

Logger administration returns current levels and their `last_modified` times.
`setLoggerLevel` defaults to the current worker; pass `{ scope: 'cluster' }` to
apply the level across a distributed Connect cluster. The returned list names
the loggers changed on the current worker. Cluster-scoped changes return an
empty response body.

The client also exposes worker routes for task status, active connector topics,
and source offsets. Offset and topic reset operations are available when the
worker implements those management routes.

The client uses the standard Kafka Connect REST paths for connector listing,
expanded connector views, configuration, status, tasks, plugin discovery and
config metadata, pause, resume, restart, deletion, and logger administration.
It also supports the `stop` route and initial connector state used by workers
that expose those operations.

## Replicate clusters with MirrorMaker 2

Create a directional MirrorMaker 2 flow on a Kafka Connect worker. The flow
contains source, checkpoint, and heartbeat connectors. Topic and group filters,
replication settings, and source or target Kafka client configuration can be
set when the flow is built.

```ts
import {
  KafkaConnectRestClient,
  createKafkaMirrorMaker2Flow,
  deleteKafkaMirrorMaker2Flow,
  getKafkaMirrorMaker2FlowStatus,
  pauseKafkaMirrorMaker2Flow,
  restartKafkaMirrorMaker2Flow,
  resumeKafkaMirrorMaker2Flow,
  stopKafkaMirrorMaker2Flow,
} from 'kafka-platform/connect';

const connect = new KafkaConnectRestClient({
  baseUrl: process.env.KAFKA_CONNECT_URL ?? 'http://127.0.0.1:8083',
});
const flow = await createKafkaMirrorMaker2Flow(connect, {
  source: {
    alias: 'primary',
    bootstrapServers: ['primary-kafka:9092'],
    consumerConfig: { 'isolation.level': 'read_committed' },
  },
  target: {
    alias: 'backup',
    bootstrapServers: ['backup-kafka:9092'],
    producerConfig: { 'compression.type': 'zstd' },
  },
  topics: 'orders.*,payments',
  replicationFactor: 1,
  offsetSyncsTopicReplicationFactor: 1,
  checkpointsTopicReplicationFactor: 1,
  heartbeatsTopicReplicationFactor: 1,
});

const status = await getKafkaMirrorMaker2FlowStatus(connect, flow);
console.log(status.connectors.source?.connector.state);
await pauseKafkaMirrorMaker2Flow(connect, flow);
await resumeKafkaMirrorMaker2Flow(connect, flow);
await restartKafkaMirrorMaker2Flow(connect, flow, { onlyFailed: true });
await stopKafkaMirrorMaker2Flow(connect, flow);
await deleteKafkaMirrorMaker2Flow(connect, flow);
```

For secured clusters, set `clientConfig` on each cluster with Kafka client
properties such as `security.protocol` and `sasl.mechanism`. Use
`connectorConfigOverrides` for additional MirrorMaker connector properties.
`buildKafkaMirrorMaker2ConnectorRequests` returns all three connector requests
for review before they are submitted to the worker. Flow lifecycle helpers
apply each operation to the source, checkpoint, and heartbeat connectors;
restart includes connector tasks by default and accepts the same task filters
as `KafkaConnectRestClient.restartConnector`.

## Run Kafka Connect with the broker

Kafka Connect runs as a worker process and uses the platform broker through
`bootstrap.servers`. A distributed worker needs compacted topics for connector
configuration, source offsets, and status. Set their replication factors to
match the broker cluster.

```properties
bootstrap.servers=127.0.0.1:9092
group.id=connect-cluster
internal.topics.automatic.creation.enable=false
config.storage.topic=connect-configs
config.storage.replication.factor=1
offset.storage.topic=connect-offsets
offset.storage.partitions=25
offset.storage.replication.factor=1
status.storage.topic=connect-status
status.storage.replication.factor=1
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
plugin.path=/opt/kafka/plugins
```

Prepare the worker's internal topics before startup:

```sh
kafka-connect-internal-topics create --worker-config ./worker.properties
```

The command creates compacted config, offset, and status topics with the
worker's configured partition counts, replication factors, and topic overrides.
The config topic uses one partition. The worker can use these topics when
`internal.topics.automatic.creation.enable=false`. The same executable is
available as `connect-internal-topics`.

Start the distributed worker with the Kafka Connect distribution:

```sh
export KAFKA_CONNECT_HOME=/opt/kafka
connect-distributed ./worker.properties
```

The `connect-distributed`, `connect-standalone`, and `connect-mirror-maker`
commands in this package start the matching Apache Kafka distribution launcher
and pass through its arguments. Set `KAFKA_CONNECT_HOME` to the Kafka
installation directory, or pass `home` to `launchKafkaConnectWorker` when
starting a worker from TypeScript. The distribution and Java runtime provide
the worker process and connector plugins.

```ts
import { launchKafkaConnectWorker } from 'kafka-platform/connect';

const worker = launchKafkaConnectWorker({
  mode: 'distributed',
  home: process.env.KAFKA_CONNECT_HOME,
  config: './worker.properties',
  env: { KAFKA_HEAP_OPTS: '-Xms512m -Xmx2g' },
});

worker.once('close', (code) => {
  console.log(`Kafka Connect worker exited with ${code}`);
});
```

Use `mode: 'standalone'` to pass connector property files after the worker
configuration, or `mode: 'mirror-maker'` to pass MirrorMaker 2 options such as
`--clusters`. The returned child process supports standard Node.js lifecycle
events and signals.

The broker compatibility suite runs the Apache Kafka Connect worker with a
file source and file sink connector, then checks produced records, connector
status, and source offsets. Run it with `npm run test:kafka4`. It uses the
`apache/kafka:4.4.0` container by default; `KAFKA_CONNECT_IMAGE` can select a
different image. To run an installed Kafka distribution, set
`KAFKA_CONNECT_HOME` to its installation directory. CI runs this check with its
Kafka 4.x compatibility matrix.
