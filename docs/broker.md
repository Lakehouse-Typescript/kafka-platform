# Run a broker

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The [local quickstart](../README.md#quickstart) starts one broker and one
KRaft controller in the same process. The broker serves client requests and
stores records. The controller manages topics, replicas, and cluster metadata.
Use this setup for local development, then follow the multi-node guide to run
brokers and controllers across a cluster.

Kafka Platform supports broker-only, controller-only, and combined servers.
Set `process.roles=broker`, `process.roles=controller`, or
`process.roles=broker,controller` in the properties file used with
`kafka-server` and `kafka-storage format`.

On this page

- [Configure listeners and storage](#configure-listeners-and-storage)
- [Start a multi-node cluster](#start-a-multi-node-cluster)
- [Set retention and broker defaults](#set-retention-and-broker-defaults)
- [Start a broker from TypeScript](#start-a-broker-from-typescript)
- [Inspect a running broker](#inspect-a-running-broker)

## Configure listeners and storage

Use `kafka-storage format` once per node, with a shared cluster ID, a unique
node ID, and an empty data directory. It writes `meta.properties` and a KRaft
bootstrap snapshot. Start the broker with the same node ID and directories.
On restart, reuse those directories to recover metadata and records.

Controller nodes bind the listeners named by `controller.listener.names`.
Broker-only nodes use `controller.quorum.voters` for a static quorum or
`controller.quorum.bootstrap.servers` for a dynamic quorum. Dynamic bootstrap
servers are comma-separated `host:port` addresses; bracket IPv6 addresses, for
example `[2001:db8::10]:9093`.

```properties
# Broker-only node using a dynamic controller quorum
process.roles=broker
node.id=4
log.dirs=./data/kafka-broker
controller.listener.names=CONTROLLER
controller.quorum.bootstrap.servers=controller-1:9093,controller-2:9093,controller-3:9093
```

```properties
# Controller-only node in the same quorum
process.roles=controller
node.id=1
log.dirs=./data/kafka-controller
controller.listener.names=CONTROLLER
listeners=CONTROLLER://controller-1:9093
controller.quorum.bootstrap.servers=controller-1:9093,controller-2:9093,controller-3:9093
```

For a static quorum, configure the same `controller.quorum.voters` list on
brokers and controllers. For a dynamic quorum, format each initial controller
with the shared initial-controller set; broker-only nodes use their bootstrap
server list to discover the active quorum and follow its metadata log.

For automatic membership, set
`controller.quorum.auto.join.enable=true` on controller nodes in a dynamic
quorum. A joining controller catches up as an observer, then adds its current
storage directory to the voter set. This also replaces an older voter entry
when the node ID matches and the storage directory has changed. For a planned
removal, stop the controller first, then remove its voter entry from the
quorum.
Controllers send their configured listener endpoints to the active leader when
their local voter metadata needs an update. Dynamic quorum endpoint changes are
stored in the metadata log, while static quorum endpoint changes are kept in
the active leader's state.

| Setting | CLI option | Environment variable | Properties file |
| --- | --- | --- | --- |
| Node ID | `--node-id` | `KAFKA_NODE_ID` | `node.id` |
| Data directories | `--log-dir` | `KAFKA_LOG_DIR` | `log.dirs`, `metadata.log.dir` |
| Broker bind endpoint | `--host`, `--port` | `KAFKA_HOST`, `KAFKA_PORT` | broker entry in `listeners` |
| Broker advertised endpoint | `--advertised-host`, `--advertised-port` | `KAFKA_ADVERTISED_HOST`, `KAFKA_ADVERTISED_PORT` | broker entry in `advertised.listeners` |
| Broker rack | `--broker-rack` | `KAFKA_BROKER_RACK` | `broker.rack` |
| Fetch replica selector | `--replica-selector` | `KAFKA_REPLICA_SELECTOR` | `replica.selector.class` |
| Consumer group rack-aware assignment | `--group-consumer-rack-aware-assignment-enabled` | `KAFKA_GROUP_CONSUMER_RACK_AWARE_ASSIGNMENT_ENABLED` | `group.consumer.rack.aware.assignment.enable` |
| Controller bind address | `--controller-bind-host` | `KAFKA_CONTROLLER_BIND_HOST` | controller entry in `listeners` |
| Controller quorum auto-join | `--controller-quorum-auto-join-enable` | `KAFKA_CONTROLLER_QUORUM_AUTO_JOIN_ENABLE` | `controller.quorum.auto.join.enable` |
| Controller quorum election timeout | `--controller-quorum-election-timeout-ms` | `KAFKA_CONTROLLER_QUORUM_ELECTION_TIMEOUT_MS` | `controller.quorum.election.timeout.ms` |
| Controller quorum fetch timeout | `--controller-quorum-fetch-timeout-ms` | `KAFKA_CONTROLLER_QUORUM_FETCH_TIMEOUT_MS` | `controller.quorum.fetch.timeout.ms` |
| Controller quorum request timeout | `--controller-quorum-request-timeout-ms` | `KAFKA_CONTROLLER_QUORUM_REQUEST_TIMEOUT_MS` | `controller.quorum.request.timeout.ms` |

Controller quorum timers use Kafka 4.4 defaults: election timeout 1000 ms,
fetch timeout 2000 ms, and request timeout 2000 ms. Each value accepts a
positive integer in milliseconds through the CLI, environment, or properties
file.

Set `broker.rack` on each broker to advertise its rack. The default
`LeaderSelector` serves consumer Fetch requests from the leader.
`replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector`
enables same-rack preferred replicas when clients send a rack ID. The CLI also
accepts `rack-aware` for that selector. Broker endpoint entries can include an
optional rack as `nodeId,host,port,rack`.
Consumer group assignment also uses broker rack metadata. Set
`group.consumer.rack.aware.assignment.enable=true` on each broker and configure
`rackId` on members using the consumer group protocol to enable rack-aware
`uniform` and `range` placement. Its default is `false`.

The broker and controller bind to `127.0.0.1` by default. Broker clients use
port 9092. To accept connections from other hosts, bind the broker to an
address clients can reach and enable SASL or verified client certificates.
Client certificate common names map to `User:<CN>` principals by default; a
`tlsClientPrincipalMapper` can provide a custom mapping. Controller mutual TLS
protects remote controller access and clusters with authenticated broker
listeners, while loopback development can use the default local setup.

`listeners` accepts multiple named broker endpoints and the configured
controller endpoint. Broker endpoints accept `PLAINTEXT`, `SASL_PLAINTEXT`,
`SSL`, or `SASL_SSL`; `listener.security.protocol.map` assigns protocols to
custom listener names. Set `inter.broker.listener.name` to select the listener
brokers use for replication and internal requests. `advertised.listeners`
provides the client-facing endpoint for each named listener.

```properties
process.roles=broker
node.id=4
log.dirs=./data/kafka-broker
controller.listener.names=CONTROLLER
controller.quorum.bootstrap.servers=controller-1:9093,controller-2:9093,controller-3:9093
listeners=INTERNAL://0.0.0.0:9092,CLIENT://0.0.0.0:9094
advertised.listeners=INTERNAL://broker-4.internal:9092,CLIENT://broker.example.com:9094
listener.security.protocol.map=INTERNAL:SASL_SSL,CLIENT:SASL_SSL
inter.broker.listener.name=INTERNAL
listener.name.internal.sasl.enabled.mechanisms=SCRAM-SHA-512
listener.name.client.sasl.enabled.mechanisms=SCRAM-SHA-512
```

For TLS listeners, provide PEM files with the `--tls-*` options or matching
environment variables. Kafka PEM properties such as
`listener.name.internal.ssl.keystore.certificate.chain`,
`listener.name.internal.ssl.keystore.key`, and
`listener.name.internal.ssl.truststore.certificates` can configure each
listener's certificate and trust chain. Set `ssl.client.auth` or its
listener-specific form to `requested` or `required` to request client
certificates. CLI options override matching environment variables, environment
variables override properties-file values, and file values override built-in
defaults.

`kafka-server` reads the KRaft role, quorum, storage, listener, and supported
broker settings from the properties file. Common supported broker keys include
`num.partitions`, `default.replication.factor`,
`offsets.topic.replication.factor`, `offsets.topic.num.partitions`,
`transaction.state.log.num.partitions`, `min.insync.replicas`,
`unclean.leader.election.enable`, `auto.leader.rebalance.enable`,
`leader.imbalance.check.interval.seconds`, `replica.lag.time.max.ms`,
`num.replica.fetchers`, `replica.fetch.max.bytes`,
`replica.fetch.response.max.bytes`, `replica.fetch.min.bytes`,
`replica.fetch.wait.max.ms`, `replica.fetch.backoff.ms`,
`replica.socket.timeout.ms`, `replica.high.watermark.checkpoint.interval.ms`,
`controlled.shutdown.enable`, `auto.create.topics.enable`,
`socket.request.max.bytes`, `message.max.bytes`, `max.connections`,
`max.connections.per.ip`, `connections.max.idle.ms`,
`connections.max.reauth.ms`, `producer.id.expiration.ms`,
`transaction.max.timeout.ms`, `transaction.two.phase.commit.enable`, and
`transaction.partition.verification.enable`, `log.index.interval.bytes`, and
`log.index.size.max.bytes`. Client telemetry uses `telemetry.max.bytes`.

`message.max.bytes` defaults to 1,048,588 bytes. `socket.request.max.bytes`
defaults to 100 MiB and controls the complete request frame independently.
Set `message.max.bytes` dynamically with the broker config resource. An empty
resource name sets the cluster default; a broker ID sets that broker's value.
Topics inherit the effective broker value by default. Use `max.message.bytes`
to override it for one topic. `log.segment.bytes` and `log.roll.ms` support the same dynamic scope and
update existing topics that inherit `segment.bytes` or `segment.ms`. Log
retention, local retention, and remote-copy lag defaults are dynamic as well;
committed updates refresh topics that inherit those settings.
`log.roll.jitter.ms` supplies the dynamic default for `segment.jitter.ms`.
Each active segment keeps its sampled jitter. Changed
defaults apply as new segments are created.
`log.index.interval.bytes` and `log.index.size.max.bytes` supply dynamic
defaults for the topic settings `index.interval.bytes` and `segment.index.bytes`.
The broker refreshes those topic defaults after committed config changes and
rolls a segment when either sparse index reaches its configured capacity.
`log.cleaner.delete.retention.ms`, `log.cleaner.min.cleanable.ratio`,
`log.cleaner.min.compaction.lag.ms`, and
`log.cleaner.max.compaction.lag.ms` supply defaults for compacted topics.
Topic-level settings take precedence. Changes to the compaction ratio and lag
update existing partition logs.
`log.cleanup.policy` sets the default policy for user topics. A topic
override takes precedence. Coordinator-managed topics keep their required cleanup policies.
`min.insync.replicas` also accepts a dynamic cluster default and per-broker
override. For `acks=all` writes, topics inherit this default unless they
set their own value.
`unclean.leader.election.enable` defaults to `false` and can be set in the
properties file, with `--unclean-leader-election-enable`, or through the
cluster broker config resource. Topics can override the setting. When enabled,
the controller checks every five minutes for partitions with an empty set of active in-sync replicas
and promotes an active assigned replica, marking it as recovering. An explicit
admin `unclean` election is available immediately and follows Kafka's admin
election behavior.
`auto.leader.rebalance.enable` defaults to `true`; the controller checks every
`leader.imbalance.check.interval.seconds` (default `300`) and returns eligible
partitions to their preferred replicas. Both settings are read-only broker
properties and can be configured in the properties file, through
`KAFKA_AUTO_LEADER_REBALANCE_ENABLE` and
`KAFKA_LEADER_IMBALANCE_CHECK_INTERVAL_SECONDS`, or with
`--auto-leader-rebalance-enable` and
`--leader-imbalance-check-interval-seconds`.
`controlled.shutdown.enable` defaults to `true`. On close, the broker asks the
controller to transfer local partition leadership to available in-sync replicas.
It waits up to 10 seconds for active brokers to apply the committed leadership
metadata. Configure controlled shutdown in the properties file,
with `KAFKA_CONTROLLED_SHUTDOWN_ENABLE`, or with
`--controlled-shutdown-enable`; `--no-controlled-shutdown-enable` disables
controlled leadership transfer.

The broker finishes shutdown by asking the controller to fence it. The
controller gives this final heartbeat a one-second budget for quorum
confirmation. Broker registration and partition changes count time spent
in the metadata queue toward their commit timeouts.

After an election, brokers retry registration with the active controller.
The controller confirms the committed broker epoch and incarnation before
returning success. Followers use the last shared leader epoch to reconcile
their metadata logs and verify the retained records on the next fetch.

Follower replication uses Kafka's Fetch limits and timing defaults:
`replica.fetch.max.bytes` is 1 MiB per partition,
`replica.fetch.response.max.bytes` is 10 MiB per response,
`replica.fetch.min.bytes` is 1, `replica.fetch.wait.max.ms` is 500,
`replica.fetch.backoff.ms` is 1,000, and `replica.socket.timeout.ms` is
30,000. The leader returns the first batch when it exceeds a Fetch byte limit
so replication can continue. Keep the socket timeout at least as long as the
Fetch wait, and keep the Fetch wait below `replica.lag.time.max.ms`.
`num.replica.fetchers` defaults to `1` and controls the number of independent
workers for each source broker. Set these startup settings in the properties
file, with their matching `KAFKA_*` environment variables, or with the
`--num-replica-fetchers`, `--replica-fetch-max-bytes`,
`--replica-fetch-response-max-bytes`, `--replica-fetch-min-bytes`,
`--replica-fetch-wait-max-ms`, `--replica-fetch-backoff-ms`, and
`--replica-socket-timeout-ms` options. The broker reports their effective
values through DescribeConfigs.
The broker saves changed partition high watermarks at startup, every
`replica.high.watermark.checkpoint.interval.ms` (default `5000` milliseconds),
and on clean shutdown. Configure the read-only interval in the properties file,
with `KAFKA_REPLICA_HIGH_WATERMARK_CHECKPOINT_INTERVAL_MS`, or with
`--replica-high-watermark-checkpoint-interval-ms`. DescribeConfigs reports the
effective interval.
`compression.type` also accepts dynamic cluster-default and per-broker updates.
Topics inherit this default unless they specify their own value. The broker
applies the effective setting as it writes each data batch.
`compression.gzip.level`, `compression.lz4.level`, and
`compression.zstd.level` set codec levels for topic re-encoding. Their defaults
are `-1`, `9`, and `3`, with valid ranges of `-1` or `1–9`, `1–17`, and
`-131072–22`. Configure broker defaults in the properties file or with
`--compression-gzip-level`, `--compression-lz4-level`, and
`--compression-zstd-level`; `KAFKA_COMPRESSION_GZIP_LEVEL`,
`KAFKA_COMPRESSION_LZ4_LEVEL`, and `KAFKA_COMPRESSION_ZSTD_LEVEL` provide
environment-variable values. Topic settings override broker defaults, and
cluster-wide updates apply to topics that inherit the broker settings.
The `KafkaClient` and console producer also accept the three level settings for
producer-side compression.

Log configuration includes `log.segment.bytes`, `log.index.interval.bytes`,
`log.index.size.max.bytes`, `log.roll.ms` or `log.roll.hours`,
`log.roll.jitter.ms`, `log.retention.ms`, `log.retention.minutes` or
`log.retention.hours`, `log.retention.bytes`, `log.local.retention.ms`,
`log.local.retention.bytes`, `log.remote.copy.lag.ms`,
`log.remote.copy.lag.bytes`, and `log.retention.check.interval.ms`. The `ms`
forms take precedence over the corresponding hours or minutes forms.
Log durability settings include `log.flush.interval.messages`,
`log.flush.interval.ms`, and `log.flush.scheduler.interval.ms`. The message
threshold defaults to `9223372036854775807`; the time threshold defaults to the
scheduler interval, which also defaults to `9223372036854775807` milliseconds.
Set broker defaults with `--log-flush-interval-messages`,
`--log-flush-interval-ms`, or `--log-flush-scheduler-interval-ms`, or configure
the corresponding broker properties. Per-topic `flush.messages` syncs before
the append that reaches its threshold is acknowledged. Per-topic `flush.ms` is
checked on each scheduler interval. With the default thresholds, the operating
system manages routine writeback and the broker syncs pending data on shutdown.
`remote.log.copy.disable=true` pauses new uploads, keeps existing remote
segments available, and applies topic retention while copying is paused.
`remote.log.delete.on.disable=true` removes tracked remote segments when
`remote.storage.enable` is set to `false`; both remote log controls default to
`false`.
`file.delete.delay.ms` controls how long removed segment files remain on disk
before cleanup. Its broker default is 60 seconds; configure the default with
`log.segment.delete.delay.ms`, `--log-segment-delete-delay-ms`, or
`KAFKA_LOG_SEGMENT_DELETE_DELAY_MS`. A topic value overrides the broker default.
`max.decompressed.message.bytes` sets the maximum decompressed size for an
individual record, from 1 through `2147483639` bytes. Its broker default is
64 MiB. Topic values override that default. Produce validation also bounds each
decompressed batch to 64 MiB or the configured record limit, whichever is larger.
Produce validation,
compaction, and timestamp-based offset lookup use the effective topic value.
Set the broker default in the properties file with
`max.decompressed.message.bytes`, or use `--max-decompressed-message-bytes` or
`KAFKA_MAX_DECOMPRESSED_MESSAGE_BYTES`.
Group configuration includes `group.initial.rebalance.delay.ms`,
`group.consumer.heartbeat.interval.ms`, `group.consumer.session.timeout.ms`,
`group.consumer.assignors`, `group.consumer.rack.aware.assignment.enable`,
`group.consumer.migration.policy`,
`group.consumer.max.size`, `group.max.size`,
`group.share.heartbeat.interval.ms`, `group.share.session.timeout.ms`,
`group.share.max.size`, `group.share.delivery.count.limit`,
`group.share.record.lock.duration.ms`,
`group.share.partition.max.record.locks`,
`group.share.max.share.sessions`, `group.streams.assignors`,
`group.streams.heartbeat.interval.ms`, `group.streams.session.timeout.ms`,
`group.streams.max.size`,
`group.streams.num.standby.replicas`, `group.streams.max.standby.replicas`,
and `group.streams.rack.aware.assignment.tags`. Kafka Platform also accepts
`group.streams.internal.topic.creation.timeout.ms` for Streams internal topic
creation. Metadata snapshot settings use
`metadata.log.max.record.bytes.between.snapshots` and
`metadata.log.max.snapshot.interval.ms`; the share coordinator also accepts
its `share.coordinator.*` settings.

Security properties include `sasl.enabled.mechanisms`,
`sasl.mechanism.inter.broker.protocol`, Kerberos service and keytab settings,
delegation token lifetime settings, `super.users`, and
`allow.everyone.if.no.acl.found`. Set
`authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer`
to enable the built-in ACL authorizer. Set
`kafka.platform.authorizer.module` to load a TypeScript policy module; the
matching CLI option and environment variable are `--authorizer-module` and
`KAFKA_AUTHORIZER_MODULE`. The module exports `createKafkaAuthorizer(context)`
or a default factory. The broker also reads
`transaction.partition.verification.enable`,
`transaction.max.timeout.ms`, and `transaction.two.phase.commit.enable`.
Set `kafka.platform.sasl.plain.authenticator.module` and
`kafka.platform.sasl.oauthbearer.authenticator.module` to load the custom
authentication callbacks described in the [security guide](security.md).

Storage formatting saves the controller endpoint. By default it is
`127.0.0.1:9093` with listener name `CONTROLLER`. Set `--controller-host`,
`--controller-port`, and `--controller-listener` to save the endpoint that
cluster peers can reach. Set the broker's advertised hostname to an address
that clients can reach. [Configure TLS](security.md#encrypt-connections-with-tls)

For a multi-node cluster, bind the controller listener to a peer-reachable
address with `--controller-bind-host` and configure controller mutual TLS with
`--controller-tls-cert-file`, `--controller-tls-key-file`, and
`--controller-tls-ca-file`. Peer certificate common names become `User:<CN>`
principals; a TypeScript server can provide a custom
`controllerTlsClientPrincipalMapper`.

Repeat `--log-dir` in the same order when formatting and starting a node
with multiple data directories. The first directory holds the metadata log.
The broker allocates partition logs across the configured directories.

## Start a multi-node cluster

1. Generate a shared cluster ID with `kafka-storage random-uuid`. Generate a
   separate UUID for each initial controller's directory ID.
2. Format each node with its own `--node-id`, `--controller-host`, and
   `--controller-port`. Repeat
   `--controller-voter nodeId,directoryId,host,port` for every initial voter.
   Use the same voter list on every node.
3. Start each broker with the same broker endpoint list. For example, use
   `--broker 1,kafka-1,9092,rack-a --broker 2,kafka-2,9092,rack-b` on both
   nodes.
   `KAFKA_BROKERS` accepts the same entries separated by semicolons.
4. Set `--default-replication-factor` to the replica count for newly created
   topics. Topic creation can also supply a replication factor or explicit
   partition assignments.

To join an existing quorum as a controller observer, format the node with its
own identity and endpoint and the existing voter list. Use the directory ID
printed by the formatter to add it after it catches up.
[Inspect and change the quorum](protocol.md#controller-quorum)

The first assigned replica starts as partition leader. Followers fetch from
that leader and reconcile leader epochs when Fetch v12 or later is available.
The controller commits changes to the in-sync replica set (ISR). The default
lag threshold is 30 seconds. Set `--replica-lag-time-max-ms` or
`KAFKA_REPLICA_LAG_TIME_MAX_MS` to change it. A Produce request with
`acks: -1` waits for the record to reach the partition high watermark.
Consumers send their rack ID in Fetch v11 and later. With the rack-aware
selector enabled, the broker reports a same-rack in-sync replica as the
preferred read replica, and the consumer routes subsequent Fetch requests to it.

## Start with a static controller quorum

`kafka-storage format` and `kafka-server` read Kafka's static quorum settings
from `--config`. Set `node.id`, `log.dirs`, `controller.listener.names`, and
`controller.quorum.voters` in each node's properties file. Use the same voter
entries on every node, with each entry written as `nodeId@host:port`.

```properties
process.roles=broker,controller
node.id=1
log.dirs=./data/kafka
controller.listener.names=CONTROLLER
listeners=CONTROLLER://127.0.0.1:9093
controller.quorum.voters=1@127.0.0.1:9093
```

Format with a shared cluster ID, then start using the same properties file.
The configuration creates a static KRaft quorum with `kraft.version=0`.

```sh
CLUSTER_ID=$(./node_modules/.bin/kafka-storage random-uuid)
./node_modules/.bin/kafka-storage format --config ./server.properties --cluster-id="$CLUSTER_ID"
./node_modules/.bin/kafka-server --config ./server.properties \
  --controller-tls-cert-file ./data/kafka/controller.crt \
  --controller-tls-key-file ./data/kafka/controller.key \
  --controller-tls-ca-file ./data/kafka/controller.crt
```

For multiple controllers, list every controller in `controller.quorum.voters`
and use the corresponding `node.id` and `listeners` values on each node. The
server also accepts `--controller-quorum-voters` with the same comma-separated
`nodeId@host:port` syntax. Programmatic deployments can pass
`staticControllerVoters` to `formatKafkaStorage()` and `KafkaBrokerServer`.

Use `alterPartitionReassignments()` and `listPartitionReassignments()` to
move partition replicas and track progress. Use `unregisterBroker(brokerId)`
to remove a broker registration through the controller. The controller
commits ISR and eligible leader replica (ELR) updates before removal.
[Replica administration](protocol.md#replica-administration)

## Set retention and broker defaults

Run `npm start -- --help` for broker flags and
`node dist/bin/kafka-storage.js --help` for storage commands. Broker options
also have corresponding `KAFKA_*` environment variables.

Inspect API support across a cluster with `kafka-cluster api-versions`. Use
`--bootstrap-server` for brokers or `--bootstrap-controller` for controllers.
Both options accept comma-separated seed addresses. Pass `--command-config`
with PEM TLS files or SASL credentials to connect to secured listeners.

Inspect formatted directories with
`node dist/bin/kafka-storage.js info --config server.properties`. Use
`node dist/bin/kafka-storage.js version-mapping --release-version 4.4` to
display the cluster feature levels for Kafka 4.4, or
`node dist/bin/kafka-storage.js feature-dependencies --feature eligible.leader.replicas.version=1`
to display the metadata version required by that feature level.

| Setting | Default | CLI option |
| --- | --- | --- |
| Automatic topic creation | Enabled | `--auto-create-topics`, `--no-auto-create-topics` |
| Partitions and replicas for new topics | 1 each | `--default-partitions`, `--default-replication-factor` |
| Consumer offsets topic replicas | Up to 3, capped by configured broker count | `--offsets-topic-replication-factor` (`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR`) |
| Consumer offsets topic partitions | 50 | `--offsets-topic-partitions` (`KAFKA_OFFSETS_TOPIC_PARTITIONS`) |
| Transaction state topic partitions | 50 | `--transaction-state-topic-partitions` (`KAFKA_TRANSACTION_STATE_TOPIC_PARTITIONS`) |
| Minimum ISR for `acks=all` writes | 1 | `--min-in-sync-replicas` (`KAFKA_MIN_IN_SYNC_REPLICAS`) or `min.insync.replicas` |
| Follower Fetch per-partition and response limits | 1 MiB; 10 MiB | `replica.fetch.max.bytes`, `replica.fetch.response.max.bytes` |
| Follower Fetch minimum, wait, and error backoff | 1 byte; 500 ms; 1 second | `replica.fetch.min.bytes`, `replica.fetch.wait.max.ms`, `replica.fetch.backoff.ms` |
| Follower fetch workers and socket timeout | 1 per source broker; 30 seconds | `num.replica.fetchers`, `replica.socket.timeout.ms` |
| High watermark checkpoint interval | 5 seconds | `replica.high.watermark.checkpoint.interval.ms`, `--replica-high-watermark-checkpoint-interval-ms` |
| Request frame limit | 100 MiB | `socket.request.max.bytes`, `--max-request-bytes` |
| Response frame limit | 100 MiB | `--max-response-bytes` |
| Record batch limit | 1,048,588 bytes | `message.max.bytes`, `--max-batch-bytes` |
| Client telemetry payload limit | 1 MiB | `telemetry.max.bytes`, `--telemetry-max-bytes` (`KAFKA_TELEMETRY_MAX_BYTES`) |
| Aggregate in-flight request budget | 512 MiB | `--max-buffered-request-bytes` |
| In-flight request budget per IP | Derived from the request frame limit and aggregate budget | `--max-buffered-request-bytes-per-ip` (`KAFKA_MAX_BUFFERED_REQUEST_BYTES_PER_IP`) |
| Aggregate in-flight data response budget | 512 MiB | `--max-buffered-response-bytes` (`KAFKA_MAX_BUFFERED_RESPONSE_BYTES`) |
| In-flight response budget per IP | Derived from the response frame limit and aggregate budget | `--max-buffered-response-bytes-per-ip` (`KAFKA_MAX_BUFFERED_RESPONSE_BYTES_PER_IP`) |
| Simultaneous connections | 10,000 total and 1,000 per IP | `--max-connections`, `--max-connections-per-ip` |
| Idle connection timeout | 10 minutes | `--connections-max-idle-ms` (0 disables) |
| Maximum SASL session lifetime | Disabled | `--connections-max-reauth-ms` (`KAFKA_CONNECTIONS_MAX_REAUTH_MS`; 0 disables) |
| Deadline to receive a complete request frame | 5 minutes | `--request-receive-timeout-ms` (`KAFKA_REQUEST_RECEIVE_TIMEOUT_MS`; 0 disables) |
| Response write deadline | 30 seconds | `--response-write-timeout-ms` (`KAFKA_RESPONSE_WRITE_TIMEOUT_MS`; 0 disables) |
| Idle producer ID expiration | 1 day | `--producer-id-expiration-ms` |
| Maximum client transaction timeout | 15 minutes | `transaction.max.timeout.ms`, `--max-transaction-timeout-ms` (`KAFKA_MAX_TRANSACTION_TIMEOUT_MS`) |
| Two-phase commit with an external coordinator | Disabled | `transaction.two.phase.commit.enable`, `--transaction-two-phase-commit-enabled` / `--no-transaction-two-phase-commit-enabled` (`KAFKA_TRANSACTION_TWO_PHASE_COMMIT_ENABLED`) |
| Legacy transactional Produce verification | Enabled | `transaction.partition.verification.enable`, `--transaction-partition-verification-enabled` / `--no-transaction-partition-verification-enabled` (`KAFKA_TRANSACTION_PARTITION_VERIFICATION_ENABLED`) |
| Segment roll size | 1 GiB | `--log-segment-bytes` |
| Record batch compression | Producer codec | `compression.type`, `--compression-type` (`KAFKA_COMPRESSION_TYPE`); topic overrides accept `producer`, `uncompressed`, `gzip`, `snappy`, `lz4`, or `zstd` |
| Record batch compression levels | Gzip -1; LZ4 9; Zstandard 3 | `compression.gzip.level`, `compression.lz4.level`, `compression.zstd.level`; matching broker CLI flags and `KAFKA_COMPRESSION_*_LEVEL` variables |
| Maximum decompressed record size | 64 MiB | `max.decompressed.message.bytes`, `--max-decompressed-message-bytes` (`KAFKA_MAX_DECOMPRESSED_MESSAGE_BYTES`); topic values override the broker default |
| Index entry interval and maximum index size | 4 KiB; 10 MiB | `--log-index-interval-bytes`, `--log-index-size-max-bytes` (`KAFKA_LOG_INDEX_INTERVAL_BYTES`, `KAFKA_LOG_INDEX_SIZE_MAX_BYTES`) |
| Segment roll age and retention age | 7 days each | `--log-segment-ms`, `--log-roll-jitter-ms`, `--log-retention-ms` |
| Deleted segment file cleanup delay | 60 seconds | `log.segment.delete.delay.ms`, `--log-segment-delete-delay-ms` (`KAFKA_LOG_SEGMENT_DELETE_DELAY_MS`); topic override: `file.delete.delay.ms` |
| Retention size per partition | Unlimited | `--log-retention-bytes` |
| Local retention age and size | Inherit topic retention (`-2`) | `--log-local-retention-ms`, `--log-local-retention-bytes` (`KAFKA_LOG_LOCAL_RETENTION_MS`, `KAFKA_LOG_LOCAL_RETENTION_BYTES`) |
| Remote segment upload lag | 0 ms uploads immediately; -1 byte lag follows local.retention.bytes | `--log-remote-copy-lag-ms`, `--log-remote-copy-lag-bytes` (`KAFKA_LOG_REMOTE_COPY_LAG_MS`, `KAFKA_LOG_REMOTE_COPY_LAG_BYTES`) |
| Remote segment copy and deletion | Copy enabled; delete-on-disable disabled | `remote.log.copy.disable`, `remote.log.delete.on.disable` |
| Message timestamps | Producer CreateTime; up to 1 hour in the future | `log.message.timestamp.type`, `log.message.timestamp.before.max.ms`, `log.message.timestamp.after.max.ms` |
| Cleanup check interval | 5 minutes | `--log-retention-check-interval-ms` |
| Append sync batching delay | 1 ms | `--log-append-sync-interval-ms` (`KAFKA_LOG_APPEND_SYNC_INTERVAL_MS`; 0 syncs immediately) |
| Metadata snapshot thresholds | 20 MiB of metadata records or 1 hour | `--metadata-snapshot-max-record-bytes-between-snapshots`, `--metadata-snapshot-max-interval-ms` |
| Share state snapshots and pruning | 500 updates; 5 minutes for idle snapshots and pruning | `--share-coordinator-snapshot-update-records-per-snapshot`, `--share-coordinator-cold-partition-snapshot-interval-ms`, `--share-coordinator-state-topic-prune-interval-ms` |
| Share state replication wait | 5 seconds | `--share-coordinator-write-timeout-ms` |

The consumer offsets topic uses its own replica count, independent of the default
for user-created topics. Use `alterPartitionReassignments()` to apply the
configured replica count to an existing offsets topic.
The offsets and transaction state partition counts apply when their topics are
created. Keep the settings consistent across brokers in a cluster.

Small concurrent appends can share a data sync during the configured delay.
With the default 1 ms setting, record sets of 8 KiB or larger bypass that delay
for lower latency, while appends arriving together can still share one write
and sync. Acknowledgements wait until their record data is synced. Set the
delay to `0` to sync each append immediately, or choose a longer delay to
extend batching across larger record sets.

Legacy transactional Produce requests verify that a partition belongs to the
active transaction before its first write. Verification is enabled by default;
performance-sensitive deployments can turn it off. Produce requests using
transaction protocol version 2 enroll partitions implicitly.

Clean shutdowns persist CRC-protected batch indexes and segment metadata.
Startup uses these checkpoints to restore batch, timestamp, producer, and
transaction indexes quickly; recovery after an unclean shutdown validates the
record batches from the segment data.

The aggregate request budget accounts for buffered frame storage and 2 KiB of
request bookkeeping for each decoded frame. This keeps memory predictable for
both large requests and compact request bursts.

The aggregate response budget limits the combined data held while Fetch,
ShareFetch, and controller Fetch responses are prepared and written. Requests
wait in FIFO order for response capacity while their connections stay paused.
A response write that remains backpressured beyond the write deadline closes
that client connection and releases its reserved capacity. The queue is bounded
by the broker's simultaneous connection limit.

Set a retention age or size limit to `-1` to disable that limit. Retention
reclaims complete inactive segments at or below the high watermark. Topics
can override log settings through `createTopics()` or
`incrementalAlterConfigs()`. User topics default to delete retention. The
internal offsets and transaction topics default to compaction.
[Topic settings and compaction](protocol.md#topic-settings-and-compaction)

The share-group state topic uses full snapshots after 500 updates, with an
idle-partition snapshot and safe log pruning every five minutes. Pruning follows
the oldest committed snapshot needed to recover active share partitions. State
writes wait up to five seconds for replication before returning success. Tune
these settings with the `--share-coordinator-*` options when the workload calls
for a different recovery and write-volume balance.

Connection caps apply across broker and controller listeners. Capacity is
reserved as each socket is accepted, and idle sockets close after the
configured timeout when their request queue is clear. Set the matching
`KAFKA_MAX_CONNECTIONS`, `KAFKA_MAX_CONNECTIONS_PER_IP`, and
`KAFKA_CONNECTIONS_MAX_IDLE_MS` environment variables to tune these limits.

| Group settings | Consumer groups | Share groups | Streams groups |
| --- | --- | --- | --- |
| Classic initial rebalance delay | 3 seconds | N/A | N/A |
| Heartbeat interval | 5 seconds | 5 seconds | 5 seconds |
| Session timeout | 45 seconds | 45 seconds | 2,147,483,639 ms (about 68 years) |
| Assignors | `uniform,range` | `simple` | `sticky` |
| Maximum group size | 2,147,483,647 | 200 | 2,147,483,647 |
| Delivery attempts | N/A | 5 | N/A |
| Record lock duration | N/A | 30 seconds | N/A |
| Record locks per partition | N/A | 2,000 | N/A |
| Share sessions per broker | N/A | 2,000 | N/A |
| Standby task replicas | N/A | N/A | 0 (maximum 2) |

Use `--group-consumer-heartbeat-interval-ms`,
`--group-consumer-session-timeout-ms`, `--group-consumer-assignors`, and
`--group-consumer-max-size` to tune the consumer protocol. Use
`--group-consumer-rack-aware-assignment-enabled` or
`KAFKA_GROUP_CONSUMER_RACK_AWARE_ASSIGNMENT_ENABLED` to enable rack-aware
assignment for the consumer group protocol. Use
`--group-share-heartbeat-interval-ms`, `--group-share-session-timeout-ms`, and
`--group-share-max-size` for share groups.
Set share fetch limits with `--group-share-delivery-count-limit`
(`KAFKA_GROUP_SHARE_DELIVERY_COUNT_LIMIT`),
`--group-share-record-lock-duration-ms` (`KAFKA_GROUP_SHARE_RECORD_LOCK_DURATION_MS`),
`--group-share-partition-max-record-locks` (`KAFKA_GROUP_SHARE_PARTITION_MAX_RECORD_LOCKS`),
and `--group-share-max-sessions` (`KAFKA_GROUP_SHARE_MAX_SESSIONS`). The same
values are available as `groupShareDeliveryCountLimit`,
`groupShareRecordLockDurationMs`, `groupSharePartitionMaxRecordLocks`, and
`groupShareMaxSessions` on `KafkaBrokerServerOptions`.
Set the group configuration `share.auto.offset.reset` to `earliest`, `latest`,
or `by_duration:<ISO-8601 duration>` to choose the initial offset for each
share partition. The default is `latest`. Existing share offsets remain in use
until they are reset or deleted. To read existing records with a new group, set
the group configuration to `earliest` before joining.
Set Streams standby counts with `--group-streams-num-standby-replicas` and
`--group-streams-max-standby-replicas`; set default rack tags with
`--group-streams-rack-aware-assignment-tags`. The `--group-streams-assignors`
option accepts the built-in `sticky` assignor. Register application assignors
through `KafkaBrokerServerOptions.groupStreamsAssignors`.
Tune Streams heartbeat, session, group size, and internal topic creation with
`--group-streams-heartbeat-interval-ms`,
`--group-streams-session-timeout-ms`, `--group-streams-max-size`, and
`--group-streams-internal-topic-creation-timeout-ms`.

Set consumer group migration behavior with
`--group-consumer-migration-policy` or
`KAFKA_GROUP_CONSUMER_MIGRATION_POLICY`. The default, `bidirectional`, enables
classic-to-consumer upgrades and consumer-to-classic downgrades. Choose
`upgrade`, `downgrade`, or `disabled` to select the migration behavior for the
cluster.

Classic consumer groups default to 2,147,483,647 members. Tune that limit with
`--group-classic-max-size` or `KAFKA_GROUP_CLASSIC_MAX_SIZE`.

For a new classic group, the coordinator saves the group before reserving
the first dynamic member ID. The joining consumer then has its full session
timeout to return with that ID.

The classic consumer group initial rebalance delay lets more members join before
the first assignment. It defaults to 3 seconds; set
`--group-initial-rebalance-delay-ms 0` for faster startup when groups start with
a single member. The same setting is available as
`KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS`.

## Start a broker from TypeScript

Run this example with a fresh `./data/embedded` directory and free ports
19092 and 19093. Format the directory once, then use the same directory
when you call `broker.start()` again.

```js
import { readFile } from 'node:fs/promises';
import {
  KafkaBrokerServer,
  formatKafkaStorage,
  generateKafkaUuid,
} from 'kafka-platform';

const logDirectory = './data/embedded';
const controllerCertificate = await readFile('./data/controller.crt');
await formatKafkaStorage({
  clusterId: generateKafkaUuid(),
  nodeId: 1,
  logDirectory,
  controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: 19093 },
});

const broker = new KafkaBrokerServer({
  logDirectory,
  host: '127.0.0.1',
  port: 19092,
  controllerBindHost: '127.0.0.1',
  controllerTls: {
    cert: controllerCertificate,
    key: await readFile('./data/controller.key'),
    ca: controllerCertificate,
    requestCert: true,
    rejectUnauthorized: true,
  },
});

const address = await broker.start();
console.log(`Kafka broker listening on ${address.host}:${address.port}`);

process.once('SIGINT', async () => {
  await broker.close();
});
```

Call `broker.close()` on application shutdown to close listeners and storage.
For more data directories, pass `logDirectories` alongside `logDirectory`
when formatting and starting the broker.

### Configure Streams task assignors

The broker registers `sticky` by default. Register typed implementations in
`groupStreamsAssignors` to make additional policies available to Streams groups.
The first entry is the broker default; each assignor receives immutable member,
assignment, task-offset, topology, and assignment-config views.

```ts
import {
  KafkaStreamsStickyTaskAssignor,
  type KafkaStreamsGroupAssignment,
  type KafkaStreamsGroupMemberAssignment,
  type KafkaStreamsGroupTaskAssignor,
} from 'kafka-platform';

const balancedAssignor: KafkaStreamsGroupTaskAssignor = {
  name: 'balanced',
  assign(group, topology): KafkaStreamsGroupAssignment {
    const memberIds = [...group.memberIds()];
    const members = new Map<string, KafkaStreamsGroupMemberAssignment>(
      memberIds.map((memberId) => [memberId, { activeTasks: [], standbyTasks: [] }] as const),
    );
    if (memberIds.length === 0) {
      return { members };
    }
    let taskIndex = 0;
    for (const subtopologyId of topology.subtopologies()) {
      for (let partition = 0; partition < topology.maxNumInputPartitions(subtopologyId); partition += 1) {
        const memberId = memberIds[taskIndex % memberIds.length];
        const assignment = memberId ? members.get(memberId) : undefined;
        if (memberId && assignment) {
          members.set(memberId, {
            activeTasks: [...assignment.activeTasks, { subtopologyId, partitions: [partition] }],
            standbyTasks: assignment.standbyTasks,
          });
        }
        taskIndex += 1;
      }
    }
    return { members };
  },
};

const assignors = [balancedAssignor, new KafkaStreamsStickyTaskAssignor()];
```

Pass `assignors` as `groupStreamsAssignors`, and set
`groupStreamsNumStandbyReplicas` or `groupStreamsRackAwareAssignmentTags` for
the broker defaults. Select a registered assignor for an application with:

```sh
kafka-configs --bootstrap-server localhost:9092 --alter \
  --entity-type groups --entity-name orders-app \
  --add-config streams.assignor.name=balanced
```

## Inspect a running broker

- Use `kafka-configs --broker-logger <broker-id>` to inspect or change runtime
  logger levels on one broker. Supported levels are `ALL`, `TRACE`, `DEBUG`,
  `INFO`, `WARN`, `ERROR`, `FATAL`, and `OFF`; overrides reset when the broker
  restarts.

- Use `describeCluster()` to check advertised endpoints and
  `describeMetadataQuorum()` to check the metadata leader and voter progress.
- Use `describeLogDirs()` to find a partition on disk. Use
  `alterReplicaLogDirs()` to move it between configured directories.
- Set `NODE_DEBUG=kafka:broker-startup,kafka:broker-request,kafka:replica`
  before starting the broker to log startup timings, request failures, and
  follower replication.
- Configure `clientTelemetryExporter` on `KafkaBrokerServer` to receive
  client telemetry. The callback receives the compressed payload, codec,
  subscription ID, and client context. Set `telemetry.max.bytes` or
  `--telemetry-max-bytes` to configure the payload limit. Manage subscriptions through client-metrics config
  resources with `alterConfigs()` or `incrementalAlterConfigs()`.
  Client instance state uses an LRU cache of up to 16,384 entries. Idle entries
  expire after the longer of 60 seconds or three push intervals.
  [Telemetry protocol](protocol.md#client-telemetry)

## Route undeliverable share records

Finalize the cluster feature `share.version` at level 2 to enable share-group
dead-letter queues. A configured share group writes records it rejects and
records that exceed the delivery count limit to its DLQ topic.

| Resource | Config | Default | Purpose |
| --- | --- | --- | --- |
| Broker default | `errors.deadletterqueue.topic.name.prefix` | `dlq.` | Required prefix for DLQ topic names; an empty prefix allows any valid topic name. |
| Broker default | `errors.deadletterqueue.auto.create.topics.enable` | `false` | Create a DLQ topic on first use and set its group-enable flag. |
| Share group | `errors.deadletterqueue.topic.name` | Empty | Topic that receives the group's undeliverable records. |
| Share group | `errors.deadletterqueue.copy.record.enable` | `false` | Copy the source record key, value, and headers into each DLQ record. |
| Topic | `errors.deadletterqueue.group.enable` | `false` | Permit a topic to receive share-group DLQ records. |

With auto-creation disabled, create the topic with
`errors.deadletterqueue.group.enable=true`, then set the group's topic name.
With auto-creation enabled, the broker creates the topic using its default
partition and replication settings and enables it for share-group DLQ writes.
Use `KafkaClient.admin.configs.incrementalAlterConfigs()` to set broker and
group configurations; create the destination topic with
`KafkaClient.admin.topics.createTopics()` when provisioning it directly.

DLQ records carry the source topic, partition, offset, group, and delivery
count in `__dlq.errors.*` headers. The `__dlq.errors.message` header carries the
rejection or delivery-limit reason when available. The broker maps a source
partition to `sourcePartition % destinationPartitionCount`. Use the source
topic, partition, and offset headers to identify records consistently during
recovery.

The broker persists the `ARCHIVING` state before enqueueing the write and
resumes pending ranges after restart. Copy-record mode reads from local segments
and from available tiered segments when a remote log storage provider is
configured. The broker emits per-group increments for the three DLQ metrics
through `KafkaBrokerServerOptions.onMetric`. On Linux, the same observer receives
the seven cumulative process I/O counters from `/proc/self/io` every 10 seconds;
these values cover the combined broker and controller process.

### Prometheus on loopback

Set `metricsPort` on `KafkaBrokerServer` to enable `GET /metrics`. Choose 0 for
an ephemeral port and read `broker.metricsPort` after startup. The broker counts
completed requests and reports partition leadership availability. Consumer lag
uses the local replica high watermark and the committed group offset where both
are available. Scrape the broker hosting the group coordinator.

For a local Grafana server, set `server.metricsPort` or
`GRAFANA_TYPESCRIPT_METRICS_PORT`. This Prometheus configuration uses fixed ports.

```yaml
scrape_configs:
  - job_name: kafka
    static_configs:
      - targets: ['127.0.0.1:9404']
  - job_name: grafana
    static_configs:
      - targets: ['127.0.0.1:9405']
```
