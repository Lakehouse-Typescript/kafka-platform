# Kafka command line

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Install `kafka-platform` to use its Kafka command line tools. Commands connect
to brokers with `--bootstrap-server`; `--command-config` loads TLS and SASL
settings from a Kafka properties file.

## Start the broker

Start a broker from a Kafka properties file with the standard server command:

```sh
kafka-server-start config/server.properties
```

The `kafka-server` command also accepts the file through `--config` and supports
individual broker settings as command options. Stop the foreground process with
Ctrl+C or send it `SIGTERM` for a clean shutdown.

To enable Kerberos authentication, add these settings to the broker properties
file and provide a keytab containing the advertised broker service principal:

```properties
sasl.enabled.mechanisms=GSSAPI
sasl.kerberos.service.name=kafka
sasl.kerberos.service.host=broker.example.com
sasl.kerberos.keytab.path=/etc/kafka/kafka.keytab
```

Set `sasl.mechanism.inter.broker.protocol=GSSAPI` to authenticate broker
replication with the system Kerberos credentials. Client commands select
`GSSAPI` with `sasl.mechanism` in `--command-config` properties.

## Manage topics

List topics in a cluster:

```sh
kafka-topics --bootstrap-server localhost:9092 --list
```

Create a topic with explicit partitions, replicas, and configuration values:

```sh
kafka-topics --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 6 --replication-factor 3 \
  --config cleanup.policy=compact --config min.insync.replicas=2
```

Use `--replica-assignment` to select the broker IDs for each partition:

```sh
kafka-topics --bootstrap-server localhost:9092 \
  --create --topic orders --replica-assignment 1:2:3,2:3:1
```

Describe a topic or every topic in the cluster:

```sh
kafka-topics --bootstrap-server localhost:9092 --describe --topic orders
kafka-topics --bootstrap-server localhost:9092 --describe
```

Increase a topic's partition count, validate a change before applying it, or
delete a topic:

```sh
kafka-topics --bootstrap-server localhost:9092 --alter --topic orders --partitions 12
kafka-topics --bootstrap-server localhost:9092 --alter --topic orders --partitions 12 --validate-only
kafka-topics --bootstrap-server localhost:9092 --delete --topic orders
```

`--topic`, `--bootstrap-server`, and `--config` accept repeated values where
shown by the command help. `--bootstrap-server` also accepts a comma-separated
list. Use `--exclude-internal` with `--list` or `--describe` to filter internal
topics from the output.

## Prepare Kafka Connect topics

Create the compacted config, offset, and status topics from a distributed
worker's properties file before starting the worker:

```sh
kafka-connect-internal-topics create --worker-config ./worker.properties
```

The command reads `bootstrap.servers`, worker topic names, partition counts,
replication factors, and `config.storage.*`, `offset.storage.*`, and
`status.storage.*` topic settings. It also reads the worker's supported TLS,
SASL, client ID, and request timeout properties. Set
`internal.topics.automatic.creation.enable=false` in the worker properties to
start with the prepared topics. The executable is also available as
`connect-internal-topics`.

Start a distributed or standalone Kafka Connect worker, or a MirrorMaker 2
worker, from an installed Apache Kafka distribution:

```sh
export KAFKA_CONNECT_HOME=/opt/kafka
connect-distributed ./worker.properties
connect-standalone ./standalone.properties ./source.properties ./sink.properties
connect-mirror-maker ./mirror-maker.properties --clusters east-1 east-2
```

The commands pass their arguments to the matching distribution launcher. The
TypeScript API offers the same launch options through
`launchKafkaConnectWorker` from `kafka-platform/connect`.

## Send and read messages

Read lines from standard input and publish them to a topic. Press Ctrl+D to
finish input:

```sh
kafka-console-producer --bootstrap-server localhost:9092 --topic orders
```

Parse each line as a key and value by setting the reader properties. With the
separator below, enter `order-42:created` to send key `order-42` and value
`created`. Put reader properties in a file with `--reader-config`, or pass them
inline with `--reader-property`:

```sh
kafka-console-producer --bootstrap-server localhost:9092 --topic orders \
  --reader-property parse.key=true --reader-property key.separator=:
```

Read the first ten records from a topic, or select a partition and starting
offset directly:

```sh
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders \
  --from-beginning --max-messages 10
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders \
  --partition 2 --offset earliest
```

Use `--group` to read as a named consumer group or `--include` with a topic
regular expression to discover matching topics. Add formatter properties to
include record metadata in the output. Store formatter settings in a properties
file with `--formatter-config`, or pass them inline with
`--formatter-property`:

```sh
kafka-console-consumer --bootstrap-server localhost:9092 --include '^orders-.*' \
  --group order-audit
kafka-console-consumer --bootstrap-server localhost:9092 --topic orders \
  --formatter-property print.timestamp=true \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true
```

`--timeout-ms` ends a read when the consumer stays idle for the selected interval.
`--command-config` and `--command-property` configure TLS, SASL, and Kafka
client properties for both commands. The producer also accepts compression,
batch size, acknowledgement, throughput, and synchronous-send options.

Consume a topic as a Kafka share group. Each processed record is acknowledged
after it is written to standard output; use `--reject` or `--release` to select
another acknowledgement outcome:

```sh
kafka-console-share-consumer --bootstrap-server localhost:9092 \
  --topic orders --group order-workers --max-messages 100
kafka-console-share-consumer --bootstrap-server localhost:9092 \
  --topic orders --group order-workers --reject
```

Use `--reject-message-on-error` to reject records whose formatter fails. Set
`print.delivery=true` with `--formatter-property` to include the Kafka delivery
count. The share consumer also accepts formatter and command property files.

## Measure end-to-end latency

Measure the round trip from a synchronous produce acknowledgement to consuming
the same record. The command creates new topics with one partition and one
replica, then checks each value, key, and header.

```sh
kafka-e2e-latency --bootstrap-server localhost:9092 --topic latency \
  --num-records 1000 --producer-acks all --record-size 512
kafka-e2e-latency --bootstrap-server localhost:9092 --topic latency \
  --num-records 1000 --producer-acks 1 --record-size 512 \
  --record-key-size 16 --num-headers 2 --record-header-key-size 8 --record-header-size 32
```

Use `--command-config` for TLS, SASL, and client properties. The summary
reports average latency and the 50th, 99th, and 99.9th percentiles.

Set `transactional.id` in the command config and use `--producer-acks all` to
measure transactional delivery. Each sample includes the transaction commit
and the time until a `read_committed` consumer sees the record. Set
`transaction.timeout.ms` in the same config to tune the transaction limit.

Run a verifiable producer to emit one JSON event for every acknowledged record.
Values increase from `0`; keys cycle when `--repeating-keys` is set:

```sh
kafka-verifiable-producer --bootstrap-server localhost:9092 --topic latency \
  --max-messages 10000 --throughput 5000 --repeating-keys 8
kafka-verifiable-producer --bootstrap-server localhost:9092 --topic latency \
  --max-messages 10000 --transactional-id latency-writer --transaction-duration-ms 1000
```

The event stream includes successful sends, send errors, shutdown, and final
sent and acknowledged counts. Use `--transactional-id`, `transactional.id` in
`--command-config`, or `--transaction-duration-ms` to enable transactions. By
default, the tool generates a transaction ID and commits transaction batches
every 3000 ms. An explicit ID takes precedence. Successful send events
report broker acknowledgements, and `read_committed` consumers see records
after their transaction commits. Transaction mode requires `acks=all`, and
`transaction.timeout.ms` must exceed the commit interval. Use `--command-config`
for Kafka client settings.

Run a verifiable consumer to emit group assignments, consumed record summaries,
and committed offsets as JSON events:

```sh
kafka-verifiable-consumer --bootstrap-server localhost:9092 --topic latency \
  --group-id latency-check --max-messages 10000 --verbose
kafka-verifiable-consumer --bootstrap-server localhost:9092 --topic latency \
  --group-id latency-check --group-protocol consumer --reset-policy earliest
```

The classic protocol supports `RangeAssignor`, `RoundRobinAssignor`,
`StickyAssignor`, and `CooperativeStickyAssignor` through
`--assignment-strategies`, an ordered comma-separated list. Its default follows
Kafka 4.4 with `RangeAssignor,CooperativeStickyAssignor`; use
`--assignment-strategy` to select a single assignor. Select only
`CooperativeStickyAssignor` on every member in the group to keep retained
partitions through rebalances. The same list can be set with
`partition.assignment.strategy` in `--command-config`. Set
`--enable-autocommit` to use background commits;
otherwise the tool reports the result of each synchronous commit. Use
`--reset-policy by_duration:PT15M` to look back 15 minutes when a partition’s
committed offset is absent or falls outside the retained range. Use `--command-config` for TLS,
SASL, and client properties.

Run the verifiable share consumer to emit JSON events for share group startup,
consumed records, and acknowledgements:

```sh
kafka-verifiable-share-consumer --bootstrap-server localhost:9092 \
  --topic latency --group-id latency-share-check --max-messages 10000
kafka-verifiable-share-consumer --bootstrap-server localhost:9092 \
  --topic latency --group-id latency-share-check --acknowledgement-mode sync \
  --ack-pattern accept,release,reject,renew --verbose
```

Use `--offset-reset-strategy earliest` or `latest` to set the share group reset
strategy. The acknowledgement pattern cycles by record offset; `renew` advances
to the next pattern entry when Kafka redelivers the record. Use
`--command-config` for TLS, SASL, and share consumer properties.

## Measure producer and consumer throughput

Send a fixed number of records with generated values, payload files, or
monotonically increasing values. Choose `--throughput -1` for unrestricted
throughput. Producer reports include throughput and sampled latency percentiles:

```sh
kafka-producer-perf-test --bootstrap-server localhost:9092 --topic orders \\
  --num-records 100000 --record-size 256 --throughput -1
kafka-producer-perf-test --bootstrap-server localhost:9092 --topic orders \\
  --num-records 100000 --payload-monotonic --throughput 5000 \\
  --warmup-records 10000 --reporting-interval 1000
```

`--key-distribution range` and `--key-distribution random` produce partitioning
keys when paired with `--record-key-range`. Use `--transactional-id` or
`--transaction-duration-ms` for transactional runs. `--command-config` and
`--command-property` configure client security and producer settings.

Consume a known number of records from one topic or a regular expression over
topic names. The consumer reports CSV totals; `--show-detailed-stats` adds
interval rows, and `--timeout` controls the quiet period allowed between
records:

```sh
kafka-consumer-perf-test --bootstrap-server localhost:9092 --topic orders \\
  --num-records 100000 --group orders-perf --show-detailed-stats
kafka-consumer-perf-test --bootstrap-server localhost:9092 --include '^orders-.*' \\
  --num-records 100000 --from-latest --timeout 30000
```

Both performance commands accept `--print-metrics` to report Kafka API request
counts, failures, latency, and transferred bytes.

Measure share-group throughput with multiple concurrent share consumers. The
tool acknowledges consumed records and prints the group summary after the run:

```sh
kafka-share-consumer-perf-test --bootstrap-server localhost:9092 \
  --topic orders --group orders-share-perf --num-records 100000 --threads 4
kafka-share-consumer-perf-test --bootstrap-server localhost:9092 \
  --topic orders --group orders-share-perf --messages 100000 \
  --show-detailed-stats --show-consumer-stats --print-metrics
```

Use `--command-config` for client security and `--command-property` to override
individual settings. `--timeout` sets how long the client waits for more
records before it finishes with the records already received.

## Inspect Kafka log files

Decode record batches from local segment files and KRaft metadata logs or
snapshots. Payload output includes UTF-8 and base64 representations for keys,
values, and headers:

```sh
kafka-dump-log --files /var/lib/kafka/data/orders-0/00000000000000000000.log \
  --print-data-log
kafka-dump-log --files /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log \
  --cluster-metadata-decoder
kafka-dump-log --files /var/lib/kafka/data/__cluster_metadata-0/00000000000000000100-0000000001.checkpoint
```

Use `--max-message-size` to set the largest batch the reader will load at once.

Browse the current state in a KRaft metadata snapshot with `ls`, `cd`, `cat`,
and `tree`:

```sh
kafka-metadata-shell --snapshot \
  /var/lib/kafka/data/__cluster_metadata-0/00000000000000000100-0000000001.checkpoint
```

For example, `ls /topics` lists topic names and `cat /topics/orders/0/data`
prints a partition's metadata as JSON. The snapshot view is read-only.

## Inspect offsets

Print offsets for every topic, a topic expression, selected partitions, or
topic-partition patterns:

```sh
kafka-get-offsets --bootstrap-server localhost:9092 --time earliest
kafka-get-offsets --bootstrap-server localhost:9092 --topic '^orders-.*' --time latest
kafka-get-offsets --bootstrap-server localhost:9092 --topic orders --partitions 0,2 --time 1700000000000
kafka-get-offsets --bootstrap-server localhost:9092 --topic-partitions 'orders:0-3,events:-2'
```

Offset modes include `latest`, `earliest`, `max-timestamp`, `earliest-local`,
`latest-tiered`, and `earliest-pending-upload`; the numeric aliases are `-1`
through `-6` in that order. A non-negative timestamp selects the first offset
at or after a record timestamp. Partition ranges use an exclusive upper bound.
Use `--exclude-internal-topics` to omit Kafka's internal topics. Each result
uses `topic:partition:offset` format. Topic discovery paginates on brokers that
support it and uses Metadata on earlier broker versions.

## Verify replica consistency

Compare record batch offsets and checksums across every replica of selected
topics, then track the largest distance from verified offsets to the high
watermark:

```sh
kafka-replica-verification --broker-list localhost:9092 \
  --topics-include '^orders$' --time=-2 --report-interval-ms 10000
```

`--time=-1` starts at the latest offsets, `--time=-2` starts at the earliest
offsets, and non-negative values select offsets by record timestamp. Other
supported Kafka ListOffsets values use their corresponding offset lookup mode.
Use `--fetch-size` and `--max-wait-ms` to tune broker fetches. The command
accepts the same TLS and SASL settings through `--command-config`.

## Inspect log directories

Describe log directory replicas across the cluster or select broker IDs and
topic names. The command prints a JSON report with byte size, offset lag, future
replica state, and directory errors:

```sh
kafka-log-dirs --bootstrap-server localhost:9092 --describe
kafka-log-dirs --bootstrap-server localhost:9092 --describe --broker-list 1,2
kafka-log-dirs --bootstrap-server localhost:9092 --describe --topic-list orders
```

## Reassign partitions

Create a topics-to-move plan and ask Kafka for a rack-aware replica assignment:

```json
{
  "version": 1,
  "topics": [{ "topic": "orders" }]
}
```

Save the JSON as `topics-to-move.json`, then generate and review the current
and proposed replica assignments:

```sh
kafka-reassign-partitions --bootstrap-server localhost:9092 \
  --topics-to-move-json-file topics-to-move.json --broker-list 1,2,3 --generate
```

Run a preview or explicitly apply a reassignment plan from JSON. Use the
generated current assignment as a rollback plan, and verify completion with
the same plan file:

```sh
kafka-reassign-partitions --bootstrap-server localhost:9092 \
  --reassignment-json-file reassignment.json --execute --dry-run
kafka-reassign-partitions --bootstrap-server localhost:9092 \
  --reassignment-json-file reassignment.json --execute \
  --throttle 50000000 --replica-alter-log-dirs-throttle 100000000
kafka-reassign-partitions --bootstrap-server localhost:9092 \
  --reassignment-json-file reassignment.json --verify
kafka-reassign-partitions --bootstrap-server localhost:9092 --list
```

Throttle values are bytes per second. Use `--additional` with `--execute` to
add partitions while another reassignment is running or adjust its throttle.
`--verify` checks partition and log directory progress, then clears temporary
throttle configs when the cluster has completed the plan. Pass
`--preserve-throttles` to keep those configs. Explicit `log_dirs` paths in a
plan are applied to each matching replica; `--timeout` sets the wait limit for
replica directory moves (default: 10000 ms).

Cancel selected partitions by passing their plan file with `--cancel`; any
active log directory moves return to their current directory. Use
`--preserve-throttles` to keep throttle configs after cancellation. A plan uses
Kafka's version 1 JSON shape with `topic`, `partition`, `replicas`, and optional
per-replica `log_dirs` entries. Replica count changes are allowed by default;
pass `--disallow-replication-factor-change` to keep existing counts. The command
also accepts `--bootstrap-controller` for `--list` and `--cancel`.

## Secure command connections

Set the connection properties in a file and pass it to a command:

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.username=admin
sasl.password=secret
ssl.ca.location=./ca.pem
```

```sh
kafka-topics --bootstrap-server kafka.example.com:9093 \
  --command-config ./client.properties --list
```

For OAUTHBEARER service accounts, set the OAuth credentials, scope, and token
endpoint properties in the same file. Client credentials can use a client
secret or a signed JWT assertion:

```properties
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.oauthbearer.client.credentials.client.id=kafka-cli
sasl.oauthbearer.client.credentials.client.secret=secret
sasl.oauthbearer.scope=orders.read
sasl.oauthbearer.token.endpoint.url=https://identity.example.com/oauth2/token
ssl.ca.location=./ca.pem
```

The token endpoint supplies an access token for each new connection and SASL
reauthentication. When the broker advertises a SASL session lifetime, the
client schedules reauthentication before the token expires. Set
`sasl.oauthbearer.token.endpoint.url` to a `file://` URL to read an access token
from a file, or set `sasl.oauthbearer.token` directly.

For dynamically signed client assertions, configure a PEM private key and the
assertion claims required by the identity provider:

```properties
security.protocol=SASL_SSL
sasl.mechanism=OAUTHBEARER
sasl.oauthbearer.token.endpoint.url=https://identity.example.com/oauth2/token
sasl.oauthbearer.assertion.private.key.file=./client-private-key.pem
sasl.oauthbearer.assertion.private.key.passphrase=private-key-passphrase
sasl.oauthbearer.assertion.algorithm=RS256
sasl.oauthbearer.assertion.claim.iss=kafka-cli
sasl.oauthbearer.assertion.claim.sub=orders-service
sasl.oauthbearer.assertion.claim.aud=https://identity.example.com
sasl.oauthbearer.assertion.claim.exp.seconds=300
sasl.oauthbearer.assertion.claim.jti.include=true
sasl.oauthbearer.client.credentials.client.id=kafka-cli
sasl.oauthbearer.scope=orders.read
```

RS256 and ES256 signing are supported. Assertions include fresh `iat`, `exp`,
and `nbf` claims; expiry defaults to 300 seconds, not-before skew defaults to
60 seconds, and `jti` is optional. Set
`sasl.oauthbearer.assertion.template.file` to a JSON file with `header` and
`payload` objects to add key IDs and provider-specific claims. A pre-generated
assertion can be supplied through `sasl.oauthbearer.assertion.file`; for the
client-credentials grant, a file assertion takes precedence over local signing,
which takes precedence over the client secret.

To use the separate JWT-bearer grant, select its built-in retriever and provide
an assertion source:

```properties
sasl.mechanism=OAUTHBEARER
sasl.oauthbearer.jwt.retriever.class=org.apache.kafka.common.security.oauthbearer.JwtBearerJwtRetriever
sasl.oauthbearer.token.endpoint.url=https://identity.example.com/oauth2/token
sasl.oauthbearer.assertion.private.key.file=./client-private-key.pem
sasl.oauthbearer.assertion.algorithm=ES256
sasl.oauthbearer.assertion.claim.iss=kafka-cli
sasl.oauthbearer.assertion.claim.sub=orders-service
sasl.oauthbearer.assertion.claim.aud=https://identity.example.com
sasl.oauthbearer.scope=orders.read
```

## Inspect API versions

Inspect the supported API versions on every broker:

```sh
kafka-cluster api-versions --bootstrap-server localhost:9092
kafka-broker-api-versions --bootstrap-server localhost:9092
```

The `kafka-broker-api-versions` command offers the broker-only form. Use
`kafka-cluster api-versions --bootstrap-controller` to inspect controller
nodes. Both commands accept the same `--command-config` file as `kafka-topics`.

Inspect a cluster ID, list node endpoints, and unregister a broker or controller
that has been removed from service:

```sh
kafka-cluster cluster-id --bootstrap-server localhost:9092
kafka-cluster list-endpoints --bootstrap-server localhost:9092
kafka-cluster list-endpoints --bootstrap-controller localhost:9093
kafka-cluster unregister --bootstrap-server localhost:9092 --id 4
kafka-cluster unregister-controller --bootstrap-server localhost:9092 --id 5
```

## Manage the metadata quorum

Review quorum status, replication progress, or a human-readable view of the
replication timestamps:

```sh
kafka-metadata-quorum --bootstrap-server localhost:9092 describe --status
kafka-metadata-quorum --bootstrap-controller localhost:9093 describe --replication
kafka-metadata-quorum --bootstrap-server localhost:9092 describe --replication --human-readable
```

Add a running controller to a dynamic quorum using its controller properties
file. The file supplies its node ID, formatted metadata directory, and listener
configuration:

```sh
kafka-metadata-quorum --bootstrap-server localhost:9092 \
  --command-config ./controller-4.properties add-controller --dry-run
kafka-metadata-quorum --bootstrap-server localhost:9092 \
  --command-config ./controller-4.properties add-controller
```

Remove a controller by node and directory ID. Add `--unregister` to remove it
from cluster metadata after it leaves the voter set:

```sh
CONTROLLER_DIRECTORY_ID="$(sed -n 's/^directory.id=//p' /path/to/controller/meta.properties)"
kafka-metadata-quorum --bootstrap-server localhost:9092 remove-controller \
  --controller-id 4 --controller-directory-id "$CONTROLLER_DIRECTORY_ID" --dry-run
kafka-metadata-quorum --bootstrap-server localhost:9092 remove-controller \
  --controller-id 4 --controller-directory-id "$CONTROLLER_DIRECTORY_ID" --unregister
```

## Elect partition leaders

Run preferred leader elections across eligible partitions or select a single
partition. Unclean election is also available when the set of eligible
leaders is empty.

```sh
kafka-leader-election --bootstrap-server localhost:9092 \
  --election-type preferred --all-topic-partitions
kafka-leader-election --bootstrap-server localhost:9092 \
  --election-type preferred --topic orders --partition 2
kafka-leader-election --bootstrap-server localhost:9092 \
  --election-type unclean --path-to-json-file partitions.json
```

The JSON file uses a `partitions` array containing `topic` and `partition`
fields. All new cluster administration commands accept `--command-config` for
TLS and SASL connections.

## Delete records

Create a version 1 JSON plan with the final offset to keep for each partition,
then run the command to advance the low watermark:

```json
{
  "version": 1,
  "partitions": [
    { "topic": "orders", "partition": 0, "offset": 100 },
    { "topic": "orders", "partition": 1, "offset": 250 }
  ]
}
```

Save the plan as `offsets-to-delete.json` and apply it:

```sh
kafka-delete-records --bootstrap-server localhost:9092 \
  --offset-json-file offsets-to-delete.json
```

The completion report includes the resulting low watermark for every selected
partition. Offsets are read as signed 64-bit integers.

## Manage Kafka feature levels

Describe feature support on a broker or controller, or select a node by ID:

```sh
kafka-features --bootstrap-server localhost:9092 describe
kafka-features --bootstrap-controller localhost:9093 describe
kafka-features --bootstrap-server localhost:9092 describe --node-id 2
```

Look up the feature levels mapped to a Kafka release and inspect dependencies:

```sh
kafka-features version-mapping --release-version 4.4-IV2
kafka-features feature-dependencies --feature eligible.leader.replicas.version=1
```

Preview feature changes with `--dry-run`, then apply the same version mapping or
selected feature levels. Downgrades can use `--unsafe` when the cluster
operator intends an unsafe downgrade:

```sh
kafka-features --bootstrap-server localhost:9092 upgrade \
  --release-version 4.4-IV2 --dry-run
kafka-features --bootstrap-server localhost:9092 upgrade \
  --feature eligible.leader.replicas.version=1
kafka-features --bootstrap-server localhost:9092 downgrade \
  --feature eligible.leader.replicas.version=0
kafka-features --bootstrap-server localhost:9092 disable \
  --feature eligible.leader.replicas.version
```

## Format Kafka storage

Format KRaft storage using the latest Kafka 4.4 metadata version or select an
earlier release and override supported initial feature levels:

```sh
kafka-storage format --config server.properties --cluster-id="$CLUSTER_ID"
kafka-storage format --config server.properties --cluster-id="$CLUSTER_ID" \
  --release-version 4.2 --feature share.version=0
```

`--feature metadata.version=<level>` selects a metadata version directly.
Feature overrides are checked against the selected metadata version and quorum
configuration before the bootstrap snapshot is written. Use
`--ignore-formatted` when preparing a node with a mix of existing and empty
directories; matching formatted directories are kept as-is while empty
directories are initialized.

```sh
kafka-storage format --config server.properties --cluster-id="$CLUSTER_ID" \
  --ignore-formatted
```

Choose a dynamic quorum during formatting with `--standalone` for one
controller, `--initial-controllers` for a shared controller list, or
`--no-initial-controllers` to initialize dynamic metadata with an empty
voter list. `--initial-controllers` accepts comma-separated
`id@host:port:directory-id` entries; use the same list when formatting each
controller.

```sh
kafka-storage format --config server.properties --cluster-id="$CLUSTER_ID" --standalone
kafka-storage format --config server.properties --cluster-id="$CLUSTER_ID" \
  --initial-controllers '1@kafka-1:9093:AQEBAQEBAQEBAQEBAQEBAQ,2@kafka-2:9093:AgICAgICAgICAgICAgICAg'
```

## List all group types

List classic, modern consumer, share, and Streams groups together. The output
shows each group’s type and protocol:

```sh
kafka-groups --bootstrap-server localhost:9092 --list
kafka-groups --bootstrap-server localhost:9092 --list --group-type share
kafka-groups --bootstrap-server localhost:9092 --list --consumer
```

Use `--group-type` to select `classic`, `consumer`, `share`, or `streams`, and
`--protocol` to filter by the group protocol. The `--consumer`, `--share`, and
`--streams` filters select those group kinds directly. Pass `--command-config`
for TLS and SASL connection settings.

## Manage consumer groups

List consumer groups and filter the results by state or group protocol:

```sh
kafka-consumer-groups --bootstrap-server localhost:9092 --list
kafka-consumer-groups --bootstrap-server localhost:9092 --list --type consumer --state-filter stable
```

Describe committed offsets and lag, inspect members, or review group state:

```sh
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group orders-sink
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group orders-sink --members
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group orders-sink --state
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups
```

Offset changes preview by default. Select a group and topic scope, then apply
the displayed values with `--execute`:

```sh
kafka-consumer-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-sink --topic orders --to-earliest
kafka-consumer-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-sink --topic orders --to-earliest --execute
```

Select one partition with `--topic orders:2`. Reset targets include the current
position, earliest or latest offsets, a fixed offset, a signed shift, a date and
time, or an ISO-8601 duration before now. Use `--all-topics` to select topics
that already have committed offsets for the group. Export a preview as CSV or
load a CSV created by the export mode:

```sh
kafka-consumer-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-sink --all-topics --to-current --export > offsets.csv
kafka-consumer-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-sink --from-file offsets.csv --execute
```

Delete groups or selected topic offsets:

```sh
kafka-consumer-groups --bootstrap-server localhost:9092 --delete --group orders-sink
kafka-consumer-groups --bootstrap-server localhost:9092 --delete-offsets \
  --group orders-sink --topic orders
```

All group commands accept the same `--command-config` properties file for TLS
and SASL connections.

## Manage share groups

List share groups, include their state, or filter by state:

```sh
kafka-share-groups --bootstrap-server localhost:9092 --list
kafka-share-groups --bootstrap-server localhost:9092 --list --state
kafka-share-groups --bootstrap-server localhost:9092 --list --state-filter stable
```

Describe start offsets and lag, inspect members, or review group state:

```sh
kafka-share-groups --bootstrap-server localhost:9092 --describe --group orders-share
kafka-share-groups --bootstrap-server localhost:9092 --describe --group orders-share --members
kafka-share-groups --bootstrap-server localhost:9092 --describe --group orders-share --state --verbose
kafka-share-groups --bootstrap-server localhost:9092 --describe --all-groups
```

The start offset is the earliest offset for in-flight records being evaluated
for delivery to share consumers. Offset resets require an inactive share group;
preview a target first, then apply it with `--execute`:

```sh
kafka-share-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-share --topic orders --to-earliest --dry-run
kafka-share-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-share --topic orders:0,2 --to-latest --execute
```

Reset targets include the current start offset, earliest or latest offsets, a
specific offset, a timestamp, or a CSV file. Use `--all-topics` to select topic
partitions that already have share offsets. CSV exports use
`topic,partition,offset` rows and imports also accept the
`group,topic,partition,offset` format:

```sh
kafka-share-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-share --all-topics --to-current --dry-run --export > offsets.csv
kafka-share-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-share --from-file offsets.csv --execute
```

Delete topic offsets or empty share groups:

```sh
kafka-share-groups --bootstrap-server localhost:9092 --delete-offsets \
  --group orders-share --topic orders
kafka-share-groups --bootstrap-server localhost:9092 --delete --group orders-share
```

Share-group commands accept the same `--command-config` properties file for
TLS and SASL connections. Use `--timeout` to set the request timeout.

## Manage Kafka Streams groups

List Streams groups and filter by state, or inspect group state, member
assignments, task offsets and lag, and the broker-recorded topology:

```sh
kafka-streams-groups --bootstrap-server localhost:9092 --list
kafka-streams-groups --bootstrap-server localhost:9092 --list --state --state-filter Stable,Reconciling
kafka-streams-groups --bootstrap-server localhost:9092 --describe --group orders-app --members --verbose
kafka-streams-groups --bootstrap-server localhost:9092 --describe --group orders-app --offsets
kafka-streams-groups --bootstrap-server localhost:9092 --describe --group orders-app --topology
```

Preview and apply an input-topic offset reset while the application instances
are stopped and the Streams group is empty:

```sh
kafka-streams-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-app --all-input-topics --to-earliest --dry-run
kafka-streams-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-app --all-input-topics --to-earliest --execute
```

Reset targets include current, earliest, latest, a fixed offset, a signed
shift, a timestamp, a duration before now, or a CSV file. Use `--input-topic`
to select individual source topics. Export a preview and load the same
`topic,partition,offset` CSV format:

```sh
kafka-streams-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-app --all-input-topics --to-current --dry-run --export > offsets.csv
kafka-streams-groups --bootstrap-server localhost:9092 --reset-offsets \
  --group orders-app --from-file offsets.csv --execute
```

Delete selected input-topic offsets, or remove empty group metadata and
optionally its topology's internal topics:

```sh
kafka-streams-groups --bootstrap-server localhost:9092 --delete-offsets \
  --group orders-app --all-input-topics
kafka-streams-groups --bootstrap-server localhost:9092 --delete --group orders-app \
  --delete-all-internal-topics
```

`--delete` also accepts `--all-groups`. Reset, offset deletion, and group
cleanup use `--command-config` for TLS and SASL settings; `--timeout` sets the
request timeout.

## Reset classic Kafka Streams applications

Reset a Kafka Streams application that uses the classic consumer group
protocol. The default input target is the earliest available offset, and the
command previews the selected changes with `--dry-run`:

```sh
kafka-streams-application-reset --application-id orders-app \
  --bootstrap-server localhost:9092 --input-topics orders,returns --dry-run
kafka-streams-application-reset --application-id orders-app \
  --bootstrap-server localhost:9092 --input-topics orders,returns
```

Choose `--to-latest`, `--to-offset`, `--to-datetime`, `--by-duration`,
`--shift-by`, or `--from-file` to set input offsets. Add
`--intermediate-topics` to place those topic offsets at the current log end.
The command discovers internal topics with the application ID prefix; use
`--internal-topics` to select a subset for deletion:

```sh
kafka-streams-application-reset --application-id orders-app \
  --input-topics orders --intermediate-topics orders-stage \
  --to-datetime 2026-01-01T00:00:00.000 --dry-run
kafka-streams-application-reset --application-id orders-app \
  --internal-topics orders-app-state-store-changelog --dry-run
```

Keep application instances stopped while applying the reset. `--force` removes
listed members from the classic group before changing offsets. Use
`--command-config` for TLS and SASL settings; `--config-file` is also accepted
for existing properties files.

## Manage client metrics

List client metrics resources, inspect their selectors and metric prefixes, or
create and update a resource. `--generate-name` creates a UUID-backed resource:

```sh
kafka-client-metrics --bootstrap-server localhost:9092 --list
kafka-client-metrics --bootstrap-server localhost:9092 --describe --name latency
kafka-client-metrics --bootstrap-server localhost:9092 --alter --generate-name \
  --interval 30000 --metrics request-latency,record-send-rate \
  --match client_software_name=kafka-platform
kafka-client-metrics --bootstrap-server localhost:9092 --delete --name latency
```

Use `--interval ""` to reset the push interval, and `--command-config` for
Kafka admin client properties.

## Manage configs, quotas, and SCRAM credentials

List configurable resources or inspect topic, broker, group, and client-metrics
configuration. Additions use incremental updates and keep other overrides in
place:

```sh
kafka-configs --bootstrap-server localhost:9092 --list
kafka-configs --bootstrap-server localhost:9092 --describe \
  --entity-type topics --entity-name orders --include-synonyms
kafka-configs --bootstrap-server localhost:9092 --alter \
  --entity-type topics --entity-name orders \
  --add-config retention.ms=604800000
kafka-configs --bootstrap-server localhost:9092 --alter \
  --entity-type topics --entity-name orders \
  --delete-config retention.ms
kafka-configs --bootstrap-server localhost:9092 --alter \
  --entity-type groups --entity-name orders-app \
  --add-config streams.assignor.name=balanced,streams.num.standby.replicas=1,streams.rack.aware.assignment.tags=zone
kafka-configs --bootstrap-server localhost:9092 --describe \
  --entity-type groups --entity-name orders-app --include-documentation
kafka-configs --bootstrap-server localhost:9092 --describe --broker-logger 0
kafka-configs --bootstrap-server localhost:9092 --alter --broker-logger 0 \
  --add-config kafka.server=WARN
kafka-configs --bootstrap-server localhost:9092 --alter --broker-logger 0 \
  --delete-config kafka.server
```

Use `--entity-default` to inspect or update the dynamic default broker
configuration. Pass config assignments with `--add-config` or read a Kafka
properties file with `--add-config-file`. `--validate-only` previews an alter
request and preserves the current configuration.
Broker logger levels accept `ALL`, `TRACE`, `DEBUG`, `INFO`, `WARN`, `ERROR`,
`FATAL`, and `OFF`. Overrides apply to the selected broker's running process
and reset when it restarts. Supported logger names are `root`, `kafka.client`,
`kafka.server`, `kafka.server.ReplicaManager`, `kafka.request.logger`,
and `kafka.storage`.

Quota commands accept user and client entities, including composite and default
entities:

```sh
kafka-configs --bootstrap-server localhost:9092 --alter \
  --entity-type users --entity-name app-user \
  --entity-type clients --entity-name orders-writer \
  --add-config producer_byte_rate=1048576,consumer_byte_rate=2097152
kafka-configs --bootstrap-server localhost:9092 --describe \
  --entity-type users --entity-name app-user
kafka-configs --bootstrap-server localhost:9092 --alter \
  --entity-type users --entity-default --add-config producer_byte_rate=1048576
```

Manage SCRAM credentials with `--scram`. Describe one user's credentials or
all users, and read passwords from a file when creating a credential:

```sh
kafka-configs --bootstrap-server localhost:9092 --describe --scram \
  --entity-type users --entity-name app-user
kafka-configs --bootstrap-server localhost:9092 --alter --scram \
  --entity-type users --entity-name app-user \
  --add-config 'SCRAM-SHA-512=[iterations=8192]' --password-file ./app-user-password.txt
kafka-configs --bootstrap-server localhost:9092 --alter --scram \
  --entity-type users --entity-name app-user --delete-config SCRAM-SHA-512
```

All `kafka-configs` commands accept the same `--command-config` properties
file for TLS and SASL connections.

## Manage access control lists

List ACLs for a cluster or a resource. Use `--resource-pattern-type match` to
see ACLs on literal, wildcard, and prefixed patterns that apply to a resource:

```sh
kafka-acls --bootstrap-server localhost:9092 --list
kafka-acls --bootstrap-server localhost:9092 --list --topic orders
kafka-acls --bootstrap-server localhost:9092 --list --topic orders \
  --resource-pattern-type match
```

Add a principal to a topic as a producer, or to a topic and consumer group as a
consumer:

```sh
kafka-acls --bootstrap-server localhost:9092 --add \
  --allow-principal User:orders-writer --producer --topic orders
kafka-acls --bootstrap-server localhost:9092 --add \
  --allow-principal User:orders-reader --consumer \
  --topic orders --group orders-consumers
```

Use repeated `--allow-principal`, `--deny-principal`, `--allow-host`,
`--deny-host`, and `--operation` options to build ACL sets. Resource patterns
support topics, groups, clusters, transactional IDs, delegation tokens, users,
and client metrics. Add literal or prefixed patterns and filter list or remove
commands with literal, prefixed, any, or match patterns.

Remove matching ACLs by using the same resource and principal options with
`--remove`. Use `--force` to run removal directly. All ACL commands accept the
same `--command-config` properties file for TLS and SASL connections.

## Manage delegation tokens

Create a token for the authenticated principal and grant a renewer permission:

```sh
kafka-delegation-tokens --bootstrap-server localhost:9092 \
  --command-config ./client.properties --create \
  --max-life-time-period -1 --renewer-principal User:orders-worker
```

The command prints the token HMAC and timestamps with the token details. Use
that HMAC to renew or expire the token, or filter the visible token list by
owner:

```sh
kafka-delegation-tokens --bootstrap-server localhost:9092 \
  --command-config ./client.properties --renew \
  --renew-time-period -1 --hmac '<base64-hmac>'
kafka-delegation-tokens --bootstrap-server localhost:9092 \
  --command-config ./client.properties --expire \
  --expiry-time-period -1 --hmac '<base64-hmac>'
kafka-delegation-tokens --bootstrap-server localhost:9092 \
  --command-config ./client.properties --describe --owner-principal User:orders-worker
```

Use `--owner-principal` when creating a token for another principal. All token
commands accept comma-separated or repeated bootstrap addresses and use the
same TLS and SASL properties supported by the other Kafka commands.

## Inspect and manage transactions

List active transactions, filter by duration or transactional ID, and describe
one transaction:

```sh
kafka-transactions --bootstrap-server localhost:9092 list --duration-filter 60000
kafka-transactions --bootstrap-server localhost:9092 list \
  --transactional-id-pattern '^orders-' --state-filter Ongoing
kafka-transactions --bootstrap-server localhost:9092 describe \
  --transactional-id orders-writer
```

Inspect producer state for a partition or search a topic or broker for hanging
transactions:

```sh
kafka-transactions --bootstrap-server localhost:9092 describe-producers \
  --topic orders --partition 2
kafka-transactions --bootstrap-server localhost:9092 find-hanging \
  --topic orders --max-transaction-timeout 15
```

Abort a transaction by its start offset, or provide its producer identity for
older broker workflows. Terminate a transaction by transactional ID:

```sh
kafka-transactions --bootstrap-server localhost:9092 abort \
  --topic orders --partition 2 --start-offset 1042
kafka-transactions --bootstrap-server localhost:9092 forceTerminateTransaction \
  --transactional-id orders-writer
```

All transaction commands accept the same `--command-config` properties file
for TLS and SASL connections.
