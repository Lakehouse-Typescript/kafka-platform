# Changelog

Release notes follow package versions and highlight user-facing capabilities.

## Unreleased

- Supports Kafka topic `CreateTime` and `LogAppendTime` policies, timestamp
  bounds, and broker-assigned timestamps in Produce responses.
- Applies broker and topic segment-roll jitter, including dynamic broker defaults.
- Supports Kafka index entry intervals and per-segment index size limits, with
  dynamic broker defaults and segment rolling at index capacity.
- Supports Kafka broker and topic compression defaults for producer, uncompressed,
  gzip, Snappy, LZ4, and Zstandard record batches.
- Supports Kafka gzip, LZ4, and Zstandard compression levels for topic overrides,
  broker defaults, producer clients, and producer command-line tools.
- Supports Kafka's `max.decompressed.message.bytes` broker and topic limits for
  Produce validation, log compaction, and timestamp lookups.
- Decodes compressed Kafka batches up to the supported INT32 decompressed size
  during Produce, Fetch, and log recovery.
- Supports Kafka remote log copy pausing, retaining remote reads and applying
  topic retention while uploads are paused.
- Supports opt-in deletion of tracked remote segments when topic remote storage
  is disabled with `remote.log.delete.on.disable=true`.
- Supports Kafka's `file.delete.delay.ms` topic setting and the dynamic broker
  default `log.segment.delete.delay.ms`, including delayed cleanup after restart.
- Supports Kafka `flush.messages` and `flush.ms` topic policies, dynamic broker
  flush defaults, scheduled time-based flushes, and shutdown sync.
- Supports Kafka's `unclean.leader.election.enable` broker default and topic
  override, with periodic recovery from an unavailable ISR.
- Supports automatic preferred leader balancing with Kafka's enabled default,
  a configurable check interval, and a broker option to disable it.
- Supports Kafka controlled broker shutdown with controller-approved partition
  leadership transfer, active broker metadata catch-up, and the
  `controlled.shutdown.enable` setting.
- Uses Kafka follower Fetch defaults for per-partition and whole-response byte
  limits, exposes replication wait, retry, socket timeout, and fetch worker
  settings through broker configuration, and distributes partitions across
  configured fetch workers.
- Checkpoints changed partition high watermarks on Kafka's five-second default
  cadence, with a configurable interval and clean-shutdown checkpointing.
- Supports Kafka Streams thread recovery policies for replacing a failed
  thread, shutting down one client, or coordinating application shutdown.
- Adds Kafka Streams threads at runtime and removes them gracefully, including
  Streams group reassignment and per-thread producer lifecycle management.
- Exposes Kafka Streams admin, consumer, and producer client telemetry IDs
  through `clientInstanceIds(timeoutMs)`.
- Exposes broker-assigned telemetry IDs on `KafkaConsumer` and
  `KafkaShareConsumer` through `clientInstanceId(timeoutMs)`.
- Gives Kafka Streams thread consumers and producers, state restoration, and
  global-store restoration separate telemetry clients.
- Supports Kafka 4.4 Streams close membership options, including adaptive
  `DEFAULT`, explicit `LEAVE_GROUP`, and `REMAIN_IN_GROUP` behavior.
- Supports Kafka consumer close timeouts with a 30 second default, graceful
  offset commit and membership cleanup, and forced connection release on expiry.
- Exposes the shared Kafka Streams metrics registry through `KafkaStreams.metrics()`.
- Exposes Kafka Streams client state, live and failed thread counts, and metric
  recording level through client-level numeric gauges.
- Exposes Kafka Streams thread-state ordinals and thread start timestamps through
  per-thread metrics, along with poll, process, commit, and punctuation rates,
  totals, and latency, plus task creation and closure rates and totals.
- Exposes Kafka Streams task process rates, totals, and nanosecond latency in
  `stream-task-metrics`, plus active task process ratios, punctuation rates,
  totals, and nanosecond latency, task record lateness in milliseconds, active
  buffer counts, changelog restore rates and totals, and standby update rates
  and totals, INFO `restore-remaining-records-total`, tagged by task and stream
  thread.
- Exposes source processor-node process rates and totals in
  `stream-processor-node-metrics`, tagged with the generated node, task, and
  thread IDs.
- Supports bounded Kafka Streams shutdown with `close(timeoutMs)` and reports
  whether shutdown completed within the requested wait.
- Exposes local Kafka Streams processing state and active, standby, and warm-up
  task IDs through `metadataForLocalThreads()`.
- Supports Kafka Streams `num.stream.threads` with independent consumer loops,
  partition-ordered processing, stable per-thread transaction identities, and
  local stream-thread metadata.
- Uses Kafka's task-aware `StreamsPartitionAssignor` for classic-protocol
  topologies, keeping each task's source partitions together across workers.
- Supports classic Kafka Streams standby replicas, changelog restoration, and
  active and standby host metadata through `num.standby.replicas`.
- Supports Kafka-compatible `client.tag.*` subscription metadata and tag-aware
  placement of classic standby replicas through `rack.aware.assignment.tags`.
- Exposes defensive copies of classic assignment user data through
  `KafkaConsumer.assignmentUserData`.
- Loads named broker listeners from Kafka properties, including advertised
  endpoints, listener-specific security protocols and SASL mechanisms, and the
  configured inter-broker listener. Metadata, coordinator, Fetch, and Produce
  responses use the endpoint for the listener that accepted the client.
- Loads supported broker settings from Kafka properties with CLI, environment,
  file, and default precedence; adds advertised listener ports and
  `min.insync.replicas` configuration.
- Exposes Kafka Streams group heartbeat, session, capacity, and internal-topic
  timeout settings through the broker CLI and properties file, matching Kafka
  4.4 group size and session timeout defaults.
- Exposes the Kafka transaction timeout and two-phase commit settings through
  broker CLI flags, environment variables, properties files, and DescribeConfigs.
- Exposes the client telemetry payload limit through `telemetry.max.bytes`,
  the broker CLI, `KAFKA_TELEMETRY_MAX_BYTES`, and DescribeConfigs.
- Exposes Kafka share-group delivery, lock, partition, and session limits through
  broker options, CLI flags, environment variables, properties, and DescribeConfigs.
- Adds CLI and properties-file loading for PLAIN and OAUTHBEARER authenticator
  modules, plus PLAIN and OAuth token providers for inter-broker SASL.
- Enables producer idempotence by default, matching Kafka's default when the
  configured acknowledgements allow it. Set `idempotent: false` to opt out.
- Matches Kafka's 500 ms default consumer fetch wait.
- Enables Kafka's 5 second automatic offset commit default for grouped consumers;
  set `enableAutoCommit: false` for manual commit control.
- Matches Kafka's 45 second classic session timeout and 5 minute poll interval.
- Returns a client error for Schema Registry paths with invalid percent encoding.
- Keeps Schema Registry request names within their intended REST path segment.
- Lets Schema Registry load Kafka bootstrap, TLS, and SASL settings from a Kafka
  client properties file, with explicit environment variables taking precedence.
- Adds HTTPS and optional mutual TLS listeners, built-in Basic authentication,
  and pluggable request authentication to Schema Registry.
- Applies topic `max.message.bytes` overrides to produce and transactional
  record batches, with the broker `message.max.bytes` value as the default.
- Uses Kafka's 1,048,588 byte `message.max.bytes` default while keeping the
  internal batch capacity and network request limit separate.
- Supports dynamic cluster-default and per-broker `message.max.bytes` changes,
  with committed updates applied to local topic logs.
- Supports dynamic `log.segment.bytes` and `log.roll.ms` defaults, applied to
  topics without corresponding segment overrides.
- Supports dynamic log retention, local retention, and remote-copy lag defaults
  with validation against existing remote-storage topics.
- Supports dynamic cluster-default and per-broker `min.insync.replicas` values
  for topics without explicit overrides.
- Supports dynamic log cleaner defaults for tombstone retention and compaction
  ratio and lag on topics without explicit overrides.
- Supports dynamic `log.cleanup.policy` defaults for topics without a topic
  override while preserving coordinator-managed topic policies.
- Adds Kafka-compatible Kafka Streams topic-pattern sources with RegExp
  selectors, live discovery under classic groups, broker-side matching under
  consumer groups, single-source pattern assignment, and partition-safe
  internal topics.
- Adds Kafka Streams `process()` and `processValues()` with per-partition
  processor lifecycle, explicit forwarding, recoverable state stores, and
  fixed-key partition preservation.
- Adds stream-time and wall-clock processor punctuation with cancellable
  schedules, downstream forwarding, restored stream time, and read-only global
  store access, application configs, task IDs, task directories, metrics
  sensors, and default serdes in processor contexts. Stream time is restored
  independently per task.
- Adds a typed Kafka Streams source/filter/map/sink DSL with at-least-once and
  transactional exactly-once processing, typed serdes, and full INT64 record
  timestamp preservation.
- Adds one-to-many `flatMap` and key-preserving `flatMapValues` operators to
  typed Kafka Streams topologies.
- Adds terminal `foreach` callbacks to Kafka Streams topologies.
- Adds Kafka Streams `print()` output to stdout or a file, with labels and
  key/value formatting callbacks.
- Adds key-aware `mapValues()` and `flatMapValues()` callbacks to streams, and
  key-aware `mapValues()` transformations to tables.
- Adds fluent `split().branch()` routing with first-match selection, named branch
  streams, optional default routing, and predicate evaluation shared across branches.
- Adds dynamic Kafka Streams sink topics with per-record topic extraction and
  optional partition routing using the selected topic's partition metadata.
- Adds Java-style `merge()` to combine streams from the same builder while
  preserving each input's ordering and transformations.
- Adds `toTable()` to materialize stream updates with changelog recovery,
  tombstone handling, and automatic repartitioning after key changes.
- Adds `KafkaKTable.filter()`, `filterNot()`, and `mapValues()` with table-aware
  tombstone propagation and recoverable result stores.
- Adds stream-to-table `join()` and `leftJoin()` lookups over restored table state,
  with partition-aligned repartitioning for stream inputs.
- Adds primary-key table `join()`, `leftJoin()`, and `outerJoin()` with updates
  from either table, tombstone-aware results, and recoverable result stores.
- Adds foreign-key table `join()` and `leftJoin()` with durable subscriptions,
  update propagation from either table, and partition-aligned result tables.
- Adds stateful `KafkaKTable.transformValues()` with task lifecycle callbacks,
  processor context access, declared state stores, and tombstone-aware outputs.
- Adds Kafka Streams `KafkaKTable.suppress()` with time-limit coalescing,
  final window results, strict and eager buffer policies, capacity limits,
  configurable changelog logging, and stable names.
- Adds `KafkaStreamsBuilder.table()` for keyed table topics with typed serdes,
  queryable stores, tombstone updates, and recoverable changelogs.
- Adds event-time stream `join()`, `leftJoin()`, and `outerJoin()` with explicit
  join windows, grace handling, automatic key repartitioning, and recoverable
  window state.
- Adds replicated `globalTable()` sources with startup bootstrap, asynchronous
  updates, stream lookup joins, and timestamped local read-only store queries.
- Exposes materialized table and aggregate stores through timestamped local
  read-only queries on each runtime instance.
- Keeps interactive-query results aligned with ready active and standby task
  assignments as each state store restores.
- Reports current, end, and lag offsets for each restored local Kafka Streams
  state-store partition.
- Adds local Kafka Streams pause and resume controls while keeping consumer
  polling and group membership active.
- Exposes Kafka Streams rebalance, running, and shutdown state transitions to a
  pre-start state listener.
- Adds Kafka Streams active/global state-restore progress callbacks and
  standby/warm-up update callbacks with promotion and migration reasons.
- Adds Kafka Streams `cleanUp()` for removing one application's local state and
  restoring its stores from Kafka on the next run.
- Adds `groupByKey().aggregate()`, `reduce()`, and `count()` with table updates,
  timestamped compacted changelogs, partition restore, and transactional state writes.
- Adds `KafkaKTable.groupBy()` with value remapping, repartitioned updates, and
  subtract-and-add table aggregation through `aggregate()`, `reduce()`, and `count()`.
- Adds key-mapped `KafkaKTable.toStream(mapper)` with optional output key serde.
- Adds fixed and hopping event-time `windowedBy()` aggregations with `aggregate()`,
  `reduce()`, `count()`, grace periods, changelog recovery, and queryable window keys.
- Adds session window aggregations with inactivity gaps, grace, merger callbacks,
  and recoverable windowed table updates.
- Adds sliding window aggregations with inclusive time differences, grace, and
  recoverable windowed table updates.
- Adds grouped-stream `cogroup()` aggregation with per-input aggregators,
  partition alignment checks, and tumbling, hopping, session, and sliding windows.
- Adds Java-style `groupBy()` and `repartition()` with automatic repartitioning
  for changed keys and multi-topic grouping, custom partition routing, internal
  topic provisioning, and committed-offset cleanup.
- Supports Kafka 4.4 topic creation, config administration, and delegation-token
  APIs directly on controller listeners, with mutual-TLS principal support and
  active-controller expiry cleanup.
- Supports DescribeConfigs for dynamic broker defaults using Kafka's empty
  broker resource name.
- Returns one DescribeConfigs result per requested resource and applies Kafka's
  resource-specific authorization before inspecting config state.
- Adds broker logger DescribeConfigs and incremental SET/DELETE administration,
  with runtime severity filtering, broker-specific request routing, and
  structured request and lifecycle logs.
- Adds GSSAPI authentication for Kafka clients and inter-broker connections,
  with ticket-cache refresh from client keytabs, service keytabs, principal
  mapping, and Windows support through MIT Kerberos for Windows.
- Creates and manages Kafka 4.4 MirrorMaker 2 source, checkpoint, and heartbeat
  connectors through Kafka Connect, with flow lifecycle, status, and cleanup.
- Names every Kafka 4.4 protocol error, including retained historical codes,
  for consistent client and broker diagnostics.
- Adds Kafka two-phase commit preparation, portable prepared-state tokens, and
  transaction recovery through InitProducerId v6.
- Negotiates current Produce API versions for transactional sends, including
  topic IDs and broker-side partition enlistment checks.
- Supports broker-to-coordinator AddPartitionsToTxn v4/v5 batching, partition
  verification, and cluster-action authorization.
- Verifies partition enlistment before older transactional Produce writes, with
  a broker setting to tune verification for performance.
- Negotiates Kafka transaction V2 from finalized feature metadata, including
  implicit partition and offset enlistment and epoch-safe producer upgrades.
- Retries transactional offset commits across group-coordinator moves and
  transient transport failures within the producer delivery deadline.
- Adds a configurable transactional producer timeout with Kafka's 60-second
  default.
- Supports broker-only, controller-only, and combined server roles, including
  dynamic quorum discovery for broker observers.
- Adds broker-registered Kafka Streams task assignors with sticky defaults,
  per-group selection, standby replica settings, and rack-aware client tags.
- Applies `kafka-storage format` release and feature selections to the initial
  KRaft metadata snapshot with metadata-version and quorum validation.
- Adds `kafka-storage format --ignore-formatted` to initialize empty directories
  while preserving matching formatted storage.
- Adds Kafka 4.4 dynamic quorum formatting options for standalone, configured
  initial controllers, and empty initial voter sets.
- Emits the seven cumulative Linux process I/O counters through the broker
  metric observer, tagged with the broker ID.
- Adds `kafka-connect-internal-topics create` to prepare compacted Connect
  config, offset, and status topics from a worker properties file.
- Advertises ordered classic partition assignors with the Kafka 4.4 default
  and per-assignor subscription metadata.
- Discovers connector plugin config definitions and lists Kafka Connect worker
  plugins, including converters, transformations, predicates, and header
  converters; adds expanded connector listings and logger administration.
- Adds typed Kafka Connect worker health checks for healthy, starting, and
  unhealthy states.
- Keeps Kafka Connect request names within their intended REST path segment.
- Models Kafka Connect connector/task metadata, connector configuration update
  responses, and connector offset mutation responses using Kafka REST entity shapes.
- Adds `kafka-console-producer` and `kafka-console-consumer` for Kafka record
  production and consumption with formatter, topic selection, and client settings.
- Adds `kafka-console-share-consumer` for share-group reads with explicit
  accept, reject, and release acknowledgements.
- Adds producer, consumer, and share-consumer performance commands with Kafka
  client configuration, rate control, latency reporting, and interval statistics.
- Supports OAUTHBEARER command authentication with client-secret and client
  assertion credentials, locally signed RS256/ES256 assertions, JWT-bearer grant,
  scoped access tokens, and file-backed tokens.
- Accepts RFC 7628 OAuth SASL extension values with spaces.
- Adds `kafka-e2e-latency` to measure produce acknowledgement and consume latency
  while validating record values, keys, and headers, with transactional commit
  latency and committed-record visibility when configured.
- Adds `kafka-verifiable-producer` with per-record JSON events, increasing values,
  optional repeating keys, timestamps, throughput control, and transactional batches.
- Adds `kafka-verifiable-consumer` with JSON group, record, and offset events,
  plus classic Range, RoundRobin, Sticky, and CooperativeSticky assignment support.
- Adds `kafka-verifiable-share-consumer` with share-group lifecycle, record,
  acknowledgement, and offset reset events, plus configurable acknowledgement patterns.
- Adds `kafka-client-metrics` to list, describe, create, update, and delete
  client metrics resources with telemetry selector and metric prefix settings.
- Adds the `kafka-broker-api-versions` compatibility command for broker API
  version inspection.
- Adds `kafka-server-start` with the Kafka properties-file positional argument.
- Adds `kafka-replica-verification` to compare replica batch offsets and
  checksums and report the maximum high-watermark lag.
- Accepts Kafka's debugging consumer replica ID in Fetch requests.
- Allows consumer fetches from assigned local replicas while preserving leader
  checks for broker replication fetches.
- Adds classic consumer RoundRobin assignment and Kafka's `none` and
  `by_duration` offset reset policies to the client, console consumer, and
  verifiable consumer.
- Adds classic Sticky assignment with previous-owner retention and balanced
  partition placement, available to Kafka Platform consumers in lakehouse pipelines.
- Adds cooperative Sticky assignment with owned-partition metadata, incremental
  callbacks, and follow-up rebalancing for partition transfers.
- Adds `kafka-dump-log` for offline record batch, metadata log, and KRaft snapshot inspection.
- Adds `kafka-metadata-shell` for browsing KRaft snapshot topics, partitions, brokers, and quorum state.
- Adds `kafka-streams-groups` to inspect Streams groups, assignments, offsets,
  lag, and topology, and to reset offsets or clean up groups and internal topics.
- Adds `kafka-streams-application-reset` for classic Streams applications, with
  offset previews, intermediate-topic positioning, internal-topic cleanup, and stale-member removal.
- Creates the consumer offsets topic with up to three replicas by default,
  improving group coordinator availability in multi-broker clusters.
- Adds a remote log storage provider API, a durable filesystem backend, and a
  broker metadata manager that commits segment lifecycle state to the replicated metadata log.
- Lets `KafkaBrokerServer` own a pluggable remote log storage provider and
  exposes its committed segment transfer manager through `KafkaLogManager`.
- Uploads sealed, committed segments for topics with `remote.storage.enable=true`
  and keeps remote versions aligned after truncation.
- Supports latest-tiered and earliest-pending-upload ListOffsets lookups using
  committed segments present in the configured provider.
- Cleans remote segments after topic deletion through committed lifecycle state
  and retryable background storage passes.
- Adds Kafka 4.4 storage inspection, release-to-feature mapping, and feature
  dependency commands; advertises the Kafka 4.4 metadata version range.
- Supports Kafka static KRaft quorums from `controller.quorum.voters`, including
  version 0 bootstrap and snapshot records and the legacy quorum message versions.
- Adds `kafka-cluster api-versions` to inspect API support across broker or
  controller nodes, with TLS and SASL command configuration.
- Adds Kafka cluster ID, endpoint listing, broker and controller unregister
  operations, metadata quorum inspection and controller membership changes,
  plus preferred and unclean leader-election commands.
- Adds `kafka-delete-records` to remove records before offsets selected by a
  version 1 topic-partition JSON file.
- Adds `kafka-features` to inspect feature ranges, map release versions, check
  feature dependencies, and preview or apply feature upgrades and downgrades.
- Adds a feature metadata read operation and a result-preserving feature
  update method for clients that handle per-feature outcomes.
- Adds the `kafka-topics` command for listing, describing, creating, expanding,
  and deleting topics with TLS and SASL command configuration.
- Adds the `kafka-consumer-groups` command for listing and describing classic
  and modern consumer groups, inspecting lag, deleting groups and offsets, and
  previewing or applying offset resets from targets or CSV files.
- Adds `kafka-groups` to list classic, consumer, share, and Streams groups with
  type, protocol, and group-kind filters.
- Adds `kafka-share-groups` for listing, describing, resetting, and deleting
  share groups and their offsets, with preview plans and CSV import/export.
- Adds client admin methods to describe share-group offsets and delete share
  groups through the group coordinator.
- Adds the `kafka-configs` command for listing and changing Kafka resource
  configs, client quotas, and SCRAM user credentials.
- Adds the `kafka-acls` command for listing, adding, and removing ACLs across
  Kafka resources, including producer and consumer role shortcuts.
- Adds the `kafka-delegation-tokens` command to create, renew, expire, and
  describe tokens over configured TLS and SASL connections.
- Adds the `kafka-transactions` command to inspect transactions and producers,
  find hanging transactions, and abort or terminate selected transactions.
- Adds `kafka-get-offsets` with topic regex, partition range, timestamp, and
  tiered-storage offset modes, plus `kafka-log-dirs` broker storage reports.
- Adds `kafka-reassign-partitions` to generate, apply, inspect, verify, and
  cancel broker replica placement plans, with rack-aware placement, replica
  directory moves, bandwidth throttles, progress checks, and throttle cleanup.
- Adds a reusable client admin `listOffsets` method for selected topic partitions.
- Adds client admin methods to abort a transaction on a topic partition and
  terminate a transaction by transactional ID.
- Adds stable group offset fetch and offset alteration methods to the client
  admin API, including timestamp-based topic offset lookups.
- Routes rejected and over-limit share-group records to configured dead-letter
  topics with durable recovery, remote segment copying, and per-group metrics.
- Adds a share-group consumer with topic subscription lifecycle, automatic group
  heartbeats, record or offset acknowledgements, and explicit commit methods.
- Adds automatic KIP-714 client telemetry with OTLP metrics, producer queue and
  throttle time, producer and consumer connection creation rate and total,
  consumer rebalance latency, custom metric registration, and an awaited
  shutdown path for the final push.
- Adds manual consumer partition assignment, standalone offset reset, and a
  complete unsubscribe lifecycle for group and assigned consumers.
- Adds consumer position, lag, committed offset, timestamp, and boundary
  queries, topic and partition metadata inspection, seek-to-beginning and
  seek-to-end controls, group metadata for transactional offset commits,
  subscription and paused-partition snapshots, and classic group rebalance
  requests with an optional reason.
- Adds opt-in asynchronous bootstrap DNS resolution to the native client.
- Removes brokers from the ISR on controlled shutdown or after a fenced broker
  session expires, while preserving the lag grace period for active followers.

## 0.4.0

- Includes Schema Registry in the `kafka-platform` package, with typed client
  exports and an installable `schema-registry` command.
- Verifies Schema Registry compatibility checks and schema registration from
  the packed npm package.

## 0.3.0

- Adds a typed Kafka Connect REST client for worker and connector management.
- Verifies Apache Kafka Connect source and sink workers against the broker.
- Improves Kafka 4.4 protocol and broker compatibility across transactions,
  consumer groups, share groups, security, offsets, and storage.
- Includes producer transactions, classic and modern consumer groups, share and
  Streams groups, broker administration, TLS, SASL, ACLs, quotas, and telemetry.
- Binds the broker to loopback by default. Remote listeners require SASL or
  verified client-certificate identity; per-IP memory budgets protect broker
  request and response buffers.
- Uses a 1 ms default append sync window and accepts KafkaJS non-idempotent
  batches with unused producer metadata fields.
- Identifies the default client and broker-internal connections as
  `kafka-platform` in Kafka client metadata.
- Reports the package version in Kafka client metadata and refreshes metadata
  when ApiVersions identity checks request a new bootstrap.
- Renames the package and GitHub repository to `kafka-platform`.

## Earlier GitHub releases (published as `kafka-typescript`)

### 0.2.0

- Add producer-side record batching with configurable batch sizes.
- Expose structured request metrics and broker and client warning callbacks.
- Improve storage recovery, retention cleanup, and follower fetch recovery.
- Add Java wire-reference vectors and decoder fuzz coverage for Kafka APIs.
- Reduce record-batch and protocol-decoder allocations.

### 0.1.1

- Configure the classic consumer group's initial rebalance delay through broker
  options, a command-line flag, or an environment variable.
- Retry temporary bootstrap connection failures during Produce until the
  configured delivery deadline.
- Bound stalled bootstrap connections by the remaining delivery time.

### 0.1.0

- Introduced the TypeScript Kafka client and broker for producing, consuming,
  and operating Kafka clusters.
- Added KRaft metadata management and durable partition logs.
- Added transactions, consumer groups, security, quotas, telemetry, and cluster
  administration.
