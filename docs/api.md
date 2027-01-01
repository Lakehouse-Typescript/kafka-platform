# TypeScript API reference

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Client](#client) · [Broker](#broker) · [Advanced entry points](#advanced-entry-points) · [Errors](#errors)

The package root provides the client, consumer, broker, security, and error APIs
from `kafka-platform`. Advanced storage and wire-protocol APIs have dedicated
entry points at `kafka-platform/storage` and `kafka-platform/protocol`.

```ts
import { KafkaBrokerServer, KafkaClient, KafkaPreparedTxnState, type KafkaAdminClient } from 'kafka-platform';
```

For producer and consumer applications, import the client API from
`kafka-platform/client`:

```ts
import { KafkaClient, KafkaConsumer, KafkaShareConsumer } from 'kafka-platform/client';
```

The `client` entry point groups client classes, their option and result types,
SASL options, and client-facing error classes. Use the storage entry point for
direct log-manager and partition-log access.

Client request and response types can also be imported from the client entry
point. For example,

```ts
import type {
  KafkaClientOptions,
  KafkaDescribeProducersOptions,
  KafkaDescribeProducersResponse,
  KafkaProduceMessage,
} from 'kafka-platform/client';
```

The package root exports the same client API.

Use `KafkaConnectRestClient` from `kafka-platform/connect` to manage workers and
connectors. It can inspect tasks, validate plugins, and manage offsets and log
levels. See the [Kafka Connect guide](connect.md) for examples.

Start distributed, standalone, and MirrorMaker 2 workers from an installed
Apache Kafka distribution with `launchKafkaConnectWorker` or the matching
`connect-distributed`, `connect-standalone`, and `connect-mirror-maker` commands.

Build source-to-sink stream processing topologies with `KafkaStreamsBuilder`
and run them with `KafkaStreams` from `kafka-platform/streams`. The DSL includes
stream merges, grouped and co-grouped aggregations, time-, session-, and sliding-window
aggregations, materialized tables,
stream-table and global-table joins, primary-key table joins, event-time stream
joins, and local read-only queries for materialized stores. See the [TypeScript Streams
guide](streams.md) for typed serdes and processing guarantees.
`KafkaStreams.clientInstanceIds(timeoutMs)` returns the admin, consumer, and
producer client telemetry IDs reported by the running Streams instance.
`KafkaStreams.setUncaughtExceptionHandler()` exposes thread replacement,
client shutdown, and application shutdown policies for stream-thread failures.
`KafkaStreams.addStreamThread()` and `removeStreamThread()` resize the active
thread pool and return the affected Kafka thread name when the change is accepted.

## Client

### `KafkaClient`

Create a client with one or more broker or controller bootstrap addresses:

```ts
const kafka = new KafkaClient({
  brokers: ['127.0.0.1:9092'],
  clientId: 'orders-app',
});
```

`KafkaClientOptions` requires a `brokers` or `controllers` property. Supply at
least one address across the two lists.
Compose application options with a type such as
`KafkaClientOptions & { readonly tenantId: string }` when adding your own fields.

`KafkaClientOptions` also configures connection, request, and Produce delivery
timeouts, the metadata refresh interval, frame size, compression, producer
batching, idempotence, transactions, TLS, and SASL. The Produce delivery
timeout defaults to 120 seconds. Metadata refresh runs every 30 seconds by
default; set `metadataRefreshIntervalMs: 0` to disable it.
Client metrics push follows Kafka's enabled default; set `enableMetricsPush: false`
to turn it off for this client. The client sends matching telemetry when the
cluster advertises both client telemetry APIs and provides a metrics subscription.
Set `bootstrapResolveTimeoutMs` to opt into asynchronous bootstrap DNS
resolution; the default is `0`. A positive value retries DNS resolution for the
configured time budget and reports an exhausted budget as
`KafkaBootstrapResolutionError`.
Set `onLog(event)` to receive structured client warnings when periodic metadata
refreshes fail. The client reports once during a continuous failure period and
resumes reporting after metadata refresh succeeds. Client warnings flow through
the supplied callback, so applications can direct them to their logging system.
Set `onRequest(event)` to collect per-request API key and version, broker ID
when available, request and response body sizes, elapsed time, outcome, and
failure details for client-side metrics.
The client exposes `connected`, `apiVersions`, and `metadataSnapshot` state.

| Capability | Methods |
| --- | --- |
| Lifecycle and records | `connect()`, `disconnect()`, `disconnectAsync()`, `send()`, `flush()` |
| Consumers | `consumer(options)`, `shareConsumer(options)` |
| Metadata | `fetchMetadata()` |
| Producer transactions | `initTransactions()`, `beginTransaction()`, `prepareTransaction()`, `completeTransaction()`, `sendOffsetsToTransaction()`, `commitTransaction()`, `abortTransaction()` |
| Topic administration | `admin.topics.*` for topic creation, partition changes, metadata, records, producers, replicas, and leader assignment |
| Group administration | `admin.groups.*` for listing, descriptions, deletion, offsets, and consumer, share, and streams group protocols |
| Security | `admin.security.*` for ACLs, SCRAM credentials, and delegation tokens |
| Cluster administration | `admin.cluster.*` for metadata quorum, voters, broker and controller lifecycle, cluster descriptions, and feature updates |
| Configurations and quotas | `admin.configs.*` and `admin.quotas.*` |
| Telemetry | `admin.telemetry.*` |
| Client metrics | `telemetry.clientInstanceId()` and `telemetry.registerMetric()` |

Common signatures:

```ts
class KafkaClient {
  constructor(options: KafkaClientOptions);
  readonly connected: boolean;
  readonly apiVersions: readonly KafkaApiVersion[];
  readonly metadataSnapshot: KafkaMetadata | undefined;
  readonly admin: KafkaAdminClient;
  readonly telemetry: Readonly<{
    clientInstanceId(timeoutMs?: number): Promise<string | null>;
    registerMetric(metric: KafkaClientTelemetryMetric): () => void;
  }>;

  consumer(options: KafkaConsumerOptions): KafkaConsumer;
  shareConsumer(options: KafkaShareConsumerOptions): KafkaShareConsumer;
  connect(): Promise<void>;
  disconnect(): void;
  disconnectAsync(): Promise<void>;
  fetchMetadata(
    topics?: readonly KafkaMetadataTopicInput[],
    requestTimeoutMs?: number,
    allowAutoTopicCreation?: boolean,
  ): Promise<KafkaMetadata>;
  send(options: KafkaSendOptions): Promise<readonly KafkaRecordMetadata[]>;
  flush(): Promise<void>;
  initTransactions(keepPreparedTxn?: boolean): Promise<void>;
  beginTransaction(): void;
  prepareTransaction(): Promise<KafkaPreparedTxnState>;
  completeTransaction(preparedTxnState: KafkaPreparedTxnState | string): Promise<void>;
  sendOffsetsToTransaction(
    groupId: string,
    offsets: readonly KafkaTransactionalOffset[],
    groupMetadata?: KafkaTransactionalGroupMetadata,
  ): Promise<void>;
  commitTransaction(): Promise<void>;
  abortTransaction(): Promise<void>;
}
```

`KafkaPreparedTxnState` stores a prepared transaction's producer ID and epoch.
Its `toString()` form is `producerId:epoch`, and the empty state serializes as
an empty string. The class is exported from both `kafka-platform` and
`kafka-platform/client`:

```ts
class KafkaPreparedTxnState {
  constructor();
  constructor(serializedState: string | null);
  constructor(producerId: bigint, producerEpoch: number);
  readonly producerId: bigint;
  readonly producerEpoch: number;
  hasTransaction(): boolean;
  equals(other: KafkaPreparedTxnState): boolean;
  toString(): string;
}
```

`KafkaClientOptions.batchSizeBytes` defaults to 16 KiB. The producer flushes a
partition batch when its estimated size reaches this threshold; smaller batches
wait up to `lingerMs` (5 ms by default). `maxFrameBytes` remains the request-size
limit.
`KafkaClientOptions.bufferMemoryBytes` defaults to 32 MiB and bounds the
estimated size of outstanding sends. A full buffer rejects the new send with
`KafkaProducerBufferFullError`.
`KafkaClientOptions.transactionTimeoutMs` defaults to 60 seconds and sets the
broker timeout for transactions. The broker enforces its configured maximum.

Administrative operations are grouped by area. For example, create a topic
with `kafka.admin.topics.createTopics(options)` and inspect a group with
`kafka.admin.groups.describeGroups(options)`. `KafkaAdminClient` is available
as a type when an application accepts the admin surface separately. The
following signatures show its topic, group, security, and cluster namespaces.
Each namespace also has a type, such as `KafkaAdminTopics`, for applications
that use one part of the admin API. Option and response types are available
from the client and protocol entry points.

Set `brokerId` in `KafkaDescribeProducersOptions` to inspect a specific
broker. The client routes each partition to its leader by default.

```ts
type KafkaAdminClient = Readonly<{
  topics: Readonly<{
    fetchOffsetBounds(topic: string): Promise<readonly KafkaOffsetBounds[]>;
    listOffsets(options: KafkaListOffsetsOptions): Promise<KafkaListOffsetsResult>;
    describeTopicPartitions(request?: KafkaDescribeTopicPartitionsRequest): Promise<KafkaDescribeTopicPartitionsResponse>;
    describeProducers(options: KafkaDescribeProducersOptions): Promise<KafkaDescribeProducersResponse>;
    describeLogDirs(request?: KafkaDescribeLogDirsOptions): Promise<readonly KafkaDescribeLogDirsBrokerResponse[]>;
    alterReplicaLogDirs(request: KafkaAlterReplicaLogDirsOptions): Promise<readonly KafkaAlterReplicaLogDirsBrokerResponse[]>;
    electLeaders(request?: KafkaElectLeadersOptions): Promise<KafkaElectLeadersResponse>;
    alterPartitionReassignments(request: KafkaAlterPartitionReassignmentsOptions): Promise<KafkaAlterPartitionReassignmentsResponse>;
    listPartitionReassignments(request?: KafkaListPartitionReassignmentsOptions): Promise<KafkaListPartitionReassignmentsResponse>;
    deleteRecords(options: KafkaDeleteRecordsOptions): Promise<readonly KafkaDeleteRecordsResult[]>;
    createTopics(options: KafkaCreateTopicsOptions): Promise<KafkaCreateTopicsResponse>;
    createPartitions(options: KafkaCreatePartitionsOptions): Promise<KafkaCreatePartitionsResponse>;
    deleteTopics(options: KafkaDeleteTopicsOptions): Promise<KafkaDeleteTopicsResponse>;
    fetchOffsetsAtTimestamp(topic: string, timestamp: bigint): Promise<readonly KafkaOffsetAtTimestamp[]>;
  }>;
  transactions: Readonly<{
    describeTransactions(request: KafkaDescribeTransactionsOptions): Promise<KafkaDescribeTransactionsResponse>;
    listTransactions(request?: KafkaListTransactionsOptions): Promise<KafkaListTransactionsResponse>;
    abortTransaction(options: KafkaAbortAdminTransactionOptions): Promise<void>;
    forceTerminateTransaction(transactionalId: string): Promise<void>;
  }>;
  cluster: Readonly<{
    describeMetadataQuorum(): Promise<KafkaDescribeQuorumResponse>;
    describeFeatures(options?: KafkaDescribeFeaturesOptions): Promise<KafkaApiVersionsResponse>;
    addRaftVoter(request: KafkaAddRaftVoterRequest): Promise<import('kafka-platform/protocol').KafkaRaftVoterResponse>;
    removeRaftVoter(request: KafkaRemoveRaftVoterRequest): Promise<import('kafka-platform/protocol').KafkaRaftVoterResponse>;
    unregisterBroker(brokerId: number): Promise<void>;
    registerController(request: KafkaControllerRegistrationRequest): Promise<void>;
    unregisterController(controllerId: number): Promise<void>;
    describeCluster(request?: KafkaDescribeClusterRequest): Promise<KafkaDescribeClusterResponse>;
    updateFeatures(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse>;
    updateFeaturesWithResults(options: KafkaUpdateFeaturesOptions): Promise<KafkaUpdateFeaturesResponse>;
  }>;
  security: Readonly<{
    describeAcls(filter: KafkaAclFilter): Promise<KafkaDescribeAclsResponse>;
    createAcls(options: KafkaCreateAclsOptions): Promise<KafkaCreateAclsResponse>;
    deleteAcls(options: KafkaDeleteAclsOptions): Promise<KafkaDeleteAclsResponse>;
    describeUserScramCredentials(users?: readonly string[]): Promise<KafkaDescribeUserScramCredentialsResponse>;
    alterUserScramCredentials(options: KafkaAlterUserScramCredentialsOptions): Promise<KafkaAlterUserScramCredentialsResponse>;
    createDelegationToken(request: KafkaCreateDelegationTokenRequest): Promise<KafkaCreateDelegationTokenResponse>;
    renewDelegationToken(request: KafkaRenewDelegationTokenRequest): Promise<KafkaRenewDelegationTokenResponse>;
    expireDelegationToken(request: KafkaExpireDelegationTokenRequest): Promise<KafkaExpireDelegationTokenResponse>;
    describeDelegationTokens(request?: KafkaDescribeDelegationTokenRequest): Promise<KafkaDescribeDelegationTokenResponse>;
  }>;
  quotas: Readonly<{
    describeClientQuotas(request: KafkaDescribeClientQuotasRequest): Promise<KafkaDescribeClientQuotasResponse>;
    alterClientQuotas(request: KafkaAlterClientQuotasRequest): Promise<KafkaAlterClientQuotasResponse>;
  }>;
  groups: Readonly<{
    listGroups(options?: KafkaListGroupsOptions): Promise<readonly KafkaListedGroup[]>;
    consumerGroupHeartbeat(request: KafkaConsumerGroupHeartbeatRequest): Promise<KafkaConsumerGroupHeartbeatResponse>;
    shareGroupHeartbeat(request: KafkaShareGroupHeartbeatRequest): Promise<KafkaShareGroupHeartbeatResponse>;
    streamsGroupHeartbeat(request: KafkaStreamsGroupHeartbeatRequest): Promise<KafkaStreamsGroupHeartbeatResponse>;
    streamsGroupTopologyDescriptionUpdate(request: KafkaStreamsGroupTopologyDescriptionUpdateRequest): Promise<KafkaStreamsGroupTopologyDescriptionUpdateResponse>;
    describeShareGroups(options: KafkaShareGroupDescribeRequest): Promise<readonly KafkaDescribedShareGroup[]>;
    alterShareGroupOffsets(request: KafkaAlterShareGroupOffsetsRequest): Promise<KafkaAlterShareGroupOffsetsResponse>;
    deleteShareGroupOffsets(request: KafkaDeleteShareGroupOffsetsRequest): Promise<KafkaDeleteShareGroupOffsetsResponse>;
    describeGroups(options: KafkaDescribeGroupsOptions): Promise<readonly KafkaDescribedGroup[]>;
    describeConsumerGroups(options: KafkaDescribeConsumerGroupsOptions): Promise<readonly KafkaDescribedConsumerGroup[]>;
    describeStreamsGroups(options: KafkaDescribeStreamsGroupsOptions): Promise<readonly KafkaStreamsGroupDescribedGroup[]>;
    deleteGroups(options: KafkaDeleteGroupsOptions): Promise<readonly KafkaDeletedGroup[]>;
    removeMembersFromConsumerGroup(options: KafkaRemoveGroupMembersOptions): Promise<KafkaLeaveGroupResponse>;
    deleteOffsets(options: KafkaDeleteOffsetsOptions): Promise<KafkaOffsetDeleteResponse>;
    fetchOffsets(options: KafkaFetchGroupOffsetsOptions): Promise<KafkaFetchGroupOffsetsResponse>;
    alterOffsets(options: KafkaAlterGroupOffsetsOptions): Promise<KafkaAlterGroupOffsetsResponse>;
  }>;
  configs: Readonly<{
    listConfigResources(request?: KafkaListConfigResourcesRequest): Promise<KafkaListConfigResourcesResponse>;
    describeConfigs(options: KafkaDescribeConfigsOptions): Promise<KafkaDescribeConfigsResponse>;
    incrementalAlterConfigs(options: KafkaIncrementalAlterConfigsOptions): Promise<KafkaIncrementalAlterConfigsResponse>;
    alterConfigs(options: KafkaAlterConfigsOptions): Promise<KafkaAlterConfigsResponse>;
  }>;
  telemetry: Readonly<{
    getSubscriptions(request: KafkaGetTelemetrySubscriptionsRequest): Promise<KafkaGetTelemetrySubscriptionsResponse>;
    push(request: KafkaPushTelemetryRequest): Promise<KafkaPushTelemetryResponse>;
  }>;
}>;
```

Describe broker logger levels with the broker logger resource, then use
`incrementalAlterConfigs()` to set or remove a runtime override:

Operation 0 sets a level and operation 1 removes a logger override. Supported
levels are `ALL`, `TRACE`, `DEBUG`, `INFO`, `WARN`,
`ERROR`, `FATAL`, and `OFF`.

```ts
import { kafkaConfigResourceTypes } from 'kafka-platform/protocol';

await kafka.admin.configs.incrementalAlterConfigs({
  resources: [{
    resourceType: kafkaConfigResourceTypes.brokerLogger,
    resourceName: '0',
    configs: [{ name: 'kafka.server', operation: 0, value: 'WARN' }],
  }],
});
```

`telemetry.registerMetric()` registers a custom OTLP gauge or monotonic counter.
Register up to 256 application-defined metrics per client. Metric callbacks are
sampled when a matching client-metrics subscription is active.
`telemetry.clientInstanceId()` resolves the broker-assigned identifier used to
correlate the client with exported telemetry; its timeout defaults to
`requestTimeoutMs`. Use
`disconnectAsync()` during shutdown to send a final terminating telemetry push.

See the [client guide](client.md) for producer, consumer, transaction, topic,
group, and cluster administration examples.

### `KafkaConsumer`

Create a consumer with `kafka.consumer(options)`. The consumer API includes
`subscribe()`, `subscribePattern()`, `assign()`, `unsubscribe()`, `poll()`,
`records()`, `position()`, `committed()`, offset boundary and timestamp queries,
`currentLag()`, `groupMetadata()`, `listTopics()`, `partitionsFor()`, `seek()`,
`seekToBeginning()`, `seekToEnd()`, `pause()`, `resume()`,
`enforceRebalance(reason?)`, `commit()`, and `close()`. Read
`subscription()` for current topic names; classic pattern subscriptions show
the matches currently resolved from metadata. Read `assignment` and `paused`
to inspect partition state. These accessors return snapshots that remain stable
after later subscription and assignment changes. Read `assignmentUserData` to
access classic assignor metadata as a defensive copy; it returns `null` when
the assignment omits user data.

`KafkaConsumerOptions` optionally selects a group ID and protocol, offset reset
policy, fetch behavior, isolation level, static membership, rebalance callbacks,
and automatic offset commit settings. `maxPollRecords` defaults to 500 and
limits records returned by each poll across all assigned partitions; fetched
records left over remain available to later polls. `maxPollIntervalMs` defaults
to five minutes and bounds the time between polls. Grouped consumers commit
offsets every 5 seconds by default; set `enableAutoCommit: false` to use manual
commits, or set `autoCommitIntervalMs` to choose another interval. Classic groups advertise ordered
`partitionAssignmentStrategies`; the Kafka 4.4 default is `['range',
'cooperative-sticky']`. Classic group timing defaults to a 45 second session,
3 second heartbeat, and 5 minute rebalance timeout. Use the singular
`partitionAssignmentStrategy` option for one assignor. Set `rackId` to guide
classic assignment toward matching broker racks and to enable preferred replica
Fetch routing when brokers use a rack-aware selector. `KafkaAutoOffsetReset`
supports `earliest`, `latest`, `none`,
and Kafka's `by_duration:<ISO-8601>` policy. `KafkaConsumerPollOptions` carries an optional
`AbortSignal` for polling, record iteration, offset queries, and boundary seeks.
`KafkaConsumerMetadataOptions` provides a request timeout and `AbortSignal` for
topic and partition metadata queries, whose results are snapshots.
The result types `KafkaTopicMetadata` and `KafkaPartitionMetadata` are exported
from `kafka-platform/protocol`.
`KafkaConsumerRecord` describes returned records. `KafkaConsumerOffsetCommit`
describes an explicit next offset, optional leader epoch, and metadata for one
assigned partition. Offset queries return structured arrays in input order.
`KafkaConsumerCommittedOffset` uses `offset: null` for a partition whose stored
offset is absent. `KafkaConsumerOffsetTimestamp` includes the requested and
matched timestamps and uses a null offset for an unmatched request.
`KafkaConsumerGroupMetadata` carries the current generation or member epoch for
transactional offset commits.
`close()` accepts `KafkaConsumerCloseOptions`; `timeoutMs` defaults to 30 seconds,
and `groupMembershipOperation` can be `DEFAULT`, `LEAVE_GROUP`, or
`REMAIN_IN_GROUP`.
`clientInstanceId(timeoutMs)` returns the broker-assigned telemetry ID; its
timeout defaults to `requestTimeoutMs`, and it returns `null` if telemetry
is disabled or the broker has yet to supply an ID. `KafkaShareConsumer` exposes the same method.

```ts
class KafkaConsumer {
  readonly assignment: readonly KafkaConsumerPartition[];
  readonly assignmentUserData: Uint8Array | null;
  readonly paused: readonly KafkaConsumerPartition[];
  clientInstanceId(timeoutMs?: number): Promise<string | null>;
  subscription(): readonly string[];
  listTopics(options?: KafkaConsumerMetadataOptions): Promise<readonly KafkaTopicMetadata[]>;
  partitionsFor(topic: string, options?: KafkaConsumerMetadataOptions): Promise<readonly KafkaPartitionMetadata[]>;
  subscribe(topics: readonly string[]): Promise<void>;
  subscribePattern(pattern: string): void;
  assign(partitions: readonly KafkaConsumerPartition[]): Promise<void>;
  unsubscribe(): Promise<void>;
  poll(options?: KafkaConsumerPollOptions): Promise<readonly KafkaConsumerRecord[]>;
  records(options?: KafkaConsumerPollOptions): AsyncGenerator<KafkaConsumerRecord>;
  groupMetadata(): KafkaConsumerGroupMetadata;
  currentLag(partition: KafkaConsumerPartition): bigint | null;
  position(partition: KafkaConsumerPartition, options?: KafkaConsumerPollOptions): Promise<bigint>;
  committed(partitions: readonly KafkaConsumerPartition[], options?: KafkaConsumerPollOptions): Promise<readonly KafkaConsumerCommittedOffset[]>;
  beginningOffsets(partitions: readonly KafkaConsumerPartition[], options?: KafkaConsumerPollOptions): Promise<readonly KafkaConsumerOffset[]>;
  endOffsets(partitions: readonly KafkaConsumerPartition[], options?: KafkaConsumerPollOptions): Promise<readonly KafkaConsumerOffset[]>;
  offsetsForTimes(queries: readonly KafkaConsumerOffsetTimestampQuery[], options?: KafkaConsumerPollOptions): Promise<readonly KafkaConsumerOffsetTimestamp[]>;
  commit(offsets?: readonly KafkaConsumerOffsetCommit[]): Promise<void>;
  seek(partition: KafkaConsumerPartition, offset: bigint, leaderEpoch?: number): Promise<void>;
  seekToBeginning(partitions?: readonly KafkaConsumerPartition[], options?: KafkaConsumerPollOptions): Promise<void>;
  seekToEnd(partitions?: readonly KafkaConsumerPartition[], options?: KafkaConsumerPollOptions): Promise<void>;
  enforceRebalance(reason?: string | null): void;
  pause(partitions: readonly KafkaConsumerPartition[]): void;
  resume(partitions: readonly KafkaConsumerPartition[]): void;
  close(options?: KafkaConsumerCloseOptions): Promise<void>;
}
```

See [Consume records](client.md#consume-records) for a complete polling example
and the commit and seek APIs. Omit `groupId` for standalone `assign()` use with
`autoOffsetReset`; include it to load and store committed offsets while keeping
partition assignment under application control.

### `KafkaShareConsumer`

`KafkaShareConsumerOptions` selects a share group, acknowledgement mode,
acquisition mode, fetch limits, and maximum delay between polls. `subscribe()`
sets topic names between polls, and an empty topic list behaves like
`unsubscribe()`. The consumer joins the share group during its first `poll()` call. It maintains its
group heartbeat while open and routes ShareFetch and
acknowledgement requests to the leaders for its assigned partitions.

`KafkaShareConsumerRecord` extends `KafkaConsumerRecord` with the share-group
`deliveryCount`. Implicit acknowledgement is the default; records left
unacknowledged are accepted when the next poll starts. Set
`acknowledgementMode: 'explicit'` to choose each record's outcome with
`accept`, `release`, `reject`, or `renew` before the next poll. `subscription()`
returns the topic list, and `getAssignment()` returns the topic-partition
assignment. `unsubscribe()` closes fetch sessions, sends pending
acknowledgements, and leaves the share group; the consumer can join again after
another `subscribe()`.
`record_limit` keeps each poll within `maxRecords`; `batch_optimized` can return
more records when acquisitions align with record batches.
`KafkaShareConsumerPollOptions` supports a per-poll wait limit and abort signal.
The defaults are 500 ms for fetch wait, 50 MiB for `maxBytes`, 500 for
`maxRecords`, and `maxRecords` for `batchSize`.

```ts
class KafkaShareConsumer {
  clientInstanceId(timeoutMs?: number): Promise<string | null>;
  subscribe(topics: readonly string[]): Promise<void>;
  subscription(): readonly string[];
  unsubscribe(): Promise<void>;
  getAssignment(): readonly KafkaConsumerPartition[];
  acquisitionLockTimeoutMs(): number | undefined;
  poll(options?: KafkaShareConsumerPollOptions): Promise<readonly KafkaShareConsumerRecord[]>;
  acknowledge(record: KafkaShareConsumerRecord, type?: KafkaShareAcknowledgement): void;
  acknowledge(topic: string, partition: number, offset: bigint, type?: KafkaShareAcknowledgement): void;
  commitSync(): Promise<void>;
  commitAsync(): Promise<void>;
  records(options?: KafkaShareConsumerPollOptions): AsyncGenerator<KafkaShareConsumerRecord>;
  close(): Promise<void>;
}
```

## Broker

### `KafkaBrokerServer`

Create an embedded broker with `KafkaBrokerServerOptions`, then call
`start()` to receive its `KafkaBrokerServerAddress` and `close()` to complete
its shutdown lifecycle. The required `logDirectory` identifies the formatted
storage directory. Options cover listeners, cluster membership, storage,
replication, quotas, telemetry, TLS, SASL, ACLs, and resource limits.
Set `authorizer` to a `KafkaAuthorizer` implementation to provide a custom
policy; the built-in ACL policy uses `aclAuthorizer` options. A custom policy
receives committed ACL bindings and `KafkaAuthorizerRequestContext`, then
returns a synchronous boolean from each authorization method. Its optional
`close()` method runs during shutdown.
Set `processRoles` to `['broker']`, `['controller']`, or both; the default is
both. `start()` returns the broker listener address when a broker role is
enabled and the controller listener address for a controller-only server.
The `address` and `controllerAddress` properties expose their listener
addresses independently.
Set `groupInitialRebalanceDelayMs` to tune the classic consumer group's initial
rebalance delay; it defaults to 3 seconds.
Set `groupShareDeliveryCountLimit`, `groupShareRecordLockDurationMs`,
`groupSharePartitionMaxRecordLocks`, and `groupShareMaxSessions` to tune the
broker defaults for share group fetches.
Set `advertisedHost` and `advertisedPort` to publish the broker endpoint clients
receive in metadata; an omitted advertised port follows the configured listener
port. Set `minInSyncReplicas` to require a minimum in-sync replica count for
all-replica writes; it defaults to 1.
Set `listeners` to configure multiple named broker endpoints with their bind
address, advertised address, security protocol, TLS options, and SASL mechanisms.
`interBrokerListenerName` selects the endpoint used for broker replication and
internal requests. Metadata, coordinator discovery, Fetch, Produce, and cluster
descriptions use the endpoint that matches each client's connected listener.
Set `controllerListeners` to configure the named controller endpoints with
their bind and advertised addresses and security settings. The first configured
controller listener remains the quorum endpoint. `controllerListenerAddresses`
reports every listening controller endpoint, while `controllerAddress` exposes
the quorum endpoint for existing callers. Set `controllerSasl` to authenticate
outbound quorum and broker-to-controller connections with a mechanism enabled
on that first listener.
Set `onRequest(event)` to receive client and correlation IDs, request API
key and version, listener, request payload bytes, elapsed request duration,
throttle time, encoded response size, dispatch status, and any failure cause.
Use the events for request counters, latency distributions, and traffic volume
in your metrics backend.
Set `onLog(event)` to receive structured broker, storage, and replica log
events with their severity, component, logger name, message, and cause. Broker
startup events use INFO and ERROR levels, and request summaries use DEBUG with
the `kafka.request.logger` logger. Runtime broker logger levels filter
events before delivery. Replica fetch warnings are reported once per continuous
failure period and are reported again after the worker recovers.
Set `onMetric(event)` to receive broker metric events with a metric name,
metric type (`counter` or `gauge`), unit (`bytes` or `count`), numeric value,
and tags. Share-group DLQ events are counter increments named
`DeadLetterQueueRecordCount`, `DeadLetterQueueTotalProduceRequestsPerSec`, and
`DeadLetterQueueFailedProduceRequestsPerSec`, tagged with the share group ID.
On Linux, the broker also emits cumulative process I/O counters every 10 seconds
as `linux-disk-rchar`, `linux-disk-wchar`, `linux-disk-syscr`,
`linux-disk-syscw`, `linux-disk-read-bytes`, `linux-disk-write-bytes`, and
`linux-disk-cancelled-write-bytes`, tagged with the broker ID. Each event is a
gauge sample of process-wide Linux I/O accounting. The cancelled-write value
preserves the signed accounting reported by the kernel during truncation.
The default broker log destination is the console.

```ts
class KafkaBrokerServer {
  constructor(options: KafkaBrokerServerOptions);
  readonly address: KafkaBrokerServerAddress | undefined;
  readonly controllerAddress: KafkaBrokerServerAddress | undefined;
  readonly controllerListenerAddresses: readonly KafkaControllerListenerEndpoint[];
  start(): Promise<KafkaBrokerServerAddress>;
  close(): Promise<void>;
}
```

See the [broker guide](broker.md) for storage setup, multi-node configuration,
security, and embedded startup examples.

## Advanced entry points

The storage and protocol entry points group the lower-level APIs for applications
that manage Kafka data or work directly with wire messages:

| Area | Main exports |
| --- | --- |
| Storage setup | `formatKafkaStorage()`, `generateKafkaUuid()`, and quorum endpoint parsers from the root or storage entry point |
| Log management | `KafkaLogManager`, `KafkaPartitionLog` from `kafka-platform/storage` |
| Remote segment storage | `KafkaRemoteLogStorageProvider`, `KafkaFileSystemRemoteLogStorage` from `kafka-platform/storage` |
| Remote segment metadata | `KafkaRemoteLogMetadataManager` from `kafka-platform/storage`; `KafkaLogManager` implements it with committed broker metadata |
| Protocol codecs | `KafkaDecoder`, `KafkaEncoder`, and API codecs from `kafka-platform/protocol` |
| Access control | `KafkaAclAuthorizer` and ACL constants and validators from the root |

The [remote storage guide](storage.md) covers complete segment uploads, ranged
reads, lifecycle operations, and the filesystem provider.

The `kafka-platform/protocol` entry point exposes the wire-protocol codecs,
API version tables, request and response types, and constants. The
[protocol guide](protocol.md) documents API versions, wire behavior,
controller quorum, replica administration, and storage recovery.

## Errors

`KafkaBrokerError` carries the Kafka error code and optional topic and
partition context. `KafkaProtocolError` describes invalid Kafka requests or
messages. `KafkaTransportError` describes connection and transport failures.
`KafkaBootstrapResolutionError` identifies a bootstrap DNS resolution timeout
and includes the configured addresses and time budget.

Core client, broker, configuration, and error types are exported from the package
root for TypeScript imports. Storage and protocol types are available from their
matching entry points.
