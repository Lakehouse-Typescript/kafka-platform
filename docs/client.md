# TypeScript client

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `KafkaClient` to send and read records, manage consumers, and administer a
Kafka cluster. The [quickstart](../README.md#quickstart) installs the published
package in an application directory and runs the broker and client from there.

On this page

- [Connect to a broker](#connect-to-a-broker)
- [Produce records](#produce-records)
- [Consume records](#consume-records)
- [Consume share-group records](#consume-share-group-records)
- [Write a transaction](#write-a-transaction)
- [Manage topics and groups](#manage-topics-and-groups)

## Connect to a broker

Use Node.js 22.15 or later. Install Kafka Platform from npm:

```sh
npm install kafka-platform
```

To try a local build, run these commands from the Kafka Platform checkout.
Replace `/path/to/application` with your application's directory.

```sh
npm ci
archive="$PWD/$(npm pack --silent)"
cd /path/to/application
npm install "$archive"
```

Give the client one or more broker addresses to bootstrap. The client
discovers partition leaders and group coordinators from the cluster.
Metadata refresh uses bootstrap and known broker connections, and the client
refreshes full metadata every 30 seconds by default. Set
`metadataRefreshIntervalMs: 0` to disable periodic refresh; explicit
topic-scoped refreshes retain metadata for other cached topics.

Set `bootstrapResolveTimeoutMs` to opt into asynchronous bootstrap DNS
resolution. Its default is `0`; a positive value retries DNS resolution until
the timeout expires. If the budget expires before the first address resolves,
the client raises `KafkaBootstrapResolutionError` on subsequent operations. Close
the client and create a new one after the DNS records become available.

```js
import { KafkaClient } from 'kafka-platform/client';

const kafka = new KafkaClient({
  brokers: ['127.0.0.1:9092'],
  clientId: 'orders-app',
});

await kafka.connect(); // Optional: send() and poll() connect as needed.
```

Use this client for the examples below. Close each consumer before shutting
down the client, then await `kafka.disconnectAsync()` to send the final
telemetry push.
The client supports TLS and SASL PLAIN, SCRAM-SHA-256, SCRAM-SHA-512,
OAUTHBEARER with an async token provider, and GSSAPI with system Kerberos
credentials. [Set up TLS and SASL](security.md)

## Client telemetry

Client metrics push follows Kafka's enabled default. The client negotiates
telemetry with brokers that advertise both telemetry APIs and sends metrics
when a matching client-metrics subscription is configured. Set
`enableMetricsPush: false` to turn telemetry off for a client.

The client reports request totals, failures, body bytes, and request duration
as OTLP MetricsData. It also reports producer and consumer node latency,
producer queue and throttle time, consumer fetch, offset-commit, and rebalance
latency, consumer poll idle ratio, and assigned partition counts.

Producer and consumer telemetry includes rolling 60-second connection creation
rates and totals. On this unified client, a shared socket is attributed once to
the first producer or consumer path that uses it.

Register application metrics with a value callback:

```js
const unregisterQueueMetric = kafka.telemetry.registerMetric({
  name: 'com.example.orders.queue.depth',
  type: 'gauge',
  description: 'Orders waiting for processing',
  unit: '{order}',
  value: () => orderQueue.length,
});

const clientInstanceId = await kafka.telemetry.clientInstanceId(5_000);
```

Metric callbacks run when the active subscription matches their metric name.
Register up to 256 application-defined metrics per client, and use the returned
function to unregister each metric. During shutdown, await
`kafka.disconnectAsync()` to send the final telemetry push before connections
close.

`KafkaConsumer.clientInstanceId(timeoutMs)` returns the consumer's broker
assigned telemetry ID. The timeout defaults to the Kafka client's configured
`requestTimeoutMs`; it must be a non-negative INT32 when supplied. The result is
`null` when telemetry is disabled or the broker omits the client ID.
`KafkaShareConsumer.clientInstanceId(timeoutMs)` uses the same timeout and
result behavior for share consumers.

## Produce records

Use the `kafka` client from the previous example and disconnect after your
last operation. On a broker that requires explicit topic creation, create
the topic before sending.
[Create a topic](#manage-topics-and-groups)

```js
const results = await kafka.send({
  topic: 'orders',
  messages: [{
    key: 'order-42',
    value: JSON.stringify({ status: 'created' }),
  }],
});

for (const { partition, baseOffset } of results) {
  console.log(partition, baseOffset?.toString() ?? 'offset unavailable');
}
```

For applications using KafkaJS, [sendChecked](send-checked.mjs) checks the
returned topic, partition and error code against every explicit partition in
a batch. Use it with a connected producer and a stable event ID.

```js
import { sendChecked } from './send-checked.mjs';

await sendChecked(producer, 'orders', [
  { partition: 0, key: 'order-7', value: JSON.stringify({ eventId: 'order-7-created' }) },
  { partition: 1, key: 'order-8', value: JSON.stringify({ eventId: 'order-8-created' }) },
]);
```

After a leader change, KafkaJS can resolve a send with only part of the
expected metadata. Advance the source checkpoint after the check succeeds.
A missing receipt means the outcome is uncertain. Keep the batch and its IDs
until reconciliation, and make downstream writes idempotent across replays.

An acknowledgement for an idempotent retry sets `baseOffset` to `null` when
the original batch offset metadata is absent.

Keys and values can be strings, bytes, or `null`. Use the same key to route
records to the same partition while the partition count stays fixed. Pass
`partition` on a message to select a partition explicitly. A keyed record
with a null value is a tombstone on a compacted topic.
When an explicit partition is absent from cached metadata, the producer refreshes
the topic metadata before routing the record.
Pass `timestamp` as a safe integer number or a signed 64-bit bigint in
milliseconds. Bigint preserves the complete Kafka timestamp range.

By default, `send()` uses `acks: -1`, which waits for the broker's
replication acknowledgement, and producer idempotence is enabled. The broker
recognizes retries and stores the same batch once.
Set `idempotent: false` on `KafkaClient` to disable idempotence. When
idempotence was enabled by default, a send using `acks: 0` or `acks: 1`
automatically uses the non-idempotent path; explicitly setting
`idempotent: true` requires `acks: -1`.
The client connects through its bootstrap brokers, refreshes metadata, and
retries eligible transient transport and Produce errors until the
`deliveryTimeoutMs` deadline, which defaults to 120 seconds and can be set on
`KafkaClient`. The budget starts at `send()` and covers bootstrap, metadata
lookup, batching, broker connections, and retries. Each broker request uses
the smaller of `requestTimeoutMs` and the remaining delivery time.
Idempotent Produce reuses the same producer sequence when retrying a batch.

For a request handler with a short response budget, set a smaller delivery
window and leave time for the response.

```ts
const producer = new KafkaClient({
  brokers: ['localhost:9092'],
  requestTimeoutMs: 500,
  deliveryTimeoutMs: 2_000,
})
```

When the delivery budget runs out, `send()` reports `KafkaDeliveryTimeoutError`,
a `KafkaTransportError` with the configured `deliveryTimeoutMs` and the last
failure in `cause`. The outcome is unknown. A broker can append a record before
its acknowledgement is lost. Reconcile by event ID before sending a fresh copy.

Set `compression` on `KafkaClient` to `gzip`, `snappy`, `lz4`, or `zstd` to
compress produced record batches. The default `none` sends uncompressed
batches. Set `compressionGzipLevel`, `compressionLz4Level`, or
`compressionZstdLevel` to tune the matching codec. Their defaults are `-1`,
`9`, and `3`; supported ranges are `-1` or `1–9`, `1–17`, and `-131072–22`.

`batchSizeBytes` defaults to `16 KiB`; a partition batch flushes as soon as its
estimated size reaches that threshold. Set `lingerMs` to hold smaller batches
briefly and combine compatible `send()` calls into one Produce request. The
default `5 ms` matches Apache Kafka 4.0. Set `lingerMs: 0` to send each call
immediately. With linger enabled, `send()` resolves when its buffered records
are acknowledged; call `flush()` to send queued records immediately.
Calls with different topics, acknowledgement settings, or timeouts are sent
in separate requests. A batch uses the earliest delivery deadline of its
records. Choose a `lingerMs` that leaves time for the broker to acknowledge
the batch. If the deadline expires during linger, the queued sends reject
with `KafkaTransportError`.
The producer reserves an estimated amount of buffer space when `send()` is
called and releases it when delivery settles. `bufferMemoryBytes` defaults to
32 MiB and can be increased for larger concurrent sends. A send that exceeds
the available space rejects with `KafkaProducerBufferFullError`, which exposes
`requestedBytes` and `availableBytes` for retry decisions. The estimate covers
record payloads and overhead. Encoding and compression can use additional memory.
`flush()` waits for sends submitted before the call to settle. Each send
provides its own delivery result. For a graceful shutdown, await the sends
and then call `await kafka.disconnectAsync()`. For immediate shutdown,
`kafka.disconnect()` cancels queued sends and interrupts connection waits
and retry delays. A request already sent to a broker may still succeed.
Use stable event IDs to reconcile deliveries when the outcome is uncertain.
`send()` captures record keys, values, and headers at submission, so callers
can reuse their buffers after calling it. Headers are an array of
`{ key: string, value: string | Uint8Array | null }` entries. The client
validates this shape before sending.

## Consume records

A consumer group shares partitions among its members and stores progress per
partition. Use the same `groupId` across workers that share the work. Use
a different group ID for an independent reader.

```js
const consumer = kafka.consumer({
  groupId: 'orders-reader',
  autoOffsetReset: 'earliest',
});

try {
  await consumer.subscribe(['orders']);
  console.log(await consumer.clientInstanceId(5_000));
  const decoder = new TextDecoder();

  for (const record of await consumer.poll()) {
    const value = record.value === null ? null : decoder.decode(record.value);
    console.log(record.topic, record.partition, record.offset.toString(), value);
  }

  await consumer.commit();
} finally {
  await consumer.close();
}
```

The consumer reads uncompressed, gzip, Snappy, LZ4, and Zstandard batches.
`fetchMaxWaitMs` defaults to `500`, matching Kafka's default fetch wait.
After a transient fetch failure, the consumer refreshes metadata immediately and
retries with a 50 to 500 ms backoff. `fetchRetryTimeoutMs` limits recovery to
30 seconds by default. Set it to `0` to surface the first failure. The budget
starts at the first failure and includes metadata refreshes. Aborting the poll
or closing the consumer stops recovery. This retry policy covers fetches only. Handle commit retries separately.

If a heartbeat requests a rebalance while a Fetch is in flight, `poll()`
returns an empty batch. The consumer discards the old Fetch result and any
pending offset reset. The next poll handles the rebalance before fetching again.

While the assignment is empty or every partition is paused, an empty poll yields for up to 100 ms. Polls remain cancellable with the supplied signal.
Call `poll()` repeatedly in a long-running worker. It can return an empty
array. Save the batch's work before calling `commit()`. The commit saves the
next position for each assigned partition. If the process restarts before the
commit, Kafka can deliver those records again. Close the consumer before
disconnecting its client to complete its group lifecycle cleanly.
Use `consumer.records({ signal })` or `for await (const record of consumer)`
to iterate one record at a time. Each yield advances that partition’s position.
For example, after reading offset 0 from a batch containing offsets 0 through 2,
`commit()` saves offset 1. Breaking out of the loop leaves offsets 1 and 2
available to the next poll or iterator. Process each record before committing it.

Aborting the signal cancels a pending broker request. An iterator with a batch
already in hand finishes that batch before the next poll observes the abort.
The consumer stays open, so close it when the worker stops.

When the broker supports OffsetFetch v7 or later, the consumer requests stable
offsets. Position loading and `committed()` retry while a transaction is
pending, for up to `sessionTimeoutMs`. An abort signal can stop the wait.

Grouped consumers automatically commit offsets every 5 seconds by default.
Set `enableAutoCommit: false` for manual commit control, or set
`autoCommitIntervalMs` to choose another interval. When the interval has elapsed,
the consumer commits its current positions at the start of a later `poll()`.
Set the interval to `0` to commit on every poll. Finish processing the previous
poll's records before polling again; with `records()`, consume the returned
records before requesting the next item. `close()` makes a final commit attempt
and applies the selected group membership operation within a 30 second timeout
by default. Set `timeoutMs` to choose another non-negative INT32 timeout;
the budget excludes rebalance callback time. `DEFAULT` leaves dynamic
members and retains static members; `REMAIN_IN_GROUP` keeps any member
registered until its session timeout, and `LEAVE_GROUP` explicitly removes any
member. If the timeout expires, the consumer closes its broker connections and
releases its local state. Manual `commit()` remains available.
Concurrent `close()` calls share the first call's result and options.

```ts
await consumer.close({
  timeoutMs: 10_000,
  groupMembershipOperation: 'REMAIN_IN_GROUP',
});
```

`KafkaConsumerCloseOptions` accepts `timeoutMs` and `groupMembershipOperation`
values `DEFAULT`, `LEAVE_GROUP`, and `REMAIN_IN_GROUP`.

When `rackId` is configured and Fetch v11 or later is negotiated, the consumer
sends it to the broker and follows each response's preferred read replica.
Preferred routes expire when periodic metadata refresh runs; broker errors clear
them sooner and the consumer fetches from the partition leader.

Use `seek({ topic, partition }, offset, leaderEpoch?)` to set the next position
for an assigned partition. Outside a rebalance callback, the seek runs between
polls; inside a callback, it takes effect for that partition immediately.
`pause(partitions)` and `resume(partitions)` control which assigned partitions
subsequent polls fetch. Read `consumer.paused` to inspect the paused partitions.
With `groupProtocol: 'classic'`, `enforceRebalance(reason?)` requests a new
group join on the next poll and attaches the optional reason to JoinGroup when
the broker supports it. Consumer protocol assignments continue through broker
heartbeats.

Use `position(partition)` to read the next offset for an assigned partition.
`currentLag(partition)` returns the cached end offset minus the current position,
or `null` while either value is unknown; it starts a boundary lookup when needed.
Use `consumer.metrics()` for a synchronous local snapshot of completed rebalances,
records fetched and returned by polls, commit latency, assigned partitions, and
per-partition fetch lag. The snapshot uses local state. Lag uses the
last end offset observed during Fetch and the consumer's current position, and
is `null` until both offsets are available.
Counters are cumulative for the consumer instance. `commitLatency` reports
`count`, `failures`, `totalMs`, `averageMs`, and `maxMs` across broker-backed
commit attempts.
`committed(partitions)` returns the stored offset, leader epoch, and metadata for
each requested partition. An absent stored value gives `offset: null`.
`beginningOffsets(partitions)` and `endOffsets(partitions)` query retained
boundaries for any partitions. `offsetsForTimes(queries)` finds the first offset
at or after each requested timestamp and includes the timestamp Kafka returned.
These query methods accept the same optional `{ signal }` shape as `poll()`.

`seekToBeginning()` and `seekToEnd()` move every currently assigned partition
to its corresponding boundary. Pass a partition array to move selected assigned
partitions. With `isolationLevel: 'read_committed'`, `endOffsets()` and
`seekToEnd()` use the last stable offset.

Pass explicit positions to `commit()` when processing partitions at different
rates:

```js
await consumer.commit([
  { topic: 'orders', partition: 0, offset: 42n, leaderEpoch: 3 },
]);
```

Each committed offset is the next record position to consume, and each entry
must identify a currently assigned partition. Explicit commits can include
`leaderEpoch` and `metadata`. Calling `commit()` with an empty argument list
saves the current position for every assigned partition.

The default `autoOffsetReset` is `'latest'`. Use `'earliest'` to start from
the first retained record when the committed offset is absent or out of range, or
`'none'` to require a usable committed offset for every assigned partition.
Use Kafka's `by_duration` policy, such as `'by_duration:PT15M'`, to start at the
first retained record whose timestamp is at or after the 15-minute lookback.
This policy applies when a partition’s committed offset is absent or outside
the retained range. Specify a non-negative ISO-8601 duration.
An empty lookback window starts the consumer at the current end offset. The `kafka-console-consumer`
command accepts the same policy through `auto.offset.reset` in its consumer
properties.
Set `isolationLevel: 'read_committed'` to hide records from uncommitted and
aborted transactions.

### Assign partitions directly

Use `assign()` when your application owns partition placement. Omit `groupId`
for a standalone consumer; its initial positions follow `autoOffsetReset`, and
offsets stay with the application. Add `groupId` when you want Kafka to load
and store committed offsets while keeping assignment under application control.
Manual assignment operates independently of group membership and rebalances.

```js
const consumer = kafka.consumer({ autoOffsetReset: 'earliest' });

try {
  await consumer.assign([{ topic: 'events', partition: 0 }]);
  for (const record of await consumer.poll()) {
    // Process the record before advancing or saving the position.
  }
} finally {
  await consumer.close();
}
```

`assign([])` and `subscribe([])` act like `unsubscribe()`. Await
`unsubscribe()` before switching between manual assignment and group
subscription. Provide `groupId` to use `commit()` or automatic offset commits.
`subscription()` returns a snapshot of the subscribed topic names. For a classic
pattern subscription, it reports the topic names currently resolved from
metadata; the consumer protocol expands its pattern at the broker.

### Choose a group protocol

| Setting | Who assigns partitions |
| --- | --- |
| `groupProtocol: 'classic'` (default) | The elected group member |
| `groupProtocol: 'consumer'` | The broker's group coordinator |

Classic groups advertise an ordered `partitionAssignmentStrategies` list. The
Kafka 4.4 default is `['range', 'cooperative-sticky']`; homogeneous groups keep
Range assignment while supporting a staged move to cooperative sticky. Set
`partitionAssignmentStrategy` to choose one assignor, or provide an ordered
list such as `['range', 'sticky']`. The sticky assignor keeps valid existing
partition ownership where possible while balancing work across members. Set
`partitionAssignmentStrategies: ['cooperative-sticky']` on every group member
to keep retained partitions and release only partitions that move; released
partitions are assigned after the follow-up rebalance. Java consumers can
select `StickyAssignor` or `CooperativeStickyAssignor` in their consumer
configuration.

`classicGroupAssignor` provides a named custom classic assignor. Its
`subscriptionUserData()` method encodes each member's metadata, and `assign()`
receives the current cluster metadata and decoded member subscriptions. Return
one assignment per member with its topic partitions and optional assignment
metadata. Consumers can read the current assignment metadata through
`assignmentUserData`, which returns a defensive copy. Kafka Streams uses this
hook with the Kafka-compatible `StreamsPartitionAssignor` protocol.

Call `consumer.subscribePattern('orders-.*')` with either group protocol.
Classic groups resolve matching names from metadata and join with those topics;
the consumer protocol sends the pattern in ConsumerGroupHeartbeat v1.

Both group protocols support static membership with `groupInstanceId`. With
the classic protocol, the coordinator keeps a static member registered
through `close()`, so the same instance ID can resume its membership before
`sessionTimeoutMs` expires. Set `rackId` to enable best-effort rack-aware
placement with the classic Range, Sticky, and Cooperative Sticky assignors.
Range keeps co-partitioned topics aligned, and sticky placement balances work
while favoring replica racks. The consumer protocol also sends `rackId` to the
coordinator. Set `group.consumer.rack.aware.assignment.enable=true` on each
broker to use rack-aware `uniform` and `range` assignment with that protocol;
the default is `false`. Configure each broker's `broker.rack` to match the
member rack IDs. The consumer protocol also accepts an optional
`groupRemoteAssignor`. The broker sets heartbeat and session timing.
`subscribePattern()` uses ConsumerGroupHeartbeat v1 for broker-side matching
with that protocol. Call `subscribe(topics)` to switch back to an explicit
topic list.
For rack-local Fetch reads, configure matching `broker.rack` values and enable
the broker's rack-aware replica selector.

`maxPollIntervalMs` defaults to `300_000` (five minutes), matching Kafka's
`max.poll.interval.ms`. Increase it when record processing takes longer. When
unspecified, `rebalanceTimeoutMs` follows the poll interval; set it explicitly
to tune group rebalances independently. Classic-group `sessionTimeoutMs`
defaults to `45_000` and heartbeat interval to `3_000`.

`maxPollRecords` defaults to `500`, matching Kafka's `max.poll.records`. Each
`poll()` returns at most this many records across all assigned partitions;
fetched records left over are retained for later polls. Consumer positions and
commits advance only through records returned to the application. Polls select
records round-robin across active partitions so each partition can make progress.
The consumer also rotates the order of partitions in Fetch requests when a
broker returns only part of the backlog. This gives other partitions a turn
when one busy partition fills `fetchMaxBytes`. Records within each partition
stay in offset order.

If the poll interval expires, dynamic members leave the group. Static members
stop heartbeating so Kafka can retain their membership through the session
timeout. The next `poll()` resumes group coordination, and lost partitions are
reported through `onPartitionsLost` when Kafka confirms that ownership ended.

Pass a `rebalanceListener` to `kafka.consumer()` to run async work as
assignments change. `onPartitionsRevoked(partitions)` runs while the previous
assignment and positions are available, so it can await `consumer.commit()`.
`onPartitionsAssigned(partitions)` runs after the new assignment is installed.
`onPartitionsLost(partitions)` reports ownership that expired or was fenced;
use it to clear local state and leave those offsets uncommitted. The callbacks
receive the partitions affected by each event. Assignment changes and their
callbacks are delivered during `poll()`, so rebalance work runs on the same
consumer flow as record processing.
Use `consumer.listTopics()` to inspect available topic metadata, or
`consumer.partitionsFor(topic)` to inspect one topic. Both return snapshots and
accept `KafkaConsumerMetadataOptions` for a request timeout and abort signal.
`partitionsFor()` returns an empty array when the topic is unknown.
Set `allowAutoTopicCreation: false` for a read-only topic lookup.
The same setting is available as the third argument to `fetchMetadata()` and
requires Metadata v4 or later.
An explicit `requestTimeoutMs` passed to `fetchMetadata()` bounds the refresh
across bootstrap and broker fallback attempts.

Use `shareGroupHeartbeat()` and `describeShareGroups()` to manage share group
membership and inspect its state. Use `streamsGroupHeartbeat()` and
`describeStreamsGroups()` to manage Streams group metadata and task assignments.
[Group protocol details](protocol.md#modern-consumer-groups)

## Consume share-group records

A share group distributes individual records among its members while retaining
per-record delivery state. Use `shareConsumer()` for workers that process
records independently and acknowledge each result:

```js
const consumer = kafka.shareConsumer({
  groupId: 'orders-workers',
  acknowledgementMode: 'explicit',
  shareAcquireMode: 'record_limit',
  maxRecords: 100,
});

try {
  await consumer.subscribe(['orders']);
  console.log(await consumer.clientInstanceId(5_000));
  const decoder = new TextDecoder();

  while (true) {
    const records = await consumer.poll({ maxWaitMs: 1_000 });
    for (const record of records) {
      try {
        if (record.value === null) throw new Error('Order payload is null');
        await processOrder(decoder.decode(record.value));
        consumer.acknowledge(record, 'accept');
      } catch {
        consumer.acknowledge(record, 'release');
      }
    }
  }
} finally {
  await consumer.close();
}
```

Implicit acknowledgement is the default; records left unacknowledged by the
application are accepted when it starts the next poll. Set
`acknowledgementMode: 'explicit'` to choose each record's outcome. In explicit
mode, set an acknowledgement outcome for each record before the next poll.
`accept` completes the record, `release` makes it available for another
delivery, `reject` marks it as unprocessable, and `renew` extends its
acquisition lock and returns it in the next poll. Acknowledgements are sent to
Kafka at the start of the next poll or during `unsubscribe()` and `close()`.
Call `acknowledge(record, type)` or pass the record's topic, partition, and
`bigint` offset to `acknowledge(topic, partition, offset, type)`.
`commitSync()` flushes the latest batch's acknowledgements and resolves when
Kafka replies. `commitAsync()` starts the same nonblocking operation and returns
its completion promise. In implicit mode, either method accepts all records
from the latest poll. Renewed records are returned by the next poll.

With `consumer.records()` or `for await`, each yielded record becomes eligible
for acknowledgement. You can commit after processing a single record. If you
exit the loop early, the next poll or iterator picks up the remaining acquired
records while the consumer holds their locks.

`shareAcquireMode` accepts `batch_optimized` or `record_limit`.
`record_limit` keeps each poll within `maxRecords`; `batch_optimized` can return
more records when the broker aligns acquisitions with record batches. Poll
results include `deliveryCount`. `subscription()` returns the subscribed topics,
and `getAssignment()` returns the current topic-partition assignment.
`acquisitionLockTimeoutMs()` reports the broker's current record lock timeout
when it is available. `unsubscribe()` closes active fetch sessions, sends
pending acknowledgements, and leaves the share group. Subscribe again to rejoin.
The consumer maintains group heartbeats while it is open.
`maxPollIntervalMs` sets the
maximum time between polls before the consumer leaves its share group; its
default is five minutes. Close the share consumer before disconnecting its
client.

The default fetch wait is 500 ms, `maxBytes` is 50 MiB, and `maxRecords` is
500. `batchSize` defaults to `maxRecords`.

## Write a transaction

Configure a stable `transactionalId` for each logical producer. The broker
uses it to fence an older producer when another takes over the ID.
`transactionTimeoutMs` defaults to `60_000` and controls how long the broker
waits for a transaction update before it aborts an ongoing transaction. The
broker enforces its configured maximum transaction timeout.

Transactional producers read the finalized `transaction.version` feature from
ApiVersions. At level 2, the client uses Kafka's transaction V2 flow: Produce
and transactional offset commits enlist their partitions on the broker, and
EndTxn returns the producer identity for the next transaction. When a cluster
finalizes level 2 while a producer is active, the client completes its current
transaction and bumps the producer epoch before moving to V2. Earlier feature
levels keep the established partition enrollment flow.

```js
import { KafkaClient } from 'kafka-platform/client';

const producer = new KafkaClient({
  brokers: ['127.0.0.1:9092'],
  transactionalId: 'order-writer',
});

try {
  await producer.connect();
  producer.beginTransaction();

  try {
    await producer.send({
      topic: 'orders',
      messages: [{ key: 'order-43', value: 'Order created' }],
    });
  } catch (error) {
    await producer.abortTransaction();
    throw error;
  }

  await producer.commitTransaction();
} finally {
  producer.disconnect();
}
```

When consuming and producing in the same operation, call
`sendOffsetsToTransaction(groupId, offsets, groupMetadata)` before committing
the transaction. Each offset is the next input position to read. For an
active member, pass `consumer.groupMetadata()` as `KafkaTransactionalGroupMetadata`
so the broker can validate its generation or member epoch and member ID.
Transactional offset commits rediscover a moved group coordinator and retry
transient connection failures within the `deliveryTimeoutMs` deadline.

For two-phase commit, set `transaction2PcEnabled: true` on
`KafkaBrokerServer` and `enable2Pc: true` on `KafkaClient`. This mode uses
InitProducerId v6 and a non-expiring transaction timeout.
[Transaction protocol details](protocol.md#transactions)

Initialize a transactional producer before beginning transactions. In a
two-phase commit flow, `prepareTransaction()` flushes pending records and
returns a `KafkaPreparedTxnState` token. Persist its string form alongside the
external transaction decision, then call `completeTransaction()` with that
state to commit when the state matches or abort when it differs:

```ts
await producer.connect();
await producer.initTransactions();
producer.beginTransaction();
await database.begin();
await producer.send({ topic: 'orders', messages: [{ value: 'order-43' }] });

const preparedState = await producer.prepareTransaction();
await database.savePreparedState(preparedState.toString());
await database.commit();
await producer.completeTransaction(preparedState);
```

After a restart, initialize with `keepPreparedTxn: true` and pass the saved
token to `completeTransaction()`:

```ts
await producer.connect();
await producer.initTransactions(true);
await producer.completeTransaction(savedPreparedState);
```

`KafkaPreparedTxnState.toString()` returns the portable `producerId:epoch`
form. It returns an empty string after the transaction state is cleared.

## Manage topics and groups

Create a topic with an explicit partition count and replication factor.

```js
const result = await kafka.admin.topics.createTopics({
  topics: [{ name: 'orders', numPartitions: 3, replicationFactor: 1 }],
});

for (const topic of result.topics) {
  if (topic.errorCode !== 0) {
    throw new Error(`CreateTopics failed for ${topic.name} (${topic.errorCode})`);
  }
}
```

| Task | Methods |
| --- | --- |
| Inspect topics or paginate partition metadata | `fetchMetadata()`, `admin.topics.describeTopicPartitions()` |
| Fetch each partition's low and high offsets | `admin.topics.fetchOffsetBounds(topic)` |
| Find offsets by record timestamp | `admin.topics.fetchOffsetsAtTimestamp(topic, timestamp)` |
| Query Kafka ListOffsets modes for selected partitions | `admin.topics.listOffsets(options)` |
| Add partitions or delete topics | `admin.topics.createPartitions()`, `admin.topics.deleteTopics()` |
| Inspect or update topic settings | `admin.configs.describeConfigs()`, `admin.configs.incrementalAlterConfigs()`, `admin.configs.alterConfigs()` |
| Find and inspect groups | `admin.groups.listGroups()`, `admin.groups.describeGroups()`, `admin.groups.describeConsumerGroups()` |
| Read, update, or remove committed group offsets | `admin.groups.fetchOffsets()`, `admin.groups.alterOffsets()`, `admin.groups.deleteOffsets()` |
| Remove group members or inactive groups | `admin.groups.removeMembersFromConsumerGroup()`, `admin.groups.deleteGroups()` |
| Inspect, abort, or terminate transactions | `admin.topics.describeProducers()`, `admin.transactions.describeTransactions()`, `admin.transactions.listTransactions()`, `admin.transactions.abortTransaction()`, `admin.transactions.forceTerminateTransaction()` |

Topic changes report a result for each requested topic. Use
`validateOnly: true` on topic creation or partition expansion to check the
request before applying it.

Read a group's committed offsets, then set offsets for selected topic
partitions with the admin API:

```js
const current = await kafka.admin.groups.fetchOffsets({ groupId: 'orders-sink' });
const result = await kafka.admin.groups.alterOffsets({
  groupId: 'orders-sink',
  topics: [{
    name: 'orders',
    partitions: [{ partitionIndex: 0, committedOffset: 120n }],
  }],
});
```

The `kafka-consumer-groups` command provides preview-first offset reset flows,
CSV export and import, member inspection, group state, and lag summaries.
See the [Kafka command line guide](cli.md#manage-consumer-groups).

`deleteRecords()` advances the first readable offset on a partition. Pass
`-1n` to advance it to the current high watermark. Each result includes the
partition's low watermark. [Offset behavior](protocol.md#offsets-and-deletion)

After the final client operation, close consumers so they can finish their
group lifecycle, then call `await kafka.disconnectAsync()`.
