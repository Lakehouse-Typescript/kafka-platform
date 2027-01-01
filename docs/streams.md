# TypeScript Streams

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Define a topology](#define-a-topology) · [Keep 64-bit JSON IDs exact](#keep-64-bit-json-ids-exact) · [Handle deserialization errors](#handle-deserialization-errors) · [Run and stop](#run-and-stop) · [Interactive query routing](#interactive-query-routing) · [Processing guarantees](#processing-guarantees) · [Stateful processing](#stateful-processing) · [Global tables](#global-tables) · [Java Streams interoperability](#java-streams-interoperability)

Build and run typed Kafka processing topologies with the kafka-platform/streams
entry point. A topology reads source topics, applies record operators, and writes
to sink topics through Kafka Platform's Kafka client.

## Define a topology

Provide key and value serdes at the source. Transformations retain the record
timestamp and headers; provide a new serde when a transformation changes a
record's type.

~~~ts
import {
  KafkaStreams,
  KafkaStreamsBuilder,
  kafkaStreamsJsonSerde,
  kafkaStreamsStringSerde,
} from 'kafka-platform/streams';

interface Order {
  readonly id: string;
  readonly total: number;
  readonly status: string;
}

const orderSerde = kafkaStreamsJsonSerde<Order>();
const builder = new KafkaStreamsBuilder();

builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .filter(({ value }) => value !== null && value.total > 0)
  .mapValues(
    (order) => order === null ? null : { ...order, status: 'accepted' },
    { valueSerde: orderSerde },
  )
  .to('accepted-orders');

const topology = builder.build();
~~~

The stream method accepts one topic or a list of topics. Built-in serdes encode
bytes, strings, and JSON values. Implement KafkaStreamsSerde<T> for application
formats such as Avro or Protocol Buffers.
Source and sink serdes receive record headers as the optional second argument to
`deserialize` and `serialize`. State-store operations can omit the
headers argument.

## Keep 64-bit JSON IDs exact

Use the same JSON serde for keys, records and state that carry integer IDs.
The default serde uses JavaScript's standard JSON number handling.

~~~ts
const orders = kafkaStreamsJsonSerde<{ id: bigint; price: number }>({ integers: 'bigint' });
const order = orders.deserialize(Buffer.from('{"id":9007199254740993,"price":8.50}'));
// { id: 9007199254740993n, price: 8.5 }
~~~

In this mode every plain integer token becomes a `bigint`, and quoted IDs stay
strings. A `bigint` goes back on the wire as an unquoted integer. Decimal and
exponent tokens use JavaScript `number` precision. A whole-valued `number` is
written with a decimal point so it keeps its type when read back.
Supply large integers as `bigint` in code and plain integer tokens in JSON.
The serde reports unsafe integer numbers, nonfinite numbers and decimal
underflow to zero as errors.

## Handle deserialization errors

Streams fails on a deserialization error by default. Set a handler before
starting the application to continue past selected records.

~~~ts
streams.setDeserializationExceptionHandler((error, record) => {
  console.warn('Skipping record', record.topic, record.partition, record.offset, error);
  return 'CONTINUE';
});
~~~

Return `FAIL` to stop processing. A continued record advances its source offset
with the next commit, and all branches skip that record together.

Pass a JavaScript RegExp to subscribe to matching topics as they appear. Topic
names and patterns can be combined in one source list. Patterns use RE2-compatible
syntax and match the full topic name. Classic groups resolve matching topics
from metadata, while the consumer group protocol sends the pattern to Kafka.
Kafka Streams resolves each matched topic to one source call. Keep patterns
disjoint across independent source calls; selectors in one source list and
derived branches retain their shared source identity.
Stateful operators size their internal topics from matching source topics. Start
a topology that uses automatic repartition sizing after at least one matching
topic exists, or set `numberOfPartitions` to choose the target explicitly.
After creating a changelog or repartition topic, Streams waits up to
`requestTimeoutMs` for its partitions to appear in broker
metadata. The default is 30 seconds. Closing the application cancels the wait.
When a new match raises the required internal partition count, run
`kafka-streams-application-reset` and restart to rebuild the internal topic
layout for the expanded source set.

~~~ts
builder.stream<string, Order>([/^orders-(?:eu|us)-[0-9]+$/, 'priority-orders'], {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: orderSerde,
}).to('processed-orders');
~~~

The fluent operators are map, flatMap, mapValues, flatMapValues, their
`WithKey` variants, selectKey, filter, filterNot, split, peek, foreach, print,
process, and processValues. `map` returns a key and value or null to drop the
record. `flatMap` returns zero or more records, and `flatMapValues` returns zero
or more values while retaining the key. The `WithKey` variants also pass the
current key to the mapper; record context remains the final callback argument.
Mapped records can supply timestamps and headers; operators that keep the key
or value retain that metadata. Use peek for observation within a sink path and
foreach for a terminal application callback. The processor context provides the
source topic, partition, offset, and leader epoch for replay-safe callback keys.

Use `print()` to write formatted records to standard output, or set `filePath`
to append them to a file. By default, each line contains `key, value`.
`label` prefixes each line as `[label]: key, value`, and `keyValueMapper` can
format the key and value.

~~~ts
builder.stream<string, Order>('orders', {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: orderSerde,
}).print({
  label: 'orders',
  keyValueMapper: (key, value) => `${key}, ${value?.status ?? 'deleted'}`,
});
~~~

Use `split()` to route each record to the first matching branch. Branch streams
remain regular `KafkaKStream` values, so each branch can continue through the
same operators and sinks. `defaultBranch()` adds a destination for unmatched
records. `noDefaultBranch()` returns only the predicate branches.
Branch names default to their one-based position, and the default branch name
defaults to `0`. Set `prefix` on `split()` and `name` on a branch to choose the
keys returned by the resulting map. A branch can use `consumer` to add a sink
while defining the topology, or `transform` to return a derived stream. Both
handlers run when the branch map is finalized; consumer branches and transforms
that return `null` are omitted from the map.

~~~ts
const orderBranches = builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .split({ prefix: 'orders-' })
  .branch(({ value }) => value?.status === 'priority', { name: 'priority' })
  .branch(({ value }) => value?.status === 'standard', { name: 'standard' })
  .defaultBranch({ name: 'other' });

orderBranches.get('orders-priority')?.to('priority-orders');
orderBranches.get('orders-standard')?.to('standard-orders');
orderBranches.get('orders-other')?.to('other-orders');
~~~

`to()` accepts either a fixed topic or a topic extractor that selects a topic
for each record. Sink options can set key and value serdes and a partitioner;
the partitioner receives the selected topic, record data, headers, and current
partition count. Return `null` to use the producer's default partitioning or a
list of partitions to choose where the record is written.
Sink partition counts follow the client’s refreshed metadata. Configure
`metadataRefreshIntervalMs` to set the refresh interval for topic expansions.
Each destination uses one partition count per output batch.
Measure fixed and dynamic sink serialization with `npm run benchmark:streams-sinks`.
Use `--records=N`, `--runs=N`, and `--destinations=N` after `--` to adjust the workload.

~~~ts
builder.stream<string, Order>('orders', {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: orderSerde,
}).to(({ value }) => value?.status === 'priority' ? 'priority-orders' : 'standard-orders', {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: orderSerde,
});
~~~

Use `process()` when a processor needs explicit forwarding or named state stores.
The runtime creates a processor instance for each assigned input partition and
calls `init()`, `process()`, and `close()` with the partition lifecycle. Call
`context.forward(record)` to emit records to downstream operators. Declare local
stores in the process options; their writes use the same recoverable changelog
and processing guarantee as the rest of the topology. `processValues()` offers
the fixed-key form and preserves the stream's key and partitioning.

Set `loggingEnabled: false` on a processor store to keep its state local.
Committed local values are retained when a worker is replaced on the same
instance. A task started on a different instance begins with an empty store.

~~~ts
import type {
  KafkaStreamsProcessorContext,
  KafkaStreamsProcessorStateStore,
} from 'kafka-platform/streams';

interface Event {
  readonly eventId: string;
}

interface CountedEvent extends Event {
  readonly count: bigint;
}

const eventSerde = kafkaStreamsJsonSerde<Event>();
const countedEventSerde = kafkaStreamsJsonSerde<CountedEvent>();

builder.stream<string, Event>('events', {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: eventSerde,
}).process<string, CountedEvent>(() => {
  let processorContext: KafkaStreamsProcessorContext<string, CountedEvent> | undefined;
  let counters: KafkaStreamsProcessorStateStore<string, bigint> | undefined;
  return {
    init(context) {
      processorContext = context;
      counters = context.getStateStore('event-counts');
    },
    process(record) {
      if (record.key === null || record.value === null ||
        processorContext === undefined || counters === undefined) {
        return;
      }
      const count = (counters.get(record.key) ?? 0n) + 1n;
      counters.put(record.key, count);
      processorContext.forward({
        ...record,
        value: { ...record.value, count },
      });
    },
  };
}, {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: countedEventSerde,
  stateStores: [{
    name: 'event-counts',
    keySerde: kafkaStreamsStringSerde,
    valueSerde: kafkaStreamsLongSerde,
  }],
}).to('counted-events');
~~~

Set `storeFormat: 'HEADERS'` on a processor state store to retain its record
headers with the value and timestamp. `context.headers()` returns a safe copy of
the current input headers, and `put()` records those headers automatically;
`putWithHeaders()` chooses headers explicitly. Read the saved records through
`getWithHeaders()` in the processor or `runtime.storeWithHeaders()` for an
interactive read. Header aware stores restore headers from their Kafka changelog
and local state snapshots.

~~~ts
const eventCounts = runtime.storeWithHeaders<string, bigint>('event-counts');
const count = eventCounts.get('event-42');
console.log(count?.value, count?.timestamp, count?.headers);
~~~

For IQv2-style queries, build a request with `KeyQuery`, `RangeQuery`, either
window query, or one of the timestamped query types. Window query bounds use
bigint epoch milliseconds, and window-start ranges include both endpoints.
Results keep each local partition's status and position separate. Use
`PositionBound.at(result.getPosition())` on a later request when it must observe
at least the same input offsets:

~~~ts
const request = StateQueryRequest.inStore('event-counts')
  .withQuery(TimestampedKeyWithHeadersQuery.withKey('event-42'));
const result = runtime.query(request).getOnlyPartitionResult();
if (result.isSuccess()) {
  const record = result.getResult();
  console.log(record?.value, record?.timestamp, record?.headers);
}
~~~

`TimestampedKeyQuery` and `TimestampedRangeQuery` return values with timestamps.
Use their `WithHeaders` counterparts when query results should include headers.
Queries include local active and standby partitions after each store has
restored. Call `requireActive()` to restrict a request to active partitions;
during a rebalance, each partition becomes queryable as its local state is ready.

Range queries return closeable iterators. Close each iterator after reading it
to release its local query resources.

Global store requests return their result through `getGlobalResult()`. Its
position covers the source topic partitions consumed by that instance.

`WindowKeyQuery` reads one key across a closed window-start range. Use
`WindowRangeQuery.withKey()` for all windows of one key, or
`WindowRangeQuery.withWindowStartRange()` to scan every key in a time range.
The header-aware timestamped equivalents return windowed keys, event-time, and
headers; `TimestampedWindowRangeWithHeadersQuery.withKey()` reads sessions from
a session store:

~~~ts
const request = StateQueryRequest.inStore('event-counts-by-window')
  .withQuery(TimestampedWindowRangeWithHeadersQuery.withWindowStartRange(0n, BigInt(Date.now())));
for (const partitionResult of runtime.query(request).getPartitionResults().values()) {
  if (partitionResult.isSuccess()) {
    const records = partitionResult.getResult();
    try {
      for (const record of records) {
        console.log(record.key, record.value, record.timestamp, record.headers);
      }
    } finally {
      records.close();
    }
  }
}
~~~

Enable the format on the Processor API store declaration:

~~~ts
stateStores: [{
  name: 'event-counts',
  keySerde: kafkaStreamsStringSerde,
  valueSerde: kafkaStreamsLongSerde,
  storeFormat: 'HEADERS',
}]
~~~

Set `applicationConfig['dsl.store.format']` to `'HEADERS'` to use header aware
state stores for supported DSL materializations. The default is `'DEFAULT'`,
which preserves each operator's existing plain or timestamped store format.
DSL aggregation and table materializations keep empty headers, and stream-stream
join state retains source headers for records kept in its join windows.

Processor contexts expose exact `bigint` stream-time and system-time values.
Schedule periodic callbacks with `stream_time` or `wall_clock_time`; each
callback receives the current time and can forward records, update local state,
or be cancelled with its returned handle. Stream-time advances with processed
record timestamps and resumes from its changelog after a restart or assignment
change. Pass `startTimeMs` before the interval to align the first callback to an
absolute timestamp. Wall-clock callbacks run between consumer polls. During a
punctuation, `recordMetadata()` returns `null`, and downstream callback contexts
are nullable because punctuation generates records independently of source offsets. Use
`getGlobalStore()` for read-only access to a registered global table.
Set `applicationConfig` on `KafkaStreams` to make application properties
available through `appConfigs()` and `appConfigsWithPrefix()`. Processor
contexts also expose the key and value serdes selected for that process node.
`taskId()` identifies the processor's subtopology and partition. `stateDir()`
returns that task's directory, which the runtime creates before calling `init()`.
`appConfigs()` includes the runtime's application ID, bootstrap servers,
processing guarantee, and state directory alongside `applicationConfig`.
`metrics()` returns a shared Streams metrics registry. Add sensors with
`addSensor()`, `addRateTotalSensor()`, or `addLatencyRateTotalSensor()`, then
read current values through `metrics()`. Set `onStreamsMetric` to observe
updates. Recording level and rate windows use Kafka's
`metrics.recording.level`, `metrics.sample.window.ms`, and `metrics.num.samples`
properties from `applicationConfig`. The same registered metrics are available
through `KafkaStreams.metrics()`; call `metricValue()` to sample a metric.
The client also registers `client-state`, `alive-stream-threads`,
`failed-stream-threads`, and `recording-level` gauges in `stream-metrics`, with
the `client-id` tag. `client-state` also includes `application-id` and reports
Kafka state ordinals: created `0`, rebalancing `1`, running `2`, stopping `3`,
stopped `4`, and failed `6`. `recording-level` reports INFO `0`, DEBUG `1`, or
TRACE `2`. The gauges are included in `metrics()` and emit observer updates
when their values change.
Each running thread adds a numeric `thread-state` metric in
`stream-thread-metrics`, tagged with its `thread-id` and `process-id`. Its values
follow Kafka's thread-state ordinals: CREATED `0`, STARTING `1`,
PARTITIONS_REVOKED `2`, PARTITIONS_ASSIGNED `3`, RUNNING `4`, PENDING_SHUTDOWN
`5`, and DEAD `6`. `thread-start-time` reports the thread's start timestamp in
milliseconds. These gauges update during assignment, recovery, scaling, and
shutdown.
Thread sensors also report poll, process, commit, and punctuation rates, totals,
and average and maximum latency in milliseconds through `stream-thread-metrics`.
`process-rate` and `process-total` count processed records, while poll and
commit rate and total metrics count calls. Punctuation metrics count processor
punctuator calls. The `poll-records-avg/max` and
`process-records-avg/max` metrics report the record count in each corresponding
iteration. `task-created-rate/total` and `task-closed-rate/total` count task
lifecycle changes on each thread.
At INFO recording level, `active-process-ratio` reports each active task's
share of its stream thread's active-task processing time for the latest worker
batch. At DEBUG recording level, active tasks also report `process-rate` and
`process-total` in `stream-task-metrics`, plus process and punctuation latency
averages and maxima in nanoseconds. Task punctuation metrics also report the
punctuation rate and total, and `record-lateness-avg/max` reports the observed
event-time lateness in milliseconds. `active-buffer-count` reports the number
of polled records waiting to be processed by each active task. These metrics
include `task-id` and `thread-id` tags and follow task assignments as they move
between threads. Active tasks also expose `restore-rate` and `restore-total` for
records restored from their changelog. At INFO level,
`restore-remaining-records-total` tracks changelog offset slots from the local
snapshot or restore start through the target offset, including compacted and
transactional gaps, and reaches zero when restoration completes. Standby and
warm-up tasks expose `update-rate` and `update-total` for records loaded into
their local state.
Source processor nodes report `process-rate` and `process-total` in
`stream-processor-node-metrics` at DEBUG recording level. They count each input
record at its source node and include `processor-node-id`, `task-id`, and
`thread-id` tags generated from the topology description.

~~~ts
import type {
  KafkaStreamsProcessorContext,
  KafkaStreamsSensor,
} from 'kafka-platform/streams';

const heartbeats = builder.stream<string, Event>('events', {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: eventSerde,
}).process<string, Event>(() => {
  let processorContext: KafkaStreamsProcessorContext<string, Event>;
  let processedRecords: KafkaStreamsSensor;
  return {
    init(context) {
      processorContext = context;
      processedRecords = context.metrics().addRateTotalSensor(
        'processor-node', context.taskId().toString(), 'processed-records', 'INFO');
      context.schedule(30_000n, 'wall_clock_time', (timestamp) => {
        context.forward({
          key: 'heartbeat',
          value: { eventId: 'heartbeat' },
          timestamp,
          headers: [],
        });
      });
    },
    process(record) {
      processedRecords.record();
      processorContext.forward(record);
    },
  };
}).to('event-heartbeats');
~~~

Call `merge()` to combine streams created by the same builder. Each input keeps
its own transformations and ordering; records from different inputs flow through
the merged stream as the runtime processes them.

~~~ts
const onlineOrders = builder.stream<string, Order>('online-orders', {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: orderSerde,
});
const storeOrders = builder.stream<string, Order>('store-orders', {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: orderSerde,
});

onlineOrders.merge(storeOrders).to('all-orders');
~~~

## Run and stop

Pass broker addresses and an application ID to the runtime. The application ID
is the consumer group ID used by the topology.

~~~ts
const streams = new KafkaStreams(topology, {
  applicationId: 'order-enricher',
  brokers: ['localhost:9092'],
  stateDir: './state/kafka-streams',
  onStreamsMetric: ({ metricName, value }) => {
    console.info(metricName.toString(), value);
  },
  applicationConfig: {
    'orders.region': 'eu-central-1',
    'orders.batch-size': 250,
  },
  processingGuarantee: 'exactly_once_v2',
});

const stop = new AbortController();
process.once('SIGINT', () => stop.abort());
process.once('SIGTERM', () => stop.abort());

await streams.run({ signal: stop.signal });
~~~

Kafka Streams uses the classic group protocol by default. Set `groupProtocol` to
`'streams'`, or set `group.protocol: 'streams'` in `applicationConfig`, to use
Kafka's Streams rebalance protocol. The runtime sends its topology, applies the
active, standby, and warmup task assignments returned by the broker, restores
inactive task state from changelogs, and reports per-task changelog progress.
These reports let Kafka coordinate standby placement and warmup promotion.
Topology description push is enabled by default; when a broker topology
description plugin requests the topology, the runtime publishes it. Set
`topologyDescriptionPushEnabled` or `topology.description.push.enabled` to
`false` to turn off topology descriptions.

~~~ts
const streams = new KafkaStreams(topology, {
  applicationId: 'order-enricher',
  brokers: ['localhost:9092'],
  groupProtocol: 'streams',
});
~~~

Use the same application ID for instances that share the topology. Kafka assigns
source partitions across the instances. Call `close()` to wait for a graceful
stop, or pass a timeout in milliseconds to receive `true` when shutdown
finishes within that time and `false` when the wait expires. A zero timeout
starts shutdown and returns immediately. `run()` also accepts an AbortSignal and resolves
after a graceful stop.

The classic group protocol uses Kafka's `StreamsPartitionAssignor` metadata and
keeps the source partitions for each task together when it assigns work across
application instances and local stream threads. Set
`applicationConfig['num.standby.replicas']` to configure the number of classic
standby replicas for stateful tasks; it defaults to zero. Classic standbys restore
from changelogs and appear in local thread metadata, state queries, and host
metadata. The Streams group protocol uses broker-coordinated task assignments
with `group.streams.num.standby.replicas` and
`group.streams.max.standby.replicas` from broker group configuration.
When a broker supports source patterns in Streams groups, the runtime sends
them directly. Kafka 4.4 uses the matching topics found at startup. The runtime
checks for changes every five minutes and reports when a coordinated restart
with a new application ID is needed. Use classic groups for automatic discovery
of new matching topics.
Set `applicationConfig['client.tag.<key>']` and list selected keys in
`applicationConfig['rack.aware.assignment.tags']` to spread classic standby
replicas across matching client tag values.

While the runtime is active, `metadataForLocalThreads()` reports each local
stream thread's state and active, standby, and warm-up task IDs. Set
`applicationConfig['num.stream.threads']` to choose the number of stream
threads; the default is one. Each stream thread owns a consumer and polls and
processes its assigned tasks independently. Records for a task stay ordered,
and asynchronous callbacks on different threads can overlap on the Node event
loop while Processor API callbacks keep their closures:

~~~ts
const streams = new KafkaStreams(topology, {
  applicationId: 'order-enricher',
  brokers: ['localhost:9092'],
  applicationConfig: { 'num.stream.threads': 4 },
});

for (const thread of streams.metadataForLocalThreads()) {
  console.log(
    thread.threadName,
    thread.threadState,
    thread.activeTasks.map((taskId) => taskId.toString()),
  );
}
~~~

Add or remove threads while the instance is running. Both methods resolve to
the Kafka thread name, or `undefined` when the thread count stays unchanged.
Removing the last thread is supported; add another thread to resume local
processing. `removeStreamThread(timeoutMs)` rejects when the selected thread
exceeds the requested timeout. Calls made from a processor callback
return the thread name while the scale change completes after that batch.

~~~ts
const addedThread = await streams.addStreamThread();
const removedThread = await streams.removeStreamThread(30_000);
~~~

`num.stream.threads` sets the initial pool size. `metadataForLocalThreads()`
reports the current pool after runtime changes.

Give each process its own local `stateDir`. Kafka Streams stores this
application's local state beneath its application-specific subdirectory. Call
`cleanUp()` before `run()` or after the instance closes to remove that local
state and restore from Kafka on the next run.

~~~ts
await streams.cleanUp();
~~~

Pause processing on this instance with `pause()` and resume it with `resume()`.
`pause()` can be called before `run()`. The runtime continues polling so Kafka
group membership stays active, while new records and wall-clock punctuation
wait until processing resumes. A batch already returned by `poll()` completes
before the pause takes effect. Check the transient local state with
`isPaused()`.

Register a state listener before `run()` to observe `rebalancing`, `running`,
and shutdown transitions. The callback receives the new state and the previous
state:

~~~ts
streams.setStateListener((state, previousState) => {
  console.log(previousState, '->', state);
});
~~~

Set an uncaught exception handler before `run()` to choose how Kafka Streams
recovers when a stream thread encounters an error. The handler is synchronous
and returns `REPLACE_THREAD`, `SHUTDOWN_CLIENT`, or `SHUTDOWN_APPLICATION`.
The default policy shuts down this client when a thread fails.

`REPLACE_THREAD` starts a fresh thread client and restores processing from its
Kafka assignment. `SHUTDOWN_CLIENT` stops this instance. `SHUTDOWN_APPLICATION`
coordinates shutdown with the other members that use this application ID:

~~~ts
streams.setUncaughtExceptionHandler((cause) => {
  console.error('Stream thread failed', cause);
  return 'REPLACE_THREAD';
});
~~~

Register a restore listener before `run()` to track active local stores and
global tables by topic partition. Offsets and record counts use `bigint` so
large Kafka offsets retain their full precision. Add the optional
`onRestoreSuspended` callback to observe an active restore that stops early:

~~~ts
streams.setGlobalStateRestoreListener({
  onRestoreStart(topicPartition, storeName, startingOffset, endingOffset) {
    console.log('restoring', storeName, topicPartition, startingOffset, endingOffset);
  },
  onBatchRestored(topicPartition, storeName, batchEndOffset, numRestored) {
    console.log('restored', storeName, topicPartition, batchEndOffset, numRestored);
  },
  onRestoreEnd(topicPartition, storeName, totalRestored) {
    console.log('restored', storeName, topicPartition, totalRestored);
  },
});
~~~

Use a standby update listener for standby and warm-up tasks. `taskId` is a
`KafkaStreamsTaskId`; the suspend reason is `PROMOTED` when the task becomes
active and `MIGRATED` when it leaves this instance:

~~~ts
streams.setStandbyUpdateListener({
  onUpdateStart(topicPartition, storeName, startingOffset) {
    console.log('updating', storeName, topicPartition, startingOffset);
  },
  onBatchLoaded(topicPartition, storeName, taskId, batchEndOffset, batchSize, currentEndOffset) {
    console.log('loaded', storeName, taskId.toString(), batchEndOffset, batchSize, currentEndOffset);
  },
  onUpdateSuspended(topicPartition, storeName, storeOffset, currentEndOffset, reason) {
    console.log('suspended', storeName, topicPartition, reason, storeOffset, currentEndOffset);
  },
});
~~~

Restore and standby listener callbacks are synchronous and run on the restore
path. If a callback throws, the Streams run reports that failure.

After `run()` starts, retrieve client telemetry IDs with `clientInstanceIds()`.
The result contains the admin client ID and consumer and producer maps keyed by
their Streams thread role. The optional timeout defaults
to the configured Kafka request timeout. The admin ID is `null` when telemetry
is disabled or the ID is absent. The maps include clients that reported an ID.

~~~ts
const running = streams.run();
await streams.waitUntilReady();
const ids = await streams.clientInstanceIds(5_000);
console.log(ids.adminInstanceId);
console.log([...ids.consumerInstanceIds]);
console.log([...ids.producerInstanceIds]);
~~~

~~~ts
streams.pause();
const running = streams.run();
await streams.waitUntilReady();
console.log(streams.isPaused());
streams.resume();
await streams.close();
await running;
~~~

`close()` accepts `KafkaStreamsCloseOptions` with a timeout and group
membership operation. Its default keeps classic-protocol members registered;
with the Streams protocol, dynamic members leave and static members remain.
Set `groupMembershipOperation: 'LEAVE_GROUP'` to explicitly leave with either
protocol, or `'REMAIN_IN_GROUP'` to retain membership until the session timeout.
`close(options)` returns `true` when shutdown completes; when `timeoutMs` is set,
it returns `false` if that wait expires. The default `close()` resolves to
`undefined` once shutdown completes. The numeric `close(timeoutMs)` overload
also returns whether shutdown completed within that wait.

~~~ts
await streams.close({
  timeoutMs: 10_000,
  groupMembershipOperation: 'REMAIN_IN_GROUP',
});
~~~

## Interactive query routing

Set `application.server` to the host and port where the application exposes its
query service, and use `groupProtocol: 'streams'` so Kafka can publish the
endpoint with the instance's active and standby partitions:

~~~ts
const streams = new KafkaStreams(topology, {
  applicationId: 'order-enricher',
  brokers: ['localhost:9092'],
  groupProtocol: 'streams',
  applicationConfig: {
    'application.server': 'localhost:8080',
  },
});
~~~

After `waitUntilReady()` resolves, `metadataForAllStreamsClients()` returns
current instance and partition metadata, and `streamsMetadataForStore(name)`
filters it to instances with that store as an active or standby replica. Use
`queryMetadataForKey(name, key)` to find the active host and standby hosts for a
key. The default uses the store key serde and Kafka's Murmur2 partition hash.
Pass a `partitioner` in the third argument to use custom partitioning; `headers`
and `value` are forwarded so the partitioner can match the record's routing.
These methods return a point-in-time view, so read them again after a rebalance.
The application provides and runs the HTTP or RPC service at the configured
endpoint.

`allLocalStorePartitionLags()` reports the current changelog position, broker
end offset, and offset lag for each restored local partition of a logged state
store. Active tasks use the broker end offset as their current position; standby
tasks report their restored changelog position. Offsets are `bigint` values.

~~~ts
const lagByStore = await streams.allLocalStorePartitionLags();
const partitionLag = lagByStore.get('order-counts')?.get(0);
if (partitionLag) {
  console.log(partitionLag.currentOffsetPosition, partitionLag.endOffsetPosition, partitionLag.offsetLag);
}
~~~

For a new consumer group, source offset reset defaults to `earliest`, matching
Kafka Streams. Set `autoOffsetReset` to choose another Kafka offset reset policy.

## Processing guarantees

processingGuarantee defaults to at_least_once. The runtime writes sink and state
changelog records before committing source offsets.

Set processingGuarantee to exactly_once_v2 to commit Kafka output records and
state changelog records with source offsets in one Kafka transaction. Each stream
thread uses its own transactional producer, and its identity stays stable when
the process restarts with the same `stateDir`. The runtime reads committed
records. Keep external callback side effects idempotent, using the source topic,
partition, and offset as an operation key when needed.

When a group change fences a transactional offset commit, the runtime aborts
the transaction, restores committed task state, and resumes from committed
source offsets under the current assignment.

Local task state stores can buffer writes until the corresponding batch commits.
Enable this Kafka Streams behavior with `enable.transactional.statestores` in
`applicationConfig`; it defaults to `false`. Processor reads see buffered values
immediately. Interactive queries default to `READ_UNCOMMITTED`, which also sees
buffered values, or can select `READ_COMMITTED` to see values after they commit.
Pass `default.interactive.query.isolation.level` as `READ_COMMITTED` to make
committed reads the default, or choose an isolation level for one store handle:

~~~ts
const committedCounts = runtime.store<string, bigint>(
  orderCounts.queryableStoreName(),
  { isolationLevel: 'READ_COMMITTED' },
);
~~~

`statestore.uncommitted.max.bytes` sets the instance buffer budget, divided
across the configured stream threads. Its default is `67108864` (64 MiB); `-1`
leaves the buffer unlimited. When a thread reaches its share, the runtime
commits the current segment and continues with the next source record. The
registry reports each local store's `uncommitted-bytes` gauge in the
`stream-state-metrics` group.

~~~ts
const runtime = new KafkaStreams(topology, {
  applicationId: 'order-counter',
  brokers: ['localhost:9092'],
  processingGuarantee: 'exactly_once_v2',
  applicationConfig: {
    'enable.transactional.statestores': true,
    'statestore.uncommitted.max.bytes': 67_108_864,
    'default.interactive.query.isolation.level': 'READ_COMMITTED',
  },
});
~~~

## Stateful processing

`groupByKey()` groups records by their current key. When an earlier operator
changed the key or the stream reads multiple topics, the topology automatically
repartitions records so each key is processed on one Kafka partition. Use
`groupBy()` to select a grouping key from the record key and value.

Use `cogroup()` to aggregate multiple grouped streams into one table. Give each
input its own aggregator, then call `aggregate()` once with the shared
initializer and result serde. Co-grouped inputs use the same partition count;
`repartition({ numberOfPartitions })` aligns topics before grouping, and the
runtime checks their partition counts before processing. `windowedBy()` can add
tumbling, hopping, session, or sliding windows before the shared aggregation.
Inputs that share a state store run in the same subtopology and partition task.
This keeps their state together as tasks move between instances.

When upgrading an application with shared-state inputs, use a new application ID
and replay the source topics, or reset the application and its internal topics
together. The shared inputs use a common task ID and changelog ownership.

~~~ts
const debits = builder
  .stream<string, bigint>('debits', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: kafkaStreamsLongSerde,
  })
  .repartition({ numberOfPartitions: 4 })
  .groupByKey();

const credits = builder
  .stream<string, bigint>('credits', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: kafkaStreamsLongSerde,
  })
  .repartition({ numberOfPartitions: 4 })
  .groupByKey();

const accountBalances = debits
  .cogroup((_account, amount, total) => (total ?? 0n) - amount)
  .cogroup(credits, (_account, amount, total) => (total ?? 0n) + amount)
  .aggregate(() => 0n, {
    storeName: 'account-balances',
    valueSerde: kafkaStreamsLongSerde,
  });

accountBalances.toStream().to('account-balances');
~~~

Windowed co-groups use the same per-input aggregators. This example keeps an
hourly balance for each account:

~~~ts
import { KafkaStreamsTimeWindows, kafkaStreamsLongSerde } from 'kafka-platform/streams';

const hourlyAccountBalances = debits
  .cogroup((_account, amount, total) => (total ?? 0n) - amount)
  .cogroup(credits, (_account, amount, total) => (total ?? 0n) + amount)
  .windowedBy(KafkaStreamsTimeWindows.ofSizeWithNoGrace(60 * 60_000))
  .aggregate(() => 0n, {
    storeName: 'hourly-account-balances',
    valueSerde: kafkaStreamsLongSerde,
  });

hourlyAccountBalances.toStream().to('hourly-account-balances');
~~~

`toTable()` interprets each keyed record as the latest value for that key. A
null value is a tombstone that removes the key. The topology materializes table
state and restores it from a compacted changelog. It automatically repartitions
after key changes and when records come from multiple topics. Set `storeName` to
name the state store and its changelog, `keySerde` or `valueSerde` to configure
the table encoding, and `name` to name an automatic repartition topic.

~~~ts
interface Customer {
  readonly name: string;
  readonly active: boolean;
}

const customerSerde = kafkaStreamsJsonSerde<Customer>();
const customers = builder
  .stream<string, Customer>('customer-updates', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: customerSerde,
  })
  .toTable({ storeName: 'customers' });
~~~

Use `builder.table()` when a topic already contains keyed table updates. It
materializes the latest value for each key in a local store, drops records with
null keys, and applies tombstones as deletes. The store uses a recoverable
changelog by default. Set `storeName` to choose its queryable store name and
provide the key and value serdes used to read the topic.

~~~ts
const customers = builder.table<string, Customer>('customers', {
  keySerde: kafkaStreamsStringSerde,
  valueSerde: customerSerde,
  storeName: 'customer-table',
});
~~~

Use `filter()` and `filterNot()` to keep table rows by key and value. Filtered-out updates
produce tombstones, and source tombstones flow through when
they remove a row from the result table. `mapValues()` transforms each live
value while retaining its key; `mapValuesWithKey()` also passes the key to its
mapper, and table deletes remain tombstones. Each operator can set a
`storeName`, `keySerde`, and `valueSerde` for its recoverable result table.

~~~ts
const activeCustomers = customers.filter(
  (_customerId, customer) => customer.active,
  { storeName: 'active-customers' },
);

const customerNames = activeCustomers.mapValues(
  (customer) => customer.name,
  { storeName: 'customer-names', valueSerde: kafkaStreamsStringSerde },
);
~~~

Use `transformValues()` when a table value transformation needs its own task
lifecycle, processor context, or local state stores. The supplier creates a
transformer for each task, and `init()` and `close()` follow that task's
lifecycle. The transformer receives table tombstones as `null`; returning
`null` forwards the delete. Declare local stores in `stateStores` so their
updates use the topology's recovery and processing guarantee.

~~~ts
import type { KafkaStreamsProcessorStateStore } from 'kafka-platform/streams';

interface CustomerRevision extends Customer {
  readonly revision: string;
}

const revisionSerde = kafkaStreamsJsonSerde<CustomerRevision>();
const versionedCustomers = customers.transformValues(() => {
  let revisions: KafkaStreamsProcessorStateStore<string, bigint> | null = null;
  return {
    init(context) {
      revisions = context.getStateStore('customer-revisions');
    },
    transform(customerId, customer) {
      const revisionStore = revisions!;
      if (customer === null) {
        revisionStore.delete(customerId);
        return null;
      }
      const revision = (revisionStore.get(customerId) ?? 0n) + 1n;
      revisionStore.put(customerId, revision);
      return { ...customer, revision: revision.toString() };
    },
  };
}, {
  storeName: 'versioned-customers',
  valueSerde: revisionSerde,
  stateStores: [{
    name: 'customer-revisions',
    keySerde: kafkaStreamsStringSerde,
    valueSerde: kafkaStreamsLongSerde,
  }],
});

versionedCustomers.toStream().to('versioned-customers');
~~~

Use `suppress()` to coalesce table updates for a stream-time interval or to
emit final window results after the configured grace period. The buffer accepts
record and byte limits. Eager buffers emit the oldest pending update when a
limit is reached; strict buffers shut down when a configured limit is reached,
preserving the time or final-window guarantee. Suppression buffers use a
changelog by default and accept a stable name for the buffer store and changelog.

~~~ts
import {
  KafkaStreamsSuppressed,
  KafkaStreamsSuppressionBufferConfig,
} from 'kafka-platform/streams';

const coalescedCustomers = customers.suppress(
  KafkaStreamsSuppressed.untilTimeLimit(
    250,
    KafkaStreamsSuppressionBufferConfig.maxRecords(10_000)
      .withMaxBytes(32 * 1024 * 1024),
  ).withName('customer-update-suppression'),
);

const finalWindowTotals = windowTotals.suppress(
  KafkaStreamsSuppressed.untilWindowCloses(
    KafkaStreamsSuppressionBufferConfig.maxRecords(50_000).shutDownWhenFull(),
  ).withName('final-window-total-suppression'),
);
~~~

Time-limit suppression starts a timer on the first update for each key.
Subsequent updates replace the buffered value and keep that original timer.
Window-close suppression reads the window end and grace period from the
upstream windowed aggregation. Use `unbounded()` when the window or time bound
should determine the full buffer size, `withLoggingDisabled()` for local-only
buffering, and `withLoggingEnabled(topicConfig)` to customize its changelog.

Call `toStream()` to process table updates with regular stream operators or
send them to a topic. The stream retains update timestamps and headers. Pass a
mapper to `toStream()` to select a new key for each update; this is equivalent
to `toStream().selectKey(...)`. Set `keySerde` when the mapper changes the key
type.

`aggregate()` and `reduce()` build a rolling `KafkaKTable`; `count()` exposes an
exact signed 64-bit `bigint` value with Java `Long` overflow behavior.
Aggregations skip records with a null key or value. Call `toStream()` to send
table updates to a sink or process them with the regular stream operators.

Materialized tables and aggregates expose their store name through
`queryableStoreName()`. After `waitUntilReady()`, query the read-only store with
`get()`, `all()`, `range()`, `reverseAll()`, `reverseRange()`, `prefixScan()`,
and `approximateNumEntries()`. Range and prefix scans compare serialized key
bytes, and reverse methods return descending byte order. Pass a prefix serde to
`prefixScan()` to encode the prefix for matching. Values include the latest
record timestamp. Call `readOnly('READ_COMMITTED')` or
`readOnly('READ_UNCOMMITTED')` to select the transactional view. A runtime
exposes the partitions assigned to that instance; `GlobalKTable` stores expose
the full source table on every instance.

~~~ts
const orderCounts = builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .groupByKey()
  .count({ storeName: 'orders-by-customer' });

const runtime = new KafkaStreams(builder.build(), {
  applicationId: 'order-counter',
  brokers: ['localhost:9092'],
});
const runTask = runtime.run();
await runtime.waitUntilReady();
const counts = runtime.store<string, bigint>(orderCounts.queryableStoreName());
const count = counts.get('customer-42')?.value;
await runtime.close();
await runTask;
~~~

~~~ts
builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .groupByKey()
  .count({ storeName: 'orders-by-customer' })
  .toStream()
  .to('customer-order-counts');
~~~

~~~ts
builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .groupBy((_key, order) => order?.id ?? null, {
    name: 'orders-by-id',
    keySerde: kafkaStreamsStringSerde,
  })
  .count()
  .toStream()
  .to('order-counts');
~~~

`KafkaKTable.groupBy()` selects both a new grouping key and value. The grouped
table automatically repartitions its updates, then supports `aggregate()` with
an initializer, adder, and subtractor, plus `reduce()` and `count()`. When a
table row changes, its previous grouped value is subtracted before the new
grouped value is added. Returning a null group key or value omits that row;
source deletes remove the previous grouped row.

~~~ts
const orderCountsByRegion = builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .toTable()
  .groupBy(
    (_orderId, order) => ({ key: order.region, value: order }),
    {
      name: 'orders-by-region',
      keySerde: kafkaStreamsStringSerde,
      valueSerde: orderSerde,
    },
  )
  .count({ storeName: 'order-counts-by-region' });

orderCountsByRegion.toStream().to('order-counts-by-region');
~~~

For stream aggregations, use `windowedBy()` after grouping to aggregate records
into tumbling or hopping event-time windows.
`KafkaStreamsTimeWindows.ofSizeWithNoGrace(sizeMs)` creates tumbling windows,
and `ofSizeAndGrace(sizeMs, graceMs)` adds a late-record grace period. Call
`advanceBy(advanceMs)` to create hopping windows; windows align to
the Unix epoch and include a record when its timestamp is in the half-open
`[start, end)` interval.

~~~ts
import { KafkaStreamsTimeWindows } from 'kafka-platform/streams';

const hourlyCustomerOrders = builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .groupByKey()
  .windowedBy(KafkaStreamsTimeWindows.ofSizeAndGrace(60 * 60_000, 30_000).advanceBy(15 * 60_000))
  .count({ storeName: 'hourly-customer-orders' });

hourlyCustomerOrders.toStream().to('hourly-customer-order-counts');
~~~

`aggregate()`, `reduce()`, and `count()` return a materialized `KafkaKTable`
keyed by `{ key, window: { type: 'time', start, end } }`, with the window
boundaries represented as `bigint` timestamps. Query it with the same key shape
after the runtime is ready. The configured grace period keeps a window open for
late records through `end + grace`; the runtime removes each window from the
local store and its changelog after it closes.

Use `KafkaStreamsSessionWindows` to aggregate sessions separated by inactivity.
An event joins every same-key session within the configured gap, and a bridging
event merges those sessions into one window. Session boundaries are inclusive
and their key shape is `{ key, window: { type: 'session', start, end } }`.
`aggregate()` takes a session merger callback after the record aggregator so
merged state is combined before the new event is applied. `reduce()` and
`count()` provide their own merger behavior.

~~~ts
import { KafkaStreamsSessionWindows } from 'kafka-platform/streams';

const customerSessions = builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .groupByKey()
  .windowedBy(KafkaStreamsSessionWindows.ofInactivityGapAndGrace(5_000, 30_000))
  .count({ storeName: 'customer-order-sessions' });

customerSessions.toStream().to('customer-order-sessions');
~~~

Use `KafkaStreamsSlidingWindows` for sliding event-time windows with an inclusive
time-difference boundary. Choose `ofTimeDifferenceWithNoGrace()` or
`ofTimeDifferenceAndGrace()`; a record updates each matching active window, and
the materialized table uses `{ key, window: { type: 'sliding', start, end } }`
keys with `bigint` boundaries.

~~~ts
import { KafkaStreamsSlidingWindows } from 'kafka-platform/streams';

const recentCustomerOrders = builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .groupByKey()
  .windowedBy(KafkaStreamsSlidingWindows.ofTimeDifferenceAndGrace(5_000, 30_000))
  .count({ storeName: 'recent-customer-orders' });

recentCustomerOrders.toStream().to('recent-customer-order-counts');
~~~

Pass a stable `storeName` to match a Kafka Streams `Materialized.as(...)` store.
The runtime creates a compacted changelog named
`<applicationId>-<storeName>-changelog`, aligned to the source partition count.
Count changelog values use Kafka's timestamped value encoding and the standard
big-endian `Long` serde. The runtime writes checksummed local snapshots and
their committed changelog offsets under `stateDir`. At startup and partition
reassignment, it uses a snapshot when its offset matches the current committed
changelog end. If the changelog has advanced, it rebuilds the local store from
the compacted changelog and refreshes the snapshot. It refreshes a snapshot
after the committed changelog advances by more than 10,000 offsets. Set
`stateDir` to a persistent local path to retain snapshots across restarts.
Kafka changelogs remain the durable source for recovery. Set
`stateChangelogReplicationFactor` to choose the topic replication factor; `-1`
uses the broker default.

New regular state-store changelogs use `cleanup.policy=compact`. New windowed
aggregate and stream-join changelogs use `compact,delete` with retention based
on the window duration and grace period, plus the additional retention
configured by `windowstore.changelog.additional.retention.ms` (one day by
default). Per-store `logConfig` values can override these topic defaults.

Join a stream to a table with `join()` or `leftJoin()`. Stream
records trigger the lookup and output; table records update the lookup state.
`join()` emits matching records. For an unmatched stream record, `leftJoin()`
emits the record and passes `null` to the joiner. The table and stream must
come from the same builder. When the stream key or partition count needs
alignment, the topology creates a repartition topic to match the table.

~~~ts
interface CustomerProfile {
  readonly name: string;
}

const profileSerde = kafkaStreamsJsonSerde<CustomerProfile>();
const enrichedOrderSerde = kafkaStreamsJsonSerde<{
  readonly order: Order;
  readonly profile: CustomerProfile | null;
}>();

const profiles = builder
  .stream<string, CustomerProfile>('profile-updates', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: profileSerde,
  })
  .groupByKey()
  .aggregate<CustomerProfile>(
    () => null,
    (_customerId, profile) => profile,
    { valueSerde: profileSerde },
  );

builder
  .stream<string, Order>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: orderSerde,
  })
  .leftJoin(
    profiles,
    (_customerId, order, profile) => ({ order, profile }),
    { valueSerde: enrichedOrderSerde },
  )
  .to('enriched-orders');
~~~

## Global tables

Use `globalTable()` for a table whose full contents should be available on each
runtime instance. The runtime bootstraps every source partition from the
beginning before it reports ready, then keeps the local copy current with a
dedicated consumer. Null keys are skipped and null values delete the matching
row. Each stream event joins against the local table value available when that
event is processed.

Global table lookups preserve stream partitioning. `join()` emits matching
records; `leftJoin()` also emits unmatched stream records and passes `null` for
the table value. The joiner receives the original stream key, the selected
global key, the stream value, and the table value, followed by the record
context.

~~~ts
interface Category {
  readonly name: string;
}

interface CategoryOrder extends Order {
  readonly categoryId: string;
}

const categorySerde = kafkaStreamsJsonSerde<Category>();
const categoryOrderSerde = kafkaStreamsJsonSerde<CategoryOrder>();
const enrichedOrderSerde = kafkaStreamsJsonSerde<{
  readonly order: CategoryOrder;
  readonly category: Category | null;
}>();
const categories = builder.globalTable<string, Category>('categories', {
  storeName: 'categories',
  keySerde: kafkaStreamsStringSerde,
  valueSerde: categorySerde,
});

builder
  .stream<string, CategoryOrder>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: categoryOrderSerde,
  })
  .leftJoin(
    categories,
    (_orderId, order) => order.categoryId,
    (_orderId, _categoryId, order, category) => ({ order, category }),
    { valueSerde: enrichedOrderSerde },
  )
  .to('orders-with-category');
~~~

Each global table exposes its local store name. Wait for the runtime's startup
bootstrap before querying it; the read-only store supports `get()`, `all()`,
`range()`, `reverseAll()`, `reverseRange()`, `prefixScan()`, and
`approximateNumEntries()`. Range and prefix scans compare serialized key bytes;
reverse methods return descending byte order. Pass a prefix serde to
`prefixScan()` to encode the prefix for matching. Read values include the source
record timestamp.

~~~ts
const runtime = new KafkaStreams(builder.build(), {
  applicationId: 'category-enricher',
  brokers: ['localhost:9092'],
});
const runTask = runtime.run();
await runtime.waitUntilReady();
const categoryStore = runtime.store<string, Category>(categories.queryableStoreName());
const category = categoryStore.get('category-1')?.value;
await runtime.close();
await runTask;
~~~

Join two streams by key and event time with `join()`, `leftJoin()`, or
`outerJoin()`. Create windows in milliseconds with
`KafkaStreamsJoinWindows.ofTimeDifferenceAndGrace()` and narrow either side with
`before()` or `after()`. Use `ofTimeDifferenceWithNoGrace()` to finalize windows
at their end time with zero grace.

~~~ts
import { KafkaStreamsJoinWindows } from 'kafka-platform/streams';

const paymentSerde = kafkaStreamsJsonSerde<{
  readonly orderId: string;
  readonly amount: number;
}>();
const shipmentSerde = kafkaStreamsJsonSerde<{
  readonly orderId: string;
  readonly carrier: string;
}>();
const completedOrderSerde = kafkaStreamsJsonSerde<{
  readonly payment: { readonly orderId: string; readonly amount: number } | null;
  readonly shipment: { readonly orderId: string; readonly carrier: string } | null;
}>();
const joinWindows = KafkaStreamsJoinWindows
  .ofTimeDifferenceAndGrace(30_000, 5_000)
  .before(20_000)
  .after(10_000);

const payments = builder.stream<string, { readonly orderId: string; readonly amount: number }>(
  'payments',
  { keySerde: kafkaStreamsStringSerde, valueSerde: paymentSerde },
);
const shipments = builder.stream<string, { readonly orderId: string; readonly carrier: string }>(
  'shipments',
  { keySerde: kafkaStreamsStringSerde, valueSerde: shipmentSerde },
);

payments.outerJoin(
  shipments,
  (_orderId, payment, shipment) => ({ payment, shipment }),
  joinWindows,
  { storeName: 'payment-shipment-window', valueSerde: completedOrderSerde },
).to('completed-orders');
~~~

`join()` emits each matching pair. `leftJoin()` emits a left value with a
missing right value after the left window and grace period close. `outerJoin()`
also emits unmatched right values. The topology repartitions streams after key
changes, for pattern inputs, or when an input contains multiple source paths.
Pattern joins align both repartition topics to the largest upstream partition
count. Set `numberOfPartitions` to choose a shared partition count when their
source topics differ in size. Source paths that keep their existing
partitioning must have compatible key routing; the runtime checks that both
join inputs have the same partition count. Window contents and stream time use
recoverable changelogs, so matching and delayed unmatched results continue
across restarts and task reassignment.

Join two tables by primary key with `join()`, `leftJoin()`, or `outerJoin()`.
Updates from either table recalculate the matching result. `leftJoin()` passes
`null` for an unmatched left row. `outerJoin()` passes `null` for either
missing row. Table tombstones update or remove the matching result row, and
the result table has a recoverable changelog store. Set `storeName` to choose
that store and `valueSerde` when the result value uses a different serde.

Both tables must use the same partition count and compatible key routing. The
runtime checks the partition counts at startup and uses range assignment so
matching partition numbers are processed together.

~~~ts
interface Address {
  readonly city: string;
}

const addressSerde = kafkaStreamsJsonSerde<Address>();
const profileAddressSerde = kafkaStreamsJsonSerde<{
  readonly profile: CustomerProfile;
  readonly address: Address | null;
}>();

const addresses = builder
  .stream<string, Address>('addresses', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: addressSerde,
  })
  .toTable({ storeName: 'addresses' });

const profileAddresses = profiles.leftJoin(
  addresses,
  (_customerId, profile, address) => ({ profile, address }),
  {
    storeName: 'profile-addresses',
    valueSerde: profileAddressSerde,
  },
);

profileAddresses.toStream().to('profile-addresses');
~~~

Join tables by a foreign key with `join()` or `leftJoin()`. Pass the right table,
a function that extracts its key from each left row, and a joiner. `join()` emits
matching rows; `leftJoin()` keeps every left row and passes `null` when the
foreign key is unmatched on the right. A null foreign key is treated as an
unmatched row by `leftJoin()`. Updates to a right row recalculate every left row
that references it, and updates to a left row move its subscription when the
extracted key changes.

Foreign-key joins repartition subscriptions by the right table key and route
result changes by the original left table key. The tables can have different
partition counts. Both tables must belong to the same builder. Set `storeName`
to name the result store and `valueSerde` when the result value needs its own
serde. Revision tracking keeps delayed changes from an earlier subscription from
overwriting a newer result. The join keeps its revision state in recoverable
changelogs.

For an existing foreign-key join, deploy the revised topology with a new
application ID and replay the source topics, or reset the application and its
internal topics together. The revised join uses additional state stores and a
versioned repartition value.

~~~ts
interface Order {
  readonly customerId: string | null;
  readonly amount: number;
}

interface Customer {
  readonly name: string;
}

const orderCustomerSerde = kafkaStreamsJsonSerde<{
  readonly order: Order;
  readonly customer: Customer | null;
}>();

const ordersWithCustomers = orders.leftJoin(
  customers,
  (_orderId, order) => order.customerId,
  (_orderId, order, customer) => ({ order, customer }),
  {
    storeName: 'orders-with-customers',
    valueSerde: orderCustomerSerde,
  },
);

ordersWithCustomers.toStream().to('orders-with-customers');
~~~

Call `repartition()` to materialize a stream boundary explicitly. Set `name`,
`numberOfPartitions`, `partitionCountSourceTopic`, `keySerde`, `valueSerde`, or a custom `partitioner` to
shape the internal topic and its routing. By default, repartition topics use
the largest upstream partition count and Kafka's key partitioning. Their names
follow `${applicationId}-${name}-repartition`; grouped operations use the
`groupBy` name or state store name. Topics use infinite retention and records
are purged after the runtime commits their consumed offsets. Set
`repartitionTopicReplicationFactor` to choose their replication factor; the
default is `1`. `partitionCountSourceTopic` pins a repartition to the partition
count of a selected source topic in the topology.

A custom partitioner receives `(topic, key, value, headers, numberOfPartitions)`.
Return `null` to use Kafka's default partitioner, an empty array to drop a
record, or an array of zero-based partition numbers to route it to one or more
partitions.

## Java Streams interoperability

The integration check runs an Apache Kafka Streams application against the
TypeScript broker using both the classic and Streams group protocols with
at-least-once and exactly-once processing. It also verifies that the application
restores its count store from the changelog after restarting with a fresh state
directory.

Install a JDK and point the check to the `libs` directory of an Apache Kafka
4.4 distribution.

~~~sh
KAFKA_JAVA_CLIENT_LIB_DIR=/path/to/kafka_2.13-4.4.0/libs npm run test:java-streams
~~~

The TypeScript Streams interoperability check runs two instances against an
Apache broker and verifies shared state and restoration after a rebalance.
Enable the Streams group protocol on the broker to exercise both group protocols.
Kafka 4.4 also requires `unstable.api.versions.enable=true`.

~~~sh
KAFKA_TEST_BROKER=localhost:9092 npm run test:typescript-streams
~~~
