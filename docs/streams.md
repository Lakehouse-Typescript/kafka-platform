# TypeScript Streams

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
same operators and sinks. `defaultBranch()` adds a destination for records that
match no predicate; `noDefaultBranch()` returns only the predicate branches.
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

Processor contexts expose exact `bigint` stream-time and system-time values.
Schedule periodic callbacks with `stream_time` or `wall_clock_time`; each
callback receives the current time and can forward records, update local state,
or be cancelled with its returned handle. Stream-time advances with processed
record timestamps and resumes from its changelog after a restart or assignment
change. Pass `startTimeMs` before the interval to align the first callback to an
absolute timestamp. Wall-clock callbacks run between consumer polls. During a
punctuation, `recordMetadata()` returns `null`, and downstream callback contexts
are nullable because the generated record has no source offset. Use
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
properties from `applicationConfig`.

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

Use the same application ID for instances that share the topology. Kafka assigns
source partitions across the instances. Call close to stop a running instance;
run also accepts an AbortSignal and resolves after a graceful stop.

For a new consumer group, source offset reset defaults to `earliest`, matching
Kafka Streams. Set `autoOffsetReset` to choose another Kafka offset reset policy.

## Processing guarantees

processingGuarantee defaults to at_least_once. The runtime writes sink and state
changelog records before committing source offsets.

Set processingGuarantee to exactly_once_v2 to commit Kafka output records and
state changelog records with source offsets in one Kafka transaction. The runtime
reads committed records and uses Kafka transactional producers for each assigned
partition set. Keep external callback side effects idempotent, using the source
topic, partition, and offset as an operation key when needed.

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

Use `filter()` and `filterNot()` to keep table rows by key and value. Updates
that do not match produce tombstones, and source tombstones flow through when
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
`get()`, `all()`, `range()`, and `approximateNumEntries()`. Values include the
latest record timestamp. A runtime exposes the partitions assigned to that
instance; `GlobalKTable` stores expose the full source table on every instance.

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
big-endian `Long` serde. Assigned state is restored from committed changelog
records after startup and partition reassignment. The runtime keeps active keys
in memory and uses Kafka for durable recovery. Set
`stateChangelogReplicationFactor` to choose the topic replication factor; `-1`
uses the broker default.

Join a stream to a table with `join()` or `leftJoin()`. Stream
records trigger the lookup and output; table records update the lookup state.
`join()` emits matching records, while `leftJoin()` also emits stream records
without a table value and passes `null` to the joiner. The table and stream must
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

Global table lookups do not repartition the stream. `join()` emits matching
records; `leftJoin()` also emits unmatched stream records and passes `null` for
the table value. The joiner receives the original stream key, the selected
global key, the stream value, and the table value, followed by the record
context.

~~~ts
interface Country {
  readonly name: string;
}

interface CountryOrder extends Order {
  readonly countryCode: string;
}

const countrySerde = kafkaStreamsJsonSerde<Country>();
const countryOrderSerde = kafkaStreamsJsonSerde<CountryOrder>();
const enrichedOrderSerde = kafkaStreamsJsonSerde<{
  readonly order: CountryOrder;
  readonly country: Country | null;
}>();
const countries = builder.globalTable<string, Country>('countries', {
  storeName: 'countries',
  keySerde: kafkaStreamsStringSerde,
  valueSerde: countrySerde,
});

builder
  .stream<string, CountryOrder>('orders', {
    keySerde: kafkaStreamsStringSerde,
    valueSerde: countryOrderSerde,
  })
  .leftJoin(
    countries,
    (_orderId, order) => order.countryCode,
    (_orderId, _countryCode, order, country) => ({ order, country }),
    { valueSerde: enrichedOrderSerde },
  )
  .to('orders-with-country');
~~~

Each global table exposes its local store name. Wait for the runtime's startup
bootstrap before querying it; the read-only store supports `get()`, `all()`,
`range()`, and `approximateNumEntries()`. Read values include the source record
timestamp.

~~~ts
const runtime = new KafkaStreams(builder.build(), {
  applicationId: 'country-enricher',
  brokers: ['localhost:9092'],
});
const runTask = runtime.run();
await runtime.waitUntilReady();
const countryStore = runtime.store<string, Country>(countries.queryableStoreName());
const germany = countryStore.get('DE')?.value;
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
`null` when a left row has no right row; `outerJoin()` passes `null` for either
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
foreign key has no matching right row. A null foreign key is treated as an
unmatched row by `leftJoin()`. Updates to a right row recalculate every left row
that references it, and updates to a left row move its subscription when the
extracted key changes.

Foreign-key joins repartition subscriptions by the right table key and route
result changes by the original left table key. The tables can have different
partition counts. Both tables must belong to the same builder. Set `storeName`
to name the result store and `valueSerde` when the result value needs its own
serde.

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
`numberOfPartitions`, `keySerde`, `valueSerde`, or a custom `partitioner` to
shape the internal topic and its routing. By default, repartition topics use
the largest upstream partition count and Kafka's key partitioning. Their names
follow `${applicationId}-${name}-repartition`; grouped operations use the
`groupBy` name or state store name. Topics use infinite retention and records
are purged after the runtime commits their consumed offsets. Set
`repartitionTopicReplicationFactor` to choose their replication factor; the
default is `1`. `partitionCountSourceTopic` pins a table or grouped-table
repartition to the partition count of a selected source topic.

A custom partitioner receives `(topic, key, value, headers, numberOfPartitions)`.
Return `null` to use Kafka's default partitioner, an empty array to drop a
record, or an array of zero-based partition numbers to route it to one or more
partitions.
