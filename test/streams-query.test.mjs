import assert from 'node:assert/strict';
import test from 'node:test';
import { kafkaStreamsStringSerde } from '../dist/streams/serde.js';
import {
  KeyQuery, Position, PositionBound, QueryResult, RangeQuery, StateQueryRequest, StateQueryResult,
  TimestampedKeyQuery, TimestampedKeyWithHeadersQuery, TimestampedRangeQuery,
  TimestampedRangeWithHeadersQuery, TimestampedWindowKeyWithHeadersQuery,
  TimestampedWindowRangeWithHeadersQuery, WindowKeyQuery, WindowRangeQuery, executeKafkaStreamsQuery,
} from '../dist/streams/streams-query.js';
import { executeKafkaStreamsStateQuery, KafkaStreamsStateStorePositionTracker }
  from '../dist/streams/streams-query-runtime.js';
import { offsetKey, stateKeyId } from '../dist/streams/streams-runtime-utils.js';

const headers = [{ key: 'trace', value: new Uint8Array([1, 2]) }];
const value = (text, timestamp) => ({ value: text, timestamp, headers });
const entries = [
  { key: 'a', value: value('first', 10n) }, { key: 'b', value: value('second', 20n) },
  { key: 'c', value: value('third', 30n) },
];
function storeFor(items) {
  return {
    get: (key) => items.find((entry) => entry.key === key)?.value ?? null,
    all: () => [...items],
    range: (from, to) => items.filter(({ key }) => (from === null || key >= from) && (to === null || key <= to)),
  };
}
const execute = (store, query, headersAware = true, windowType, serialize) =>
  executeKafkaStreamsQuery(store, query, headersAware, true, windowType, serialize);

test('key and range queries return isolated records in the requested order', () => {
  const store = storeFor(entries);
  const key = KeyQuery.withKey('a');
  assert.equal(key.getKey(), 'a');
  assert.equal(key.isSkipCache(), false);
  assert.equal(key.skipCache().isSkipCache(), true);
  assert.equal(execute(store, key).getResult(), 'first');
  assert.equal(execute(store, KeyQuery.withKey('missing')).getResult(), null);
  const stamped = TimestampedKeyQuery.withKey('b').skipCache();
  assert.equal(stamped.isSkipCache(), true);
  assert.deepEqual(execute(store, stamped).getResult(), { value: 'second', timestamp: 20n });
  const withHeaders = TimestampedKeyWithHeadersQuery.withKey('a').skipCache();
  assert.equal(withHeaders.isSkipCache(), true);
  const record = execute(store, withHeaders).getResult();
  assert.deepEqual(record, { key: 'a', ...entries[0].value });
  assert.notEqual(record.headers[0].value, headers[0].value);
  assert.equal(execute(store, withHeaders, false).getFailureReason(), 'UNKNOWN_QUERY_TYPE');
  assert.equal(execute(store, TimestampedKeyWithHeadersQuery.withKey('missing')).getResult(), null);

  const queries = [
    RangeQuery.withRange('a', 'c').withDescendingKeys(), RangeQuery.withLowerBound('b').withAscendingKeys(),
    RangeQuery.withUpperBound('b'), RangeQuery.withNoBounds(),
    TimestampedRangeQuery.withRange('a', 'b').withDescendingKeys(),
    TimestampedRangeQuery.withLowerBound('b'), TimestampedRangeQuery.withUpperBound('b'), TimestampedRangeQuery.withNoBounds(),
    TimestampedRangeWithHeadersQuery.withRange('a', 'b').withDescendingKeys(),
    TimestampedRangeWithHeadersQuery.withLowerBound('b'), TimestampedRangeWithHeadersQuery.withUpperBound('b'),
    TimestampedRangeWithHeadersQuery.withNoBounds(),
  ];
  for (const query of queries) {
    const iterator = execute(store, query).getResult();
    assert.equal(iterator.hasNext(), true);
    const found = [...iterator];
    const keys = found.map(({ key }) => key);
    const expected = entries.filter(({ key }) => (query.lowerBound() === undefined || key >= query.lowerBound()) &&
      (query.upperBound() === undefined || key <= query.upperBound())).map(({ key }) => key);
    if (query.resultOrder() === 'DESCENDING') {expected.reverse();}
    assert.deepEqual(keys, expected);
    assert.equal(iterator.hasNext(), false);
    assert.throws(() => iterator.next(), /closed or exhausted/u);
  }
  const unsupported = execute(store, TimestampedRangeWithHeadersQuery.withNoBounds(), false);
  assert.equal(unsupported.getFailureReason(), 'UNKNOWN_QUERY_TYPE');
  assert.equal(execute(store, { queryType: 'custom' }).getFailureReason(), 'UNKNOWN_QUERY_TYPE');
});

test('window queries filter windows and protect iterator lifetimes', () => {
  const window = (key, start, end, type = 'time') => ({ key, window: { type, start, end } });
  const items = [
    { key: window('b', 20n, 30n), value: value('b20', 21n) },
    { key: window('a', 10n, 20n), value: value('a10', 11n) },
    { key: window('a', 30n, 40n), value: value('a30', 31n) },
    { key: window('a', 5n, 9n, 'session'), value: value('session', 7n) },
    { key: 'ordinary', value: value('other', 1n) },
  ];
  const store = storeFor(items);
  const serialize = ({ key }) => Buffer.concat([Buffer.from(key), Buffer.alloc(17)]);
  const run = (query, type = 'time', aware = true) => execute(store, query, aware, type, serialize);
  assert.deepEqual([...run(WindowKeyQuery.withKeyAndWindowStartRange('a', 0n, 25n)).getResult()],
    [{ key: 10n, value: 'a10' }]);
  const all = [...run(WindowRangeQuery.withWindowStartRange(0n, 25n)).getResult()];
  assert.deepEqual(all.map(({ value }) => value), ['a10', 'b20']);
  assert.deepEqual([...run(WindowRangeQuery.withKey('a')).getResult()].map(({ value }) => value), ['a10', 'a30']);
  const timestamped = [...run(TimestampedWindowKeyWithHeadersQuery.withKeyAndWindowStartRange('a', 0n, 25n)).getResult()];
  assert.equal(timestamped[0].timestamp, 11n);
  assert.notEqual(timestamped[0].headers[0].value, headers[0].value);
  const sessions = [...run(TimestampedWindowRangeWithHeadersQuery.withKey('a'), 'session').getResult()];
  assert.equal(sessions[0].timestamp, 9n);
  assert.equal([...run(TimestampedWindowRangeWithHeadersQuery.withWindowStartRange(0n, 25n)).getResult()].length, 2);
  assert.equal(run(WindowKeyQuery.withKeyAndWindowStartRange('a', 0n, 1n), 'session').getFailureReason(), 'UNKNOWN_QUERY_TYPE');
  assert.equal(run(TimestampedWindowRangeWithHeadersQuery.withKey('a')).getFailureReason(), 'UNKNOWN_QUERY_TYPE');
  assert.equal(run(TimestampedWindowKeyWithHeadersQuery.withKeyAndWindowStartRange('a', 0n, 1n), 'time', false)
    .getFailureReason(), 'UNKNOWN_QUERY_TYPE');
  assert.equal(execute(store, KeyQuery.withKey('a'), true, 'time').getFailureReason(), 'UNKNOWN_QUERY_TYPE');
  assert.throws(() => execute(store, WindowRangeQuery.withKey('a'), true, 'time'), /serde/u);
  assert.throws(() => execute(store, WindowRangeQuery.withKey('a'), true, 'time', () => null), /encode/u);
  const broken = storeFor([{ key: window('a', 0n, 1n), value: value('bad', -1n) }]);
  const iterator = execute(broken, TimestampedWindowKeyWithHeadersQuery.withKeyAndWindowStartRange('a', 0n, 1n),
    true, 'time', serialize).getResult();
  assert.throws(() => iterator.next(), /non-negative/u);
  assert.equal(iterator.hasNext(), false);
});

test('query requests, positions and results preserve independent snapshots', () => {
  const position = Position.fromMap(new Map([['input', new Map([[0, 4n]])]]));
  const bound = PositionBound.at(position);
  position.withComponent('input', 0, 8n).withComponent('other', 1, 2n);
  assert.equal(bound.isSatisfiedBy(position), true);
  assert.equal(PositionBound.at(position).isSatisfiedBy(bound.position()), false);
  assert.equal(PositionBound.unbounded().isUnbounded(), true);
  const merged = Position.emptyPosition().merge(position).withComponent('input', 0, 1n);
  assert.equal(merged.getPartitionPositions('input').get(0), 8n);
  assert.deepEqual([...merged.getTopics()], ['input', 'other']);
  assert.equal(Position.emptyPosition().isEmpty(), true);
  const base = StateQueryRequest.inStore('counts').withQuery(KeyQuery.withKey('a'));
  const request = base.withPartitions([0, 2, 2]).withPositionBound(bound).withIsolationLevel('READ_COMMITTED')
    .requireActive().enableExecutionInfo();
  assert.equal(base.isAllPartitions(), true);
  assert.deepEqual([...request.getPartitions()], [0, 2]);
  assert.equal(request.getStoreName(), 'counts');
  assert.equal(request.getQuery().key(), 'a');
  assert.equal(request.isolationLevel(), 'READ_COMMITTED');
  assert.equal(request.isRequireActive(), true);
  assert.equal(request.executionInfoEnabled(), true);
  assert.equal(request.withAllPartitions().isAllPartitions(), true);
  const result = QueryResult.forResult('value', true);
  result.setPosition(position);
  result.addExecutionInfo('read');
  assert.equal(result.getResult(), 'value');
  assert.deepEqual(result.getExecutionInfo(), ['read']);
  assert.throws(() => result.getFailureReason(), /no failure/u);
  const failure = QueryResult.notUpToBound(bound.position(), PositionBound.at(position), 0, true);
  assert.equal(failure.isFailure(), true);
  assert.equal(failure.getFailureReason(), 'NOT_UP_TO_BOUND');
  assert.match(failure.getFailureMessage(), /position bound/u);
  assert.match(failure.getExecutionInfo()[0], /input/u);
  assert.throws(() => failure.getResult(), /failure/u);
  const combined = new StateQueryResult();
  combined.addResult(0, result);
  assert.equal(combined.getOnlyPartitionResult(), result);
  combined.setGlobalResult(failure);
  assert.equal(combined.getGlobalResult(), failure);
  assert.equal(combined.getPosition().getPartitionPositions('input').get(0), 8n);
  assert.throws(() => combined.addResult(-1, result));
  assert.throws(() => combined.setGlobalResult({}));
  assert.throws(() => new StateQueryResult().getOnlyPartitionResult());
  for (const invalid of [() => Position.fromMap(null), () => position.withComponent('', 0, 1n),
    () => position.withComponent('a', -1, 0n), () => position.withComponent('a', 0, -1n),
    () => position.merge({}), () => PositionBound.at({}), () => StateQueryRequest.inStore(' '),
    () => base.withPartitions([-1]), () => base.withPositionBound({}), () => base.withIsolationLevel('other'),
    () => KeyQuery.withKey(null), () => RangeQuery.withLowerBound(null), () => RangeQuery.withUpperBound(null),
    () => WindowKeyQuery.withKeyAndWindowStartRange('a', 2n, 1n), () => WindowRangeQuery.withKey(null),
    () => TimestampedWindowRangeWithHeadersQuery.withWindowStartRange(0n, 1n << 63n)]) {
    assert.throws(invalid);
  }
});

test('state queries distinguish local roles, isolation and position bounds', () => {
  const serde = kafkaStreamsStringSerde;
  const stateStore = { name: 'counts', keySerde: serde, valueSerde: serde, headersAware: true };
  const state = (text) => new Map([[0, new Map([[stateKeyId(Buffer.from('a')), value(text, 10n)]])]]);
  const position = Position.emptyPosition().withComponent('input', 0, 4n);
  const positions = new Map([['counts', new Map([[0, position], [1, position.copy()]])]]);
  const options = {
    isReady: true, stateStores: [stateStore], queryableStateStoreNames: new Set(['counts']),
    stateStorePartitionCounts: new Map([['counts', 3]]), windowedStateStoreTypes: new Map(), globalStoreNames: [],
    getGlobalStore: () => storeFor(entries), getGlobalStorePosition: () => position,
    queryablePartitionsForStore: () => new Map([[0, 'active'], [1, 'standby']]),
    defaultIsolationLevel: 'READ_UNCOMMITTED', committedStateValues: new Map([['counts', state('committed')]]),
    stateValues: new Map([['counts', state('pending')]]), committedStateStorePositions: positions, stateStorePositions: positions,
  };
  const request = StateQueryRequest.inStore('counts').withQuery(KeyQuery.withKey('a')).withPartitions([0, 1, 2, 3])
    .requireActive().enableExecutionInfo();
  const result = executeKafkaStreamsStateQuery(request, options).getPartitionResults();
  assert.equal(result.get(0).getResult(), 'pending');
  assert.match(result.get(0).getExecutionInfo()[0], /partition 0/u);
  assert.deepEqual([1, 2, 3].map((partition) => result.get(partition).getFailureReason()),
    ['NOT_ACTIVE', 'NOT_PRESENT', 'DOES_NOT_EXIST']);
  const committed = request.withIsolationLevel('READ_COMMITTED');
  assert.equal(executeKafkaStreamsStateQuery(committed, options).getPartitionResults().get(0).getResult(), 'committed');
  const bound = PositionBound.at(position.copy().withComponent('input', 0, 8n));
  const bounded = StateQueryRequest.inStore('counts').withQuery(KeyQuery.withKey('a')).withPositionBound(bound);
  assert.equal(executeKafkaStreamsStateQuery(bounded, options).getPartitionResults().get(0).getFailureReason(), 'NOT_UP_TO_BOUND');
  const unsupported = executeKafkaStreamsStateQuery(request, { ...options, queryableStateStoreNames: new Set() });
  assert.equal(unsupported.getPartitionResults().get(0).getFailureReason(), 'UNKNOWN_QUERY_TYPE');
  const global = { ...options, globalStoreNames: ['counts'] };
  assert.equal(executeKafkaStreamsStateQuery(bounded, global).getGlobalResult().getFailureReason(), 'NOT_UP_TO_BOUND');
  assert.equal(executeKafkaStreamsStateQuery(request, global).getGlobalResult().getResult(), 'first');
  assert.throws(() => executeKafkaStreamsStateQuery(request, { ...options, isReady: false }), /running/u);
  assert.throws(() => executeKafkaStreamsStateQuery(StateQueryRequest.inStore('missing').withQuery(KeyQuery.withKey('a')), options),
    /does not exist/u);
});

test('position tracking commits and rolls back independent processing transactions', async () => {
  const tracker = new KafkaStreamsStateStorePositionTracker();
  tracker.setQueryablePartitions('counts', [0], [0, 1]);
  assert.deepEqual([...tracker.queryablePartitions('counts')], [[0, 'active'], [1, 'standby']]);
  tracker.initializeStore('counts', [0, 1], [{ topic: 'input', partition: 0 }], new Map([[offsetKey('input', 0), 4n]]), true);
  const operation = { kind: 'aggregate', stateStore: { name: 'counts' } };
  await tracker.runInTransaction(async () => {
    tracker.advance(operation, { topic: 'input', partition: 0, offset: 4n });
    tracker.advance(operation, { topic: 'input', partition: 0, offset: 5n });
    tracker.commit();
  });
  await assert.rejects(tracker.runInTransaction(async () => {
    tracker.advance(operation, { topic: 'input', partition: 0, offset: 6n });
    throw new Error('rollback');
  }), /rollback/u);
  assert.equal(tracker.stateStorePositions.get('counts').get(0).getPartitionPositions('input').get(0), 5n);
  assert.equal(tracker.committedStateStorePositions.get('counts').get(0).getPartitionPositions('input').get(0), 5n);
  tracker.clearQueryablePartitions();
  assert.equal(tracker.queryablePartitions('counts').size, 0);
});

test('state queries report store failures and retain their positions', () => {
  const position = Position.emptyPosition().withComponent('input', 0, 7n);
  const request = StateQueryRequest.inStore('counts').withQuery(KeyQuery.withKey('a')).withPartitions([0]);
  for (const cause of [new Error('store unavailable'), 'serde unavailable']) {
    const fail = () => {throw cause;};
    const options = {
      isReady: true, stateStores: [{ name: 'counts', keySerde: { serialize: fail }, valueSerde: kafkaStreamsStringSerde }],
      queryableStateStoreNames: new Set(['counts']), stateStorePartitionCounts: new Map([['counts', 1]]),
      windowedStateStoreTypes: new Map(), globalStoreNames: [], getGlobalStore: () => ({ get: fail }),
      getGlobalStorePosition: () => position, queryablePartitionsForStore: () => new Map([[0, 'active']]),
      defaultIsolationLevel: 'READ_UNCOMMITTED', committedStateValues: new Map(), stateValues: new Map(),
      committedStateStorePositions: new Map(), stateStorePositions: new Map([['counts', new Map([[0, position]])]]),
    };
    const local = executeKafkaStreamsStateQuery(request, options).getPartitionResults().get(0);
    const global = executeKafkaStreamsStateQuery(request, { ...options, globalStoreNames: ['counts'] }).getGlobalResult();
    for (const result of [local, global]) {
      assert.equal(result.getFailureReason(), 'STORE_EXCEPTION');
      assert.equal(result.getFailureMessage(), cause instanceof Error ? cause.message : cause);
      assert.equal(result.getPosition().getPartitionPositions('input').get(0), 7n);
    }
  }
});

test('position tracking rolls back newly assigned partitions without retaining them', async () => {
  const tracker = new KafkaStreamsStateStorePositionTracker();
  const operation = { kind: 'aggregate', stateStore: { name: 'counts' } };
  const source = { topic: 'input', partition: 2, offset: 9n };
  tracker.commit();
  tracker.rollback();
  tracker.advance(operation, source);
  assert.equal(tracker.stateStorePositions.size, 0);
  tracker.initializeStore('counts', [], [], new Map(), false);
  tracker.advance(operation, { ...source, offset: -1n });
  assert.equal(tracker.stateStorePositions.get('counts').has(2), false);
  await tracker.runInTransaction(async () => {
    tracker.advance(operation, source);
    tracker.advance(operation, { ...source, offset: 10n });
    assert.equal(tracker.stateStorePositions.get('counts').get(2).getPartitionPositions('input').get(2), 10n);
  });
  assert.equal(tracker.stateStorePositions.get('counts').has(2), false);
  assert.equal(tracker.committedStateStorePositions.get('counts').has(2), false);
  assert.throws(() => executeKafkaStreamsStateQuery(null, {}), /requires a state query request/u);
});
