import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KeyQuery, Position, QueryResult, StateQueryRequest, TimestampedRangeQuery, TimestampedRangeWithHeadersQuery,
  TimestampedWindowKeyWithHeadersQuery, TimestampedWindowRangeWithHeadersQuery, WindowKeyQuery, WindowRangeQuery,
  copyKafkaStreamsPositions, executeKafkaStreamsQuery,
} from '../dist/streams/streams-query.js';

test('timestamped range order and request snapshots stay independent', () => {
  const entries = ['a', 'b', 'c'].map((key, index) => ({
    key, value: { value: key.toUpperCase(), timestamp: BigInt(index), headers: [] },
  }));
  const store = { all: () => entries, range: () => entries };
  for (const Query of [TimestampedRangeQuery, TimestampedRangeWithHeadersQuery]) {
    const base = Query.withRange('a', 'c');
    const ascending = base.withAscendingKeys();
    const descending = base.withDescendingKeys();
    assert.equal(base.resultOrder(), 'ANY');
    assert.equal(ascending.resultOrder(), 'ASCENDING');
    assert.deepEqual([...executeKafkaStreamsQuery(store, descending, true, false).getResult()].map(({ key }) => key),
      ['c', 'b', 'a']);
    assert.deepEqual([...executeKafkaStreamsQuery(store, ascending, true, false).getResult()].map(({ key }) => key),
      ['a', 'b', 'c']);
  }
  const request = StateQueryRequest.inStore('store').withQuery(KeyQuery.withKey('a'));
  const selected = request.withPartitions(new Set([0, 2]));
  selected.getPartitions().add(3);
  assert.deepEqual([...selected.getPartitions()], [0, 2]);
  for (const partitions of [null, {}, [1.5], [Number.MAX_SAFE_INTEGER + 1]]) {
    assert.throws(() => request.withPartitions(partitions), /partitions? must/u);
  }
  assert.throws(() => StateQueryRequest.inStore('store').withQuery(null), /requires a query/u);
  const result = QueryResult.forResult('value');
  assert.throws(() => result.getFailureMessage(), /no failure message/u);
  assert.throws(() => result.setPosition({}), /position is invalid/u);
  for (const components of [new Map([['', new Map()]]), new Map([['topic', {}]])]) {
    assert.throws(() => Position.fromMap(components), /invalid topic partitions/u);
  }
  const positions = new Map([[0, Position.emptyPosition().withComponent('input', 0, 4n)]]);
  const copy = copyKafkaStreamsPositions(positions);
  copy.get(0).withComponent('input', 0, 8n);
  assert.equal(positions.get(0).getPartitionPositions('input').get(0), 4n);
});

test('window queries enforce store types and order session boundaries', () => {
  const entry = (key, start, end, type, value, timestamp = 1n) => ({
    key: { key, window: { type, start, end } }, value: { value, timestamp },
  });
  const entries = [
    entry('a', 2n, 5n, 'session', 'later'), entry('a', 2n, 3n, 'session', 'earlier'),
    entry('aa', 2n, 4n, 'session', 'long-key'), entry('b', 1n, 2n, 'session', 'other'),
    entry('a', 7n, 8n, 'time', 'time'), { key: 'plain', value: { value: 'ignored', timestamp: 0n } },
  ];
  const store = { all: () => entries };
  const serialize = ({ key }) => Buffer.concat([Buffer.from(key), Buffer.alloc(17)]);
  const run = (query, type, aware = true) => executeKafkaStreamsQuery(store, query, aware, false, type, serialize);
  const sessions = TimestampedWindowRangeWithHeadersQuery.withKey('a');
  const records = [...run(sessions, 'session').getResult()];
  assert.deepEqual(records.map(({ value, timestamp, headers }) => [value, timestamp, headers]),
    [['earlier', 3n, []], ['later', 5n, []]]);
  const times = TimestampedWindowRangeWithHeadersQuery.withWindowStartRange(6n, 8n);
  assert.equal([...run(times, 'time').getResult()][0].value, 'time');
  for (const [query, type, aware] of [
    [sessions, 'time', true], [times, 'session', true], [times, undefined, true],
    [times, 'time', false], [WindowRangeQuery.withKey('a'), 'session', true],
    [WindowKeyQuery.withKeyAndWindowStartRange('a', 0n, 10n), undefined, true],
    [TimestampedWindowKeyWithHeadersQuery.withKeyAndWindowStartRange('a', 0n, 10n), 'session', true],
  ]) {assert.equal(run(query, type, aware).getFailureReason(), 'UNKNOWN_QUERY_TYPE');}
  const broken = { all: () => [entry('a', 0n, -1n, 'session', 'bad')] };
  const iterator = executeKafkaStreamsQuery(broken, sessions, true, false, 'session', serialize).getResult();
  assert.throws(() => iterator.next(), /non-negative/u);
  assert.equal(iterator.hasNext(), false);
});

test('unkeyed window ranges use inclusive bounds and mapped iterators honor closure', () => {
  const entry = (start) => ({ key: { key: 'a', window: { type: 'time', start, end: start + 1n } },
    value: { value: String(start), timestamp: start } });
  const store = { all: () => [entry(1n), entry(2n), entry(3n), entry(4n)] };
  const query = WindowRangeQuery.withWindowStartRange(2n, 3n);
  const result = executeKafkaStreamsQuery(store, query, true, false, 'time').getResult();
  assert.deepEqual([...result].map(({ value }) => value), ['2', '3']);

  const serialize = ({ key }) => Buffer.concat([Buffer.from(key), Buffer.alloc(17)]);
  const timestamped = TimestampedWindowKeyWithHeadersQuery.withKeyAndWindowStartRange('a', 2n, 3n);
  const iterator = executeKafkaStreamsQuery(store, timestamped, true, false, 'time', serialize).getResult();
  assert.equal(iterator.next().timestamp, 2n);
  iterator.close();
  assert.equal(iterator.hasNext(), false);
  assert.throws(() => iterator.next(), /closed or exhausted/u);
});
