import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaStreamsBuilder } from '../dist/streams/index.js';

const predicate = () => true;

test('split validates options and branch handlers before accepting a branch', () => {
  const stream = new KafkaStreamsBuilder().stream('events');
  for (const options of [null, 1, { prefix: '' }, { prefix: ' ' }, { prefix: 1 }]) {
    assert.throws(() => stream.split(options), /split (options|prefix)/u);
  }
  const split = stream.split();
  assert.throws(() => split.branch(null), /predicate/u);
  for (const options of [null, 1, { name: '' }, { name: ' ' }, { name: 1 },
    { consumer: 1 }, { transform: 1 }, { consumer: () => {}, transform: () => null }]) {
    assert.throws(() => split.branch(predicate, options), /branch/u);
    assert.throws(() => split.defaultBranch(options), /default branch/u);
  }
  assert.deepEqual([...split.branch(predicate).noDefaultBranch().keys()], ['1']);
  assert.throws(() => split.branch(predicate), /finalized/u);
  assert.throws(() => split.noDefaultBranch(), /finalized/u);
  assert.throws(() => split.defaultBranch(), /finalized/u);
});

test('split enforces unique names and preserves handler results', () => {
  const builder = new KafkaStreamsBuilder();
  const stream = builder.stream('events');
  const duplicate = stream.split().branch(predicate, { name: '0' });
  assert.throws(() => duplicate.defaultBranch(), /unique/u);
  assert.deepEqual([...duplicate.noDefaultBranch().keys()], ['0']);

  const consumed = [];
  const branches = stream.split({ prefix: 'route-' })
    .branch(predicate, { name: 'consume', consumer: (branch) => { consumed.push(branch); branch.to('consumed'); } })
    .branch(predicate, { name: 'discard', transform: () => null })
    .branch(predicate, { name: 'map', transform: (branch) => branch.mapValues((value) => value) })
    .defaultBranch({ name: 'fallback', consumer: (branch) => { consumed.push(branch); branch.to('fallback'); } });
  assert.deepEqual([...branches.keys()], ['route-map']);
  assert.equal(consumed.length, 2);
  branches.get('route-map').to('mapped');
  assert.deepEqual(builder.build().branches.map(({ sinkTopic }) => sinkTopic), ['consumed', 'fallback', 'mapped']);
});

test('split transforms must return a stream from the same builder', () => {
  const stream = new KafkaStreamsBuilder().stream('events');
  const foreign = new KafkaStreamsBuilder().stream('other');
  for (const result of [undefined, 42, {}, foreign]) {
    assert.throws(() => stream.split().branch(predicate, { transform: () => result }).noDefaultBranch(), /same builder/u);
    assert.throws(() => stream.split().defaultBranch({ transform: () => result }), /same builder/u);
  }
});
