import assert from 'node:assert/strict';
import test from 'node:test';
import {
  compileKafkaStreamsTopicPattern,
  kafkaStreamsBranchesForTopic,
  kafkaStreamsPatternFromRegExp,
  kafkaStreamsSubscriptionPattern,
  sourceTopicPatternsForTopology,
  validateKafkaStreamsPatternSourceAssignments,
} from '../dist/streams/streams-pattern.js';

function patternBranch(sourceGroupId, sourceTopicPatterns) {
  const branch = {sourceGroupId, sourceTopicPatterns};
  return {branch, matchers: sourceTopicPatterns.map(compileKafkaStreamsTopicPattern)};
}

test('topic patterns include each matching source group once and exclude internal topics', () => {
  const first = patternBranch('orders', ['orders-.*', 'orders-[0-9]+']);
  const sameGroup = patternBranch('orders', ['orders-[0-9]+']);
  const other = patternBranch(undefined, ['returns-.*']);
  const staticBranch = {};
  const staticSources = new Map([['orders-1', [staticBranch, first.branch]]]);
  const patterns = [first, sameGroup, other];
  assert.deepEqual([...kafkaStreamsBranchesForTopic('orders-1', staticSources, patterns, new Set())],
    [staticBranch, first.branch, sameGroup.branch]);
  assert.deepEqual([...kafkaStreamsBranchesForTopic('orders-1', staticSources, patterns, new Set(['orders-1']))],
    [staticBranch, first.branch]);
  assert.deepEqual([...kafkaStreamsBranchesForTopic('returns-1', staticSources, patterns, new Set())], [other.branch]);
  assert.doesNotThrow(() => validateKafkaStreamsPatternSourceAssignments(['orders-1', 'orders-1'], patterns, new Set()));

  const overlapping = patternBranch('another', ['orders-1']);
  assert.throws(() => kafkaStreamsBranchesForTopic('orders-1', staticSources, [...patterns, overlapping], new Set()),
    /matches multiple source pattern groups/u);
  assert.throws(() => validateKafkaStreamsPatternSourceAssignments(['orders-1'], [...patterns, overlapping], new Set()),
    /orders-1/u);
  assert.doesNotThrow(() => validateKafkaStreamsPatternSourceAssignments(['orders-1'], [...patterns, overlapping],
    new Set(['orders-1'])));
});

test('subscription patterns preserve literal topics and validate regular expressions', () => {
  const pattern = kafkaStreamsPatternFromRegExp(/orders-[0-9]+/);
  const subscription = new RegExp(kafkaStreamsSubscriptionPattern(['price.v1', 'a+b'], [pattern]));
  assert.equal(subscription.test('price.v1'), true);
  assert.equal(subscription.test('priceXv1'), false);
  assert.equal(subscription.test('a+b'), true);
  assert.equal(subscription.test('orders-23'), true);
  assert.equal(subscription.test('prefix-orders-23'), false);
  assert.throws(() => kafkaStreamsPatternFromRegExp('orders'), /must be RegExp/u);
  assert.throws(() => kafkaStreamsPatternFromRegExp(/(?=orders)/), /valid RE2 syntax/u);
  assert.throws(() => compileKafkaStreamsTopicPattern('['), /valid RE2 syntax/u);
  assert.deepEqual(sourceTopicPatternsForTopology({sourceTopicPatterns: ['orders-.*'], branches: [
    {sourceTopicPatterns: ['orders-.*', 'returns-.*']}, {},
  ]}), ['orders-.*', 'returns-.*']);
});
