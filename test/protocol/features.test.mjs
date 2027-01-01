import assert from 'node:assert/strict';
import test from 'node:test';
import {
  kafka44FeatureCapabilities, kafka44FeatureDependencies, kafka44FeatureLevelsForMetadataVersion,
  kafka44MetadataVersionForLevel, kafka44MetadataVersions, resolveKafka44InitialFeatureLevels,
  resolveKafka44MetadataVersion,
} from '../../dist/protocol/features.js';

test('metadata versions resolve exact revisions and the latest release revision', () => {
  assert.equal(resolveKafka44MetadataVersion('3.8-IV0').featureLevel, 20);
  assert.equal(resolveKafka44MetadataVersion('3.8').featureLevel, 20);
  for (const version of kafka44MetadataVersions) {
    assert.deepEqual(resolveKafka44MetadataVersion(version.version), version);
    assert.deepEqual(kafka44MetadataVersionForLevel(version.featureLevel), version);
  }
  assert.equal(resolveKafka44MetadataVersion('4.4').featureLevel, 33);
  assert.equal(resolveKafka44MetadataVersion('3.5').featureLevel, 11);
  assert.throws(() => resolveKafka44MetadataVersion('9.9'), /Unsupported Kafka 4.4 release/u);
  assert.throws(() => kafka44MetadataVersionForLevel(6), /Unknown metadata.version/u);
});

test('initial feature levels follow metadata and explicit overrides', () => {
  const levels = (version) => new Map(kafka44FeatureLevelsForMetadataVersion(version));
  for (const [version, feature, expected] of [
    [20, 'kraft.version', 0], [21, 'kraft.version', 1],
    [23, 'transaction.version', 0], [24, 'transaction.version', 2],
    [21, 'group.version', 0], [22, 'group.version', 1],
    [25, 'eligible.leader.replicas.version', 0], [26, 'eligible.leader.replicas.version', 1],
    [27, 'share.version', 0], [28, 'share.version', 1], [31, 'share.version', 2],
    [28, 'streams.version', 0], [29, 'streams.version', 1],
  ]) {
    assert.equal(levels(version).get(feature), expected);
  }
  const selected = resolveKafka44InitialFeatureLevels(24, [
    { name: 'eligible.leader.replicas.version', featureLevel: 1 },
    { name: 'transaction.version', featureLevel: 0 },
    { name: 'kraft.version', featureLevel: 0 },
  ], 0);
  assert.equal(selected.get('metadata.version'), 24);
  assert.equal(selected.get('eligible.leader.replicas.version'), 1);
  assert.equal(selected.get('transaction.version'), 0);
  assert.equal(selected.get('kraft.version'), 0);
  assert.equal(resolveKafka44InitialFeatureLevels(33, [], 1).get('kraft.version'), 1);
});

test('feature selection reports invalid levels and incompatible dependencies', () => {
  const override = (name, featureLevel) => ({ name, featureLevel });
  const cases = [
    [33, [override('metadata.version', 33)], undefined, /Select metadata.version/u],
    [33, [override('group.version', 1), override('group.version', 0)], undefined, /more than once/u],
    [33, [override('unknown', 1)], undefined, /Unsupported Kafka 4.4 feature/u],
    [33, [override('group.version', -1)], undefined, /not supported/u],
    [33, [override('group.version', 1.5)], undefined, /not supported/u],
    [33, [override('share.version', 3)], undefined, /not supported/u],
    [22, [override('eligible.leader.replicas.version', 1)], undefined, /requires a newer metadata.version/u],
    [20, [override('group.version', 1)], undefined, /requires a newer metadata.version/u],
    [33, [], 2, /Unsupported KRaft feature level/u],
    [20, [], 1, /requires a newer metadata.version/u],
    [33, [override('kraft.version', 0)], 1, /does not match the configured KRaft quorum/u],
  ];
  for (const [version, overrides, kraft, error] of cases) {
    assert.throws(() => resolveKafka44InitialFeatureLevels(version, overrides, kraft), error);
  }
  assert.deepEqual(kafka44FeatureDependencies('metadata.version', 33), []);
  assert.deepEqual(kafka44FeatureDependencies('eligible.leader.replicas.version', 1), [{
    name: 'metadata.version', featureLevel: 23, metadataVersion: resolveKafka44MetadataVersion('4.0-IV1'),
  }]);
  for (const feature of kafka44FeatureCapabilities.filter(({ name }) => name !== 'metadata.version')) {
    assert.deepEqual(kafka44FeatureDependencies(feature.name, 0), []);
  }
  assert.throws(() => kafka44FeatureDependencies('unknown', 0), /Unknown feature/u);
  assert.throws(() => kafka44FeatureDependencies('group.version', 2), /not supported/u);
});
