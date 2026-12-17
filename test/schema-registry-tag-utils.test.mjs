import assert from 'node:assert/strict';
import test from 'node:test';
import {
  entityKey, groupSchemaTags, tagsForEntity, tagsFromValue, toSchemaTags, validateSchemaTags,
} from '../dist/schema-registry/schema/tag-utils.js';

const entity = (entityPath, entityType = 'sr_field') => ({ entityPath, entityType });

test('schema tags group normalized paths, preserve order and leave inputs unchanged', () => {
  const entries = [
    { schemaEntity: entity('.Order.id'), tags: ['private', 'key'] },
    { schemaEntity: entity('Order.id'), tags: ['key', 'indexed'] },
    { schemaEntity: entity('Order.id', 'sr_record'), tags: ['record'] },
  ];
  const original = structuredClone(entries);
  assert.equal(entityKey(entries[0].schemaEntity), entityKey(entries[1].schemaEntity));
  const grouped = groupSchemaTags(entries);
  assert.deepEqual([...grouped.values()].map(({ tags }) => tags), [['private', 'key', 'indexed'], ['record']]);
  assert.deepEqual(entries, original);
  assert.deepEqual(tagsForEntity(['a', 'b', 'a'], ['c', 'a', 'c'], ['a']), ['b', 'c', 'a']);
  assert.deepEqual(tagsFromValue(undefined), []);
  assert.deepEqual(tagsFromValue(['a', 'a', 'b']), ['a', 'b']);
  assert.deepEqual(toSchemaTags([{ entity: entity('empty'), tags: [] }, ...grouped.values()]), [
    { schemaEntity: entity('.Order.id'), tags: ['private', 'key', 'indexed'] },
    { schemaEntity: entity('Order.id', 'sr_record'), tags: ['record'] },
  ]);
});

test('schema tags reject invalid entities and tag values', () => {
  assert.doesNotThrow(() => validateSchemaTags(undefined, 'tags'));
  assert.doesNotThrow(() => validateSchemaTags([{ schemaEntity: entity('Order.id'), tags: [] }], 'tags'));
  for (const [value, message] of [
    [{}, /must be an array/u], [[null], /require a schemaEntity/u], [[{}], /require a schemaEntity/u],
    [[{ schemaEntity: entity('  '), tags: [] }], /non-empty entityPath/u],
    [[{ schemaEntity: entity('Order', 'other'), tags: [] }], /Unsupported schema entity type/u],
    [[{ schemaEntity: entity('Order'), tags: [''] }], /non-empty strings/u],
    [[{ schemaEntity: entity('Order'), tags: [1] }], /non-empty strings/u],
    [[{ schemaEntity: entity('Order') }], /non-empty strings/u],
  ]) {assert.throws(() => validateSchemaTags(value, 'tags'), message);}
  for (const value of [null, 'private', ['private', 1]]) {
    assert.throws(() => tagsFromValue(value), /array of strings/u);
  }
});
