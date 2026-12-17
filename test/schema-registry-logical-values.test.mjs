import assert from 'node:assert/strict';
import test from 'node:test';
import {
  assertLogicalSchemaDepth,
  compareLogicalSchemas,
  logicalEnumValuesFromValue,
  logicalRulesFromValue,
  logicalSchemaToDdl,
  logicalSchemaWithProvenance,
  LogicalSchemaTooDeepError,
} from '../dist/schema-registry/schema/logical.js';

const type = (name, properties = {}) => ({ type: name, ...properties });
const field = (name, schema, properties = {}) => ({ name, schema, ...properties });
const struct = (...fields) => type('STRUCT', { fields });
const ref = (name) => type('NAMED_TYPE_REF', { ref: name });

test('logical metadata keeps valid rules and enum properties in source order', () => {
  assert.deepEqual(logicalRulesFromValue(null), []);
  assert.deepEqual(logicalRulesFromValue([
    null, [], 'check', { expr: 'x', sql: '' }, { expr: '', sql: 'x' },
    { name: 'positive', doc: 'Must be positive', expr: 'x > 0', sql: 'x > 0' },
    { name: '', doc: 42, expr: 'true', sql: 'TRUE' },
  ]), [
    { name: 'positive', doc: 'Must be positive', expr: 'x > 0', sql: 'x > 0' },
    { expr: 'true', sql: 'TRUE' },
  ]);
  assert.equal(logicalEnumValuesFromValue({}, ['NEW']), undefined);
  assert.deepEqual(logicalEnumValuesFromValue([
    { doc: 'Finished', params: { color: 'green', rank: 2, 'avro.type': 'enum', 'protobuf.name': 'DONE' } },
    null,
    { doc: 'New', params: { color: 'blue' } },
  ], ['NEW', 'DONE', 'UNKNOWN'], [2, 0, 1]), [
    { name: 'NEW', comment: 'New', params: { color: 'blue' } },
    { name: 'DONE', comment: 'Finished', params: { color: 'green', rank: '2' } },
    { name: 'UNKNOWN' },
  ]);
});

test('logical DDL renders defaults, rules, named types and collection types', () => {
  const event = {
    ...struct(
      field('id', type('BIGINT', { nullable: false }), {
        hasDefault: true, defaultValue: 0n, fieldNumber: 1,
        rules: [{ name: 'positive', expr: 'id >= 0', sql: 'id >= 0', doc: "Can't be negative" }],
      }),
      field('note', type('VARCHAR'), { hasDefault: true, defaultValue: "O'Brien", tags: ['public'] }),
      field('raw', type('VARBINARY', { length: 8 }), { hasDefault: true, defaultValue: Uint8Array.of(0, 255) }),
      field('nothing', type('VARBINARY'), { hasDefault: true, defaultValue: null }),
      field('options', type('MAP', { key: type('VARCHAR'), value: type('ARRAY', { element: ref('shop.Status') }) }),
        { hasDefault: true, defaultValue: { key: ['NEW'] } }),
      field('groups', type('MULTISET', { element: type('CHAR', { length: 2 }) })),
    ),
    comment: 'Event', tags: ['sales'], params: { owner: 'orders' },
    rules: [{ expr: 'id IS NOT NULL', sql: 'id IS NOT NULL' }],
  };
  const ddl = logicalSchemaToDdl({
    namespace: 'shop', root: ref('shop.Event'),
    namedTypes: {
      'shop.Event': event,
      'shop.Status': type('ENUM', { enumValues: [{ name: 'NEW', comment: 'New', params: { color: 'blue' } }] }),
    },
  }, 'AVRO');
  assert.match(ddl, /^NAMESPACE `shop`;\nSTRUCT `Event`/u);
  assert.match(ddl, /`id` BIGINT NOT NULL DEFAULT 0 CONSTRAINT `positive` CHECK \(id >= 0\) MESSAGE 'Can''t be negative' WITH \('protobuf.field.number' = '1'\)/u);
  assert.match(ddl, /`note` STRING DEFAULT 'O''Brien' TAGS \('public'\)/u);
  assert.match(ddl, /`raw` VARBINARY\(8\) DEFAULT X'00ff'/u);
  assert.match(ddl, /`nothing` BYTES DEFAULT NULL/u);
  assert.match(ddl, /MAP<STRING, ARRAY<`Status`>> DEFAULT/u);
  assert.match(ddl, /MULTISET<CHAR\(2\)>/u);
  assert.match(ddl, /CHECK \(id IS NOT NULL\)\) COMMENT 'Event' TAGS \('sales'\) WITH \('owner' = 'orders'\)/u);
  assert.match(ddl, /ENUM `Status` \('NEW' COMMENT 'New' WITH \('color' = 'blue'\)\);\nTYPE `Event`;$/u);
});

test('provenance reaches union branches, collection elements and named types', () => {
  const child = () => struct(field('id', type('INT')));
  const schema = {
    namespace: 'shop',
    root: struct(
      field('choice', type('UNION', { branches: [field('number', type('INT')), field('detail', child())] })),
      field('list', type('ARRAY', { element: child() })),
      field('bag', type('MULTISET', { element: child() })),
      field('map', type('MAP', { key: child(), value: ref('shop.Entry') })),
    ),
    namedTypes: { 'shop.Entry': child() },
  };
  const result = logicalSchemaWithProvenance(schema, [
    { path: [0, 0], pid: 1 }, { path: [0, 1, 0], pid: 2 },
    { path: [1, 0, 0], pid: 3 }, { path: [2, 0, 0], pid: 4 },
    { path: [3, 0, 0], pid: 5 }, { path: [3, 1, 0], pid: 6 }, { path: [3, 9], pid: 7 },
  ]);
  const fields = result.root.fields;
  assert.deepEqual([
    fields[0].schema.branches[0].pid, fields[0].schema.branches[1].schema.fields[0].pid,
    fields[1].schema.element.fields[0].pid, fields[2].schema.element.fields[0].pid,
    fields[3].schema.key.fields[0].pid, result.namedTypes['shop.Entry'].fields[0].pid,
  ], [1, 2, 3, 4, 5, 6]);
  assert.equal(result.namespace, 'shop');
  assert.equal(schema.namedTypes['shop.Entry'].fields[0].pid, undefined);
});

test('Flink scalar compatibility respects lengths, precision and numeric capacity', () => {
  const cases = [
    [type('CHAR', { length: 4 }), type('VARCHAR', { length: 3 }), false],
    [type('CHAR', { length: 4 }), type('VARCHAR', { length: 5 }), true],
    [type('VARCHAR', { length: 20 }), type('VARCHAR', { length: 10 }), false],
    [type('BINARY', { length: 4 }), type('BINARY', { length: 8 }), false],
    [type('TIMESTAMP', { precision: 3 }), type('TIMESTAMP', { precision: 6 }), false],
    [type('DECIMAL', { precision: 10, scale: 2 }), type('DECIMAL', { precision: 12, scale: 2 }), true],
    [type('DECIMAL', { precision: 10, scale: 2 }), type('DECIMAL', { precision: 12, scale: 3 }), false],
    [type('BIGINT'), type('DECIMAL', { precision: 18, scale: 0 }), false],
    [type('BIGINT'), type('DECIMAL', { precision: 21, scale: 2 }), true],
    [type('INT'), type('DOUBLE'), true],
    [type('BIGINT'), type('DOUBLE'), false],
    [type('ENUM', { symbols: ['A'] }), type('VARCHAR'), true],
  ];
  for (const [before, after, compatible] of cases) {
    const findings = compareLogicalSchemas({ root: before }, { root: after }, 'AVRO', ['FLINK']);
    assert.equal(findings.length === 0, compatible, `${JSON.stringify(before)} to ${JSON.stringify(after)}`);
  }
});

test('named types are resolved when comparing map keys and checking depth', () => {
  const namedTypes = {
    Key: struct(field('parts', type('ARRAY', { element: type('DECIMAL', { precision: 8, scale: 2 }) }))),
  };
  const root = type('MAP', { key: ref('Key'), value: type('INT') });
  const original = { root, namedTypes };
  const updated = {
    root, namedTypes: { Key: struct(field('parts', type('ARRAY', { element: type('DECIMAL', { precision: 9, scale: 2 }) }))) },
  };
  assert.ok(compareLogicalSchemas(original, updated, 'AVRO', ['ICEBERG_V2'])
    .some(({ rule }) => rule === 'MAP_KEY_TYPE_MISMATCH'));
  assert.deepEqual(compareLogicalSchemas(original, original, 'AVRO', ['ICEBERG_V2']), []);
  assert.ok(compareLogicalSchemas({ root: ref('Missing') }, { root: ref('Other') }, 'AVRO')
    .some(({ rule }) => rule === 'TYPE_MISMATCH'));

  let nested = ref('Key');
  for (let index = 0; index < 99; index += 1) {nested = type('ARRAY', { element: nested });}
  assert.throws(() => assertLogicalSchemaDepth({ root: struct(field('first', ref('Key')), field('deep', nested)), namedTypes }),
    LogicalSchemaTooDeepError);
});
