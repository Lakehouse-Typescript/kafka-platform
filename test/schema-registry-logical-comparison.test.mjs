import assert from 'node:assert/strict';
import test from 'node:test';
import {
  assertLogicalSchemaDepth, compareLogicalSchemas, logicalSchemaWithProvenance, LogicalSchemaTooDeepError,
  parseLogicalChecks, validateLogicalSchema,
} from '../dist/schema-registry/schema/logical.js';

const type = (name, properties = {}) => ({ type: name, ...properties });
const field = (name, schema, properties = {}) => ({ name, schema, ...properties });
const struct = (...fields) => ({ root: type('STRUCT', { fields }) });
const rules = (a, b, format, modes, byId = false) => compareLogicalSchemas(a, b, format, modes, byId);

test('logical validation follows references and checks scalar limits in each mode', () => {
  const node = type('STRUCT', { name: 'Node', fields: [
    field('self', type('NAMED_TYPE_REF', { ref: 'Node' })),
    field('missing', type('NAMED_TYPE_REF', { ref: 'Missing' })),
    field('amount', type('DECIMAL', { precision: 40, scale: 42 })),
    field('stamp', type('TIMESTAMP_LTZ', { precision: 9 })),
    field('fixed', type('CHAR', { length: 0 })),
    field('bytes', type('VARBINARY', { length: -1 })),
    field('extra', type('VARIANT')),
    field('ID', type('INT')), field('id', type('INT')),
    field('items', type('ARRAY', { element: type('MAP', { key: type('VARCHAR', { length: -1 }), value: type('VARIANT') }) })),
    field('empty', type('STRUCT', { fields: [] })),
  ] });
  const findings = validateLogicalSchema({ root: node, namedTypes: { Node: node } });
  for (const rule of ['CYCLIC_TYPE', 'UNRESOLVED_TYPE_REF', 'PRECISION_OUT_OF_RANGE', 'SCALE_OUT_OF_RANGE',
    'UNREPRESENTABLE_TYPE', 'LENGTH_OUT_OF_RANGE', 'FIELD_NAME_CASE_COLLISION', 'EMPTY_STRUCT']) {
    assert.ok(findings.some((finding) => finding.rule === rule), rule);
  }
  assert.deepEqual(findings.find(({ path, rule }) => path === 'stamp' && rule === 'UNREPRESENTABLE_TYPE').modes, ['ICEBERG_V2']);
  let deep = type('INT');
  for (let index = 0; index < 101; index += 1) {deep = type('ARRAY', { element: deep });}
  assert.throws(() => assertLogicalSchemaDepth({ root: deep }), LogicalSchemaTooDeepError);
  assert.throws(() => parseLogicalChecks(['missing']), /must start/u);
  assert.throws(() => parseLogicalChecks(['+UNKNOWN']), /Unknown check/u);
  assert.throws(() => parseLogicalChecks(['+FIELD_DELETED', '-FIELD_DELETED']), /both enabled and disabled/u);
  assert.equal(parseLogicalChecks(['-field_deleted']).has('FIELD_DELETED'), false);
});

test('logical comparisons report field identity, order, defaults and nullability changes', () => {
  const before = struct(
    field('id', type('INT', { nullable: false }), { fieldNumber: 1, pid: 1 }),
    field('name', type('VARCHAR', { nullable: true, length: 20 }), { fieldNumber: 2, pid: 2 }),
    field('count', type('INT', { nullable: false }), { fieldNumber: 3, pid: 3, hasDefault: true, defaultValue: 0 }),
    field('gone', type('BOOLEAN'), { fieldNumber: 4, pid: 4 }),
  );
  const after = struct(
    field('renamed', type('VARCHAR', { nullable: false, length: 10 }), { fieldNumber: 2, pid: 2, aliases: ['name'] }),
    field('id', type('BIGINT', { nullable: false }), { fieldNumber: 1, pid: 1 }),
    field('count', type('BOOLEAN', { nullable: false }), { fieldNumber: 3, pid: 3 }),
    field('new', type('BOOLEAN', { nullable: false }), { fieldNumber: 5, pid: 5 }),
  );
  const findings = rules(before, after, 'PROTOBUF', ['FLINK', 'ICEBERG_V2']);
  for (const rule of ['FIELD_RENAMED', 'FIELD_REORDERED', 'FIELD_DELETED', 'REQUIRED_FIELD_ADDED',
    'NULLABLE_TO_NON_NULLABLE', 'NON_NULLABLE_DEFAULT_REMOVED', 'UNSUPPORTED_TYPE_CHANGE']) {
    assert.ok(findings.some((finding) => finding.rule === rule), rule);
  }
  assert.ok(rules(before, after, 'AVRO', ['ICEBERG_V2']).some(({ rule, path }) => rule === 'FIELD_RENAMED' && path === 'renamed'));
  assert.equal(rules(before, after, 'PROTOBUF', ['ICEBERG_V2'], true).some(({ rule }) => rule === 'FIELD_RENAMED'), false);
});

test('logical comparisons distinguish collection keys, enum symbols and scalar promotions', () => {
  const before = struct(
    field('map', type('MAP', { key: type('VARCHAR', { length: 20 }), value: type('INT') })),
    field('set', type('MULTISET', { element: type('INT') })),
    field('enum', type('ENUM', { symbols: ['A', 'B'] })),
    field('decimal', type('DECIMAL', { precision: 12, scale: 3 })),
    field('fixed', type('BINARY', { length: 8 })),
    field('time', type('TIMESTAMP', { precision: 3 })),
    field('items', type('ARRAY', { element: type('INT', { nullable: true }) })),
  );
  const after = struct(
    field('map', type('MAP', { key: type('BIGINT'), value: type('BIGINT') })),
    field('set', type('MAP', { key: type('INT'), value: type('INT') })),
    field('enum', type('ENUM', { symbols: ['A'] })),
    field('decimal', type('DECIMAL', { precision: 10, scale: 2 })),
    field('fixed', type('BINARY', { length: 4 })),
    field('time', type('TIMESTAMP', { precision: 6 })),
    field('items', type('ARRAY', { element: type('BIGINT', { nullable: false }) })),
  );
  const findings = rules(before, after, 'AVRO', ['FLINK', 'ICEBERG_V2']);
  for (const [rule, path] of [['MAP_KEY_TYPE_MISMATCH', 'map'], ['ENUM_DELETED', 'enum'],
    ['UNSUPPORTED_TYPE_CHANGE', 'decimal'], ['UNSUPPORTED_TYPE_CHANGE', 'fixed'],
    ['UNSUPPORTED_TYPE_CHANGE', 'time'], ['NULLABLE_TO_NON_NULLABLE', 'items[]'], ['TYPE_MISMATCH', 'set']]) {
    assert.ok(findings.some((finding) => finding.rule === rule && finding.path === path), `${rule} ${path}`);
  }
  assert.deepEqual(rules(struct(field('n', type('INT'))), struct(field('n', type('BIGINT'))), 'AVRO', ['ICEBERG_V2']), []);
  assert.ok(rules(struct(field('n', type('INT'))), struct(field('n', type('DECIMAL', { precision: 8, scale: 1 }))),
    'AVRO', ['FLINK']).some(({ rule }) => rule === 'UNSUPPORTED_TYPE_CHANGE'));
  assert.equal(rules(before, after, 'AVRO', ['ICEBERG_V2'], false).length > 0, true);
  assert.deepEqual(compareLogicalSchemas(before, after, 'AVRO', ['ICEBERG_V2'], false, new Set()), []);
});

test('provenance IDs are applied to nested structures without changing the input', () => {
  const original = struct(field('id', type('INT')), field('items', type('ARRAY', {
    element: type('STRUCT', { fields: [field('sku', type('VARCHAR'))] }),
  })));
  const result = logicalSchemaWithProvenance(original, [{ path: [0], pid: 4 }, { path: [1, 0, 0], pid: 8 },
    { path: [99], pid: 9 }]);
  assert.equal(result.root.fields[0].pid, 4);
  assert.equal(result.root.fields[1].schema.element.fields[0].pid, 8);
  assert.equal(original.root.fields[0].pid, undefined);
});

test('Protobuf union fields follow shared field numbers when the oneof is renamed', () => {
  const union = (...branches) => type('UNION', { branches });
  const branch = (name, kind, fieldNumber) => field(name, type(kind), { fieldNumber });
  const before = struct(field('choice', union(branch('a', 'INT', 1), branch('b', 'VARCHAR', 2))));
  const renamed = struct(field('renamed', union(branch('b', 'VARCHAR', 2), branch('c', 'INT', 3))));
  const findings = rules(before, renamed, 'PROTOBUF', ['ICEBERG_V2']);
  assert.ok(findings.some(({ rule, path }) => rule === 'FIELD_RENAMED' && path === 'renamed'));
  assert.ok(findings.some(({ rule, path }) => rule === 'FIELD_DELETED' && path === 'renamed.a'));
  assert.equal(findings.some(({ rule, path }) => rule === 'FIELD_DELETED' && path === 'choice'), false);
  const unrelated = struct(field('other', union(branch('c', 'INT', 3))));
  assert.ok(rules(before, unrelated, 'PROTOBUF', ['ICEBERG_V2'])
    .some(({ rule, path }) => rule === 'FIELD_DELETED' && path === 'choice'));
});

test('map key comparisons preserve the element type of nested multisets', () => {
  const mapWithKey = (element) => struct(field('counts', type('MAP', {
    key: type('MULTISET', { element: type(element) }), value: type('INT'),
  })));
  const original = mapWithKey('VARCHAR');
  assert.deepEqual(rules(original, mapWithKey('VARCHAR'), 'AVRO', ['ICEBERG_V2']), []);
  const findings = rules(original, mapWithKey('INT'), 'AVRO', ['ICEBERG_V2']);
  assert.ok(findings.some(({ rule, path }) => rule === 'MAP_KEY_TYPE_MISMATCH' && path === 'counts'));
});

test('logical comparisons preserve multiset elements and fixed map keys', () => {
  const before = struct(
    field('counts', type('MULTISET', { element: type('INT', { nullable: true }) })),
    field('labels', type('MAP', { key: type('BINARY', { length: 4 }), value: type('INT') })),
    field('status', type('ENUM', { symbols: ['OPEN'] })),
  );
  const after = struct(
    field('counts', type('MULTISET', { element: type('BOOLEAN', { nullable: false }) })),
    field('labels', type('MAP', { key: type('BINARY', { length: 8 }), value: type('INT') })),
    field('status', type('VARCHAR', { length: 12 })),
  );
  const findings = rules(before, after, 'AVRO', ['FLINK', 'ICEBERG_V2']);
  for (const [rule, path] of [
    ['NULLABLE_TO_NON_NULLABLE', 'counts[]'], ['UNSUPPORTED_TYPE_CHANGE', 'counts[]'],
    ['MAP_KEY_TYPE_MISMATCH', 'labels'], ['UNSUPPORTED_TYPE_CHANGE', 'status'],
  ]) {
    assert.ok(findings.some((finding) => finding.rule === rule && finding.path === path), `${rule} ${path}`);
  }
});

test('Iceberg comparisons distinguish binary and timestamp representations', () => {
  const compare = (before, after) => rules(struct(field('value', before)), struct(field('value', after)),
    'AVRO', ['ICEBERG_V2']);
  assert.deepEqual(compare(type('VARBINARY', { length: 8 }), type('VARBINARY', { length: 32 })), []);
  assert.deepEqual(compare(type('TIMESTAMP_LTZ', { precision: 3 }), type('TIMESTAMP_LTZ', { precision: 6 })), []);
  for (const [before, after] of [
    [type('VARBINARY'), type('BINARY', { length: 8 })],
    [type('TIMESTAMP'), type('TIMESTAMP_LTZ')],
    [type('TIMESTAMP_LTZ', { precision: 6 }), type('TIMESTAMP_LTZ', { precision: 9 })],
  ]) {
    assert.ok(compare(before, after).some(({ rule, path }) => rule === 'UNSUPPORTED_TYPE_CHANGE' && path === 'value'));
  }
});
