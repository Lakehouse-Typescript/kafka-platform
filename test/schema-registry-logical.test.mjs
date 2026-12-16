import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';
import { compareLogicalSchemas, logicalSchemaToDdl, validateLogicalSchema } from '../dist/schema-registry/schema/logical.js';

const schema = (fields) => ({ root: { type: 'STRUCT', fields } });
const field = (name, type, nullable = true) => ({ name, schema: { type, nullable } });

test('logical schemas report field changes and nested collection changes', () => {
  const original = schema([field('id', 'INT', false), field('amount', 'DECIMAL')]);
  const updated = schema([field('amount', 'DECIMAL'), field('id', 'BIGINT'), field('extra', 'BOOLEAN', false)]);
  const rules = compareLogicalSchemas(original, updated, 'AVRO', ['ICEBERG_V2']).map(({ rule }) => rule);
  assert.ok(rules.includes('FIELD_REORDERED'));
  assert.ok(rules.includes('REQUIRED_FIELD_ADDED'));
  const nested = (type) => schema([{ name: 'items', schema: { type: 'ARRAY', element: { type } } }]);
  assert.ok(compareLogicalSchemas(nested('VARCHAR'), nested('BOOLEAN')).some(({ rule }) => rule === 'UNSUPPORTED_TYPE_CHANGE'));
});

test('logical schema validation and DDL retain nested types', () => {
  const value = schema([field('Id', 'VARCHAR'), field('id', 'VARCHAR'), {
    name: 'amount', schema: { type: 'DECIMAL', precision: 50, scale: 60 },
  }]);
  const rules = validateLogicalSchema(value, ['ICEBERG_V2']).map(({ rule }) => rule);
  assert.ok(rules.includes('FIELD_NAME_CASE_COLLISION'));
  assert.ok(rules.includes('PRECISION_OUT_OF_RANGE'));
  assert.ok(rules.includes('SCALE_OUT_OF_RANGE'));
  assert.match(logicalSchemaToDdl(value, 'AVRO'), /STRUCT\(/u);
});

test('logical DDL renders named fields and scalar parameters in each format', () => {
  const ddl = 'STRUCT Order (id STRING NOT NULL, amount DECIMAL(10, 2), tags ARRAY<STRING>, created TIMESTAMP(3)); TYPE Order;';
  const avro = JSON.parse(logicalDdlToNative(ddl, 'AVRO', 'orders'));
  assert.equal(avro.name, 'Order');
  assert.equal(avro.fields[0].type, 'string');
  assert.deepEqual(avro.fields[1].type[1], { type: 'bytes', logicalType: 'decimal', precision: 10, scale: 2 });
  const json = JSON.parse(logicalDdlToNative(ddl, 'JSON', 'orders'));
  assert.deepEqual(json.$defs.Order.required, ['id']);
  assert.equal(json.$defs.Order.properties.created.anyOf[0]['confluent:precision'], 3);
  const protobuf = logicalDdlToNative(ddl, 'PROTOBUF', 'orders');
  assert.match(protobuf, /message Order \{/u);
  assert.match(protobuf, /google\/protobuf\/timestamp\.proto/u);
  assert.match(protobuf, /repeated string value/u);
  assert.equal(logicalDdlToNative('not a logical schema', 'AVRO', 'orders'), undefined);
});
