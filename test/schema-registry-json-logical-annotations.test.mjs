import assert from 'node:assert/strict';
import test from 'node:test';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';

const provider = new JsonSchemaProvider();
const logical = (schema) => provider.toLogicalSchema(provider.parse(JSON.stringify(schema)), 'V2');

test('JSON logical schemas preserve local timestamps and bounded values', () => {
  const properties = {
    local: { type: 'integer', 'connect.type': 'int64', 'flink.type': 'timestamp', 'flink.precision': 9 },
    instant: { type: 'integer', 'connect.type': 'int64', title: 'org.apache.kafka.connect.data.Timestamp', 'flink.precision': 6 },
    bytes: { type: 'string', 'connect.type': 'bytes', maxLength: 42 },
    digest: { type: 'string', 'connect.type': 'bytes', minLength: 4, maxLength: 4 },
    code: { type: 'string', 'flink.minLength': 3, 'flink.maxLength': 3 },
    label: { type: 'string', maxLength: 12 },
    count: { type: 'integer' },
  };
  const fields = logical({ type: 'object', properties, required: Object.keys(properties) }).root.fields;
  assert.deepEqual(fields.map(({ name, schema }) => [name, schema.type, schema.precision ?? schema.length ?? null]), [
    ['local', 'TIMESTAMP', 9], ['instant', 'TIMESTAMP_LTZ', 6], ['bytes', 'VARBINARY', 42],
    ['digest', 'BINARY', 4], ['code', 'CHAR', 3], ['label', 'VARCHAR', 12], ['count', 'BIGINT', null],
  ]);
  assert.ok(fields.every(({ schema }) => schema.nullable === false));
});

test('JSON logical schemas merge object definitions and retain recursive references', () => {
  const combined = logical({ allOf: [true,
    { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
    { type: 'object', properties: { count: { type: 'integer' } }, required: ['count'] },
  ] });
  assert.deepEqual(combined.root.fields.map(({ name, schema }) => [name, schema.type, schema.nullable]), [
    ['id', 'VARCHAR', false], ['count', 'BIGINT', false],
  ]);
  const recursive = logical({ type: 'object', properties: { next: { $ref: '#' }, value: { type: 'string' } },
    required: ['value'] });
  const next = recursive.namedTypes['$root#'].fields[0].schema;
  assert.deepEqual(next, { type: 'NAMED_TYPE_REF', nullable: true, ref: '$root#' });
});

test('recursive JSON references retain their type and sibling annotations', () => {
  const schema = logical({
    $schema: 'https://json-schema.org/draft/2020-12/schema',
    $defs: { Node: { type: 'object', properties: {
      id: { type: 'string' },
      next: { $ref: '#/$defs/Node', description: 'Next node', 'confluent:tags': ['linked'] },
    }, required: ['id'] } },
    $ref: '#/$defs/Node',
  });
  const next = schema.root.fields.find(({ name }) => name === 'next');
  assert.equal(next.schema.type, 'NAMED_TYPE_REF');
  assert.equal(next.schema.ref, '$root#/$defs/Node');
  assert.equal(next.comment, 'Next node');
  assert.deepEqual(next.tags, ['linked']);
  assert.equal(schema.namedTypes[next.schema.ref].fields[0].name, 'id');
});

test('recursive JSON references combine structural sibling properties', () => {
  const schema = logical({
    $schema: 'https://json-schema.org/draft/2020-12/schema',
    $defs: { Node: { type: 'object', properties: {
      id: { type: 'string' },
      next: { $ref: '#/$defs/Node', properties: { label: { type: 'string' } } },
    }, required: ['id'] } },
    $ref: '#/$defs/Node',
  });
  const next = schema.root.fields.find(({ name }) => name === 'next').schema;
  assert.equal(next.type, 'STRUCT');
  assert.deepEqual(next.fields.map(({ name }) => name), ['id', 'next', 'label']);
  assert.equal(next.fields[1].schema.type, 'NAMED_TYPE_REF');
});

test('JSON reference siblings retain referenced properties and requirements', () => {
  const schema = logical({
    $schema: 'https://json-schema.org/draft/2020-12/schema',
    $defs: { Base: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] } },
    $ref: '#/$defs/Base',
    description: 'Labeled record',
    properties: { label: { type: 'string' } },
    required: ['label'],
  });
  assert.equal(schema.root.comment, 'Labeled record');
  assert.deepEqual(schema.root.fields.map(({ name, schema }) => [name, schema.nullable]), [
    ['id', false], ['label', false],
  ]);
});

test('JSON reference siblings retain distinct scalar bounds', () => {
  const schema = logical({
    $defs: { Name: { type: 'string' } },
    $ref: '#/$defs/Name',
    maxLength: 12,
  });
  assert.equal(schema.root.type, 'VARCHAR');
  assert.equal(schema.root.length, 12);
});

test('JSON reference siblings retain types for overlapping properties', () => {
  const schema = logical({
    $defs: { Base: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] } },
    $ref: '#/$defs/Base',
    properties: { id: { maxLength: 8 } },
  });
  const id = schema.root.fields[0].schema;
  assert.equal(id.type, 'VARCHAR');
  assert.equal(id.length, 8);
  assert.equal(id.nullable, false);
});

test('JSON reference siblings keep the tighter scalar bound', () => {
  const schema = logical({
    $defs: { Name: { type: 'string', maxLength: 8 } },
    $ref: '#/$defs/Name',
    maxLength: 12,
  });
  assert.equal(schema.root.type, 'VARCHAR');
  assert.equal(schema.root.length, 8);
});

test('external JSON reference siblings retain fields and constraints', () => {
  const reference = { name: 'base.json', subject: 'base', version: 1, schemaType: 'JSON', references: [],
    schema: JSON.stringify({ type: 'object', properties: { id: { type: 'string', maxLength: 8 } }, required: ['id'] }) };
  const parsed = provider.parse(JSON.stringify({
    $schema: 'https://json-schema.org/draft/2020-12/schema',
    $ref: 'base.json', properties: { id: { maxLength: 5 }, label: { type: 'string' } }, required: ['label'],
  }), false, [reference]);
  const fields = provider.toLogicalSchema(parsed, 'V2').root.fields;
  assert.deepEqual(fields.map(({ name, schema }) => [name, schema.type, schema.nullable]), [
    ['id', 'VARCHAR', false], ['label', 'VARCHAR', false],
  ]);
  assert.equal(fields[0].schema.length, 5);
});

test('JSON logical schemas preserve plain Connect INT32 values', () => {
  const schema = logical({ type: 'object', properties: {
    count: { type: 'integer', 'connect.type': 'int32' },
  } });
  assert.equal(schema.root.fields[0].schema.type, 'INT');
});

test('JSON logical schemas preserve unconstrained values and arrays without items', () => {
  for (const edition of ['V1', 'V2']) {
    const convert = (schema) => provider.toLogicalSchema(provider.parse(JSON.stringify(schema)), edition).root;
    assert.deepEqual(convert({ description: 'Any value' }), { type: 'VARIANT', nullable: false });
    assert.deepEqual(convert({ type: 'null' }), { type: 'VARIANT', nullable: true });
    assert.deepEqual(convert({ type: 'array' }), {
      type: 'ARRAY', nullable: false, element: { type: 'VARIANT', nullable: true },
    });
    assert.deepEqual(convert({ allOf: [false] }), { type: 'VARIANT', nullable: false });
  }
});
