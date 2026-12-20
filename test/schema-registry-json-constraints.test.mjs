import assert from 'node:assert/strict';
import test from 'node:test';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';

const provider = new JsonSchemaProvider();
const parse = (schema) => provider.parse(JSON.stringify(schema));
const compare = (writer, reader, policy) => provider.checkCompatibility(parse(writer), parse(reader), policy);

test('JSON logical types preserve nullable type arrays and titled union branches', () => {
  const parsed = parse({ type: 'object', properties: {
    optional: { type: ['string', 'null'] },
    mixed: { type: ['integer', 'string', 'null'] },
    single: { anyOf: [{ type: 'integer' }, { type: 'null' }] },
    choice: { oneOf: [{ title: 'Card', type: 'string' }, { title: 'Cash', type: 'integer' }] },
    intersection: { allOf: [{ type: 'integer' }] },
    small: { type: 'integer', 'connect.type': 'int8' },
    float: { type: 'number', 'connect.type': 'float32' },
    double: { type: 'number', 'connect.type': 'float64' },
  } });
  const v1 = provider.toLogicalSchema(parsed, 'V1').root.fields;
  const v2 = provider.toLogicalSchema(parsed, 'V2').root.fields;
  assert.equal(v2[0].schema.type, 'VARCHAR');
  assert.equal(v2[0].schema.nullable, true);
  assert.equal(v2[1].schema.type, 'UNION');
  assert.equal(v2[1].schema.branches.length, 2);
  assert.equal(v1[2].schema.type, 'UNION');
  assert.equal(v2[2].schema.type, 'BIGINT');
  assert.deepEqual(v2[3].schema.branches.map(({ name }) => name), ['Card', 'Cash']);
  assert.equal(v2[4].schema.type, 'BIGINT');
  assert.deepEqual(v2.slice(5).map(({ schema }) => schema.type), ['TINYINT', 'FLOAT', 'DOUBLE']);
});

test('JSON compatibility checks map values, bounds and constant constraints', () => {
  const writer = { type: 'object', additionalProperties: { type: 'integer' } };
  const reader = { type: 'object', additionalProperties: { type: 'string' } };
  const strict = compare(writer, reader, 'STRICT');
  assert.equal(strict.isCompatible, false);
  assert.ok(strict.messages.some((message) => message.includes('additionalProperties')));
  assert.equal(compare(writer, reader, 'LENIENT').isCompatible, true);
  for (const [key, weak, strong] of [
    ['minimum', 1, 2], ['exclusiveMinimum', 1, 2], ['minLength', 1, 2], ['minItems', 1, 2],
    ['minProperties', 1, 2], ['maximum', 3, 2], ['exclusiveMaximum', 3, 2], ['maxLength', 3, 2],
    ['maxItems', 3, 2], ['maxProperties', 3, 2],
  ]) {
    const result = compare({ [key]: weak }, { [key]: strong });
    assert.equal(result.isCompatible, false, key);
    assert.ok(result.messages.some((message) => message.includes(key)), key);
  }
  assert.equal(compare({ enum: ['a', 'b'] }, { const: 'a' }).isCompatible, false);
  assert.equal(compare({ const: 'b' }, { enum: ['a'] }).isCompatible, false);
  assert.equal(compare({ type: 'array' }, { type: 'array', items: { type: 'string' } }).isCompatible, false);
  assert.equal(compare({ type: 'object', additionalProperties: false },
    { type: 'object', additionalProperties: false }).isCompatible, true);
});

test('JSON logical conversion resolves references with siblings and implicit schema types', () => {
  const schema = parse({ $defs: { Name: { type: 'string' } }, properties: {
    name: { $ref: '#/$defs/Name', minLength: 2 },
    values: { items: { type: 'integer' } },
    empty: { type: 'null' },
    count: { allOf: [{ type: 'integer', minimum: 1 }, { minimum: 2 }] },
  } });
  const fields = provider.toLogicalSchema(schema, 'V2').root.fields;
  assert.deepEqual(fields.map(({ name, schema }) => [name, schema.type]), [
    ['name', 'VARCHAR'], ['values', 'ARRAY'], ['empty', 'VARIANT'], ['count', 'BIGINT'],
  ]);
  assert.equal(fields[1].schema.element.type, 'BIGINT');
});

test('JSON logical intersections preserve constraints alongside boolean schemas', () => {
  const schema = parse({ type: 'object', properties: {
    first: { allOf: [true, { type: 'string', maxLength: 12 }] },
    last: { allOf: [{ type: 'integer' }, true] },
    bounded: { type: 'string', maxLength: 10, allOf: [true, { maxLength: 5 }] },
    unchanged: { type: 'string', maxLength: 8, allOf: [true, true] },
    record: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'],
      allOf: [true, { properties: { count: { type: 'integer' } }, required: ['count'] }] },
    impossible: { allOf: [{ type: 'string' }, false] },
  } });
  const fields = Object.fromEntries(provider.toLogicalSchema(schema, 'V2').root.fields
    .map(({ name, schema: field }) => [name, field]));
  assert.deepEqual([fields.first.type, fields.first.length, fields.last.type], ['VARCHAR', 12, 'BIGINT']);
  assert.deepEqual([fields.bounded.type, fields.bounded.length], ['VARCHAR', 5]);
  assert.deepEqual([fields.unchanged.type, fields.unchanged.length], ['VARCHAR', 8]);
  assert.deepEqual(fields.record.fields.map(({ name, schema: field }) => [name, field.type, field.nullable]), [
    ['id', 'VARCHAR', false], ['count', 'BIGINT', false],
  ]);
  assert.equal(fields.impossible.type, 'VARIANT');
});

test('JSON logical intersections retain the first type when constraints cannot be merged', () => {
  const schema = parse({ type: 'object', properties: {
    code: { allOf: [{ type: 'string', maxLength: 12, pattern: '^a' }, { pattern: 'z$' }] },
    choice: { allOf: [{ type: 'integer' }, { anyOf: [{ minimum: 1 }, { maximum: -1 }] }] },
  } });
  const fields = Object.fromEntries(provider.toLogicalSchema(schema, 'V2').root.fields
    .map(({ name, schema: field }) => [name, field]));
  assert.deepEqual([fields.code.type, fields.code.length, fields.choice.type], ['VARCHAR', 12, 'BIGINT']);
  assert.equal(compare({ type: 'string', pattern: '^a' }, { type: 'string', pattern: 'z$' }).isCompatible, false);
});

test('JSON compatibility reports newly restricted enums and properties', () => {
  const restrictedEnum = compare({ type: 'string' }, { type: 'string', enum: ['a'] });
  assert.equal(restrictedEnum.isCompatible, false);
  assert.ok(restrictedEnum.messages.some((message) => message.includes('outside the reader enum')));
  const restrictedProperty = compare({ type: 'object' }, { type: 'object', properties: { hidden: false } });
  assert.equal(restrictedProperty.isCompatible, false);
  assert.ok(restrictedProperty.messages.some((message) => message.includes("property 'hidden'")));
  assert.equal(compare({ type: 'object', additionalProperties: false },
    { type: 'object', properties: { hidden: false } }).isCompatible, true);
});
