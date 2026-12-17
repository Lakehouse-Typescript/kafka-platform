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
