import assert from 'node:assert/strict';
import test from 'node:test';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';

const provider = new JsonSchemaProvider();
const parse = (value) => provider.parse(JSON.stringify(value));

test('JSON Schema compatibility checks values, properties and array items', () => {
  const writer = parse({
    type: 'object', required: ['id'], additionalProperties: false,
    properties: { id: { type: 'string' }, items: { type: 'array', items: { type: 'integer' } } },
  });
  const reader = parse({
    type: 'object', required: ['id'], additionalProperties: false,
    properties: { id: { type: 'string' }, items: { type: 'array', items: { type: 'string' } } },
  });
  assert.equal(provider.checkCompatibility(writer, writer).isCompatible, true);
  assert.equal(provider.checkCompatibility(writer, reader).isCompatible, false);
});

test('JSON Schema converts unions, references and nested objects to logical types', () => {
  const parsed = parse({
    type: 'object', required: ['id'], properties: {
      id: { type: 'string' },
      value: { anyOf: [{ type: 'integer' }, { type: 'string' }, { type: 'null' }] },
      nested: { type: 'array', items: { type: 'object', properties: { count: { type: 'integer' } } } },
    },
  });
  const { root } = provider.toLogicalSchema(parsed, 'V2');
  assert.equal(root.type, 'STRUCT');
  assert.deepEqual(root.fields.map(({ name, schema }) => [name, schema.type]), [
    ['id', 'VARCHAR'], ['value', 'UNION'], ['nested', 'ARRAY'],
  ]);
  assert.equal(root.fields[1].schema.nullable, true);
  assert.equal(root.fields[2].schema.element.type, 'STRUCT');
});
