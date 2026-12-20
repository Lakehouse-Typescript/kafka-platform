import assert from 'node:assert/strict';
import test from 'node:test';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';

const provider = new JsonSchemaProvider();
const parse = (schema, references = []) => provider.parse(JSON.stringify(schema), false, references);

test('JSON Schema locations retain union content, array elements and map entries', () => {
  const parsed = parse({
    title: 'Order', type: 'object', properties: {
      scalar: { type: ['string', 'number', 'null'] }, single: { type: ['string'] },
      choice: { oneOf: [
        { title: 'Card', type: 'object', properties: { kind: { const: 'card' },
          items: { type: 'array', items: { type: 'object', properties: { value: { type: 'string' } } } } } },
        { title: 'Cash', type: 'object', properties: { kind: { enum: ['cash'] }, amount: { type: 'number' } } }, false,
      ] },
      map: { type: 'object', additionalProperties: { type: 'integer' } },
      closed: { type: 'object', additionalProperties: false }, list: { type: 'array', items: { type: 'string' } },
    },
  });
  const tree = provider.locationTree(parsed);
  const fields = Object.fromEntries(tree.children.map((field) => [field.name, field]));
  assert.equal(tree.name, 'Order');
  assert.equal(fields.scalar.kind, 'UNION');
  assert.deepEqual(fields.scalar.children.map(({ contentKeys }) => contentKeys), [['t:string'], ['t:number'], ['t:null']]);
  assert.equal(fields.single.kind, 'SCALAR');
  const [card, cash, boolean] = fields.choice.children;
  assert.equal(card.branchTitle, 'Card');
  assert.ok(card.contentKeys.includes('d:kind/="card"'));
  assert.ok(card.contentKeys.includes('t:items/[]/value/string'));
  assert.ok(cash.contentKeys.includes('s:kind/="cash"'));
  assert.deepEqual(boolean.contentKeys, ['t:variant']);
  assert.equal(fields.map.kind, 'MAP<SCALAR, SCALAR>');
  assert.equal(fields.map.children.length, 2);
  assert.equal(fields.closed.kind, 'STRUCT');
  assert.equal(fields.list.kind, 'ARRAY<SCALAR>');
});

test('JSON Schema locations resolve escaped pointers, array indexes and external references', () => {
  const common = { name: 'common.json', subject: 'common', version: 1, schemaType: 'JSON', references: [],
    schema: JSON.stringify({ $id: 'https://example.test/common', $defs: { Address: {
      type: 'object', properties: { city: { type: 'string' } },
    } } }) };
  const parsed = parse({ type: 'object', definitions: { 'A/B~C': { oneOf: [{ type: 'string' }, { type: 'integer' }] } },
    properties: {
      first: { $ref: '#/definitions/A~1B~0C/oneOf/0', description: 'first' },
      whole: { $ref: '#/definitions/A~1B~0C' },
      address: { $ref: 'common.json#/$defs/Address', description: 'shipping' },
    } }, [common]);
  const fields = Object.fromEntries(provider.locationTree(parsed).children.map((field) => [field.name, field]));
  assert.equal(fields.first.kind, 'SCALAR');
  assert.equal(fields.whole.kind, 'UNION');
  assert.equal(fields.address.kind, 'STRUCT');
  assert.equal(fields.address.children[0].name, 'city');
});

test('JSON Schema validates each supported dialect and reports invalid references', () => {
  for (const dialect of ['http://json-schema.org/draft-04/schema#', 'http://json-schema.org/draft-06/schema#',
    'http://json-schema.org/draft-07/schema#', 'https://json-schema.org/draft/2019-09/schema',
    'https://json-schema.org/draft/2020-12/schema']) {
    const parsed = parse({ $schema: dialect, type: 'object', properties: { id: { type: 'string' } } });
    assert.equal(provider.locationTree(parsed).children[0].name, 'id');
  }
  assert.throws(() => parse({ $schema: 'https://example.test/unknown' }), /Unsupported JSON Schema dialect/u);
  assert.throws(() => parse({ $schema: 12 }), /\$schema/u);
  assert.throws(() => parse({ type: 'object' }, [{ name: 'bad', subject: 'bad', version: 1,
    schemaType: 'JSON', schema: '{', references: [] }]), /Invalid JSON Schema reference/u);
  assert.throws(() => parse({ type: 'object' }, [{ name: 'bad', subject: 'bad', version: 1,
    schemaType: 'JSON', schema: '42', references: [] }]), /Invalid JSON Schema reference/u);
});

test('JSON Schema references can be shared across dependencies when their definitions agree', () => {
  const common = { name: 'common.json', subject: 'common', version: 1, schemaType: 'JSON', references: [],
    schema: JSON.stringify({ type: 'string', maxLength: 10 }) };
  const dependent = { name: 'order.json', subject: 'order', version: 1, schemaType: 'JSON', references: [common],
    schema: JSON.stringify({ type: 'object', properties: { id: { $ref: 'common.json' } } }) };
  const parsed = parse({ $ref: 'order.json' }, [dependent, common]);
  const id = provider.toLogicalSchema(parsed, 'V2').root.fields[0].schema;
  assert.equal(id.type, 'VARCHAR');
  assert.equal(id.length, 10);

  const conflicting = { ...common, subject: 'other-common', schema: JSON.stringify({ type: 'integer' }) };
  assert.throws(() => parse({ $ref: 'order.json' }, [dependent, conflicting]),
    /Conflicting JSON Schema references named 'common.json'/u);
});

test('JSON logical unions use unique discriminators and fall back to titles', () => {
  const branch = (title, properties) => ({ title, type: 'object', properties });
  const tagged = parse({ oneOf: [
    branch('Card payment', { kind: { const: 'card' }, amount: { type: 'number' } }),
    branch('Cash payment', { kind: { enum: ['cash'] }, amount: { type: 'integer' } }),
    { type: 'null' },
  ] });
  const logical = provider.toLogicalSchema(tagged, 'V2').root;
  assert.equal(logical.type, 'UNION');
  assert.equal(logical.nullable, true);
  assert.deepEqual(logical.branches.map(({ name }) => name), ['card', 'cash']);

  for (const branches of [
    [branch('First', { kind: { const: 'same' } }), branch('Second', { kind: { enum: ['same'] } })],
    [branch('First', { kind: { const: 'a' }, other: { const: 'x' } }), branch('Second', { kind: { const: 'b' } })],
    [branch('First', { kind: false }), branch('Second', { code: { const: 'b' } })],
  ]) {
    const result = provider.toLogicalSchema(parse({ anyOf: branches }), 'V2').root;
    assert.deepEqual(result.branches.map(({ name }) => name), ['First', 'Second']);
  }
  const single = provider.toLogicalSchema(parse({ anyOf: [{ type: 'null' }, { type: 'string' }] }), 'V2').root;
  assert.equal(single.type, 'VARCHAR');
  assert.equal(single.nullable, true);
});
