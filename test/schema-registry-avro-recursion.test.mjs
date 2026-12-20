import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';

const provider = new AvroSchemaProvider();
const parse = (schema) => provider.parse(JSON.stringify(schema));
const record = (name, fields) => ({ type: 'record', name, fields });

test('Avro finds finite values through mutually recursive records and unions', () => {
  const finite = record('A', [{ name: 'b', type: record('B', [{
    name: 'next', type: ['A', record('End', [])],
  }]) }]);
  assert.doesNotThrow(() => provider.validate(parse(finite)));
  const infinite = record('A', [{ name: 'b', type: record('B', [{ name: 'a', type: 'A' }]) }]);
  assert.throws(() => provider.validate(parse(infinite)), /no finite value/u);
  for (const root of [
    'int', { type: 'string' }, ['null', 'long'], { type: 'array', items: 'int' },
    { type: 'map', values: 'string' }, { type: 'enum', name: 'E', symbols: ['A'] },
    { type: 'fixed', name: 'F', size: 2 },
  ]) {
    assert.doesNotThrow(() => provider.validate(parse(root)));
  }
});

test('Avro compatibility checks union branches, aliases and named values', () => {
  const compatible = (writer, reader) => provider.checkCompatibility(parse(writer), parse(reader)).isCompatible;
  assert.equal(compatible(['int', 'string'], 'long'), false);
  assert.equal(compatible(['int', 'long'], 'double'), true);
  assert.equal(compatible('int', ['null', 'long']), true);
  const enumType = (symbols, extra = {}) => ({ type: 'enum', name: 'State', symbols, ...extra });
  assert.equal(compatible(enumType(['A', 'B']), enumType(['A'])), false);
  assert.equal(compatible(enumType(['A', 'B']), enumType(['A'], { default: 'A' })), true);
  const fixed = (name, size, extra = {}) => ({ type: 'fixed', name, size, ...extra });
  assert.equal(compatible(fixed('Old', 4), fixed('New', 4, { aliases: ['Old'] })), true);
  assert.equal(compatible(fixed('Old', 4), fixed('Old', 8)), false);
  const writer = record('Old', [{ name: 'value', type: 'int' }]);
  const reader = { ...record('New', [{ name: 'renamed', aliases: ['value'], type: 'long' },
    { name: 'extra', type: 'string', default: '' }]), aliases: ['Old'] };
  assert.equal(compatible(writer, reader), true);
  assert.equal(compatible(reader, writer), false);
});

test('Avro checks named references expressed as schema objects', () => {
  const finite = parse(record('Envelope', [
    { name: 'value', type: { type: 'long' } },
    { name: 'next', type: ['null', { type: 'Envelope' }], default: null },
  ]));
  provider.validate(finite);
  const logical = provider.toLogicalSchema(finite);
  assert.deepEqual(logical.root.fields.map(({ schema }) => [schema.type, schema.nullable]), [
    ['BIGINT', false], ['NAMED_TYPE_REF', true],
  ]);
  assert.equal(JSON.parse(provider.formatSchema(finite, 'RESOLVED')).name, 'Envelope');
  const infinite = parse(record('Loop', [{ name: 'next', type: { type: 'Loop' } }]));
  assert.throws(() => provider.validate(infinite), /no finite value/u);
});

test('Avro permits collection and scalar definitions in records named after complex types', () => {
  const nested = {
    array: { type: 'array', items: 'array' },
    map: { type: 'map', values: 'map' },
    enum: { type: 'enum', name: 'Status', symbols: ['OPEN'] },
    fixed: { type: 'fixed', name: 'Digest', size: 4 },
  };
  for (const [name, type] of Object.entries(nested)) {
    const schema = parse(record(name, [{ name: 'value', type }]));
    assert.doesNotThrow(() => provider.validate(schema));
  }
});

test('Avro validates and locates wrapped unions and nested schema objects', () => {
  for (const schema of [{ type: ['null', 'long'] }, { type: { type: 'string' } }]) {
    const parsed = parse(schema);
    assert.doesNotThrow(() => provider.validate(parsed));
    assert.ok(['UNION', 'SCALAR'].includes(provider.locationTree(parsed).kind));
  }
  const wrapped = parse(record('Envelope', [
    { name: 'value', type: { type: ['null', 'long'] }, default: null },
  ]));
  provider.validate(wrapped);
  const location = provider.locationTree(wrapped).children[0];
  assert.equal(location.kind, 'UNION');
  assert.deepEqual(location.children.map(({ name }) => name), ['null', 'long']);
  const infinite = parse({ type: record('Loop', [{ name: 'next', type: { type: 'Loop' } }]) });
  assert.throws(() => provider.validate(infinite), /no finite value/u);
});

test('Avro checks required and optional references for finite values', () => {
  const node = (next) => ({
    name: 'shop.Node', subject: 'nodes', version: 1, schemaType: 'AVRO', references: [],
    schema: JSON.stringify({ type: 'record', name: 'Node', namespace: 'shop',
      fields: [{ name: 'next', type: next }] }),
  });
  const parseWith = (schema, references) => provider.parse(JSON.stringify(schema), false, references);
  const loop = node('Node');
  for (const schema of ['shop.Node', { type: 'shop.Node' },
    record('Envelope', [{ name: 'node', type: 'shop.Node' }])]) {
    assert.throws(() => provider.validate(parseWith(schema, [loop])), /no finite value/u);
  }
  assert.doesNotThrow(() => provider.validate(parseWith(['null', 'shop.Node'], [loop])));
  const finite = node(['null', 'Node']);
  assert.doesNotThrow(() => provider.validate(parseWith({ type: 'shop.Node' }, [finite])));

  const wrapper = {
    name: 'shop.Wrapper', subject: 'wrappers', version: 1, schemaType: 'AVRO', references: [loop],
    schema: JSON.stringify({ type: 'record', name: 'Wrapper', namespace: 'shop',
      fields: [{ name: 'node', type: 'Node' }] }),
  };
  assert.throws(() => provider.validate(parseWith('shop.Wrapper', [wrapper])), /no finite value/u);
});
