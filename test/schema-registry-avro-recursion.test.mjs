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
