import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';

const provider = new AvroSchemaProvider();
const record = (fields) => JSON.stringify({ type: 'record', name: 'Order', fields });

test('Avro validates defaults for records and collections', () => {
  const fields = [
    { name: 'details', type: { type: 'record', name: 'Details', fields: [{ name: 'id', type: 'string' }] }, default: { id: 'a' } },
    { name: 'tags', type: { type: 'array', items: 'string' }, default: ['one'] },
    { name: 'counts', type: { type: 'map', values: 'int' }, default: { one: 1 } },
    { name: 'status', type: { type: 'enum', name: 'Status', symbols: ['OPEN', 'CLOSED'] }, default: 'OPEN' },
    { name: 'hash', type: { type: 'fixed', name: 'Hash', size: 2 }, default: 'ab' },
  ];
  assert.doesNotThrow(() => provider.parse(record(fields)));
  for (const [index, badDefault] of [[0, {}], [1, [1]], [2, { one: 'bad' }], [3, 'OTHER'], [4, 'abc']]) {
    const invalid = fields.map((field, i) => i === index ? { ...field, default: badDefault } : field);
    assert.throws(() => provider.parse(record(invalid)), /default/u);
  }
});

test('Avro compatibility follows aliases, unions and nested collections', () => {
  const writer = provider.parse(record([{ name: 'old', type: { type: 'array', items: 'int' } }]));
  const reader = provider.parse(record([{ name: 'new', aliases: ['old'], type: { type: 'array', items: 'long' } }]));
  assert.equal(provider.checkCompatibility(writer, reader).isCompatible, true);
  assert.equal(provider.checkCompatibility(reader, writer).isCompatible, false);
  const unionWriter = provider.parse(record([{ name: 'value', type: ['null', 'string'] }]));
  const unionReader = provider.parse(record([{ name: 'value', type: ['null', 'bytes'] }]));
  assert.equal(provider.checkCompatibility(unionWriter, unionReader).isCompatible, true);
});
