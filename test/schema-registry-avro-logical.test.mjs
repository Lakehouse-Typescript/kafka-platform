import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';

const provider = new AvroSchemaProvider();
const parse = (schema) => provider.parse(JSON.stringify(schema));

test('Avro distinguishes local timestamps from instants at each precision', () => {
  const fields = ['millis', 'micros', 'nanos'].flatMap((unit) => ['local-timestamp', 'timestamp'].map((kind) => ({
    name: `${kind.replace('-', '_')}_${unit}`, type: ['null', { type: 'long', logicalType: `${kind}-${unit}` }],
    default: null,
  })));
  const logical = provider.toLogicalSchema(parse({ type: 'record', name: 'Event', fields }));
  assert.deepEqual(logical.root.fields.map(({ schema }) => [schema.type, schema.precision, schema.nullable]), [
    ['TIMESTAMP', 3, true], ['TIMESTAMP_LTZ', 3, true],
    ['TIMESTAMP', 6, true], ['TIMESTAMP_LTZ', 6, true],
    ['TIMESTAMP', 9, true], ['TIMESTAMP_LTZ', 9, true],
  ]);
  const native = logicalDdlToNative('STRUCT Event (local_time TIMESTAMP NOT NULL, instant TIMESTAMP_LTZ NOT NULL); TYPE Event;',
    'AVRO', 'events');
  const roundTrip = provider.toLogicalSchema(provider.parse(native));
  assert.deepEqual(roundTrip.root.fields.map(({ schema }) => schema.type), ['TIMESTAMP', 'TIMESTAMP_LTZ']);
});

test('Avro compatibility resolves named records, enums, fixed values and maps', () => {
  const record = (name, fields, aliases = []) => ({ type: 'record', name, fields, aliases });
  const enumeration = (symbols, extra = {}) => ({ type: 'enum', name: 'State', symbols, ...extra });
  const fixed = (size, name = 'Hash', aliases = []) => ({ type: 'fixed', name, size, aliases });
  const check = (writer, reader) => provider.checkCompatibility(parse(writer), parse(reader)).isCompatible;
  assert.equal(check(enumeration(['OPEN', 'CLOSED']), enumeration(['OPEN'], { default: 'OPEN' })), true);
  assert.equal(check(enumeration(['OPEN', 'CLOSED']), enumeration(['OPEN'])), false);
  assert.equal(check(fixed(4), fixed(4, 'Digest', ['Hash'])), true);
  assert.equal(check(fixed(4), fixed(8)), false);
  assert.equal(check({ type: 'map', values: 'int' }, { type: 'map', values: 'long' }), true);
  assert.equal(check({ type: 'map', values: 'long' }, { type: 'map', values: 'int' }), false);
  const writer = record('Old', [{ name: 'id', type: 'int' }]);
  const reader = record('New', [{ name: 'id', type: 'long' }, { name: 'active', type: 'boolean', default: true }], ['Old']);
  assert.equal(check(writer, reader), true);
  assert.equal(check(reader, writer), false);
});
