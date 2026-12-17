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

test('Avro converts primitive and logical scalar types at the root and in fields', () => {
  const cases = [
    ['null', 'VARIANT', true], ['boolean', 'BOOLEAN', false], ['int', 'INT', false],
    ['long', 'BIGINT', false], ['float', 'FLOAT', false], ['double', 'DOUBLE', false],
    ['string', 'VARCHAR', false], ['bytes', 'VARBINARY', false],
    [{type: 'null'}, 'VARIANT', true],
    [{type: 'int', logicalType: 'date'}, 'DATE', false],
    [{type: 'int', logicalType: 'time-millis'}, 'TIME', false, 3],
    [{type: 'long', logicalType: 'time-micros'}, 'TIME', false, 6],
    [{type: 'long', logicalType: 'time-nanos'}, 'TIME', false, 9],
    [{type: 'bytes', logicalType: 'decimal', precision: 9}, 'DECIMAL', false],
    [{type: 'string', logicalType: 'uuid'}, 'VARCHAR', false],
    [{type: 'fixed', name: 'Digest', size: 4}, 'BINARY', false],
  ];
  for (const [native, type, nullable, precision] of cases) {
    const parsed = parse(native);
    const logical = provider.toLogicalSchema(parsed).root;
    assert.equal(logical.type, type);
    assert.equal(logical.nullable, nullable);
    if (precision !== undefined) {assert.equal(logical.precision, precision);}
    assert.equal(provider.checkCompatibility(parsed, parsed).isCompatible, true);
  }
  assert.equal(provider.toLogicalSchema(parse({type: 'bytes', logicalType: 'decimal', precision: 9})).root.scale, 0);
});

test('Avro resolves external names within unions and collections and preserves enum defaults', () => {
  const reference = {name: 'shop.Status', subject: 'status', version: 1, schemaType: 'AVRO', references: [],
    schema: JSON.stringify({type: 'enum', name: 'Status', namespace: 'shop', symbols: ['OPEN', 'CLOSED'], default: 'OPEN'})};
  const source = JSON.stringify(['null', {type: 'array', items: 'shop.Status'}, {type: 'map', values: 'shop.Status'}]);
  const parsed = provider.parse(source, true, [reference]);
  const resolved = JSON.parse(provider.formatSchema(parsed, 'RESOLVED'));
  assert.equal(resolved[1].items.name, 'shop.Status');
  assert.equal(resolved[1].items.default, 'OPEN');
  assert.equal(resolved[2].values, 'shop.Status');
  assert.doesNotThrow(() => provider.parse(JSON.stringify(resolved)));
  const normalized = JSON.parse(provider.parse(reference.schema, true).canonical);
  assert.equal(normalized.default, 'OPEN');
});
