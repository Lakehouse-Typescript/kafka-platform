import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';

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

test('Avro preserves signed long defaults through formatting and tag updates', () => {
  const source = '{"type":"record","name":"R","fields":[{"name":"x","type":"long","default":9223372036854775807},' +
    '{"name":"values","type":{"type":"array","items":"long"},"default":[-9223372036854775808,9007199254740993]}]}';
  for (const normalize of [false, true]) {
    const parsed = provider.parse(source, normalize);
    for (const output of [parsed.canonical, provider.formatSchema(parsed, 'RESOLVED')]) {
      assert.match(output, /9223372036854775807/u);
      assert.match(output, /-9223372036854775808,9007199254740993/u);
      assert.doesNotThrow(() => provider.parse(output));
    }
    assert.match(provider.formatSchema(parsed, 'LOGICAL'), /9223372036854775807/u);
    const logicalRoundTrip = logicalDdlToNative(provider.formatSchema(parsed, 'LOGICAL'), 'AVRO', 'r');
    assert.match(logicalRoundTrip, /"default":\[-9223372036854775808,9007199254740993\]/u);
    assert.doesNotThrow(() => provider.parse(logicalRoundTrip));
    const tagged = provider.updateSchemaTags(parsed.canonical, [{
      schemaEntity: { entityType: 'sr_field', entityPath: 'R.x' }, tags: ['key'],
    }], []);
    assert.match(tagged, /9223372036854775807/u);
    assert.match(tagged, /9007199254740993/u);
  }
  const native = logicalDdlToNative('STRUCT R (x BIGINT NOT NULL DEFAULT 9223372036854775807); TYPE R;', 'AVRO', 'r');
  assert.match(native, /"default":9223372036854775807/u);
});

test('Avro validates integer literal types and signed long boundaries', () => {
  const source = (type, value) => '{"type":"record","name":"R","fields":[{"name":"x","type":' +
    JSON.stringify(type) + ',"default":' + value + '}]}';
  for (const value of ['-9223372036854775808', '9223372036854775807', '9007199254740993', '0']) {
    assert.doesNotThrow(() => provider.parse(source('long', value)));
  }
  for (const value of ['-9223372036854775809', '9223372036854775808', '1.0', '1e3', '9007199254740991.4']) {
    assert.throws(() => provider.parse(source('long', value)), /default/u);
  }
  assert.throws(() => provider.parse(source('int', '1.0')), /default/u);
  assert.throws(() => provider.parse(source({ type: 'array', items: 'long' }, '[1.0]')), /default/u);
  assert.throws(() => provider.parse(source({ type: 'map', values: 'long' }, '{"x":1e3}')), /default/u);
  assert.doesNotThrow(() => provider.parse(source('double', '1.5')));
});

test('Avro normalization retains properties and follows Java field and name ordering', () => {
  const source = '{"type":"record","name":"R","namespace":"a","doc":"hello","aliases":["Z","B"],' +
    '"fields":[{"name":"x","type":"long","default":9223372036854775807},' +
    '{"name":"y","type":{"type":"string","foo":"bar"},"aliases":["z","a"]}]}';
  const equivalent = '{"name":"a.R","type":"record","aliases":["a.B","a.Z"],"doc":"hello",' +
    '"fields":[{"default":9223372036854775807,"type":{"type":"long"},"name":"x"},' +
    '{"aliases":["a","z"],"type":{"foo":"bar","type":"string"},"name":"y","order":"ascending"}]}';
  const canonical = provider.parse(source, true).canonical;
  assert.equal(canonical, '{"name":"a.R","type":"record","fields":[' +
    '{"name":"x","type":"long","order":"ASCENDING","default":9223372036854775807},' +
    '{"name":"y","type":{"type":"string","foo":"bar"},"order":"ASCENDING","aliases":["a","z"]}' +
    '],"doc":"hello","aliases":["a.B","a.Z"]}');
  assert.equal(provider.parse(equivalent, true).canonical, canonical);
  assert.equal(provider.parse(canonical, true).canonical, canonical);
  for (const changed of [
    source.replace('9223372036854775807', '9223372036854775806'),
    source.replace('hello', 'goodbye'),
    source.replace('"Z","B"', '"Z","C"'),
    source.replace('"foo":"bar"', '"foo":"baz"'),
  ]) {
    assert.notEqual(provider.parse(changed, true).canonical, canonical);
  }
});

test('Avro normalization qualifies nested references and resolved formatting preserves data strings', () => {
  const source = '{"type":"record","name":"Outer","namespace":"x","fields":[' +
    '{"name":"inner","type":{"type":"record","name":"Inner","aliases":["Old"],"fields":[{"name":"a","type":"int"}]}},' +
    '{"name":"again","type":"Inner","doc":"Inner"}]}';
  const parsed = provider.parse(source, true);
  assert.equal(parsed.canonical, '{"name":"x.Outer","type":"record","fields":[' +
    '{"name":"inner","type":{"name":"x.Inner","type":"record","fields":[{"name":"a","type":"int","order":"ASCENDING"}],' +
    '"aliases":["x.Old"]},"order":"ASCENDING"},{"name":"again","type":"x.Inner","order":"ASCENDING","doc":"Inner"}]}');
  const resolved = JSON.parse(provider.formatSchema(parsed, 'RESOLVED'));
  assert.equal(resolved.fields[1].doc, 'Inner');
  assert.equal(resolved.fields[1].type, 'x.Inner');
});

test('Avro resolved formatting emits each external named type once', () => {
  const reference = {
    name: 'x.Detail', subject: 'details', version: 1, schemaType: 'AVRO', references: [],
    schema: '{"type":"record","name":"Detail","namespace":"x","fields":[{"name":"id","type":"long"}]}',
  };
  const source = '{"type":"record","name":"R","fields":[' +
    '{"name":"first","type":"x.Detail"},{"name":"second","type":"x.Detail"}]}';
  const parsed = provider.parse(source, false, [reference]);
  const resolved = JSON.parse(provider.formatSchema(parsed, 'RESOLVED'));
  assert.equal(resolved.fields[0].type.name, 'x.Detail');
  assert.equal(resolved.fields[1].type, 'x.Detail');
});

test('Avro resolved formatting retains inherited namespaces for external nested types', () => {
  const reference = {
    name: 'x.Outer', subject: 'outer', version: 1, schemaType: 'AVRO', references: [],
    schema: '{"type":"record","name":"Outer","namespace":"x","fields":[' +
      '{"name":"inner","type":{"type":"record","name":"Inner","fields":[]}}]}',
  };
  const source = '{"type":"record","name":"R","fields":[' +
    '{"name":"first","type":"x.Inner"},{"name":"second","type":"x.Inner"}]}';
  const parsed = provider.parse(source, false, [reference]);
  const resolved = provider.formatSchema(parsed, 'RESOLVED');
  assert.equal(JSON.parse(resolved).fields[0].type.name, 'x.Inner');
  assert.doesNotThrow(() => provider.parse(resolved));
});

test('Avro accepts a matching union branch and nested record defaults', () => {
  const source = record([
    { name: 'value', type: ['long', 'string'], default: 'hello' },
    { name: 'details', type: { type: 'record', name: 'Details', fields: [
      { name: 'count', type: 'int', default: 2 },
    ] }, default: {} },
  ]);
  assert.doesNotThrow(() => provider.parse(source));
  assert.throws(() => provider.parse(record([{ name: 'value', type: ['long', 'string'], default: false }])), /default/u);
});

test('Avro validates aliases, field order and enum defaults before normalization', () => {
  assert.throws(() => provider.parse(record([{ name: 'x', type: 'int', aliases: [1] }]), true), /aliases/u);
  assert.throws(() => provider.parse(record([{ name: 'x', type: 'int', order: 'unknown' }]), true), /order/u);
  assert.throws(() => provider.parse('{"type":"enum","name":"E","symbols":["A"],"default":"B"}', true), /enum default/u);
});

test('Avro resolves named type objects and wrapped unions in resolved output', () => {
  const reference = {
    name: 'shop.Detail', subject: 'details', version: 1, schemaType: 'AVRO', references: [],
    schema: JSON.stringify({ type: 'record', name: 'Detail', namespace: 'shop',
      fields: [{ name: 'id', type: 'long' }] }),
  };
  const source = record([
    { name: 'first', type: { type: 'shop.Detail' } },
    { name: 'second', type: { type: 'shop.Detail' } },
    { name: 'optional', type: { type: ['null', 'string'] }, default: null },
  ]);
  const parsed = provider.parse(source, false, [reference]);
  const resolved = JSON.parse(provider.formatSchema(parsed, 'RESOLVED'));
  assert.equal(resolved.fields[0].type.name, 'shop.Detail');
  assert.equal(resolved.fields[1].type, 'shop.Detail');
  assert.deepEqual(resolved.fields[2].type.type, ['null', 'string']);
  assert.doesNotThrow(() => provider.parse(JSON.stringify(resolved)));
});
