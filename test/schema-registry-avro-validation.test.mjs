import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryError } from '../dist/schema-registry/domain/errors.js';
import { AvroSchemaProvider, schemaFingerprint } from '../dist/schema-registry/schema/avro.js';

const provider = new AvroSchemaProvider();
const parse = (schema, normalize = false) => provider.parse(JSON.stringify(schema), normalize);
const record = (fields, options = {}) => ({ type: 'record', name: 'Order', fields, ...options });

test('Avro reports malformed names, declarations and defaults at their source', () => {
  const cases = [
    [{ type: 'record', fields: [] }, /records require a name/u],
    [{ type: 'record', name: 'Order' }, /requires fields/u],
    [record([null]), /invalid field/u],
    [record([{ name: 'id' }]), /invalid field/u],
    [record([], { name: '9Order' }), /Invalid Avro record name/u],
    [record([], { namespace: 'bad-name' }), /Invalid Avro namespace/u],
    [record([], { aliases: 'Old' }), /aliases must be an array/u],
    [record([{ name: 'a.b', type: 'int' }]), /Invalid Avro field name/u],
    [record([{ name: 'id', type: 'int', order: 1 }]), /Invalid order/u],
    [{ type: 'enum', name: 'State', symbols: [] }, /enums require/u],
    [{ type: 'enum', name: 'State', symbols: ['A.B'] }, /Invalid Avro enum symbol/u],
    [{ type: 'fixed', size: 2 }, /fixed types require/u],
    [{ type: 'Missing' }, /Unknown Avro type/u],
    [{ type: null }, /require a string type/u],
    [record([{ name: 'nested', type: record([{ name: 'id', type: 'int' }], { name: 'Inner' }), default: [] }]), /Invalid record default/u],
    [record([{ name: 'value', type: ['int', 'boolean'], default: 'bad' }]), /Invalid default/u],
  ];
  for (const [schema, message] of cases) {
    assert.throws(() => parse(schema), (error) => error instanceof SchemaRegistryError && message.test(error.message),
      JSON.stringify(schema));
  }
});

test('Avro resolves global names and aliases from a namespaced record', () => {
  const parsed = parse(record([
    { name: 'first', type: { type: 'record', name: '.Global', aliases: ['.Old'], fields: [] } },
    { name: 'second', type: '.Global' },
    { name: 'third', type: { type: '.Global' } },
    { name: 'wrapped', type: { type: ['null', 'string'] }, default: null },
  ], { namespace: 'shop' }), true);
  const locations = provider.locationTree(parsed);
  assert.deepEqual(locations.children[1].typeUse, { name: 'Global', aliases: ['Old'] });
  assert.equal(provider.toLogicalSchema(parsed).root.fields[3].schema.nullable, true);
  assert.equal(provider.formatSchema(parsed, 'canonical'), parsed.canonical);
  const resolved = provider.parse(provider.formatSchema(parsed, 'resolved'), true);
  assert.equal(resolved.canonical, parsed.canonical);
  assert.equal(provider.parse(parsed.canonical, true).canonical, parsed.canonical);
});

test('Avro preserves global external definitions when resolving references', () => {
  const reference = {
    name: 'Global', subject: 'global', version: 1, schemaType: 'AVRO', references: [],
    schema: JSON.stringify({ type: 'record', name: '.Global', namespace: 'old', fields: [] }),
  };
  const parsed = provider.parse(JSON.stringify(record([
    { name: 'first', type: '.Global' },
    { name: 'second', type: { type: '.Global' } },
  ], { namespace: 'shop' })), false, [reference]);
  const resolved = provider.parse(provider.formatSchema(parsed, 'resolved'), true);
  const locations = provider.locationTree(resolved);
  assert.equal(locations.children[1].typeUse.name, 'Global');
});

test('schema fingerprints include the schema type and canonical content', () => {
  const canonical = parse(record([{ name: 'id', type: 'long' }]), true).canonical;
  const fingerprint = schemaFingerprint('AVRO', canonical);
  assert.match(fingerprint, /^[0-9a-f]{64}$/u);
  assert.equal(schemaFingerprint('AVRO', canonical), fingerprint);
  assert.notEqual(schemaFingerprint('JSON', canonical), fingerprint);
  assert.notEqual(schemaFingerprint('AVRO', canonical + ' '), fingerprint);
  assert.equal(provider.updateSchemaTags('unparsed source', [], []), 'unparsed source');
});
