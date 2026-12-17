import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryError } from '../dist/schema-registry/domain/errors.js';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';

const provider = new AvroSchemaProvider();
const parse = (schema, normalize = false, references = []) => provider.parse(JSON.stringify(schema), normalize, references);
const record = (fields, extra = {}) => ({ type: 'record', name: 'Order', namespace: 'shop', fields, ...extra });
const tag = (entityType, entityPath, ...tags) => ({ schemaEntity: { entityType, entityPath }, tags });

test('Avro locations preserve union branches, collection elements and named aliases', () => {
  const parsed = parse(record([
    { name: 'detail', aliases: ['oldDetail'], type: { type: 'record', name: 'Detail', aliases: ['Previous'],
      fields: [{ name: 'id', type: 'long' }] } },
    { name: 'choices', type: ['null', 'Detail', 'string'] },
    { name: 'items', type: { type: 'array', items: 'Detail' } },
    { name: 'properties', type: { type: 'map', values: { type: 'enum', name: 'Status', symbols: ['OPEN', 'CLOSED'] } } },
    { name: 'digest', type: { type: 'fixed', name: 'Digest', size: 8 } },
  ]));
  const tree = provider.locationTree(parsed);
  assert.equal(tree.kind, 'STRUCT');
  assert.deepEqual(tree.children[0].aliases, ['oldDetail']);
  assert.equal(tree.children[1].kind, 'UNION');
  assert.deepEqual(tree.children[1].children[1].typeUse, { name: 'shop.Detail', aliases: ['shop.Previous'] });
  assert.equal(tree.children[2].kind, 'ARRAY<STRUCT>');
  assert.equal(tree.children[2].children[0].role, 'ELEMENT');
  assert.equal(tree.children[3].kind, 'MAP<SCALAR, SCALAR>');
  assert.deepEqual(tree.children[3].children[1].entryNames, ['shop.Status']);
  assert.deepEqual(tree.children[4].entryNames, ['shop.Digest']);
});

test('Avro logical conversion carries metadata, union types and scalar annotations', () => {
  const parsed = parse(record([
    { name: 'amount', type: { type: 'bytes', logicalType: 'decimal', precision: 12, scale: 2 },
      doc: 'price', 'confluent:tags': ['money'], 'confluent:params': { source: 'ledger' } },
    { name: 'day', type: { type: 'int', logicalType: 'date' } },
    { name: 'clock', type: { type: 'long', logicalType: 'time-micros' } },
    { name: 'id', type: { type: 'string', logicalType: 'uuid' } },
    { name: 'bytes', type: { type: 'fixed', name: 'Hash', size: 4 } },
    { name: 'state', type: { type: 'enum', name: 'State', symbols: ['OPEN', 'CLOSED'] } },
    { name: 'optional', type: ['null', 'string'], default: null },
    { name: 'choice', type: ['int', 'string'] },
    { name: 'items', type: { type: 'array', items: 'State' } },
    { name: 'props', type: { type: 'map', values: 'boolean' } },
  ], { doc: 'order', 'confluent:tags': ['record'] }));
  const logical = provider.toLogicalSchema(parsed);
  assert.equal(logical.namespace, 'shop');
  assert.equal(logical.root.comment, 'order');
  assert.deepEqual(logical.root.tags, ['record']);
  const fields = logical.root.fields;
  assert.deepEqual(fields.map(({ schema }) => schema.type), ['DECIMAL', 'DATE', 'TIME', 'VARCHAR', 'BINARY',
    'ENUM', 'VARCHAR', 'UNION', 'ARRAY', 'MAP']);
  assert.deepEqual([fields[0].schema.precision, fields[0].schema.scale, fields[0].comment, fields[0].tags],
    [12, 2, 'price', ['money']]);
  assert.equal(fields[2].schema.precision, 6);
  assert.equal(fields[6].schema.nullable, true);
  assert.equal(fields[8].schema.element.ref, 'shop.State');
  assert.equal(fields[9].schema.key.type, 'VARCHAR');
  assert.throws(() => provider.toLogicalSchema({ ...parsed, schemaType: 'JSON' }), SchemaRegistryError);
  assert.equal(provider.checkCompatibility(parsed, { ...parsed, schemaType: 'JSON' }).isCompatible, false);
});

test('Avro tags can be added and removed across nested records and collections', () => {
  const source = JSON.stringify(record([
    { name: 'items', type: { type: 'array', items: { type: 'record', name: 'Item',
      fields: [{ name: 'sku', type: 'string', 'confluent:tags': ['private'] }] } } },
    { name: 'attrs', type: { type: 'map', values: 'string' } },
  ]));
  const tagged = provider.updateSchemaTags(source, [tag('sr_record', 'shop.Order', 'root'),
    tag('sr_field', 'shop.Item.sku', 'public', 'public'), tag('sr_field', 'shop.Order.attrs', 'map')],
  [tag('sr_field', 'shop.Item.sku', 'private')]);
  const parsed = provider.parse(tagged);
  assert.deepEqual(parsed.schemaTags.find(({ schemaEntity }) => schemaEntity.entityPath === 'shop.Item.sku').tags, ['public']);
  assert.equal(parsed.schemaTags.length, 3);
  const cleaned = provider.updateSchemaTags(tagged, [], [tag('sr_record', 'shop.Order', 'root')]);
  assert.equal(provider.parse(cleaned).schemaTags.length, 2);
  const missing = [tag('sr_field', 'shop.Order.missing', 'x')];
  assert.equal(provider.updateSchemaTags(source, missing, [], { ignoreMissing: true }), source);
  assert.throws(() => provider.updateSchemaTags(source, [], missing, { ignoreMissing: true }), /No matching/u);
  assert.throws(() => provider.updateSchemaTags('{', missing, []), /Invalid Avro/u);
});

test('Avro validates finite recursion and resolves nested named references', () => {
  const infinite = parse(record([{ name: 'next', type: 'Order' }]));
  assert.throws(() => provider.validate(infinite), /no finite value/u);
  assert.throws(() => provider.locationTree(infinite), /Recursive schema/u);
  const nullable = parse(record([{ name: 'next', type: ['null', 'Order'], default: null }]));
  assert.doesNotThrow(() => provider.validate(nullable));
  assert.equal(provider.toLogicalSchema(nullable).root.fields[0].schema.ref, 'shop.Order');
  const array = parse(record([{ name: 'children', type: { type: 'array', items: 'Order' }, default: [] }]));
  assert.doesNotThrow(() => provider.validate(array));
  const writer = parse(record([{ name: 'next', type: ['null', 'Order'] }, { name: 'amount', type: 'int' }]));
  const reader = parse(record([{ name: 'next', type: ['null', 'Order'] }, { name: 'amount', type: 'long' }]));
  assert.equal(provider.checkCompatibility(writer, reader).isCompatible, true);
  assert.equal(provider.checkCompatibility(reader, writer).isCompatible, false);
});

test('Avro rejects invalid declarations and nested defaults', () => {
  const cases = [
    [record([{ name: 'x', type: 'int' }, { name: 'x', type: 'long' }]), /Duplicate Avro field/u],
    [record([{ name: 'x.y', type: 'int' }]), /Invalid Avro field/u],
    [record([{ name: 'x', type: [] }]), /union must contain/u],
    [record([{ name: 'x', type: ['int', 'int'] }]), /Duplicate Avro union/u],
    [record([{ name: 'x', type: [['null', 'int']] }]), /cannot contain another union/u],
    [record([{ name: 'x', type: 'Missing' }]), /Unknown Avro name/u],
    [record([{ name: 'x', type: { type: 'array' } }]), /arrays require/u],
    [record([{ name: 'x', type: { type: 'map' } }]), /maps require/u],
    [{ type: 'enum', name: 'Status', symbols: ['A', 'A'] }, /symbols must be unique/u],
    [{ type: 'fixed', name: 'Hash', size: 0 }, /positive size/u],
    [record([{ name: 'x', type: { type: 'record', name: 'Details', fields: [{ name: 'id', type: 'string' }] },
      default: {} }]), /Invalid record default/u],
  ];
  for (const [schema, message] of cases) {assert.throws(() => parse(schema), message);}
  assert.throws(() => provider.parse('false'), /JSON schema value/u);
  assert.throws(() => provider.parse('{'), /Invalid Avro schema JSON/u);
  const legacy = JSON.stringify(record([{ name: 'x', type: 'int', default: 'old' }]));
  assert.doesNotThrow(() => provider.parse(legacy, false, [], false));
  assert.throws(() => provider.parse(legacy), /Invalid default/u);
});

test('Avro validates defaults for named records, enums and fixed values', () => {
  const fields = [
    { name: 'detail', type: { type: 'record', name: 'Detail', fields: [
      { name: 'id', type: 'long' }, { name: 'label', type: 'string', default: 'default' },
    ] }, default: { id: 1 } },
    { name: 'previous', type: 'Detail', default: { id: 2 } },
    { name: 'wrapped', type: { type: 'Detail' }, default: { id: 3, label: 'named' } },
    { name: 'state', type: { type: 'enum', name: 'State', symbols: ['OPEN', 'CLOSED'] }, default: 'OPEN' },
    { name: 'oldState', type: 'State', default: 'CLOSED' },
    { name: 'digest', type: { type: 'fixed', name: 'Digest', size: 2 }, default: 'ab' },
    { name: 'oldDigest', type: 'Digest', default: 'cd' },
    { name: 'items', type: { type: 'array', items: 'Detail' }, default: [{ id: 4 }] },
    { name: 'map', type: { type: 'map', values: 'State' }, default: { status: 'OPEN' } },
  ];
  assert.doesNotThrow(() => parse(record(fields)));
  for (const [index, value, error] of [
    [1, {}, /Invalid record default/u], [2, { id: 'bad' }, /Invalid default/u],
    [4, 'OTHER', /Invalid enum default/u], [6, 'x', /Invalid fixed default/u],
    [7, {}, /Invalid array default/u], [8, [], /Invalid map default/u],
  ]) {
    const changed = fields.map((field, at) => at === index ? { ...field, default: value } : field);
    assert.throws(() => parse(record(changed)), error);
  }
});

test('Avro accepts finite recursive defaults and rejects defaults that expand forever', () => {
  const node = { type: 'record', name: 'Node', fields: [{ name: 'next', type: ['null', 'Node'], default: null }] };
  const schema = record([
    { name: 'node', type: node },
    { name: 'chain', type: 'Node', default: { next: { next: { next: null } } } },
  ]);
  assert.doesNotThrow(() => parse(schema));
  const recursiveDefault = { type: 'record', name: 'Node', fields: [
    { name: 'next', type: ['null', 'Node'], default: {} },
  ] };
  assert.throws(() => parse(recursiveDefault), /Invalid default/u);
});
