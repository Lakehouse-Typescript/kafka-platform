import assert from 'node:assert/strict';
import test from 'node:test';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';

const provider = new JsonSchemaProvider();
const parse = (schema, references = []) => provider.parse(JSON.stringify(schema), false, references);
const entity = (entityPath, entityType = 'sr_field') => ({ entityPath, entityType });

test('JSON logical conversion handles scalar formats, unions, maps and metadata', () => {
  const parsed = parse({
    type: 'object', title: 'Event', description: 'Event data', 'confluent:tags': ['public'],
    'confluent:params': { owner: 'team' }, required: ['id', 'details'],
    properties: {
      id: { type: 'integer', 'connect.type': 'int16', default: 0 },
      details: { type: 'object', additionalProperties: { type: 'string', maxLength: 12 } },
      date: { type: 'integer', 'connect.type': 'int32', title: 'org.apache.kafka.connect.data.Date' },
      time: { type: 'integer', 'connect.type': 'int32', title: 'org.apache.kafka.connect.data.Time', 'flink.precision': 6 },
      timestamp: { type: 'integer', 'connect.type': 'int64', title: 'org.apache.kafka.connect.data.Timestamp' },
      amount: { type: 'number', 'connect.type': 'bytes', title: 'org.apache.kafka.connect.data.Decimal',
        'connect.parameters': { 'connect.decimal.precision': 12, scale: 4 } },
      bytes: { type: 'string', 'connect.type': 'bytes', minLength: 4, maxLength: 4 },
      code: { type: 'string', minLength: 3, maxLength: 3 },
      state: { enum: ['new', 'done', null], 'confluent:enum': [{ name: 'new', doc: 'new item' }] },
      tags: { type: 'array', items: { type: 'string' } },
      choice: { oneOf: [
        { type: 'object', properties: { kind: { const: 'card' } }, required: ['kind'] },
        { type: 'object', properties: { kind: { const: 'cash' } }, required: ['kind'] },
        { type: 'null' },
      ] },
    },
  });
  const logical = provider.toLogicalSchema(parsed, 'V2');
  assert.equal(logical.root.comment, 'Event data');
  assert.deepEqual(logical.root.tags, ['public']);
  const fields = Object.fromEntries(logical.root.fields.map((field) => [field.name, field]));
  assert.deepEqual(['id', 'details', 'date', 'time', 'timestamp', 'amount', 'bytes', 'code', 'state', 'tags', 'choice']
    .map((name) => fields[name].schema.type),
  ['SMALLINT', 'MAP', 'DATE', 'TIME', 'TIMESTAMP_LTZ', 'DECIMAL', 'BINARY', 'CHAR', 'ENUM', 'ARRAY', 'UNION']);
  assert.equal(fields.id.defaultValue, 0);
  assert.equal(fields.time.schema.precision, 6);
  assert.equal(fields.amount.schema.scale, 4);
  assert.equal(fields.choice.schema.nullable, true);
  assert.deepEqual(fields.choice.schema.branches.map(({ name }) => name), ['card', 'cash']);
  assert.equal(provider.toLogicalSchema(parsed, 'V1').root.fields.at(-1).schema.branches[0].name, 'connect_union_field_0');
  assert.match(provider.formatSchema(parsed, 'LOGICAL'), /STRUCT/u);
});

test('JSON compatibility reports constraints, properties and policy differences', () => {
  const compare = (writer, reader, policy) => provider.checkCompatibility(parse(writer), parse(reader), policy);
  const writer = { type: 'object', properties: { id: { type: 'integer', minimum: 0 }, tags: { type: 'array', items: { type: 'string' } } },
    required: ['id'], additionalProperties: true };
  const reader = { type: 'object', properties: { id: { type: 'integer', minimum: 5 }, tags: { type: 'array', items: { type: 'boolean' }, uniqueItems: true },
    state: { type: 'string' } }, required: ['id', 'state'], additionalProperties: false };
  const result = compare(writer, reader);
  assert.equal(result.isCompatible, false);
  assert.ok(result.messages.some((message) => message.includes('minimum')));
  assert.ok(result.messages.some((message) => message.includes('state')));
  assert.ok(result.messages.some((message) => message.includes('items')));
  assert.ok(result.messages.some((message) => message.includes('additional properties')));
  assert.equal(compare(writer, { ...writer, additionalProperties: false }, 'LENIENT').isCompatible, true);
  for (const [from, to, fragment] of [
    [{ enum: ['a', 'b'] }, { enum: ['a'] }, 'enum'],
    [{ const: 'b' }, { const: 'a' }, 'const'],
    [{ type: 'number', maximum: 10 }, { type: 'number', maximum: 5, multipleOf: 2 }, 'maximum'],
    [{ type: 'string', maxLength: 20 }, { type: 'string', maxLength: 4, pattern: '^a', format: 'email' }, 'pattern'],
    [{ type: 'object', unevaluatedProperties: true }, { type: 'object', unevaluatedProperties: false }, 'unsupported keyword'],
  ]) {
    const result = compare(from, to);
    assert.equal(result.isCompatible, false);
    assert.ok(result.messages.some((message) => message.includes(fragment)), result.messages.join('\n'));
  }
  assert.equal(compare({ const: 'a' }, { enum: ['a', 'b'] }).isCompatible, true);
  assert.equal(compare({ enum: ['a'] }, { const: 'a' }).isCompatible, true);
  assert.equal(compare(false, true).isCompatible, true);
  assert.equal(compare(true, false).isCompatible, false);
});

test('JSON schema references and allOf merge into logical fields', () => {
  const common = { type: 'object', $defs: { Address: { type: 'object', properties: { city: { type: 'string' } }, required: ['city'] } } };
  const reference = { name: 'common.json', subject: 'common', version: 1, schemaType: 'JSON', schema: JSON.stringify(common), references: [] };
  const parsed = parse({ type: 'object', required: ['address', 'combined'], properties: {
    address: { $ref: 'common.json#/$defs/Address' },
    combined: { allOf: [{ type: 'object', properties: { a: { type: 'string' } }, required: ['a'] },
      { type: 'object', properties: { b: { type: 'integer' } }, required: ['b'] }] },
  } }, [reference]);
  const logical = provider.toLogicalSchema(parsed, 'V2');
  assert.equal(logical.root.fields[0].schema.type, 'STRUCT');
  assert.equal(logical.root.fields[0].schema.fields[0].name, 'city');
  assert.deepEqual(logical.root.fields[1].schema.fields.map(({ name }) => name), ['a', 'b']);
  assert.equal(provider.checkCompatibility(parsed, parsed).isCompatible, true);
  const recursive = provider.toLogicalSchema(parse({ $defs: {
    Node: { type: 'object', properties: { next: { $ref: '#/$defs/Node' } } },
  }, $ref: '#/$defs/Node' }), 'V2');
  assert.equal(recursive.root.fields[0].schema.type, 'NAMED_TYPE_REF');
  assert.equal(recursive.namedTypes['$root#/$defs/Node'].type, 'STRUCT');
});

test('JSON tuple compatibility resolves references in each item', () => {
  const reference = (schema) => ({ name: 'types.json', subject: 'types', version: 1,
    schemaType: 'JSON', schema: JSON.stringify(schema), references: [] });
  const tuple = { type: 'array', items: [{ $ref: 'types.json#/$defs/Id' }, { type: 'string' }], additionalItems: false };
  const writer = parse(tuple, [reference({ $defs: { Id: { type: 'integer' } } })]);
  const equivalent = parse({ ...tuple, items: [{ type: 'integer' }, { type: 'string' }] });
  const changed = parse(tuple, [reference({ $defs: { Id: { type: 'boolean' } } })]);
  assert.equal(provider.checkCompatibility(writer, equivalent).isCompatible, true);
  assert.equal(provider.checkCompatibility(writer, changed).isCompatible, false);
});

test('JSON boolean schemas work as roots, properties and intersections', () => {
  for (const schema of [true, false, { allOf: [true] }, { allOf: [true, false] }]) {
    const parsed = parse(schema);
    assert.deepEqual(provider.toLogicalSchema(parsed, 'V2').root, { type: 'VARIANT', nullable: false });
    assert.equal(provider.locationTree(parsed).kind, 'SCALAR');
  }
  const parsed = parse({ type: 'object', properties: { anything: true, nothing: false } });
  assert.deepEqual(provider.toLogicalSchema(parsed, 'V2').root.fields.map(({ name, schema }) => [name, schema.type]),
    [['anything', 'VARIANT'], ['nothing', 'VARIANT']]);
  assert.equal(provider.checkCompatibility(parse(false), parse({ type: 'string' })).isCompatible, true);
  assert.equal(provider.checkCompatibility(parse({ type: 'string' }), parse(false)).isCompatible, false);
});

test('JSON logical enums retain distinct symbol names and union fingerprints stop at depth four', () => {
  const enumeration = provider.toLogicalSchema(parse({ enum: [1, '1', null, 'ready'] })).root;
  assert.deepEqual(enumeration.symbols, ['1', 'ready']);
  assert.equal(enumeration.nullable, true);

  const nested = (depth) => depth === 0 ? { type: 'string' } :
    { type: 'object', properties: { next: nested(depth - 1) } };
  const tree = provider.locationTree(parse({ oneOf: [nested(5), { type: 'boolean' }] }));
  const keys = tree.children[0].contentKeys;
  assert.ok(keys.includes('t:next/next/next/object'));
  assert.ok(keys.includes('m:next/next/next/next'));
  assert.equal(keys.some((key) => key.includes('string')), false);
});

test('JSON schema tags update nested locations and report missing paths', () => {
  const source = JSON.stringify({ type: 'object', properties: {
    id: { type: 'string', 'confluent:tags': ['old'] },
    nested: { type: 'object', properties: { city: { type: 'string' } } },
  } });
  const additions = [
    { schemaEntity: entity('object', 'sr_record'), tags: ['root'] },
    { schemaEntity: entity('object.id'), tags: ['new', 'new'] },
    { schemaEntity: entity('object.nested.object.city'), tags: ['private'] },
  ];
  const removals = [{ schemaEntity: entity('object.id'), tags: ['old'] }];
  const updated = provider.updateSchemaTags(source, additions, removals);
  const parsed = provider.parse(updated);
  assert.deepEqual(JSON.parse(updated).properties.id['confluent:tags'], ['new']);
  assert.ok(parsed.schemaTags.some(({ tags }) => tags.includes('private')));
  const missing = [{ schemaEntity: entity('object.missing'), tags: ['new'] }];
  assert.throws(() => provider.updateSchemaTags(source, missing, []), /No matching path/u);
  assert.doesNotThrow(() => provider.updateSchemaTags(source, missing, [], { ignoreMissing: true }));
  assert.throws(() => provider.updateSchemaTags(source, [], missing, { ignoreMissing: true }), /No matching path/u);
  assert.equal(provider.updateSchemaTags(source, [], []), source);
  assert.ok(provider.locationTree(parsed).children.length > 0);
});
