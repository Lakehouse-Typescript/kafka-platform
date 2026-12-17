import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryError } from '../dist/schema-registry/domain/errors.js';
import { ProtobufSchemaProvider, upgradeLegacyProtobufSchema } from '../dist/schema-registry/schema/protobuf.js';

const provider = new ProtobufSchemaProvider();
const proto = (body, syntax = 'proto3') => `syntax = "${syntax}"; ${body}`;
const entity = (entityPath, entityType = 'sr_field') => ({ entityPath, entityType });

test('well-known Protobuf types map to logical scalars and nested declarations', () => {
  const parsed = provider.parse(proto(`
    package shop;
    import "google/protobuf/wrappers.proto";
    import "google/protobuf/timestamp.proto";
    import "google/type/date.proto";
    import "google/type/timeofday.proto";
    import "confluent/type/decimal.proto";
    import "confluent/type/variant.proto";
    message Event {
      google.protobuf.BoolValue flag = 1;
      google.protobuf.Int32Value count = 2;
      google.protobuf.UInt64Value total = 3;
      google.protobuf.FloatValue small = 4;
      google.protobuf.DoubleValue large = 5;
      google.protobuf.StringValue text = 6;
      google.protobuf.BytesValue bytes = 7;
      google.protobuf.Timestamp time = 8;
      google.type.Date day = 9;
      google.type.TimeOfDay clock = 10;
      confluent.type.Decimal amount = 11;
      confluent.type.Variant extra = 12;
      Item item = 13;
      repeated State states = 14;
      message Item { string sku = 1; }
      enum State { UNKNOWN = 0; OPEN = 5; }
    }`));
  const logical = provider.toLogicalSchema(parsed);
  assert.deepEqual(logical.root.fields.map(({ schema }) => schema.type), [
    'BOOLEAN', 'INT', 'BIGINT', 'FLOAT', 'DOUBLE', 'VARCHAR', 'VARBINARY', 'TIMESTAMP_LTZ',
    'DATE', 'TIME', 'DECIMAL', 'VARIANT', 'NAMED_TYPE_REF', 'ARRAY',
  ]);
  assert.equal(logical.root.fields[10].schema.precision, 38);
  assert.equal(logical.namedTypes['shop.Event.Item'].fields[0].schema.type, 'VARCHAR');
  assert.deepEqual(logical.namedTypes['shop.Event.State'].enumValues[1].params, { 'protobuf.enum.number': '5' });
  const tree = provider.locationTree(parsed);
  assert.equal(tree.children[12].typeUse.name, 'shop.Event.Item');
  assert.equal(tree.children[13].kind, 'ARRAY<SCALAR>');
});

test('Protobuf compatibility reports changed wire types, required fields and reserved numbers', () => {
  const writer = provider.parse(proto(`package p; message A {
    optional string id = 1; required int32 count = 2; reserved 8 to 10;
    oneof choice { string name = 3; }
    message Nested { optional string value = 1; }
    enum State { UNKNOWN = 0; OPEN = 1; }
  }`, 'proto2'));
  const reader = provider.parse(proto(`package p; message A {
    optional int32 id = 1; optional int32 count = 2; optional string name = 3;
    required string added = 8;
    message Nested { optional int32 value = 1; }
    enum State { UNKNOWN = 0; CLOSED = 1; }
  }`, 'proto2'));
  const result = provider.checkCompatibility(writer, reader);
  assert.equal(result.isCompatible, false);
  for (const text of ['wire type', 'requiredness', 'oneof membership', 'new required field', 'reserved', 'enum number']) {
    assert.ok(result.messages.some((message) => message.includes(text)), text);
  }
  assert.equal(provider.checkCompatibility(writer, writer).isCompatible, true);
  assert.equal(provider.checkCompatibility(writer, { ...reader, schemaType: 'AVRO' }).isCompatible, false);
});

test('Protobuf schema tags are edited in place without losing other options', () => {
  const source = proto(`package p;
    message Order {
      string id = 1 [deprecated = true];
      message Item { string sku = 1; }
    }`);
  const tagged = provider.updateSchemaTags(source, [
    { schemaEntity: entity('p.Order', 'sr_record'), tags: ['root'] },
    { schemaEntity: entity('p.Order.id'), tags: ['private', 'private'] },
    { schemaEntity: entity('p.Order.Item.sku'), tags: ['stock'] },
  ], []);
  assert.match(tagged, /import "confluent\/meta.proto"/u);
  assert.match(tagged, /deprecated = true/u);
  const parsed = provider.parse(tagged);
  assert.equal(parsed.schemaTags.length, 3);
  const cleaned = provider.updateSchemaTags(tagged,
    [{ schemaEntity: entity('p.Order.id'), tags: ['public'] }],
    [{ schemaEntity: entity('p.Order.id'), tags: ['private'] },
      { schemaEntity: entity('p.Order', 'sr_record'), tags: ['root'] }]);
  assert.deepEqual(provider.parse(cleaned).schemaTags.find(({ schemaEntity }) =>
    schemaEntity.entityPath === 'p.Order.id').tags, ['public']);
  const missing = [{ schemaEntity: entity('p.Order.missing'), tags: ['x'] }];
  assert.equal(provider.updateSchemaTags(source, missing, [], { ignoreMissing: true }), source);
  assert.throws(() => provider.updateSchemaTags(source, [], missing), SchemaRegistryError);
  assert.throws(() => provider.updateSchemaTags(source, [{ schemaEntity: entity(''), tags: ['x'] }], []), SchemaRegistryError);
});

test('Protobuf imports, locations and format options preserve their context', () => {
  const reference = { name: 'common.proto', subject: 'common', version: 1, schemaType: 'PROTOBUF',
    schema: proto('package common; message Item { string sku = 1; }'), references: [] };
  const parsed = provider.parse(proto(`package shop; import "common.proto";
    message Order { map<string, common.Item> items = 1; repeated common.Item history = 2;
      oneof status { string reason = 3; int32 code = 4; } }`), true, [reference]);
  const location = provider.locationTree(parsed);
  assert.deepEqual(location.children.map(({ kind }) => kind), ['MAP<SCALAR, STRUCT>', 'ARRAY<STRUCT>', 'UNION']);
  assert.equal(location.children[0].children[1].typeUse.name, 'common.Item');
  assert.match(provider.formatSchema(parsed, 'ignore_extensions'), /message Order/u);
  assert.match(provider.formatSchema(parsed, 'serialized'), /^[A-Za-z0-9+/]+=*$/u);
  assert.match(provider.formatSchema(parsed, 'canonical'), /\.common\.Item/u);
  const wrapper = provider.parse(proto('import public "common.proto";'), false, [reference]);
  assert.equal(provider.toLogicalSchema(wrapper).root.name, 'common.Item');
  assert.throws(() => provider.parse('message {'), SchemaRegistryError);
  assert.throws(() => provider.parse(proto('import "missing.proto"; message A { Missing item = 1; }')), SchemaRegistryError);
  assert.equal(upgradeLegacyProtobufSchema('not json'), undefined);
  assert.equal(upgradeLegacyProtobufSchema('{}'), undefined);
});

test('tag edits preserve quoted punctuation and multiple field options', () => {
  const source = proto(`message Order {
    optional string id = 1 [default = "a;b,c", deprecated = true];
  }`, 'proto2');
  const tag = { schemaEntity: entity('Order.id'), tags: ['a;b,c'] };
  const tagged = provider.updateSchemaTags(source, [tag], []);
  const replaced = provider.updateSchemaTags(tagged,
    [{ schemaEntity: entity('Order.id'), tags: ['new'] }], [tag]);
  const parsed = provider.parse(replaced);
  assert.match(replaced, /default = "a;b,c"/u);
  assert.match(replaced, /deprecated = true/u);
  assert.deepEqual(parsed.schemaTags[0].tags, ['new']);
});

test('Protobuf resolves transitive imports once and reports conflicting references', () => {
  const reference = (name, schema, references = [], schemaType = 'PROTOBUF') => ({
    name, subject: name, version: 1, schemaType, schema, references,
  });
  const base = reference('base.proto', proto('package base; message Id { string value = 1; } enum State { UNKNOWN = 0; READY = 1; }'));
  const common = reference('common.proto', proto('package common; import "base.proto"; ' +
    'message Item { base.Id id = 1; base.State state = 2; }'), [base]);
  const source = proto('import "common.proto"; message Order { common.Item item = 1; }');
  const parsed = provider.parse(source, false, [common, base, reference('other.json', '{}', [], 'JSON')]);
  const logical = provider.toLogicalSchema(parsed);
  assert.equal(logical.root.fields[0].schema.ref, 'common.Item');
  const item = logical.namedTypes['common.Item'];
  assert.equal(item.fields[0].schema.ref, 'base.Id');
  assert.equal(item.fields[1].schema.ref, 'base.State');
  assert.equal(logical.namedTypes['base.Id'].type, 'STRUCT');
  assert.equal(logical.namedTypes['base.State'].type, 'ENUM');
  assert.throws(() => provider.parse(source, false, [common, {
    ...base, schema: proto('package base; message Id { int64 value = 1; }'),
  }]), /Conflicting Protocol Buffers references named 'base.proto'/u);
  assert.throws(() => provider.parse(source, false, [reference('common.proto', 'message {')]),
    /Invalid Protocol Buffers reference 'common.proto'/u);
  assert.throws(() => provider.parse(source, false, [reference('schema.proto', proto('message Other {}'))]),
    /reference conflicts with 'schema.proto'/u);
});
