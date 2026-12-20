import assert from 'node:assert/strict';
import test from 'node:test';
import { parseProto } from 'buffers-protocol/compiler';
import { SchemaRegistryError } from '../dist/schema-registry/domain/errors.js';
import { ProtobufSchemaProvider, upgradeLegacyProtobufSchema } from '../dist/schema-registry/schema/protobuf.js';

const provider = new ProtobufSchemaProvider();
const proto = (body, syntax = 'proto3') => `syntax = "${syntax}"; ${body}`;
const entity = (entityPath, entityType = 'sr_field') => ({ entityPath, entityType });

test('Protobuf tags add their import to files without a syntax declaration', () => {
  const source = 'package shop; message Order { optional string id = 1; }';
  const tagged = provider.updateSchemaTags(source, [{ schemaEntity: entity('shop.Order.id'), tags: ['key'] }], []);
  assert.match(tagged, /^import "confluent\/meta\.proto";/u);
  const parsed = provider.parse(tagged);
  assert.deepEqual(parsed.schemaTags.find(({ schemaEntity }) => schemaEntity.entityPath === 'shop.Order.id')?.tags, ['key']);
  assert.equal((provider.updateSchemaTags(tagged, [{ schemaEntity: entity('shop.Order.id'), tags: ['key'] }], [])
    .match(/import "confluent\/meta\.proto"/gu) ?? []).length, 1);
});

test('Protobuf logical fields retain native and Connect defaults', () => {
  const parsed = provider.parse(proto(`
    import "confluent/meta.proto";
    message Event {
      optional float ratio = 1 [default = 1.5];
      optional bool active = 2 [default = true];
      optional Status status = 3 [default = OPEN];
      optional int32 count = 4 [(confluent.field_meta) = { params: { key: "connect.default" value: "42" } }];
      optional string label = 5 [(confluent.field_meta) = { params: { key: "connect.default" value: "plain text" } }];
      enum Status { UNKNOWN = 0; OPEN = 1; }
    }`, 'proto2'));
  const fields = provider.toLogicalSchema(parsed).root.fields;
  assert.deepEqual(fields.map(({ schema, hasDefault, defaultValue }) => [schema.type, hasDefault, defaultValue]), [
    ['FLOAT', true, 1.5], ['BOOLEAN', true, true], ['NAMED_TYPE_REF', true, { identifier: 'OPEN' }],
    ['INT', true, 42], ['VARCHAR', true, 'plain text'],
  ]);
  assert.deepEqual(fields[3].params, { 'connect.default': '42' });
});

test('Protobuf normalization orders declarations and can remove extension options', () => {
  const source = `syntax = "proto2"; package shop;
    import "google/protobuf/descriptor.proto";
    message Order {
      reserved 300 to max, 8, 20 to 23;
      optional string later = 5 [(shop.label) = "order", deprecated = true];
      optional int32 first = 1;
      extensions 100 to 199;
      enum State { option allow_alias = true; OPEN = 2; UNKNOWN = 0; OTHER = 2; reserved 7; }
    }
    extend Order { optional string external = 102; optional int32 earlier = 101; }
    extend google.protobuf.FieldOptions { optional string label = 50001; }`;
  const parsed = provider.parse(source, true);
  assert.match(parsed.canonical, /reserved 8, 20 to 23, 300 to 536870911/u);
  assert.match(parsed.canonical, /first = 1;\s+optional string later = 5/u);
  assert.match(parsed.canonical, /extend \.shop\.Order \{\s+optional int32 earlier = 101;/u);
  assert.equal(provider.parse(parsed.canonical, true).canonical, parsed.canonical);
  const stripped = provider.formatSchema(parsed, 'ignore_extensions');
  assert.match(stripped, /deprecated = true/u);
  assert.doesNotMatch(stripped, /shop\.label|extensions 100|extend \.shop\.Order/u);
  assert.equal(provider.toLogicalSchema(provider.parse(stripped)).root.fields[0].name, 'later');
});

test('Protobuf preserves nested extension declarations when normalizing', () => {
  const provider = new ProtobufSchemaProvider();
  const parsed = provider.parse(`syntax = "proto2"; package shop;
    message Container {
      message Inner { extensions 200 to 299; }
      extend Inner { optional string label = 201; }
      optional Inner inner = 1;
    }`, true);
  assert.match(parsed.canonical, /extend \.shop\.Container\.Inner \{\s+optional string label = 201;/u);
  assert.equal(provider.parse(parsed.canonical, true).canonical, parsed.canonical);
  const stripped = provider.formatSchema(parsed, 'ignore_extensions');
  assert.doesNotMatch(stripped, /extend |extensions /u);
  assert.doesNotThrow(() => provider.parse(stripped));
});

test('Protobuf tag updates report invalid source when edits are requested', () => {
  const addition = { schemaEntity: entity('Order.id'), tags: ['private'] };
  assert.equal(provider.updateSchemaTags('message {', [], []), 'message {');
  assert.throws(() => provider.updateSchemaTags('message {', [addition], []),
    /Invalid Protocol Buffers schema/u);
});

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

test('Protobuf field metadata preserves Connect and Flink logical types', () => {
  const parsed = provider.parse(proto(`
    import "confluent/meta.proto";
    message Order {
      int32 tiny = 1 [(confluent.field_meta) = { params: { key: "connect.type" value: "int8" } }];
      int32 small = 2 [(confluent.field_meta) = { params: { key: "connect.type" value: "int16" } }];
      string fixed = 3 [(confluent.field_meta) = { params: { key: "flink.minLength" value: "4" }
        params: { key: "flink.maxLength" value: "4" } }];
      bytes raw = 4 [(confluent.field_meta) = { params: { key: "flink.minLength" value: "8" }
        params: { key: "flink.maxLength" value: "8" } }];
      string varying = 5 [(confluent.field_meta) = { params: { key: "flink.maxLength" value: "20" } }];
      bytes varying_raw = 6 [(confluent.field_meta) = { params: { key: "flink.maxLength" value: "30" } }];
    }`));
  const fields = provider.toLogicalSchema(parsed).root.fields;
  assert.deepEqual(fields.map(({ schema }) => [schema.type, schema.length]), [
    ['TINYINT', undefined], ['SMALLINT', undefined], ['CHAR', 4], ['BINARY', 8], ['VARCHAR', 20], ['VARBINARY', 30],
  ]);
});

test('Protobuf compatibility reports renumbered fields and reused reserved names', () => {
  const writer = provider.parse(proto('message Order { string id = 1; reserved 7; reserved "retired"; }'));
  const reader = provider.parse(proto('message Order { string id = 2; string reused = 7; string retired = 8; }'));
  const result = provider.checkCompatibility(writer, reader);
  assert.equal(result.isCompatible, false);
  assert.ok(result.messages.some((message) => message.includes("field 'id' changes its field number")));
  assert.equal(result.messages.filter((message) => message.includes('reserved')).length, 2);
});

test('Protobuf upgrades stored syntax trees and preserves their schema', () => {
  for (const source of [
    'syntax = "proto2"; package orders; message Order { optional string id = 1; }',
    'syntax = "proto3"; package orders; message Order { string id = 1; }',
    'edition = "2023"; package orders; message Order { string id = 1; }',
  ]) {
    const stored = JSON.stringify(parseProto(source, 'schema.proto'));
    const upgraded = upgradeLegacyProtobufSchema(stored);
    assert.equal(typeof upgraded, 'string');
    assert.deepEqual(provider.toLogicalSchema(provider.parse(upgraded)), provider.toLogicalSchema(provider.parse(source)));
  }
  for (const stored of ['null', '[]', '{"sourceName":"schema.proto","syntax":"other"}']) {
    assert.equal(upgradeLegacyProtobufSchema(stored), undefined);
  }
});

test('Protobuf tag imports follow existing imports and preserve recursive locations', () => {
  const source = `syntax = "proto3";\nimport "google/protobuf/timestamp.proto";\n` +
    'message Order { string id = 1; }';
  const tag = { schemaEntity: entity('Order.id'), tags: ['private'] };
  const tagged = provider.updateSchemaTags(source, [tag], []);
  assert.match(tagged, /timestamp\.proto";\nimport "confluent\/meta\.proto";/u);
  assert.equal((provider.updateSchemaTags(tagged, [tag], []).match(/import "confluent\/meta\.proto"/gu) ?? []).length, 1);
  const recursive = provider.parse(proto('message Node { Node child = 1; }'));
  assert.throws(() => provider.locationTree(recursive), /Recursive schema/u);
  const multiple = provider.parse(proto('message First { string id = 1; } message Second { int32 id = 1; }'));
  assert.deepEqual(provider.locationTree(multiple).children.map(({ name, role }) => [name, role]),
    [['First', 'NAMED_TYPE'], ['Second', 'NAMED_TYPE']]);
});
