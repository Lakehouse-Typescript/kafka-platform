import assert from 'node:assert/strict';
import test from 'node:test';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const provider = new ProtobufSchemaProvider();
const reference = {
  name: 'common.proto', subject: 'common', version: 1, schemaType: 'PROTOBUF', references: [],
  schema: `syntax = "proto3"; package common;
    message Key { string id = 1; }
    message Item { Key key = 1; }
    message Unused { string value = 1; }`,
};

test('Protobuf logical output includes declared and referenced types without internal imports', () => {
  const parsed = provider.parse(`syntax = "proto3"; package shop;
    import "common.proto";
    import "confluent/meta.proto";
    import "google/protobuf/wrappers.proto";
    message Order {
      option (confluent.message_meta) = { tags: "order" };
      message Local { string note = 1; }
      enum Status { UNKNOWN = 0; READY = 1; }
      common.Item item = 1;
      google.protobuf.StringValue title = 2;
    }`, false, [reference]);
  const logical = provider.toLogicalSchema(parsed);
  assert.deepEqual(Object.keys(logical.namedTypes).sort(), [
    'common.Item', 'common.Key', 'shop.Order', 'shop.Order.Local', 'shop.Order.Status',
  ]);
  assert.equal(logical.root.fields[0].schema.ref, 'common.Item');
  assert.equal(logical.root.fields[1].schema.type, 'VARCHAR');
  const ddl = provider.formatSchema(parsed, 'LOGICAL');
  assert.match(ddl, /STRUCT `common`.`Item`/u);
  assert.doesNotMatch(ddl, /google\.protobuf|`google`\.`protobuf`|`common`\.`Unused`|`confluent`/u);
});

test('Protobuf public-import wrappers retain the referenced root and its dependencies', () => {
  const parsed = provider.parse('syntax = "proto3"; import public "common.proto";', false, [reference]);
  const logical = provider.toLogicalSchema(parsed);
  assert.deepEqual(Object.keys(logical.namedTypes).sort(), ['common.Item', 'common.Key', 'common.Unused']);
  assert.equal(logical.root.fields.length, 3);
});

test('Protobuf logical conversion reports ambiguous public imports and missing message roots', () => {
  const other = { ...reference, name: 'other.proto', subject: 'other', schema: 'syntax = "proto3"; message Other {}' };
  const ambiguous = provider.parse('syntax = "proto3"; import public "common.proto"; import public "other.proto";',
    false, [reference, other]);
  assert.throws(() => provider.toLogicalSchema(ambiguous), /exactly one public import/u);
  const wrapper = { ...reference, name: 'wrapper.proto', subject: 'wrapper',
    schema: 'syntax = "proto3"; import public "common.proto";', references: [reference] };
  const nested = provider.parse('syntax = "proto3"; import public "wrapper.proto";', false, [wrapper]);
  assert.throws(() => provider.toLogicalSchema(nested), /re-exports another file/u);
  const enumOnly = provider.parse('syntax = "proto3"; enum State { UNKNOWN = 0; }');
  assert.deepEqual(provider.locationTree(enumOnly), { name: null, kind: 'STRUCT', children: [] });
  assert.throws(() => provider.toLogicalSchema(enumOnly), /no top-level messages/u);
});

test('Protobuf logical references are followed through collections, unions and cycles', () => {
  const types = {
    ...reference,
    schema: `syntax = "proto3"; package common;
      enum State { UNKNOWN = 0; READY = 1; }
      message Item { State state = 1; repeated Item related = 2; }
      message Unused { string value = 1; }`,
  };
  const parsed = provider.parse(`syntax = "proto3"; import "common.proto";
    message Order {
      repeated common.Item items = 1;
      map<string, common.State> states = 2;
      oneof choice { common.Item item = 3; common.State state = 4; }
    }`, false, [types]);
  const logical = provider.toLogicalSchema(parsed);
  assert.deepEqual(Object.keys(logical.namedTypes).sort(), ['Order', 'common.Item', 'common.State']);
  assert.equal(logical.namedTypes['common.Item'].fields[1].schema.element.ref, 'common.Item');
  assert.equal(logical.root.fields[2].schema.branches[1].schema.ref, 'common.State');
});

test('Protobuf parsed schemas retain resolved references and their versions', () => {
  const references = [reference];
  const parsed = provider.parse(`syntax = "proto3"; import "common.proto";
    message Order { common.Item item = 1; }`, false, references);
  assert.deepEqual(parsed.resolvedReferences, references);
  const logical = provider.toLogicalSchema(parsed);
  assert.deepEqual(Object.keys(logical.namedTypes).sort(), ['Order', 'common.Item', 'common.Key']);
  assert.equal(logical.root.fields[0].schema.ref, 'common.Item');
});
