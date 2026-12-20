import assert from 'node:assert/strict';
import test from 'node:test';
import { compileProtoFiles, includeWellKnownImports, parseProto } from 'buffers-protocol/compiler';
import { decodeMessage, getExtensionValue } from 'buffers-protocol/runtime';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const metaSource = `syntax = "proto2";
  package confluent;
  import "google/protobuf/descriptor.proto";
  message Meta {
    optional string doc = 1;
    map<string, string> params = 2;
    repeated string tags = 3;
    repeated Rule rules = 4;
  }
  message Rule {
    optional string name = 1;
    optional string doc = 2;
    optional string expr = 3;
    optional string sql = 4;
  }
  extend google.protobuf.FileOptions { optional Meta file_meta = 1088; }
  extend google.protobuf.MessageOptions { optional Meta message_meta = 1088; }
  extend google.protobuf.FieldOptions { optional Meta field_meta = 1088; }
  extend google.protobuf.EnumOptions { optional Meta enum_meta = 1088; }
  extend google.protobuf.EnumValueOptions { optional Meta enum_value_meta = 1088; }`;
const descriptorSchema = compileProtoFiles(includeWellKnownImports([parseProto(metaSource, 'confluent/meta.proto')]));
const provider = new ProtobufSchemaProvider();

function decode(source) {
  const parsed = provider.parse(source);
  return decodeMessage(descriptorSchema, 'google.protobuf.FileDescriptorProto',
    Buffer.from(provider.formatSchema(parsed, 'serialized'), 'base64'));
}

function metadata(options, name) {
  return getExtensionValue(descriptorSchema, options, descriptorSchema.extensions.get(`confluent.${name}`));
}

test('Protobuf descriptors preserve aggregate and dotted metadata options', () => {
  const descriptor = decode(`syntax = "proto3";
    import "confluent/meta.proto";
    option (confluent.file_meta).doc = "file";
    message Order {
      option (confluent.message_meta) = {
        doc: "order"
        tags: "first" tags: ["second", "third"]
        params: { key: "region" value: "eu" }
        rules: [{ name: "check" expr: "x" sql: "select x" }]
        rules: { name: "other" expr: "y" sql: "select y" }
      };
      option (confluent.message_meta).tags = "fourth";
      option (confluent.message_meta).params = { key: "owner" value: "orders" };
      string id = 1 [(confluent.field_meta).tags = "private", (confluent.field_meta).doc = "identifier"];
      enum State {
        option (confluent.enum_meta).tags = "state";
        UNKNOWN = 0 [(confluent.enum_value_meta).tags = "unknown"];
      }
    }`);
  assert.equal(metadata(descriptor.options, 'file_meta').doc, 'file');
  const order = descriptor.messageType[0];
  const meta = metadata(order.options, 'message_meta');
  assert.equal(meta.doc, 'order');
  assert.deepEqual(meta.tags, ['first', 'second', 'third', 'fourth']);
  assert.deepEqual({ ...meta.params }, { region: 'eu', owner: 'orders' });
  assert.deepEqual(meta.rules.map(({ name, expr, sql }) => ({ name, expr, sql })), [
    { name: 'check', expr: 'x', sql: 'select x' }, { name: 'other', expr: 'y', sql: 'select y' },
  ]);
  const field = metadata(order.field[0].options, 'field_meta');
  assert.equal(field.doc, 'identifier');
  assert.deepEqual(field.tags, ['private']);
  assert.deepEqual(metadata(order.enumType[0].options, 'enum_meta').tags, ['state']);
  assert.deepEqual(metadata(order.enumType[0].value[0].options, 'enum_value_meta').tags, ['unknown']);
});

test('Protobuf tag edits survive descriptor serialization', () => {
  const source = 'syntax = "proto3"; message Order { string id = 1; }';
  const tags = [
    { schemaEntity: { entityType: 'sr_record', entityPath: 'Order' }, tags: ['order'] },
    { schemaEntity: { entityType: 'sr_field', entityPath: 'Order.id' }, tags: ['private', 'key'] },
  ];
  const descriptor = decode(provider.updateSchemaTags(source, tags, []));
  const order = descriptor.messageType[0];
  assert.deepEqual(metadata(order.options, 'message_meta').tags, ['order']);
  assert.deepEqual(metadata(order.field[0].options, 'field_meta').tags, ['private', 'key']);
});

test('Protobuf metadata accepts named parameter aggregates', () => {
  const descriptor = decode(`syntax = "proto3";
    import "confluent/meta.proto";
    message Order {
      option (confluent.message_meta) = { params: { region: "eu" owner: "orders" } };
      string id = 1;
    }`);
  assert.deepEqual({ ...metadata(descriptor.messageType[0].options, 'message_meta').params }, {
    region: 'eu', owner: 'orders',
  });
});

test('Protobuf descriptors retain nested standard options and repeated values', () => {
  const descriptor = decode(`syntax = "proto2";
    option java_package = "example";
    message Order {
      optional int32 count = 1 [
        edition_defaults = { edition: EDITION_2023 value: "7" ignored: "extra" },
        edition_defaults = { edition: EDITION_2024 value: "8" },
        feature_support = { edition_introduced: EDITION_2023 edition_removed: EDITION_2024 },
        targets = [TARGET_TYPE_FIELD, TARGET_TYPE_MESSAGE]
      ];
    }`);
  const options = descriptor.messageType[0].field[0].options;
  assert.equal(descriptor.options.javaPackage, 'example');
  assert.deepEqual(options.editionDefaults.map(({ edition, value }) => [edition, value]), [[1000, '7'], [1001, '8']]);
  assert.equal(options.featureSupport.editionIntroduced, 1000);
  assert.equal(options.featureSupport.editionRemoved, 1001);
  assert.deepEqual(options.targets, [4, 3]);

  const edition = decode(`edition = "2023";
    option features = { field_presence: EXPLICIT };
    message Order { int32 count = 1 [features = { field_presence: IMPLICIT }]; }`);
  assert.equal(edition.options.features.fieldPresence, 1);
  assert.equal(edition.messageType[0].field[0].options.features.fieldPresence, 2);
});

test('Protobuf descriptors retain service methods and top-level enum options', () => {
  const descriptor = decode(`syntax = "proto3";
    package shop;
    enum State {
      option deprecated = true;
      UNKNOWN = 0;
      OPEN = 1 [deprecated = true];
    }
    message Order { State state = 1; }
    service Orders {
      option deprecated = true;
      rpc Get (Order) returns (Order) { option deprecated = true; }
      rpc Watch (stream Order) returns (stream Order);
    }`);
  assert.equal(descriptor.enumType[0].name, 'State');
  assert.equal(descriptor.enumType[0].options.deprecated, true);
  assert.equal(descriptor.enumType[0].value[1].options.deprecated, true);
  const service = descriptor.service[0];
  assert.equal(service.options.deprecated, true);
  assert.equal(service.method[0].inputType, '.shop.Order');
  assert.equal(service.method[0].options.deprecated, true);
  assert.equal(service.method[1].clientStreaming, true);
  assert.equal(service.method[1].serverStreaming, true);
});

test('Protobuf descriptors retain edition oneof options and escaped byte defaults', () => {
  const edition = decode(`edition = "2023";
    message Choice {
      oneof value {
        option features = { field_presence: EXPLICIT };
        string text = 1;
        int64 number = 2;
      }
    }`);
  const choice = edition.messageType[0];
  assert.equal(choice.oneofDecl[0].options.features.fieldPresence, 1);
  assert.deepEqual(choice.field.map(({ oneofIndex }) => oneofIndex), [0, 0]);

  const defaults = decode(String.raw`syntax = "proto2";
    message Defaults {
      optional bytes raw = 1 [default = "\t\n\r\042\047\134\000\177\377"];
    }`);
  assert.equal(defaults.messageType[0].field[0].defaultValue, String.raw`\t\n\r\"\'\\\000\177\377`);
});
