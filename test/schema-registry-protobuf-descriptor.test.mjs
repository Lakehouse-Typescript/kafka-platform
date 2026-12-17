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
