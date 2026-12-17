import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const provider = new ProtobufSchemaProvider();

test('nullable Protobuf collections round trip through logical wrappers', () => {
  const ddl = `STRUCT Event (items ARRAY<STRING>, labels MAP<STRING, INT>, tags MULTISET<STRING>,
    choice UNION<a STRING, b INT>, note STRING); TYPE Event;`;
  const native = logicalDdlToNative(ddl, 'PROTOBUF', 'events');
  const logical = provider.toLogicalSchema(provider.parse(native));
  const fields = Object.fromEntries(logical.root.fields.map(({ name, schema }) => [name, schema]));
  assert.deepEqual([fields.items.type, fields.labels.type, fields.tags.type, fields.choice.type],
    ['ARRAY', 'MAP', 'MULTISET', 'UNION']);
  assert.equal(fields.items.nullable, true);
  assert.equal(fields.items.element.type, 'VARCHAR');
  assert.equal(fields.labels.key.type, 'VARCHAR');
  assert.equal(fields.labels.value.type, 'INT');
  assert.equal(fields.tags.element.type, 'VARCHAR');
  assert.deepEqual(fields.choice.branches.map(({ name }) => name), ['a', 'b']);
});

test('Protobuf wrapper metadata preserves union and scalar payloads', () => {
  const parsed = provider.parse(`syntax = "proto3"; import "confluent/meta.proto";
    message Root {
      message Choice { oneof value { string text = 1; int32 number = 2; } }
      message Scalar { string value = 1; }
      message Empty { string other = 1; }
      optional Choice choice = 1 [(confluent.field_meta) = { params: { key: "flink.wrapped" value: "true" } }];
      optional Scalar scalar = 2 [(confluent.field_meta) = { params: { key: "flink.wrapped" value: "true" } }];
      optional Empty empty = 3 [(confluent.field_meta) = { params: { key: "flink.wrapped" value: "true" } }];
    }`);
  const fields = provider.toLogicalSchema(parsed).root.fields;
  assert.equal(fields[0].schema.type, 'UNION');
  assert.deepEqual(fields[0].schema.branches.map(({ name }) => name), ['text', 'number']);
  assert.deepEqual([fields[1].schema.type, fields[1].schema.nullable], ['VARCHAR', true]);
  assert.deepEqual([fields[2].schema.type, fields[2].schema.ref], ['NAMED_TYPE_REF', 'Root.Empty']);
});

test('Protobuf location trees retain groups and detect recursive messages', () => {
  const grouped = provider.parse(`syntax = "proto2"; message Root {
    optional group Details = 1 { optional string name = 2; }
  }`);
  const group = provider.locationTree(grouped).children[0];
  assert.equal(group.kind, 'STRUCT');
  assert.equal(group.children[0].name, 'name');
  const recursive = provider.parse('syntax = "proto3"; message Node { Node next = 1; }');
  assert.throws(() => provider.locationTree(recursive), /Recursive schema/u);
  const multiple = provider.parse('syntax = "proto3"; message A {} message B {}');
  assert.deepEqual(provider.locationTree(multiple).children.map(({ name }) => name), ['A', 'B']);
});
