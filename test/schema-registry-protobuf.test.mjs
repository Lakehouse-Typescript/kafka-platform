import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

test('Protobuf logical schemas preserve scalar, collection and oneof fields', () => {
  const provider = new ProtobufSchemaProvider();
  const parsed = provider.parse(`syntax = "proto3";
    package orders;
    message Order {
      string id = 1;
      repeated int32 quantities = 2;
      map<string, int64> totals = 3;
      oneof payment { string card = 4; int64 cash = 5; }
    }`);
  const { root } = provider.toLogicalSchema(parsed);
  assert.equal(root.type, 'STRUCT');
  assert.deepEqual(root.fields.map(({ name, schema }) => [name, schema.type]), [
    ['id', 'VARCHAR'], ['quantities', 'ARRAY'], ['totals', 'MAP'], ['payment', 'UNION'],
  ]);
  assert.deepEqual(root.fields[3].schema.branches.map(({ fieldNumber }) => fieldNumber), [4, 5]);
});

test('Protobuf serialization matches protoc for maps, oneofs and optional fields', () => {
  const provider = new ProtobufSchemaProvider();
  const parsed = provider.parse(`syntax = "proto3";
    package orders;
    option java_package = "example.orders";
    message Order {
      string id = 1;
      repeated int32 counts = 2;
      map<string, int64> totals = 3;
      oneof payment { string card = 4; int64 cash = 5; }
      optional string note_text = 6;
      message Item { string sku = 1; }
      enum Status { UNKNOWN = 0; OPEN = 1; }
      reserved 8 to 10;
    }
    service Orders { rpc Get (Order) returns (Order); }`);
  const bytes = Buffer.from(provider.formatSchema(parsed, 'serialized'), 'base64');
  // protoc 35.1, with the descriptor file name set to "default".
  assert.equal(createHash('sha256').update(bytes).digest('hex'),
    'fec85d414d843af97861ce2d88ad4c36640195ef96480dbc9242ba84f14e5266');
});

test('Protobuf serialization matches protoc for proto2 defaults, groups and extensions', () => {
  const provider = new ProtobufSchemaProvider();
  const parsed = provider.parse(`syntax = "proto2";
    package orders;
    message Envelope {
      optional string first_name = 1 [default = "hi", deprecated = true];
      required int32 count = 2;
      repeated string things = 3;
      optional Status status = 4 [default = OPEN];
      enum Status { UNKNOWN = 0; OPEN = 1; reserved 2 to 4; }
      extensions 100 to 199;
      optional group Details = 5 { optional string name = 6; }
    }
    extend Envelope { optional string label = 101; }`);
  const bytes = Buffer.from(provider.formatSchema(parsed, 'serialized'), 'base64');
  // protoc 35.1, with the descriptor file name set to "default".
  assert.equal(createHash('sha256').update(bytes).digest('hex'),
    'b3067339beab073ebda04f4e417db164707c2eb0441a8a2f923063b0eb99ed21');
});

test('Protobuf serialization preserves escaped bytes in defaults', () => {
  const provider = new ProtobufSchemaProvider();
  const parsed = provider.parse(String.raw`syntax = "proto2";
    message Defaults {
      optional bytes raw = 1 [default = "\001\377A\n"];
      optional int64 big = 2 [default = 0xFF];
      optional double ratio = 3 [default = 1.2e3];
      optional bool flag = 4 [default = true];
      optional string text = 5 [default = "hé"];
    }`);
  const bytes = Buffer.from(provider.formatSchema(parsed, 'serialized'), 'base64');
  // protoc 35.1, with the descriptor file name set to "default".
  assert.equal(createHash('sha256').update(bytes).digest('hex'),
    '28749987b45aecb380e5178a7203baa7a61e628d4ad81447ed3c378656f60889');
});
