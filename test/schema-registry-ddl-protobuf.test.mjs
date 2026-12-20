import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const provider = new ProtobufSchemaProvider();
const compile = (ddl, references = []) => logicalDdlToNative(ddl, 'PROTOBUF', 'orders', references);

test('Protobuf DDL retains message checks, enum parameters and scalar roots', () => {
  const native = compile(`ENUM State ('OPEN', 'CLOSED') WITH ('owner' = 'ops');
    STRUCT Event (id BIGINT NOT NULL, state State NOT NULL,
      CONSTRAINT positive CHECK (id > 0) MESSAGE 'positive') WITH ('owner' = 'sales'); TYPE Event;`);
  const logical = provider.toLogicalSchema(provider.parse(native));
  assert.deepEqual(logical.namedTypes.State.params, { owner: 'ops' });
  assert.deepEqual(logical.root.params, { owner: 'sales' });
  assert.deepEqual(logical.root.rules.map(({ name, doc, sql }) => ({ name, doc, sql })),
    [{ name: 'positive', doc: 'positive', sql: 'id > 0' }]);
  const scalar = compile('TYPE VARIANT;');
  assert.match(scalar, /import "confluent\/type\/variant.proto"/u);
  assert.equal(provider.toLogicalSchema(provider.parse(scalar)).root.fields[0].schema.type, 'VARIANT');
});

test('Protobuf DDL preserves field checks without other field metadata', () => {
  const native = compile('STRUCT Order (quantity INT CHECK (quantity > 0)); TYPE Order;');
  assert.match(native, /\(confluent\.field_meta\) = \{ rules:/u);
  const field = provider.toLogicalSchema(provider.parse(native)).root.fields[0];
  assert.equal(field.name, 'quantity');
  assert.equal(field.rules[0].sql, 'quantity > 0');
});

test('Protobuf DDL preserves field numbers, metadata, logical scalars and collection wrappers', () => {
  const ddl = `NAMESPACE shop;
    ENUM State ('OPEN' COMMENT 'open' WITH ('protobuf.enum.number' = '0'),
      'CLOSED' WITH ('protobuf.enum.number' = '1')) COMMENT 'states' TAGS ('lookup');
    STRUCT Order (
      id BIGINT NOT NULL WITH ('protobuf.field.number' = '7'),
      title CHAR(8) NOT NULL COMMENT 'title' TAGS ('public') WITH ('owner' = 'sales', 'source' = 'ledger'),
      bytes BINARY(4) NOT NULL, data VARBINARY(12) NOT NULL,
      day DATE NOT NULL, clock TIME(3) NOT NULL, local TIMESTAMP(3) NOT NULL,
      instant TIMESTAMP_LTZ(6) NOT NULL, amount DECIMAL(9, 2) NOT NULL,
      small TINYINT NOT NULL, medium SMALLINT NOT NULL,
      tags ARRAY<STRING NOT NULL>, labels MAP<STRING NOT NULL, STRING NOT NULL>,
      flags MULTISET<STRING NOT NULL>, state State NOT NULL,
      detail ROW<code STRING NOT NULL> NOT NULL,
      payment UNION<card STRING NOT NULL, cash BIGINT NOT NULL> NOT NULL,
      quantity INT NOT NULL DEFAULT 1 CHECK (quantity > 0) MESSAGE 'positive' CHECK (quantity < 100)
    ) COMMENT 'orders' TAGS ('event') WITH ('owner' = 'sales', 'region' = 'eu'); TYPE Order;`;
  const native = compile(ddl);
  assert.match(native, /int64 id = 7/u);
  assert.match(native, /message tagsRepeatedWrapper/u);
  assert.match(native, /message labelsMapWrapper/u);
  assert.match(native, /message flagsMultisetWrapper/u);
  assert.match(native, /oneof payment/u);
  assert.match(native, /flink\.precision/u);
  assert.match(native, /connect\.default/u);
  assert.match(native, /confluent\/meta.proto/u);
  const logical = provider.toLogicalSchema(provider.parse(native));
  assert.equal(logical.root.params.owner, 'sales');
  assert.equal(logical.root.params.region, 'eu');
  const fields = new Map(logical.root.fields.map((field) => [field.name, field]));
  assert.equal(fields.get('title').params.owner, 'sales');
  assert.equal(fields.get('title').params.source, 'ledger');
  assert.equal(fields.get('title').params['flink.minLength'], '8');
  assert.equal(fields.get('quantity').rules.length, 2);
  assert.match(fields.get('quantity').rules[0].expr, /this > 0/u);
});

test('Protobuf DDL imports external types and supports public root imports', () => {
  const references = [{ name: 'common.proto', subject: 'common', version: 1, schemaType: 'PROTOBUF', references: [],
    schema: 'syntax = "proto3"; package common; message Item { string sku = 1; enum State { UNKNOWN = 0; } }' }];
  const native = compile('USING TYPE Item FOR TYPE common.Item; STRUCT Order (item Item NOT NULL); TYPE Order;', references);
  assert.match(native, /import "common.proto"/u);
  assert.match(native, /\.common\.Item item/u);
  const parsed = provider.parse(native, false, references);
  assert.equal(provider.toLogicalSchema(parsed).root.fields[0].schema.ref, 'common.Item');
  const root = compile('USING TYPE Item FOR TYPE common.Item; TYPE Item;', references);
  assert.match(root, /import public "common.proto"/u);
  assert.doesNotThrow(() => provider.parse(root, false, references));
});

test('Protobuf DDL validates field numbers, enum values and collection keys', () => {
  for (const [ddl, message] of [
    ["STRUCT R (a INT WITH ('protobuf.field.number' = '0')); TYPE R;", /Invalid Protocol Buffers field number/u],
    ["STRUCT R (a INT WITH ('protobuf.field.number' = '19000')); TYPE R;", /Invalid Protocol Buffers field number/u],
    ["STRUCT R (a INT WITH ('protobuf.field.number' = '2'), b INT WITH ('protobuf.field.number' = '2')); TYPE R;", /Duplicate Protocol Buffers field number/u],
    ['STRUCT R (values MAP<FLOAT, STRING>); TYPE R;', /map key/u],
    ['STRUCT R (values MULTISET<FLOAT>); TYPE R;', /multiset element/u],
    ["ENUM E ('A' WITH ('protobuf.enum.number' = '2')); TYPE E;", /first value/u],
    ["ENUM E ('A' WITH ('protobuf.enum.number' = '0'), 'B' WITH ('protobuf.enum.number' = '9999999999')); TYPE E;", /Invalid Protocol Buffers enum number/u],
    ["USING TYPE Remote FOR REF 'https://example.test/remote'; STRUCT R (item Remote); TYPE R;", /URI imports are supported only/u],
  ]) {assert.throws(() => compile(ddl), message, ddl);}
});

test('Protobuf restores nullable collection wrappers in logical schemas', () => {
  const native = compile('STRUCT Order (tags ARRAY<STRING NOT NULL>, labels MAP<STRING NOT NULL, STRING NOT NULL>, ' +
    'flags MULTISET<STRING NOT NULL>); TYPE Order;');
  const fields = provider.toLogicalSchema(provider.parse(native)).root.fields;
  assert.deepEqual(fields.map(({name, schema}) => [name, schema.type, schema.nullable]), [
    ['tags', 'ARRAY', true], ['labels', 'MAP', true], ['flags', 'MULTISET', true],
  ]);
  assert.equal(fields[0].schema.element.type, 'VARCHAR');
  assert.equal(fields[1].schema.key.type, 'VARCHAR');
  assert.equal(fields[1].schema.value.type, 'VARCHAR');
  assert.equal(fields[2].schema.element.type, 'VARCHAR');
});

test('Protobuf resolves nested names from the enclosing message scope', () => {
  const native = 'syntax = "proto3"; package shop; message Order { ' +
    'message Detail { message Item { string id = 1; } Item current = 1; } ' +
    'Detail detail = 1; map<string, Detail> history = 2; ' +
    'oneof choice { Detail.Item item = 3; string note = 4; } }';
  const logical = provider.toLogicalSchema(provider.parse(native));
  const [detail, history, choice] = logical.root.fields;
  assert.equal(detail.schema.ref, 'shop.Order.Detail');
  assert.equal(history.schema.value.ref, 'shop.Order.Detail');
  assert.equal(choice.schema.branches[0].schema.ref, 'shop.Order.Detail.Item');
  assert.equal(logical.namedTypes['shop.Order.Detail'].fields[0].schema.ref, 'shop.Order.Detail.Item');
});
