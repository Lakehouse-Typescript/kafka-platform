import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const compile = (ddl, format) => logicalDdlToNative(ddl, format, 'events');

test('Protobuf DDL emits anonymous roots as messages', () => {
  const provider = new ProtobufSchemaProvider();
  for (const [ddl, fields] of [
    ['TYPE ROW (id BIGINT NOT NULL, label STRING);', [['id', 'BIGINT', false], ['label', 'VARCHAR', true]]],
    ['TYPE INT NOT NULL;', [['value', 'INT', false]]],
    ['TYPE ARRAY<STRING NOT NULL> NOT NULL;', [['value', 'ARRAY', false]]],
    ['TYPE MAP<STRING NOT NULL, INT NOT NULL> NOT NULL;', [['value', 'MAP', false]]],
  ]) {
    const native = compile(ddl, 'PROTOBUF');
    const root = provider.toLogicalSchema(provider.parse(native)).root;
    assert.equal(root.name, 'events');
    assert.deepEqual(root.fields.map(({ name, schema }) => [name, schema.type, schema.nullable]), fields);
  }
});

test('DDL preserves collection defaults as values in Avro and JSON', () => {
  const ddl = `TYPE ROW (
    items ARRAY<INT> DEFAULT '[1,2]',
    attributes MAP<STRING, INT> DEFAULT '{"priority":3}',
    flags MULTISET<STRING> DEFAULT '{"new":2}',
    malformed ARRAY<INT> DEFAULT 'unfinished',
    text STRING DEFAULT '[1,2]'
  );`;
  const avro = JSON.parse(compile(ddl, 'AVRO'));
  assert.deepEqual(avro.fields.map((field) => field.default), [
    [1, 2], { priority: 3 }, { new: 2 }, 'unfinished', '[1,2]',
  ]);
  const json = JSON.parse(compile(ddl, 'JSON'));
  assert.deepEqual(Object.values(json.properties).map((property) => property.default), [
    [1, 2], { priority: 3 }, { new: 2 }, 'unfinished', '[1,2]',
  ]);
});

test('DDL character and temporal spellings retain their format-specific types', () => {
  const ddl = `TYPE ROW (
    text VARCHAR, fixed CHARACTER, bytes BINARY, variable VARBINARY,
    longtext CHARACTER VARYING, blob BINARY VARYING,
    fraction TIME(6), local TIMESTAMP WITHOUT TIME ZONE, instant TIMESTAMP_LTZ(3),
    single REAL, double_value DOUBLE PRECISION
  );`;
  const avro = JSON.parse(compile(ddl, 'AVRO'));
  const types = Object.fromEntries(avro.fields.map(({ name, type }) => [name, type[1]]));
  assert.equal(types.text, 'string');
  assert.equal(types.fixed, 'string');
  assert.equal(types.bytes, 'bytes');
  assert.equal(types.variable, 'bytes');
  assert.equal(types.longtext, 'string');
  assert.equal(types.blob, 'bytes');
  assert.deepEqual(types.fraction, { type: 'long', logicalType: 'time-micros' });
  assert.deepEqual(types.local, { type: 'long', logicalType: 'local-timestamp-micros' });
  assert.deepEqual(types.instant, { type: 'long', logicalType: 'timestamp-micros' });
  assert.equal(types.single, 'float');
  assert.equal(types.double_value, 'double');
  const json = JSON.parse(compile(ddl, 'JSON'));
  assert.equal(json.properties.fixed.anyOf[0].maxLength, 1);
  assert.equal(json.properties.fraction.anyOf[0]['confluent:precision'], 6);
  assert.equal(json.properties.instant.anyOf[0]['confluent:logicalType'], 'timestamp_ltz');
});

test('Protobuf enums preserve explicit numbers, aliases and metadata', () => {
  const ddl = `ENUM Status (
    'NONE' WITH ('protobuf.enum.number' = '0'),
    'OPEN' COMMENT 'open' WITH ('protobuf.enum.number' = '4', 'owner' = 'ops'),
    'ALSO_OPEN' WITH ('protobuf.enum.number' = '4')
  ) COMMENT 'status' TAGS ('state') WITH ('owner' = 'ops'); TYPE Status;`;
  const proto = compile(ddl, 'PROTOBUF');
  assert.match(proto, /option allow_alias = true/u);
  assert.match(proto, /Status_NONE = 0/u);
  assert.match(proto, /Status_OPEN = 4/u);
  assert.match(proto, /Status_ALSO_OPEN = 4/u);
  assert.match(proto, /enum_value_meta.*doc: "open"/u);
  assert.match(proto, /enum_meta\)\.tags = "state"/u);
  for (const [invalid, message] of [
    ["ENUM E ('A' WITH ('protobuf.enum.number' = '1')); TYPE E;", /first value/u],
    ["ENUM E ('A', 'B' WITH ('protobuf.enum.number' = '2147483648')); TYPE E;", /Invalid Protocol Buffers enum number/u],
    ["ENUM E ('a-b', 'a_b'); TYPE E;", /duplicate Protocol Buffers symbol/u],
  ]) {
    assert.throws(() => compile(invalid, 'PROTOBUF'), message);
  }
  assert.throws(() => compile("ENUM E ('not-valid'); TYPE E;", 'AVRO'), /Avro cannot represent/u);
});

test('DDL resolves aliases and nested declarations in their namespace', () => {
  const ddl = `NAMESPACE shop;
    STRUCT Parent ();
    STRUCT Parent.Child (id BIGINT NOT NULL);
    USING TYPE ChildAlias FOR TYPE Parent.Child;
    STRUCT Order (child ChildAlias NOT NULL, full shop.Parent.Child);
    TYPE Order;`;
  const json = JSON.parse(compile(ddl, 'JSON'));
  assert.equal(json.$ref, '#/$defs/shop.Order');
  assert.equal(json.$defs['shop.Order'].properties.child.$ref, '#/$defs/shop.Parent.Child');
  assert.equal(json.$defs['shop.Order'].properties.full.anyOf[0].$ref, '#/$defs/shop.Parent.Child');
  const avro = JSON.parse(compile(ddl, 'AVRO'));
  assert.equal(avro.fields[0].type.namespace, 'shop.Parent');
  assert.equal(avro.fields[1].type[1], 'shop.Parent.Child');
  assert.match(compile(ddl, 'PROTOBUF'), /Child child = 1/u);
  for (const format of ['AVRO', 'JSON', 'PROTOBUF']) {
    assert.throws(() => compile('STRUCT A (id INT); USING TYPE A FOR TYPE B; TYPE A;', format), /conflicts/u);
    assert.throws(() => compile('USING TYPE A FOR TYPE A; TYPE A;', format), /alias chains/u);
  }
});
