import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';
import { logicalSchemaToDdl } from '../dist/schema-registry/schema/logical.js';

const formats = [
  ['AVRO', new AvroSchemaProvider()], ['JSON', new JsonSchemaProvider()], ['PROTOBUF', new ProtobufSchemaProvider()],
];

test('named DDL types produce native schemas in each format', () => {
  const ddl = `-- Order events
    NAMESPACE shop;
    STRUCT Order (id BIGINT NOT NULL, status Status NOT NULL, items ARRAY<Item> NOT NULL,
      labels MAP<STRING, STRING> NOT NULL, paid BOOLEAN,
      created BIGINT, detail ROW<code STRING NOT NULL>);
    ENUM Status ('NEW', 'DONE');
    STRUCT Item (sku STRING NOT NULL, price DOUBLE NOT NULL);
    TYPE Order;`;
  for (const [format, provider] of formats) {
    const native = logicalDdlToNative(ddl, format, 'orders');
    const parsed = provider.parse(native);
    const logical = provider.toLogicalSchema(parsed, 'V2');
    assert.equal(logical.root.type, 'STRUCT', format);
    if (format === 'PROTOBUF') {
      assert.match(native, /message Order \{/u);
      assert.match(native, /repeated Item items = 3/u);
      assert.match(native, /message Item \{/u);
      assert.deepEqual(logical.root.fields.map(({ name }) => name), ['Order', 'Item']);
      assert.deepEqual(logical.namedTypes['shop.Order'].fields.map(({ name }) => name),
        ['id', 'status', 'items', 'labels', 'paid', 'created', 'detail']);
    } else {
      assert.deepEqual(logical.root.fields.map(({ name }) => name),
        ['id', 'status', 'items', 'labels', 'paid', 'created', 'detail'], format);
      const rendered = logicalSchemaToDdl(logical, format);
      assert.match(rendered, /STRUCT|ROW/u, format);
      assert.ok(logicalDdlToNative(rendered, format, 'orders'), format);
    }
  }
});

test('protobuf named messages keep their fields and recursive references', () => {
  const provider = new ProtobufSchemaProvider();
  const logical = provider.toLogicalSchema(provider.parse(`syntax = "proto3";
    package tree;
    message Node { string id = 1; Node next = 2; }`));
  const node = logical.namedTypes['tree.Node'];
  assert.equal(node.type, 'STRUCT');
  assert.deepEqual(node.fields.map(({ name, schema }) => [name, schema.type]),
    [['id', 'VARCHAR'], ['next', 'NAMED_TYPE_REF']]);
  assert.equal(node.fields[1].schema.ref, 'tree.Node');
});

test('a single protobuf message round trips through logical DDL', () => {
  const provider = new ProtobufSchemaProvider();
  const native = logicalDdlToNative('STRUCT Order (id BIGINT NOT NULL, active BOOLEAN NOT NULL); TYPE Order;',
    'PROTOBUF', 'orders');
  const logical = provider.toLogicalSchema(provider.parse(native));
  const rendered = logicalSchemaToDdl(logical, 'PROTOBUF');
  const restored = provider.toLogicalSchema(provider.parse(logicalDdlToNative(rendered, 'PROTOBUF', 'orders')));
  assert.deepEqual(restored.root.fields.map(({ name, schema }) => [name, schema.type]),
    [['id', 'BIGINT'], ['active', 'BOOLEAN']]);
});

test('DDL preserves metadata, defaults, checks and collection shapes in native schemas', () => {
  const ddl = `/* metadata */
    ENUM State ('OPEN' COMMENT 'open', 'CLOSED' WITH ('owner' = 'ops')) COMMENT 'states';
    STRUCT Event (
      \`event\`\`id\` INT NOT NULL DEFAULT -2 CHECK (\`event\`\`id\` < 0) MESSAGE 'negative',
      state State NOT NULL,
      flags MULTISET<STRING> NOT NULL,
      amounts MAP<INT, DECIMAL(9, 3)> NOT NULL,
      payment UNION<card STRING NOT NULL, cash BIGINT NOT NULL> NOT NULL,
      attributes ROW<name CHARACTER VARYING(20), raw BINARY VARYING(32)>,
      CONSTRAINT check_amount CHECK (amounts IS NOT NULL) MESSAGE 'required'
    ) COMMENT 'event' TAGS ('public') WITH ('owner' = 'sales'); TYPE Event;`;
  const avro = JSON.parse(logicalDdlToNative(ddl, 'AVRO', 'events'));
  assert.equal(avro.doc, 'event');
  assert.deepEqual(avro['confluent:tags'], ['public']);
  assert.equal(avro.fields[0].default, -2);
  assert.equal(avro.fields[0]['confluent:rules'][0].doc, 'negative');
  assert.equal(avro.fields[2].type.logicalType, 'confluent:multiset');
  assert.equal(avro.fields[3].type.type, 'array');
  assert.equal(avro.fields[4].type.length, 2);
  const json = JSON.parse(logicalDdlToNative(ddl, 'JSON', 'events'));
  assert.equal(json.$defs.Event.properties.flags.uniqueItems, true);
  assert.equal(json.$defs.Event.properties.amounts.additionalProperties.anyOf[0].scale, 3);
  assert.equal(json.$defs.State['confluent:enum'][0].doc, 'open');
  assert.equal(json.$defs.Event['confluent:rules'][0].name, 'check_amount');
});

test('DDL scalar spellings and inferred roots produce the expected native types', () => {
  const ddl = `TYPE ROW (flag BOOLEAN DEFAULT TRUE, qty INTEGER DEFAULT -2, price NUMERIC(9, 3) DEFAULT 1.25,
    name CHARACTER VARYING(20) DEFAULT 'O''Brien', raw BINARY VARYING(32), day DATE,
    at TIME(3), ts TIMESTAMP(3) WITHOUT TIME ZONE, utc TIMESTAMP(6) WITH LOCAL TIME ZONE,
    extra VARIANT, ratio DOUBLE PRECISION, more STRING ARRAY, groups INT MULTISET)`;
  const json = JSON.parse(logicalDdlToNative(ddl, 'JSON', '12-events'));
  const props = json.properties;
  assert.equal(json.title, 'Envelope12_events');
  assert.equal(props.flag.default, true);
  assert.equal(props.qty.default, -2);
  assert.equal(props.name.default, "O'Brien");
  assert.equal(props.raw.anyOf[0].contentEncoding, 'base64');
  assert.equal(props.at.anyOf[0].format, 'time');
  assert.equal(props.utc.anyOf[0]['confluent:logicalType'], 'timestamp_ltz');
  assert.equal(props.groups.anyOf[0].uniqueItems, true);
  assert.match(logicalDdlToNative('STRUCT A (id INT NOT NULL); STRUCT B (a A NOT NULL);', 'PROTOBUF', 'b'), /message A/u);
  assert.deepEqual(JSON.parse(logicalDdlToNative('TYPE DECIMAL(8, 2);', 'AVRO', 'amount')),
    { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 });
  const alias = JSON.parse(logicalDdlToNative(
    'USING TYPE Alias FOR TYPE Item; STRUCT Item (id INT); STRUCT Order (item Alias); TYPE Order;', 'AVRO', 'orders'));
  assert.equal(alias.fields[0].type[1].name, 'Item');
});

test('DDL reports malformed syntax and invalid declarations', () => {
  for (const ddl of [
    'NAMESPACE a; NAMESPACE b;', 'STRUCT A (x INT NOT);', 'TYPE STRING; TYPE INT;',
    "STRUCT A (x STRING DEFAULT 'oops);", 'STRUCT A (x STRING /* unfinished', 'TYPE `oops',
    'TYPE INT @', 'STRUCT A (x INT CHECK ())', 'STRUCT A (x INT CHECK (x > 0)',
    'TYPE TIMESTAMP WITH TIME ZONE', 'STRUCT A (x VARCHAR(99999999999999999999))',
  ]) {
    assert.equal(logicalDdlToNative(ddl, 'AVRO', 'subject'), undefined, ddl);
  }
  for (const [ddl, error] of [
    ['', /No type to register/u],
    ['STRUCT A (); STRUCT A ();', /Duplicate logical type/u],
    ['STRUCT A (); STRUCT A.B.C ();', /no immediate parent/u],
    ['STRUCT A (x B); STRUCT B (x A);', /dependency cycle/u],
    ["USING TYPE A FOR REF ' '; TYPE A;", /requires a URI/u],
    ['USING TYPE A FOR TYPE B; USING TYPE B FOR TYPE C; TYPE A;', /alias chains/u],
    ['USING TYPE A FOR TYPE B; TYPE STRING;', /not referenced/u],
    ['STRUCT A (); TYPE A.X;', /nested logical type/u],
  ]) {
    assert.throws(() => logicalDdlToNative(ddl, 'AVRO', 'subject'), error, ddl);
  }
  const imported = "USING TYPE Address FOR REF 'https://example.test/address.json'; STRUCT Person (address Address); TYPE Person;";
  assert.match(logicalDdlToNative(imported, 'JSON', 'people'), /https:\/\/example\.test\/address\.json/u);
  for (const format of ['AVRO', 'PROTOBUF']) {
    assert.throws(() => logicalDdlToNative(imported, format, 'people'), /URI imports are supported only for JSON Schema/u);
  }
});

test('DDL preserves boolean and null defaults across native schema formats', () => {
  const ddl = 'STRUCT Flags (enabled BOOLEAN DEFAULT FALSE, active BOOLEAN DEFAULT TRUE, note STRING DEFAULT NULL); TYPE Flags;';
  const avro = JSON.parse(logicalDdlToNative(ddl, 'AVRO', 'flags'));
  assert.deepEqual(avro.fields.map(({default: value}) => value), [false, true, null]);
  const json = JSON.parse(logicalDdlToNative(ddl, 'JSON', 'flags'));
  assert.deepEqual(['enabled', 'active', 'note'].map((name) => json.$defs.Flags.properties[name].default), [false, true, null]);
});

test('DDL preserves field comments, tags, parameters and rules across formats', () => {
  const ddl = `STRUCT Order (id BIGINT NOT NULL CHECK (id > 0) MESSAGE 'positive'
    COMMENT 'order id' TAGS ('key', 'public') WITH ('owner' = 'sales')); TYPE Order;`;
  for (const [format, provider] of formats) {
    const native = logicalDdlToNative(ddl, format, 'orders');
    const [field] = provider.toLogicalSchema(provider.parse(native), 'V2').root.fields;
    assert.equal(field.comment, 'order id', format);
    assert.deepEqual(field.tags, ['key', 'public'], format);
    assert.deepEqual(field.params, { owner: 'sales' }, format);
    assert.equal(field.rules[0].doc, 'positive', format);
    assert.equal(field.rules[0].sql, 'id > 0', format);
  }
});
