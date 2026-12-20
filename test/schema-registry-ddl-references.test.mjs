import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const reference = (name, schemaType, schema, references = []) =>
  ({ name, subject: name, version: 1, schemaType, schema, references });

test('JSON DDL resolves transitive definitions, titles and escaped pointers', () => {
  const common = reference('common.json', 'JSON', JSON.stringify({
    title: 'Common', $defs: { Address: { type: 'object' }, 'A/B~C': { type: 'string' } },
    definitions: { Legacy: { type: 'integer' } },
  }));
  const wrapper = reference('wrapper.json', 'JSON', '{"type":"object"}', [common]);
  common.references.push(wrapper);
  const compile = (ddl) => JSON.parse(logicalDdlToNative(ddl, 'JSON', 'orders', [wrapper]));
  for (const [name, pointer] of [
    ['Address', 'common.json#/$defs/Address'], ['`A/B~C`', 'common.json#/$defs/A~1B~0C'],
    ['Legacy', 'common.json#/definitions/Legacy'], ['Common', 'common.json'],
    ['`common.json.Address`', 'common.json#/$defs/Address'],
  ]) {
    const result = compile(`USING TYPE Imported FOR TYPE ${name}; TYPE Imported;`);
    assert.equal(result.$ref, pointer);
  }
  const result = compile('USING TYPE AddressType FOR REF \'https://example.test/address.json\'; ' +
    'STRUCT Order (address AddressType); TYPE Order;');
  assert.deepEqual(result.$defs.AddressType, { $ref: 'https://example.test/address.json', 'logical.ref': true });
  assert.equal(result.$defs.Order.properties.address.anyOf[0].$ref, '#/$defs/AddressType');
});

test('JSON DDL imports boolean schemas by reference', () => {
  for (const schema of ['true', 'false']) {
    const imported = reference('any.json', 'JSON', schema);
    const compile = (ddl) => JSON.parse(logicalDdlToNative(ddl, 'JSON', 'orders', [imported]));
    assert.equal(compile('USING TYPE Any FOR TYPE `any.json`; TYPE Any;').$ref, 'any.json');
    const order = compile('USING TYPE Any FOR TYPE `any.json`; STRUCT Order (value Any NOT NULL); TYPE Order;');
    assert.equal(order.$defs.Order.properties.value.$ref, 'any.json');
  }
});

test('Protobuf DDL imports nested types and emits nested collection and union messages', () => {
  const common = reference('common.proto', 'PROTOBUF', `syntax = "proto3"; package common;
    message Item { message Detail { string id = 1; } enum State { UNKNOWN = 0; } }`);
  const compile = (ddl) => logicalDdlToNative(ddl, 'PROTOBUF', 'orders', [common]);
  const imported = compile('USING TYPE Detail FOR TYPE common.Item.Detail; STRUCT Order (detail Detail NOT NULL); TYPE Order;');
  assert.match(imported, /import "common.proto"/u);
  assert.match(imported, /\.common\.Item\.Detail detail = 1/u);
  assert.match(compile('USING TYPE State FOR TYPE common.Item.State; TYPE State;'), /import public "common.proto"/u);
  const native = compile(`STRUCT Order (
    detail ROW<id INT NOT NULL, active BOOLEAN> NOT NULL,
    color ENUM('RED', 'BLUE') NOT NULL,
    matrix ARRAY<ARRAY<INT NOT NULL> NOT NULL> NOT NULL,
    choice UNION<text STRING NOT NULL, detailValue ROW<value INT> NOT NULL> NOT NULL
  ); TYPE Order;`);
  assert.match(native, /message Order_detail/u);
  assert.match(native, /enum Order_color/u);
  assert.match(native, /repeated Order_matrixValue\d+ matrix/u);
  assert.match(native, /oneof choice/u);
  const provider = new ProtobufSchemaProvider();
  const logical = provider.toLogicalSchema(provider.parse(native));
  assert.deepEqual(logical.root.fields.map(({ name }) => name), ['detail', 'color', 'matrix', 'choice']);
  assert.equal(logical.root.fields[2].schema.type, 'ARRAY');
  assert.equal(logical.root.fields[3].schema.type, 'UNION');
  assert.throws(() => compile('STRUCT a.Item (id INT); STRUCT b.Item (id INT); TYPE a.Item;'), /duplicate simple type names/u);
});

test('Protobuf DDL rejects names that collide across fields and oneof branches', () => {
  for (const [ddl, error] of [
    ['STRUCT Order (detail INT, choice UNION<detail STRING, amount INT>); TYPE Order;', /Duplicate Protocol Buffers name 'detail'/u],
    ['STRUCT Order (foo_bar INT, fooBar INT); TYPE Order;', /Duplicate Protocol Buffers JSON field name 'fooBar'/u],
    ['STRUCT Order (choice UNION<choice STRING, amount INT>); TYPE Order;', /Duplicate Protocol Buffers name 'choice'/u],
  ]) {
    assert.throws(() => logicalDdlToNative(ddl, 'PROTOBUF', 'orders'), error, ddl);
  }
});
