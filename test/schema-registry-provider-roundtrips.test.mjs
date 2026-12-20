import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

test('Avro composite fields survive normalization and compatible evolution', () => {
  const provider = new AvroSchemaProvider();
  const types = [
    'boolean', 'int', 'long', 'float', 'double', 'string', 'bytes',
    { type: 'array', items: ['null', 'string'] },
    { type: 'map', values: { type: 'array', items: 'long' } },
    { type: 'enum', name: 'State', symbols: ['OPEN', 'CLOSED'] },
    { type: 'fixed', name: 'Digest', size: 16 },
    { type: 'record', name: 'Detail', fields: [{ name: 'id', type: 'string' }] },
    { type: 'int', logicalType: 'date' }, { type: 'long', logicalType: 'timestamp-micros' },
    { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 },
  ];
  for (const type of types) {
    const fields = [{ name: 'value', type }];
    const source = (entries) => JSON.stringify({ type: 'record', name: 'Order', namespace: 'shop', fields: entries });
    const writer = provider.parse(source(fields), true);
    const reader = provider.parse(source([...fields, { name: 'note', type: ['null', 'string'], default: null }]), true);
    assert.equal(provider.parse(provider.formatSchema(writer, 'resolved'), true).canonical, writer.canonical);
    assert.equal(provider.checkCompatibility(writer, reader).isCompatible, true, JSON.stringify(type));
    assert.equal(provider.locationTree(writer).children[0].name, 'value');
    assert.ok(provider.toLogicalSchema(writer).root.fields.length > 0);
  }
});

test('JSON Schema and Protobuf providers preserve fields through compatible additions', () => {
  const json = new JsonSchemaProvider();
  const jsonTypes = [
    { type: 'boolean' }, { type: 'integer', minimum: 0 }, { type: 'number', maximum: 100 },
    { type: 'string', minLength: 1 }, { type: 'string', enum: ['open', 'closed'] },
    { type: 'array', items: { type: ['string', 'null'] } },
    { type: 'object', properties: { id: { type: 'string' } }, required: ['id'], additionalProperties: false },
    { anyOf: [{ type: 'integer' }, { type: 'string' }] },
  ];
  for (const type of jsonTypes) {
    const schema = (properties) => JSON.stringify({ type: 'object', properties, required: ['value'], additionalProperties: false });
    const writer = json.parse(schema({ value: type }), true);
    const reader = json.parse(schema({ value: type, note: { type: 'string' } }), true);
    assert.equal(json.checkCompatibility(writer, reader).isCompatible, true, JSON.stringify(type));
    assert.equal(json.locationTree(writer).children[0].name, 'value');
    assert.ok(json.toLogicalSchema(writer).root.fields.length > 0);
  }
  const protobuf = new ProtobufSchemaProvider();
  for (const field of [
    'string value = 1;', 'int64 value = 1;', 'bytes value = 1;', 'optional bool value = 1;',
    'repeated string value = 1;', 'map<string, int32> value = 1;', 'Detail value = 1;',
    'oneof value { string text = 1; int32 number = 2; }',
  ]) {
    const schema = (extra) => `syntax = "proto3"; package shop; message Detail { string id = 1; }
      message Order { ${field} ${extra} }`;
    const writer = protobuf.parse(schema(''), true);
    const reader = protobuf.parse(schema('string note = 20;'), true);
    assert.equal(protobuf.checkCompatibility(writer, reader).isCompatible, true, field);
    assert.ok(protobuf.locationTree(writer).children.length > 0);
    assert.ok(protobuf.toLogicalSchema(writer).root.fields.length > 0);
  }
});
