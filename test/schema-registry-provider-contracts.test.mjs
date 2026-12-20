import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryError } from '../dist/schema-registry/domain/errors.js';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

test('schema providers reject logical conversion of another schema type', () => {
  const providers = [new AvroSchemaProvider(), new JsonSchemaProvider(), new ProtobufSchemaProvider()];
  const sources = ['"string"', '{"type":"string"}', 'syntax = "proto3"; message Event { string id = 1; }'];
  const parsed = providers.map((provider, index) => provider.parse(sources[index]));
  for (const provider of providers) {
    for (const schema of parsed) {
      if (schema.schemaType === provider.schemaType) {
        assert.ok(provider.toLogicalSchema(schema).root);
      } else {
        assert.throws(() => provider.toLogicalSchema(schema), (error) =>
          error instanceof SchemaRegistryError && error.message === 'Schema types do not match');
      }
    }
  }
});
