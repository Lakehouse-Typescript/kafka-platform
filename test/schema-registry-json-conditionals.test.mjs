import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';

const provider = new JsonSchemaProvider();
const fieldTag = (entityPath, ...tags) => ({ schemaEntity: { entityPath, entityType: 'sr_field' }, tags });

test('JSON Schema tags can be added and removed inside conditional schemas', () => {
  const source = `{
    "type": "object", "properties": { "id": { "type": "string" } },
    "not": { "type": "object", "properties": { "blocked": { "type": "boolean" } } },
    "if": { "type": "object", "properties": { "kind": { "const": "card" } } },
    "then": { "type": "object", "properties": { "number": { "type": "string" } } },
    "else": { "type": "object", "properties": { "reason": { "type": "string" } } }
  }`;
  const paths = ['not.object.blocked', 'conditional.if.object.kind',
    'conditional.then.object.number', 'conditional.else.object.reason'];
  const tagged = provider.updateSchemaTags(source, paths.map((path) => fieldTag(path, 'review')), []);
  const tags = provider.parse(tagged).schemaTags;
  for (const path of paths) {
    assert.deepEqual(tags.find(({ schemaEntity }) => schemaEntity.entityPath === path)?.tags, ['review'], path);
  }
  const cleared = provider.updateSchemaTags(tagged, [], paths.map((path) => fieldTag(path, 'review')));
  assert.deepEqual(JSON.parse(cleared), JSON.parse(source));
});

test('JSON Schema union locations include map values and array elements', () => {
  const parsed = provider.parse(JSON.stringify({ oneOf: [
    { type: 'object', additionalProperties: { type: 'string' } },
    { type: 'array', items: { type: 'integer' } },
  ] }));
  const branches = provider.locationTree(parsed).children;
  assert.deepEqual(branches[0].contentKeys, ['t:object', 't:{}/string']);
  assert.deepEqual(branches[1].contentKeys, ['t:[]/integer', 't:array']);
});

test('JSON Schema validates input and strict field names', () => {
  for (const source of ['{', 'null', '42', '[]', '{"type":"string","minLength":-1}',
    '{"$ref":"missing.json"}']) {
    assert.throws(() => provider.parse(source), /JSON Schema/u, source);
  }
  const parsed = provider.parse('{"type":"object","properties":{"$$internal":{"type":"string"}}}');
  assert.doesNotThrow(() => provider.validate(parsed));
  assert.throws(() => provider.validate(parsed, true), /cannot start with \$\$/u);
  assert.throws(() => provider.toLogicalSchema(new AvroSchemaProvider().parse('"string"')), /types do not match/u);
  for (const source of ['true', 'false']) {
    const value = provider.parse(source);
    assert.equal(provider.toLogicalSchema(value, 'V2').root.type, 'VARIANT');
    assert.equal(provider.locationTree(value).kind, 'SCALAR');
    assert.equal(provider.formatSchema(value, 'JSON'), source);
  }
});

test('schema tag edits report malformed and non-schema source values', () => {
  const additions = [fieldTag('object.id', 'review')];
  for (const [schemaProvider, message] of [
    [provider, /JSON Schema/u],
    [new AvroSchemaProvider(), /Avro schema/u],
  ]) {
    for (const source of ['{', 'null', '42']) {
      assert.throws(() => schemaProvider.updateSchemaTags(source, additions, []), message, source);
    }
    assert.equal(schemaProvider.updateSchemaTags('{', [], []), '{');
  }
});
