import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { parseLogicalChecks } from '../dist/schema-registry/schema/logical.js';
import { checkRegistryCompatibility } from '../dist/schema-registry/service/registry-service-compatibility.js';
import { schemaStoreKey } from '../dist/schema-registry/service/registry-service-utils.js';

const provider = new AvroSchemaProvider();
const schema = (type) => JSON.stringify({ type: 'record', name: 'Order', fields: [{ name: 'id', type }] });
const candidate = provider.parse(schema('long'));
const version = { context: '.', id: 1, version: 1 };
const state = { schemas: { [schemaStoreKey('.', 1)]: {
  schema: schema('int'), schemaType: 'AVRO', references: [], context: '.',
  metadata: { properties: { 'confluent:reserved': 'old,blocked', group: 'a' } },
} } };
const dependencies = { resolveReferences: () => [], logicalChecks: new Set() };

test('Registry compatibility respects direction, groups and reserved fields', () => {
  const check = (level, group, metadata, validate = false) => checkRegistryCompatibility(
    dependencies, state, candidate, 'AVRO', level, [version], provider, group, metadata, 'STRICT', validate);
  assert.equal(check('BACKWARD').isCompatible, true);
  assert.equal(check('FORWARD').isCompatible, false);
  assert.equal(check('FULL').isCompatible, false);
  assert.equal(check('FULL', 'group', { properties: { group: 'b' } }).isCompatible, true);
  const reserved = check('BACKWARD', undefined, { properties: { 'confluent:reserved': 'id,blocked' } }, true);
  assert.equal(reserved.isCompatible, false);
  assert.ok(reserved.messages.some((message) => message.includes('reserved field old')));
  assert.ok(reserved.messages.some((message) => message.includes('reserved field id')));
  assert.equal(checkRegistryCompatibility(dependencies, state, candidate, 'JSON', 'BACKWARD', [version], provider)
    .isCompatible, false);
});

test('Registry logical policy reports conversion failures and skips unreadable history', () => {
  const invalidLevel = checkRegistryCompatibility(dependencies, state, candidate, 'AVRO', 'FORWARD', [version], provider,
    undefined, undefined, 'LOGICAL');
  assert.equal(invalidLevel.isCompatible, false);
  assert.match(invalidLevel.messages[0], /Use BACKWARD or FULL/u);
  const broken = { ...provider, toLogicalSchema() { throw new Error('cannot convert'); } };
  const failure = checkRegistryCompatibility(dependencies, state, candidate, 'AVRO', 'BACKWARD', [], broken,
    undefined, undefined, 'LOGICAL');
  assert.equal(failure.isCompatible, false);
  assert.match(failure.messages[0], /cannot convert/u);
  const historical = {
    parse: (...args) => provider.parse(...args),
    checkCompatibility: (...args) => provider.checkCompatibility(...args),
    toLogicalSchema(parsed, edition) {
      if (parsed.source === schema('int')) { throw new Error('historical conversion failed'); }
      return provider.toLogicalSchema(parsed, edition);
    },
  };
  const result = checkRegistryCompatibility(dependencies, state, candidate, 'AVRO', 'BACKWARD', [version], historical,
    undefined, undefined, 'LOGICAL');
  assert.equal(result.isCompatible, true);
});

test('Registry logical policy checks both directions for full compatibility', () => {
  const logical = { ...dependencies, logicalChecks: parseLogicalChecks() };
  const check = (level, checks = logical) => checkRegistryCompatibility(
    checks, state, candidate, 'AVRO', level, [version], provider, undefined, undefined, 'LOGICAL');
  assert.equal(check('BACKWARD').isCompatible, true);
  for (const level of ['FULL', 'FULL_TRANSITIVE']) {
    const result = check(level);
    assert.equal(result.isCompatible, false);
    assert.ok(result.messages.some((message) => message.includes('UNSUPPORTED_TYPE_CHANGE') &&
      message.includes('BIGINT') && message.includes('INT')));
  }
  const withoutTypeChanges = { ...logical, logicalChecks: parseLogicalChecks(['-UNSUPPORTED_TYPE_CHANGE']) };
  assert.ok(check('FULL', withoutTypeChanges).messages.every((message) => !message.includes('UNSUPPORTED_TYPE_CHANGE')));
});
