import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryError } from '../dist/schema-registry/domain/errors.js';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { LogicalSchemaTooDeepError } from '../dist/schema-registry/schema/logical.js';
import {
  asCompatibility, asMode, asSchemaType, contextForSubject, displayContextName, effectiveConfigInScope,
  exactConfigInScope, formatLogicalConversionFailure, formatLogicalFinding, hasRuleType, hasSubjectControlCharacter,
  isContextName, normalizeContextName, parseSchemaSource, qualifyAliasWithParent, qualifySubjectWithContext,
  reservedSchemaFields, versionNumber,
} from '../dist/schema-registry/service/registry-service-utils.js';

test('Registry utilities resolve context, configuration and version boundaries', () => {
  assert.equal(asSchemaType(undefined), 'AVRO');
  assert.equal(asSchemaType('PROTOBUF'), 'PROTOBUF');
  assert.equal(asCompatibility('BACKWARD'), 'BACKWARD');
  assert.equal(asMode('readwrite'), 'READWRITE');
  for (const validate of [asSchemaType, asCompatibility, asMode]) {
    assert.throws(() => validate('unknown'), SchemaRegistryError);
  }
  assert.equal(versionNumber('latest'), undefined);
  assert.equal(versionNumber('-1'), undefined);
  assert.equal(versionNumber('3'), 3);
  for (const value of [0, -2, 'abc', 1.5]) { assert.throws(() => versionNumber(value), SchemaRegistryError); }
  assert.equal(contextForSubject(':team:orders'), ':team:');
  assert.equal(contextForSubject(':.:orders'), '.');
  assert.equal(normalizeContextName('team'), ':team:');
  assert.equal(displayContextName(':team:'), 'team');
  assert.equal(isContextName(':team:'), true);
  assert.equal(qualifyAliasWithParent(':team:orders', 'alias'), ':team:alias');
  assert.equal(qualifySubjectWithContext(':team:', ':.:orders'), ':team:orders');
  assert.equal(qualifySubjectWithContext(':team:', ':other:orders'), ':other:orders');
  const state = { globalConfigExplicit: true, globalConfig: { compatibilityLevel: 'BACKWARD' }, subjectConfigs: {
    ':.__GLOBAL:': { compatibilityLevel: 'FULL' }, ':team:': { compatibilityLevel: 'FORWARD' },
    ':team:orders': { compatibilityLevel: 'NONE' },
  } };
  assert.equal(effectiveConfigInScope(state, 'orders').compatibilityLevel, 'BACKWARD');
  assert.equal(effectiveConfigInScope(state, ':team:other').compatibilityLevel, 'FORWARD');
  assert.equal(effectiveConfigInScope(state, ':team:orders').compatibilityLevel, 'NONE');
  assert.equal(exactConfigInScope(state, ':.__GLOBAL:').compatibilityLevel, 'FULL');
  assert.throws(() => exactConfigInScope(state, 'missing'), SchemaRegistryError);
  assert.equal(hasSubjectControlCharacter('orders\n'), true);
  assert.equal(hasSubjectControlCharacter('orders'), false);
});

test('Registry utilities preserve rule metadata and format logical conversion errors', () => {
  assert.deepEqual([...reservedSchemaFields({ properties: { 'confluent:reserved': ' id, name, ' } })], ['id', 'name']);
  assert.deepEqual([...reservedSchemaFields(undefined)], []);
  assert.equal(hasRuleType({ domainRules: [{ type: 'CEL' }] }, 'CEL'), true);
  assert.equal(hasRuleType(undefined, 'CEL'), false);
  assert.match(formatLogicalFinding({ rule: 'TYPE', modes: ['FLINK'], message: 'message', path: '$.id' }), /TYPE.*FLINK.*message/u);
  assert.match(formatLogicalConversionFailure(new LogicalSchemaTooDeepError()), /nesting exceeds/u);
  assert.match(formatLogicalConversionFailure(new Error('unsupported')), /unsupported/u);
  assert.match(formatLogicalConversionFailure('invalid'), /invalid/u);
});

test('Registry parses native and logical schemas and preserves conversion errors', () => {
  const provider = new AvroSchemaProvider();
  const ddl = 'STRUCT Order (id STRING NOT NULL); TYPE Order;';
  assert.equal(parseSchemaSource(provider, '"string"', false, [], true, 'orders').value, 'string');
  assert.equal(parseSchemaSource(provider, ddl, false, [], true, 'orders').value.fields[0].name, 'id');
  assert.throws(() => parseSchemaSource(provider, 'not a schema', false, [], true, 'orders'), SchemaRegistryError);
  const failure = new SchemaRegistryError(422, 42220, 'invalid native schema');
  let calls = 0;
  const failing = { schemaType: 'AVRO', parse() { if (++calls === 1) { throw new Error('native'); } throw failure; } };
  assert.throws(() => parseSchemaSource(failing, ddl, false, [], true, 'orders'), (error) => error === failure);
  calls = 0;
  failing.parse = () => { if (++calls === 1) { throw new Error('native'); } throw new Error('conversion failed'); };
  assert.throws(() => parseSchemaSource(failing, ddl, false, [], true, 'orders'), /conversion failed/u);
});
