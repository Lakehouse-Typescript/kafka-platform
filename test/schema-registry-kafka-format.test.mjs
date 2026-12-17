import assert from 'node:assert/strict';
import test from 'node:test';
import { createRegistryState } from '../dist/schema-registry/index.js';
import {
  applyRegistryRecord, diffRegistryState, isNoopRecordKey, recordsForRegistryState,
} from '../dist/schema-registry/storage/kafka-format.js';

function apply(state, key, value, timestamp) {
  applyRegistryRecord(state, JSON.stringify(key), value === undefined ? undefined : JSON.stringify(value), timestamp);
}

test('Kafka registry records replay configuration, modes and contexts', () => {
  const state = createRegistryState();
  const global = { keytype: 'CONFIG', magic: 0 };
  const subject = { keytype: 'CONFIG', subject: ':team:orders', magic: 0 };
  const config = { compatibilityLevel: 'FULL', compatibilityPolicy: 'LOGICAL', compatibilityGroup: 'version',
    normalize: true, validateFields: true, validateNewSchemas: false, validateRules: true, alias: 'orders-alias',
    aliasForDeks: 'keys', defaultMetadata: { properties: { owner: 'team' }, tags: { id: ['key'] }, sensitive: ['id'] },
    overrideMetadata: { properties: { region: 'eu' } },
    defaultRuleSet: { domainRules: [{ name: 'valid', type: 'CEL', expr: 'true' }] } };
  apply(state, global, config);
  apply(state, subject, { compatibilityLevel: 'NONE' });
  const mode = (name, value) => apply(state, { keytype: 'MODE', ...(name === undefined ? {} : { subject: name }) }, value);
  mode(undefined, { mode: 'READONLY' });
  mode(':team:', { mode: 'IMPORT' });
  mode(':team:orders', { mode: 'READONLY' });
  apply(state, { keytype: 'CONTEXT', context: 'other' }, { context: 'other' });
  assert.equal(state.globalConfig.compatibilityLevel, 'FULL');
  assert.equal(state.subjectConfigs[':team:orders'].compatibilityLevel, 'NONE');
  assert.equal(state.contextModes[':team:'], 'IMPORT');
  assert.equal(state.subjectModes[':team:orders'], 'READONLY');
  assert.equal(state.contexts[':other:'], true);
  const restored = createRegistryState();
  for (const { key, value } of recordsForRegistryState(state)) {applyRegistryRecord(restored, key, value, undefined);}
  assert.deepEqual(restored.globalConfig, state.globalConfig);
  assert.deepEqual(restored.subjectConfigs, state.subjectConfigs);
  assert.deepEqual(restored.contextModes, state.contextModes);
  assert.deepEqual(restored.subjectModes, state.subjectModes);
  assert.deepEqual(restored.contexts, state.contexts);
  const before = structuredClone(restored);
  apply(restored, global);
  apply(restored, subject);
  apply(restored, { keytype: 'MODE' });
  apply(restored, { keytype: 'MODE', subject: ':team:' });
  apply(restored, { keytype: 'MODE', subject: ':team:orders' });
  apply(restored, { keytype: 'CONTEXT', context: 'other' });
  assert.equal(restored.globalMode, 'READWRITE');
  assert.equal(restored.globalConfigExplicit, false);
  assert.deepEqual(restored.subjectConfigs, {});
  assert.equal(restored.contextModes[':team:'], undefined);
  assert.equal(restored.subjectModes[':team:orders'], undefined);
  assert.ok(diffRegistryState(before, restored).every(({ value }) => value === null));
});

test('Kafka registry schema replay honors delete watermarks and timestamps', () => {
  const state = createRegistryState();
  const subject = ':team:orders';
  const key = (version) => ({ keytype: 'SCHEMA', subject, version, magic: 1 });
  const value = (id) => ({ id, schema: '"string"', schemaType: 'AVRO', md5: Buffer.alloc(16, id).toString('base64'),
    metadata: { properties: { owner: 'team', 'confluent:version': String(id) } } });
  apply(state, key(1), value(1), '2020-01-01T00:00:00.000Z');
  apply(state, key(2), { ...value(2), createTs: 1_600_000_000_000 });
  assert.equal(state.subjects[subject][0].createdAt, '2020-01-01T00:00:00.000Z');
  assert.equal(state.subjects[subject][1].metadata.properties['confluent:version'], '2');
  apply(state, { keytype: 'DELETE_SUBJECT', subject }, { version: 1 });
  assert.deepEqual(state.subjects[subject].map(({ deleted }) => deleted), [true, false]);
  apply(state, { keytype: 'DELETE_SUBJECT' }, { subject, version: 2 });
  assert.equal(state.deletedSubjects[subject], true);
  apply(state, key(1));
  assert.deepEqual(state.subjects[subject].map(({ version }) => version), [2]);
  apply(state, key(2));
  assert.equal(state.subjects[subject], undefined);
  assert.deepEqual(state.schemas, {});
  assert.equal(isNoopRecordKey('{"keytype":"NOOP"}'), true);
  assert.equal(isNoopRecordKey('{'), false);
  assert.throws(() => applyRegistryRecord(state, '{', undefined, undefined), /key is invalid JSON/u);
  assert.throws(() => applyRegistryRecord(state, '{"keytype":"CONFIG"}', '{', undefined), /value is invalid JSON/u);
  apply(state, { keytype: 'CLEAR_SUBJECT', subject });
  apply(state, { keytype: 'UNKNOWN' }, {});
});
