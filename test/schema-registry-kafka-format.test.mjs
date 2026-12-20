import assert from 'node:assert/strict';
import test from 'node:test';
import { createRegistryState } from '../dist/schema-registry/index.js';
import { schemaGuid } from '../dist/schema-registry/schema/identity.js';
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

test('Kafka schema replay preserves shared IDs and timestamps through updates and tombstones', () => {
  const state = createRegistryState();
  const key = (subject, version) => ({ keytype: 'SCHEMA', subject, version, magic: 1 });
  const value = { id: 7, schema: '"string"', md5: 'AA==' };
  apply(state, key('orders', 2), { ...value, createTs: '1600000000000' });
  apply(state, key('orders', 1), value, '2020-01-01T00:00:00.000Z');
  apply(state, key('customers', 1), value, '2020-02-01T00:00:00.000Z');
  apply(state, key('orders', 2), { ...value, deleted: true });
  assert.deepEqual(state.subjects.orders.map(({ version }) => version), [1, 2]);
  assert.equal(state.subjects.orders[1].createdAt, new Date(1_600_000_000_000).toISOString());
  const guid = schemaGuid(value.schema, []);
  assert.equal(state.fingerprints[JSON.stringify(['.', guid])], 7);
  assert.equal(state.nextSchemaIds['.'], 8);

  apply(state, key('orders', 1));
  apply(state, key('orders', 2));
  assert.equal(state.schemas[JSON.stringify(['.', 7])].guid, guid);
  apply(state, key('customers', 1));
  assert.deepEqual(state.schemas, {});
  assert.deepEqual(state.fingerprints, {});
});

test('Kafka association replay replaces an existing resource and keeps its creation time', () => {
  const state = createRegistryState();
  const key = { keytype: 'ASSOC', tenant: 'default', subject: 'shared', resourceName: 'orders',
    resourceNamespace: 'cluster', resourceType: 'topic', associationType: 'value' };
  const value = { guid: '00000000-0000-0000-0000-000000000001', resourceId: 'first', lifecycle: 'WEAK' };
  apply(state, key, value, '2020-01-01T00:00:00.000Z');
  apply(state, key, { ...value, resourceId: 'second' });
  assert.equal(state.associations.length, 1);
  assert.equal(state.associations[0].resourceId, 'second');
  assert.equal(state.associations[0].createTs, Date.parse('2020-01-01T00:00:00.000Z'));
  apply(state, key);
  assert.deepEqual(state.associations, []);
});

test('Kafka registry replay ignores incomplete and unknown records', () => {
  const state = createRegistryState();
  const original = structuredClone(state);
  const records = [
    [{}, {}],
    [{ keytype: 'FUTURE_RECORD' }, {}],
    [{ keytype: 'SCHEMA', subject: 'orders', version: 0 }, { id: 1, schema: '"string"' }],
    [{ keytype: 'SCHEMA', version: 1 }, { id: 1, schema: '"string"' }],
    [{ keytype: 'SCHEMA', subject: 'orders', version: 1 }, { id: 1 }],
    [{ keytype: 'SCHEMA', subject: 'orders', version: 1 }, { id: -1, schema: '"string"' }],
    [{ keytype: 'CONFIG', subject: 'orders' }, []],
    [{ keytype: 'CONTEXT' }, { context: 'team' }],
    [{ keytype: 'ASSOC', subject: 'orders' }, { guid: 'guid', resourceId: 'id' }],
    [{ keytype: 'DELETE_SUBJECT', subject: 'missing' }, { version: 1 }],
    [{ keytype: 'DELETE_SUBJECT', subject: 'orders' }, { version: 'invalid' }],
  ];
  for (const [key, value] of records) {apply(state, key, value);}
  assert.deepEqual(state, original);
});

test('Kafka registry replay uses defaults for missing schema metadata and unknown modes', () => {
  const state = createRegistryState();
  const key = { keytype: 'SCHEMA', subject: 'orders', version: 1 };
  apply(state, key, { id: 3, schema: '"string"', md5: 'AA==' }, '2021-02-03T04:05:06.000Z');
  const schema = state.schemas[JSON.stringify(['.', 3])];
  assert.equal(schema.schemaType, 'AVRO');
  assert.equal(schema.guid, schemaGuid('"string"', []));
  assert.equal(state.subjects.orders[0].createdAt, '2021-02-03T04:05:06.000Z');
  apply(state, key, { id: 3, schema: '"string"', createTs: 'unavailable' });
  assert.equal(state.subjects.orders[0].createdAt, '2021-02-03T04:05:06.000Z');

  apply(state, { keytype: 'MODE' }, { mode: 'FUTURE_MODE' });
  apply(state, { keytype: 'MODE', subject: ':team:' }, { mode: 'FUTURE_MODE' });
  assert.equal(state.globalMode, 'READWRITE');
  assert.equal(state.contextModes[':team:'], 'READWRITE');
  apply(state, { keytype: 'CONTEXT', context: ':team:' }, { context: ':team:' });
  apply(state, { keytype: 'CONTEXT', context: ':team:' });
  assert.equal(state.contexts[':team:'], undefined);
  const restored = createRegistryState();
  for (const record of recordsForRegistryState(state)) {
    applyRegistryRecord(restored, record.key, record.value, undefined);
  }
  assert.equal(restored.subjects.orders[0].id, 3);
  assert.equal(restored.contextModes[':team:'], 'READWRITE');
});

test('Kafka registry replay normalizes legacy context names and schema identifiers', () => {
  const state = createRegistryState();
  for (const context of ['', '.', 'default', ':east:', 'west', 'north:']) {
    apply(state, { keytype: 'CONTEXT', context }, { context });
  }
  assert.deepEqual(Object.keys(state.contexts).sort(), ['.', ':east:', ':north:', ':west:']);
  apply(state, { keytype: 'MODE', subject: ':.' + ':' }, { mode: 'READONLY' });
  assert.equal(state.contextModes['.'], 'READONLY');

  for (const [subject, id] of [['orders', 1], [':.:orders', 2], ['::orders', 3], [':east:orders', 1]]) {
    apply(state, { keytype: 'SCHEMA', subject, version: 1 },
      { id, schema: '"string"', md5: 'AA==', createTs: '2020-01-01T00:00:00.000Z' });
  }
  assert.equal(state.subjects[':.:orders'][0].context, '.');
  assert.equal(state.subjects['::orders'][0].context, '.');
  assert.equal(state.subjects[':east:orders'][0].context, ':east:');
  assert.equal(state.schemas[JSON.stringify(['.', 1])].guid, schemaGuid('"string"', []));
  assert.equal(state.nextSchemaIds['.'], 4);
  assert.equal(state.nextSchemaIds[':east:'], 2);
});

test('Kafka association replay ignores unsupported records and honors value fields', () => {
  const state = createRegistryState();
  const key = { keytype: 'ASSOC', subject: 'orders', resourceName: 'orders', resourceNamespace: 'cluster',
    resourceType: 'topic', associationType: 'value' };
  const value = { guid: '00000000-0000-0000-0000-000000000001', resourceId: 'id', createTs: 1234,
    subject: 'customers', resourceName: 'customers', resourceNamespace: 'other', resourceType: 'table',
    associationType: 'key', lifecycle: 'WEAK', frozen: true };
  apply(state, { ...key, tenant: 'another-tenant' }, value);
  apply(state, key, { guid: value.guid });
  apply(state, key, { ...value, associationType: 'unknown' });
  apply(state, key);
  assert.deepEqual(state.associations, []);
  apply(state, key, value);
  assert.deepEqual(state.associations[0], {
    subject: 'customers', guid: value.guid, resourceName: 'customers', resourceNamespace: 'other',
    resourceId: 'id', resourceType: 'table', associationType: 'key', lifecycle: 'WEAK', frozen: true,
    createTs: 1234, updateTs: 1234,
  });
});
