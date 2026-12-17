import assert from 'node:assert/strict';
import test from 'node:test';
import { createRegistryState } from '../dist/schema-registry/domain/types.js';
import {
  storeRegistration, validateRegistrationMode,
} from '../dist/schema-registry/service/registry-service-registration.js';

function registration(overrides = {}) {
  return {
    context: '.', subject: 'orders', request: { schema: '"string"' }, fingerprint: 'fingerprint-a',
    parsed: { canonical: '"string"', schemaTags: [] }, schemaType: 'AVRO', references: [],
    schemaMetadata: undefined, schemaRuleSet: undefined, history: [], importOrForward: false, ...overrides,
  };
}

test('registration allocates context IDs and reuses existing fingerprints', () => {
  const state = createRegistryState();
  const first = registration();
  const result = storeRegistration(state, first);
  assert.equal(result.version, 1);
  assert.equal(result.id, 1);
  assert.equal(result.guid, 'fingerprint-a');
  assert.equal(state.subjects.orders[0].id, 1);
  const other = registration({ subject: 'other', history: [] });
  assert.equal(storeRegistration(state, other).id, 1);
  const distinct = registration({ subject: 'distinct', fingerprint: 'fingerprint-b', history: [] });
  assert.equal(storeRegistration(state, distinct).id, 2);
  assert.equal(state.nextSchemaIds['.'], 3);
  assert.equal(state.nextSchemaId, 3);
});

test('imported registrations validate IDs, versions and restore deleted versions', () => {
  const state = createRegistryState();
  const imported = registration({ request: { schema: '"string"', id: 40, version: 5 }, importOrForward: true });
  assert.deepEqual(storeRegistration(state, imported), { id: 40, version: 5, guid: 'fingerprint-a' });
  assert.equal(state.nextSchemaIds['.'], 41);
  imported.history[0].deleted = true;
  state.deletedSubjects.orders = true;
  assert.deepEqual(storeRegistration(state, imported), { id: 40, version: 5, guid: 'fingerprint-a' });
  assert.equal(imported.history[0].deleted, false);
  assert.equal(state.deletedSubjects.orders, false);
  assert.throws(() => storeRegistration(state, imported), /already exists/u);
  assert.throws(() => storeRegistration(state, registration({ request: { schema: '', id: 41 } })),
    /does not match the existing schema id/u);
  assert.throws(() => storeRegistration(state, registration({ fingerprint: 'different',
    request: { schema: '', id: 40 } })), /already assigned to a different schema/u);
  assert.throws(() => storeRegistration(state, registration({ request: { schema: '', version: 2 } })),
    /Version is not one more/u);
});

test('registration modes validate explicit IDs and versions', () => {
  assert.doesNotThrow(() => validateRegistrationMode('READWRITE', 'orders', { schema: '' }));
  for (const mode of ['READONLY', 'READONLY_OVERRIDE']) {
    assert.throws(() => validateRegistrationMode(mode, 'orders', { schema: '' }), /is in READONLY/u);
  }
  for (const mode of ['IMPORT', 'FORWARD']) {
    assert.throws(() => validateRegistrationMode(mode, 'orders', { schema: '' }), /requires an explicit schema id/u);
    assert.doesNotThrow(() => validateRegistrationMode(mode, 'orders', { schema: '', id: 1, version: 2 }));
  }
  for (const value of [0, -1, 1.5, 2 ** 31]) {
    assert.throws(() => validateRegistrationMode('IMPORT', 'orders', { schema: '', id: value }), /Invalid schema id/u);
    assert.throws(() => validateRegistrationMode('READWRITE', 'orders', { schema: '', version: value }), /Invalid version/u);
  }
});
