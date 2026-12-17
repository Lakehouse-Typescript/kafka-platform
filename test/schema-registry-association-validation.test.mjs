import assert from 'node:assert/strict';
import test from 'node:test';
import { createRegistryState } from '../dist/schema-registry/domain/types.js';
import {
  assertStrongAssociationReferences, assertUniqueAssociationSubjects, normalizeAssociations, validateAssociationQuery,
} from '../dist/schema-registry/service/registry-service-associations.js';

const options = (overrides = {}) => ({
  existing: [], update: false, resourceId: 'id', resourceName: 'orders', resourceNamespace: 'team',
  context: undefined, validateSubject: () => {}, ...overrides,
});
const hasCode = (code) => (error) => error.errorCode === code;

test('association queries validate resource and filter fields', () => {
  assert.deepEqual(validateAssociationQuery({ resourceId: 'id' }), {
    resourceId: 'id', resourceName: undefined, resourceNamespace: undefined, resourceType: 'topic',
    filters: { resourceType: 'topic' },
  });
  assert.deepEqual(validateAssociationQuery({ resourceName: 'orders', resourceNamespace: 'team',
    resourceType: 'stream', lifecycle: 'STRONG', associationTypes: ['value'] }).filters,
  { resourceType: 'stream', lifecycle: 'STRONG', associationTypes: ['value'] });
  for (const query of [null, [], {}, { resourceName: 'orders' }, { resourceId: 'id', lifecycle: 'other' },
    { resourceId: 'id', associationTypes: [1] }, { resourceId: 'id', associationTypes: {} }]) {
    assert.throws(() => validateAssociationQuery(query), hasCode(42212));
  }
});

test('association normalization preserves lifecycles and frozen subjects', () => {
  const [strong] = normalizeAssociations([{ schema: { schema: '{}' } }], options());
  assert.deepEqual([strong.associationType, strong.subject, strong.lifecycle, strong.frozen],
    ['value', ':.team:orders-value', 'STRONG', true]);
  const [weak] = normalizeAssociations([{ subject: 'existing' }], options({ context: ':prod:' }));
  assert.deepEqual([weak.subject, weak.lifecycle, weak.frozen], [':prod:existing', 'WEAK', false]);
  const current = { subject: strong.subject, associationType: 'value', lifecycle: 'STRONG', frozen: true };
  const update = options({ update: true, existing: [current] });
  assert.equal(normalizeAssociations([{}], update)[0].subject, current.subject);
  for (const [infos, opts, code] of [
    [[{ associationType: 'other' }], options(), 42212],
    [[{ lifecycle: 'STRONG' }, { lifecycle: 'STRONG' }], options(), 42212],
    [[{}], options({ existing: [current] }), 40903],
    [[{ schema: {} }], update, 42212],
    [[{ lifecycle: 'other' }], options(), 42212],
    [[{ schema: {}, lifecycle: 'WEAK', subject: 'existing' }], options(), 42212],
    [[{ lifecycle: 'STRONG', frozen: false }], options(), 42212],
    [[{}], options(), 42212],
    [[{ lifecycle: 'STRONG', subject: 'other' }], options(), 42212],
    [[{ lifecycle: 'WEAK', subject: strong.subject }], options(), 42212],
    [[{ lifecycle: 'WEAK', subject: 'other', frozen: false }], update, 40908],
  ]) {
    assert.throws(() => normalizeAssociations(infos, opts), hasCode(code));
  }
});

test('association subjects and schema references remain unique', () => {
  const [strong] = normalizeAssociations([{ lifecycle: 'STRONG' }], options());
  const [weak] = normalizeAssociations([{ subject: 'existing' }], options());
  assert.doesNotThrow(() => assertUniqueAssociationSubjects([strong],
    [{ ...strong, resourceId: 'id' }], 'id'));
  assert.throws(() => assertUniqueAssociationSubjects([strong],
    [{ ...strong, resourceId: 'other' }], 'id'), hasCode(40905));
  assert.throws(() => assertUniqueAssociationSubjects([weak],
    [{ ...weak, resourceId: 'other' }], 'id'), hasCode(40904));
  const state = createRegistryState();
  assert.doesNotThrow(() => assertStrongAssociationReferences(state, [strong, weak]));
  state.schemas['1'] = { context: '.', references: [{ subject: strong.subject }] };
  assert.throws(() => assertStrongAssociationReferences(state, [strong]), hasCode(42206));
  delete state.schemas['1'];
  const referrer = { ...weak, info: { schema: { references: [{ subject: strong.subject }] } } };
  assert.throws(() => assertStrongAssociationReferences(state, [strong, referrer]), hasCode(42206));
});
