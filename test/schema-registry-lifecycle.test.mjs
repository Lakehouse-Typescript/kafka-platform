import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryError, SchemaRegistryService } from '../dist/schema-registry/index.js';

const schema = { schemaType: 'AVRO', schema: JSON.stringify({ type: 'record', name: 'Order',
  fields: [{ name: 'id', type: 'string' }] }) };
const rule = (name, expr = 'true') => ({ name, type: 'CEL', kind: 'CONDITION', mode: 'WRITE', expr });

function serviceFor(t) {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore(), modeMutability: true });
  t.after(() => service.close());
  return service;
}

async function associate(service, name, id) {
  const result = await service.createAssociation({ resourceName: name, resourceNamespace: 'cluster', resourceId: id,
    associations: [{ schema }] });
  return result.associations[0].subject;
}

test('tagging merges and removes rules while retaining earlier versions', async (t) => {
  const service = serviceFor(t);
  await service.register('orders', { ...schema, metadata: { properties: { owner: 'sales' } },
    ruleSet: { domainRules: [rule('first'), rule('obsolete')] } });
  const tagged = await service.tagSchema('orders', 1, {
    rulesToMerge: { domainRules: [rule('first', 'id != null'), rule('added')] },
    rulesToRemove: ['obsolete'],
    tagsToAdd: [{ schemaEntity: { entityType: 'sr_field', entityPath: 'Order.id' }, tags: ['private'] }],
  });
  assert.equal(tagged.version, 2);
  const latest = await service.getVersion('orders', 'latest');
  assert.deepEqual(latest.ruleSet.domainRules.map(({ name, expr }) => [name, expr]),
    [['first', 'id != null'], ['added', 'true']]);
  assert.deepEqual(latest.schemaTags[0].tags, ['private']);
  assert.equal(latest.metadata.properties.owner, 'sales');
  assert.deepEqual((await service.getVersion('orders', 1)).ruleSet.domainRules.map(({ name }) => name),
    ['first', 'obsolete']);
  await assert.rejects(service.tagSchema('orders', 1, { ruleSet: {}, rulesToRemove: ['first'] }),
    (error) => error instanceof SchemaRegistryError && error.errorCode === 42210);
});

test('queued association cascades continue after a failed deletion', async (t) => {
  const service = serviceFor(t);
  const first = await associate(service, 'first', 'first-id');
  const second = await associate(service, 'second', 'second-id');
  await service.register('shared', schema);
  await service.createAssociation({ resourceName: 'weak', resourceNamespace: 'cluster', resourceId: 'weak-id',
    associations: [{ subject: 'shared', lifecycle: 'WEAK' }] });
  const originalDelete = service.deleteSubject.bind(service);
  let finish;
  const finished = new Promise((resolve) => { finish = resolve; });
  const calls = [];
  t.mock.method(service, 'deleteSubject', async (subject, options) => {
    calls.push([subject, Boolean(options.permanent)]);
    if (subject === first) {throw new Error('Storage is temporarily unavailable');}
    const result = await originalDelete(subject, options);
    if (subject === second && options.permanent) {finish();}
    return result;
  });
  assert.equal(await service.deleteAssociations('first-id', { cascadeLifecycle: true, async: true }), 1);
  assert.equal(await service.deleteAssociations('second-id', { cascadeLifecycle: true, async: true }), 1);
  assert.equal(await service.deleteAssociations('weak-id', { cascadeLifecycle: true, async: true }), 1);
  await finished;
  assert.deepEqual(calls, [[first, false], [second, false], [second, true]]);
  assert.equal((await service.getVersion(first, 'latest')).version, 1);
  await assert.rejects(service.getVersion(second, 'latest'), SchemaRegistryError);
  assert.equal((await service.getVersion('shared', 'latest')).version, 1);
});

test('association deletion respects read-only and import modes', async (t) => {
  const service = serviceFor(t);
  const subject = await associate(service, 'orders', 'orders-id');
  await service.putMode('READONLY', subject);
  await assert.rejects(service.deleteAssociations('orders-id', { cascadeLifecycle: true }),
    (error) => error instanceof SchemaRegistryError && error.errorCode === 42205);
  await service.putMode('IMPORT', subject, { force: true });
  assert.equal(await service.deleteAssociations('orders-id', { cascadeLifecycle: true }), 1);
  assert.equal((await service.getVersion(subject, 'latest')).version, 1);
  assert.deepEqual(await service.getAssociationsByResourceId('orders-id'), []);
});
