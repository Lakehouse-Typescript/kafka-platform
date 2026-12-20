import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryService } from '../dist/schema-registry/index.js';

function serviceFor(t) {
  const service = new SchemaRegistryService({store: new InMemoryRegistryStore(), modeMutability: true});
  t.after(() => service.close());
  return service;
}

const schema = {schemaType: 'AVRO', schema: JSON.stringify({type: 'record', name: 'Order', fields: [
  {name: 'id', type: 'string'},
]})};

test('configuration normalizes metadata and rule sets before applying overrides', async (t) => {
  const service = serviceFor(t);
  const rule = (name) => ({name, type: 'CEL', kind: 'CONDITION', mode: 'WRITE', expr: 'true',
    tags: ['z', 'a', 'z'], params: {z: 'last', a: 'first'}});
  await service.putConfig({
    defaultMetadata: {properties: {owner: 'default', region: 'eu'}, tags: {id: ['z', 'a', 'z']}, sensitive: ['z', 'a', 'z']},
    overrideMetadata: {properties: {owner: 'platform'}},
    defaultRuleSet: {domainRules: [rule('defaultCheck')]},
    overrideRuleSet: {domainRules: [rule('platformCheck')]},
  });
  const config = await service.getConfig();
  assert.deepEqual(config.defaultMetadata.tags.id, ['a', 'z']);
  assert.deepEqual(config.defaultMetadata.sensitive, ['a', 'z']);
  assert.deepEqual(config.defaultRuleSet.domainRules[0].tags, ['a', 'z']);
  assert.deepEqual(Object.keys(config.overrideRuleSet.domainRules[0].params), ['a', 'z']);
  const registered = await service.register('orders', {...schema,
    metadata: {properties: {owner: 'caller', version: 'one'}, sensitive: ['b']},
    ruleSet: {domainRules: [rule('callerCheck')]},
  });
  assert.equal(registered.version, 1);
  const version = await service.getVersion('orders', 1);
  assert.deepEqual(version.metadata.properties, {owner: 'platform', region: 'eu', version: 'one'});
  assert.deepEqual(version.metadata.sensitive, ['a', 'b', 'z']);
  assert.deepEqual(version.ruleSet.domainRules.map(({name}) => name), ['defaultCheck', 'callerCheck', 'platformCheck']);
});

test('reference formatting and reverse lookups respect contexts and deleted versions', async (t) => {
  const service = serviceFor(t);
  const base = {schemaType: 'AVRO', schema: JSON.stringify({type: 'record', name: 'Detail', namespace: 'shop',
    fields: [{name: 'id', type: 'long'}]})};
  const parent = {schemaType: 'AVRO', schema: JSON.stringify({type: 'record', name: 'Order',
    fields: [{name: 'detail', type: 'shop.Detail'}]}),
  references: [{name: 'shop.Detail', subject: 'base', version: 1}]};
  await service.register('base', base);
  await service.register(':team:base', base);
  const defaultParent = await service.register('orders', parent);
  const teamParent = await service.register(':team:orders', parent);
  assert.deepEqual(await service.getReferencedBy('base', 1), [defaultParent.id]);
  assert.deepEqual(await service.getReferencedBy(':team:base', 1), [teamParent.id]);
  const qualified = await service.getVersion(':team:orders', 1, {referenceFormat: 'qualified'});
  assert.equal(qualified.references[0].subject, ':team:base');
  const resolved = await service.getVersion(':team:orders', 1, {format: 'RESOLVED', referenceFormat: 'qualified'});
  assert.equal(JSON.parse(resolved.schema).fields[0].type.name, 'shop.Detail');
  assert.equal(resolved.references[0].subject, ':team:base');
  assert.equal((await service.getVersion('orders', 1, {referenceFormat: 'qualified'})).references[0].subject, 'base');
  await service.deleteSubject(':team:orders');
  assert.deepEqual(await service.getReferencedBy(':team:base', 1), []);
  assert.deepEqual(await service.getReferencedBy(':team:base', 1, true), [teamParent.id]);
  assert.deepEqual(await service.getReferencedBy('base', 1), [defaultParent.id]);
});
