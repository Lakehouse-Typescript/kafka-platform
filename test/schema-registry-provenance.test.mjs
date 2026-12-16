import assert from 'node:assert/strict';
import test from 'node:test';
import { computeSchemaProvenance } from '../dist/schema-registry/schema/provenance.js';

function report(schemaType, first, second) {
  return computeSchemaProvenance('orders', [
    { version: 1, id: 1, schemaType, location: { name: 'Order', kind: 'STRUCT', children: first } },
    { version: 2, id: 2, schemaType, location: { name: 'Order', kind: 'STRUCT', children: second } },
  ], { includeInterior: true, fromVersion: 1, toVersion: 2 });
}

test('provenance preserves identities through field renames and branch reordering', () => {
  for (const [type, first, second] of [
    ['AVRO', [{ name: 'old', kind: 'STRING' }], [{ name: 'new', kind: 'STRING', aliases: ['old'] }]],
    ['PROTOBUF', [{ name: 'old', kind: 'STRING', number: 1 }], [{ name: 'new', kind: 'STRING', number: 1 }]],
    ['JSON', [
      { name: 'connect_union_field_0', kind: 'STRING', role: 'BRANCH', contentKeys: ['t:string'] },
      { name: 'connect_union_field_1', kind: 'INT', role: 'BRANCH', contentKeys: ['t:integer'] },
    ], [
      { name: 'connect_union_field_0', kind: 'INT', role: 'BRANCH', contentKeys: ['t:integer'] },
      { name: 'connect_union_field_1', kind: 'STRING', role: 'BRANCH', contentKeys: ['t:string'] },
    ]],
  ]) {
    const [before, after] = report(type, first, second).versions;
    assert.equal(after.fields[0].pid, before.fields[type === 'JSON' ? 1 : 0].pid);
    if (type === 'JSON') {assert.equal(after.fields[1].pid, before.fields[0].pid);}
  }
});

test('provenance rejects ambiguous aliases', () => {
  assert.throws(() => report('AVRO', [
    { name: 'a', kind: 'STRING' }, { name: 'b', kind: 'STRING' },
  ], [{ name: 'c', kind: 'STRING', aliases: ['a', 'b'] }]), /Ambiguous provenance/u);
});
