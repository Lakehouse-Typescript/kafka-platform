import assert from 'node:assert/strict';
import test from 'node:test';
import { computeSchemaProvenance } from '../dist/schema-registry/schema/provenance.js';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const root = (children, name = 'Order', extra = {}) => ({ name, kind: 'STRUCT', nativeNames: [name], children, ...extra });
const version = (number, schemaType, location) => ({ version: number, id: number, schemaType, location });
const report = (schemaType, before, after) => computeSchemaProvenance('orders', [
  version(1, schemaType, root(before)), version(2, schemaType, root(after)),
], { includeInterior: true, fromVersion: 1, toVersion: 2 }).versions;
const branch = (name, contentKeys, branchTitle) => ({ name, kind: 'SCALAR', role: 'BRANCH', contentKeys, branchTitle });

function nativeReport(provider, sources) {
  const history = sources.map((source, index) => version(index + 1, provider.schemaType,
    provider.locationTree(provider.parse(source))));
  return computeSchemaProvenance('orders', history, { includeInterior: true, fromVersion: 1, toVersion: sources.length }).versions;
}

test('native JSON and Avro schemas retain identities through compatible evolution', () => {
  const json = new JsonSchemaProvider();
  const jsonSchema = (branches) => JSON.stringify({ type: 'object', properties: { value: { anyOf: branches } } });
  const [before, after] = nativeReport(json, [
    jsonSchema([{ type: 'integer' }, { type: 'string' }]),
    jsonSchema([{ type: 'string' }, { type: 'number' }]),
  ]);
  assert.deepEqual(after.fields.map(({ pid }) => pid), [before.fields[0].pid, before.fields[2].pid, before.fields[1].pid]);

  const avro = new AvroSchemaProvider();
  const avroSchema = (name, aliases) => JSON.stringify({ type: 'record', name: 'Order', namespace: 'shop', fields: [
    { name: 'customer', type: { type: 'record', name, aliases, fields: [{ name: 'id', type: 'string' }] } },
    { name: 'previous', type: name },
  ] });
  const [oldAvro, newAvro] = nativeReport(avro, [avroSchema('Customer', []), avroSchema('Client', ['Customer'])]);
  assert.deepEqual(newAvro.fields.map(({ pid }) => pid), oldAvro.fields.map(({ pid }) => pid));
});

test('native Protobuf oneofs preserve the strongest identity when merged', () => {
  const provider = new ProtobufSchemaProvider();
  const prefix = 'syntax = "proto3"; message Order { ';
  const [before, after] = nativeReport(provider, [
    prefix + 'oneof first { string a = 1; int32 b = 2; } oneof second { string c = 3; int32 d = 4; } string id = 5; }',
    prefix + 'oneof merged { string a = 1; int32 b = 2; string c = 3; int32 d = 4; } string name = 5; }',
  ]);
  const identities = (entry) => new Map(entry.fields.map(({ path, pid }) => [path.join('.'), pid]));
  const oldIds = identities(before);
  const newIds = identities(after);
  for (const path of ['0', '0.0', '0.1']) {assert.equal(newIds.get(path), oldIds.get(path));}
  assert.equal(newIds.get('1'), oldIds.get('2'));
});

test('JSON provenance follows named, promoted, titled and positional union branches', () => {
  const cases = [
    [branch('named', ['t:string']), branch('named', ['t:boolean'])],
    [branch('connect_union_field_0', ['t:string']), branch('connect_union_field_1', ['t:string'])],
    [branch('connect_union_field_0', ['t:integer']), branch('connect_union_field_1', ['t:number'])],
    [branch('old', ['p:old'], 'Address'), branch('new', ['p:new'], 'Address')],
    [branch('connect_union_field_0', ['p:id', 't:integer']), branch('connect_union_field_0', ['p:id', 't:string'])],
  ];
  for (const [before, after] of cases) {
    const [first, second] = report('JSON', [before], [after]);
    assert.equal(second.fields[0].pid, first.fields[0].pid, JSON.stringify([before, after]));
  }
  const [first, second] = report('JSON', [
    branch('connect_union_field_0', ['t:integer']), branch('connect_union_field_1', ['t:number']),
  ], [branch('connect_union_field_2', ['t:number'])]);
  assert.equal(second.fields[0].pid, first.fields[1].pid);

  const [nullableBefore, nullableAfter] = report('JSON',
    [branch('connect_union_field_0', ['t:integer', 't:null', 't:boolean'])],
    [branch('connect_union_field_1', ['t:number', 't:null', 't:boolean'])]);
  assert.equal(nullableAfter.fields[0].pid, nullableBefore.fields[0].pid);
});

test('Avro provenance follows named types and promotions and rejects ambiguous continuations', () => {
  const named = (name) => ({ name, kind: 'STRUCT', role: 'NAMED_TYPE' });
  const [first, second] = report('AVRO', [named('old.Customer'), branch('int', [])],
    [named('new.Customer'), branch('long', [])]);
  assert.deepEqual(second.fields.map(({ pid }) => pid), first.fields.map(({ pid }) => pid));
  assert.throws(() => report('AVRO', [named('a.Customer'), named('b.Customer')], [named('c.Customer')]), /short name/u);
  assert.throws(() => report('AVRO', [branch('int', []), branch('long', [])], [branch('double', [])]), /promotion matches/u);
  const field = (name, aliases = []) => ({ name, aliases, kind: 'SCALAR' });
  assert.throws(() => report('AVRO', [field('old')], [field('a', ['old']), field('b', ['old'])]),
    /multiple entities continue/u);
  assert.throws(() => report('AVRO', [], [{ name: null, kind: 'SCALAR' }]), /no name or field number/u);
  assert.throws(() => report('AVRO', [], [field('duplicate'), field('duplicate')]), /multiple entities have identity/u);
});

test('Protobuf oneofs retain the strongest overlap through splits and merges', () => {
  const oneof = (name, memberNumbers) => ({ name, kind: 'UNION', memberNumbers, role: 'FIELD' });
  const field = (name, number) => ({ name, kind: 'SCALAR', number });
  const [first, second] = report('PROTOBUF',
    [oneof('first', [1, 2]), oneof('second', [3, 4]), field('old', 5)],
    [oneof('merged', [1, 2, 3, 4]), field('renamed', 5), field('new', 6)]);
  assert.equal(second.fields[0].pid, first.fields[0].pid);
  assert.equal(second.fields[1].pid, first.fields[2].pid);
  assert.notEqual(second.fields[2].pid, first.fields[2].pid);
  const [splitBefore, splitAfter] = report('PROTOBUF', [oneof('original', [1, 2, 3])],
    [oneof('larger', [1, 2]), oneof('smaller', [3])]);
  assert.equal(splitAfter.fields[0].pid, splitBefore.fields[0].pid);
  assert.notEqual(splitAfter.fields[1].pid, splitBefore.fields[0].pid);
});

test('provenance traverses arrays, maps and named uses while tracking gaps and type changes', () => {
  const nested = { name: 'items', kind: 'ARRAY<STRUCT>', nativeNames: ['items'], children: [
    { name: null, kind: 'STRUCT', role: 'ELEMENT', nativeNames: [null], children: [
      { name: 'map', kind: 'MAP<SCALAR, STRUCT>', nativeNames: ['map'], entryNames: null, children: [
        { name: null, kind: 'SCALAR', role: 'ELEMENT' },
        { name: null, kind: 'STRUCT', role: 'ELEMENT', typeUse: { name: 'Customer', aliases: ['Client'] },
          nativeNames: null, children: [{ name: 'id', kind: 'SCALAR', nativeNames: ['id'] }] },
      ] },
    ] },
  ] };
  const history = [
    version(1, 'AVRO', root([nested])), version(3, 'AVRO', root([nested])),
    version(4, 'JSON', root([nested])), version(5, 'PROTOBUF', root([nested])),
    version(6, 'PROTOBUF', root([nested], 'Other')),
  ];
  const result = computeSchemaProvenance('orders', history, { includeInterior: true, fromVersion: 1, toVersion: 6 });
  assert.deepEqual(result.missingVersions, [2]);
  assert.deepEqual(result.versions[0].fields.map(({ path }) => path), [[0], [0, 0, 0], [0, 0, 0, 1], [0, 0, 0, 1, 0]]);
  assert.equal(result.versions[0].fields[2].names, null);
  assert.deepEqual(result.versions[1].fields.map(({ pid }) => pid), result.versions[0].fields.map(({ pid }) => pid));
  assert.notEqual(result.versions[2].fields[0].pid, result.versions[1].fields[0].pid);
  assert.notEqual(result.versions[4].fields[0].pid, result.versions[3].fields[0].pid);
  const filtered = computeSchemaProvenance('orders', history, { includeInterior: false, fromVersion: 6, toVersion: 1 });
  assert.deepEqual(filtered.versions.map(({ version }) => version), [1, 6]);
  const largeGap = computeSchemaProvenance('orders', [version(1, 'JSON', root([])), version(200, 'JSON', root([]))],
    { includeInterior: true, fromVersion: 1, toVersion: 200 });
  assert.equal(largeGap.missingVersions.length, 100);
  assert.equal(largeGap.missingVersions.at(-1), 0);
});

test('provenance limits nested schema depth', () => {
  let nested = { name: 'leaf', kind: 'SCALAR' };
  for (let index = 0; index < 102; index += 1) {nested = { name: 'nested', kind: 'STRUCT', children: [nested] };}
  assert.throws(() => computeSchemaProvenance('orders', [version(1, 'JSON', root([nested]))],
    { includeInterior: true, fromVersion: 1, toVersion: 1 }), (error) => error.errorCode === 42218);
});

test('provenance enforces location limits for versions and reports', () => {
  const children = Array.from({ length: 100001 }, (_, index) => ({ name: `field${index}`, kind: 'SCALAR' }));
  const options = { includeInterior: false, fromVersion: 1, toVersion: 6 };
  const checkLimit = (history, message) => assert.throws(() => computeSchemaProvenance('orders', history, options),
    (error) => error.errorCode === 42218 && error.message.includes(message));

  checkLimit([version(1, 'JSON', root(children))], 'Version 1 has more than 100000');
  const withReference = [...children.slice(0, 99999), {
    name: 'reference', kind: 'STRUCT', typeUse: { name: 'Customer' }, children: [],
  }];
  checkLimit([version(1, 'AVRO', root(withReference))], 'Version 1 has more than 100000');
  const fullVersion = root(children.slice(0, 100000));
  const history = Array.from({ length: 5 }, (_, index) => version(index + 1, index % 2 ? 'AVRO' : 'JSON', fullVersion));
  history.push(version(6, 'AVRO', root(children.slice(0, 1))));
  checkLimit(history, 'Provenance report has more than 500000');
});
