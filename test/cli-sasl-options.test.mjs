import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { loadSaslModuleExport, parseInterBrokerSasl, parseSaslMechanisms } from '../dist/bin/sasl-options.js';

test('SASL mechanism lists accept supported names once', () => {
  assert.equal(parseSaslMechanisms(undefined), undefined);
  assert.equal(parseSaslMechanisms('  '), undefined);
  assert.deepEqual(parseSaslMechanisms('plain, scram-sha-256, SCRAM-SHA-512,oauthbearer,gssapi'),
    ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512', 'OAUTHBEARER', 'GSSAPI']);
  for (const value of ['PLAIN,plain', 'OTHER', 'PLAIN,']) {
    assert.throws(() => parseSaslMechanisms(value), /accepts unique/u);
  }
});

test('inter-broker SASL resolves explicit and JAAS credentials', () => {
  assert.equal(parseInterBrokerSasl(), undefined);
  for (const [name, mechanism] of [
    ['plain', 'plain'], ['SCRAM-SHA-256', 'scram-sha-256'], ['scram-sha-512', 'scram-sha-512'],
  ]) {
    assert.deepEqual(parseInterBrokerSasl(name, 'user', 'pass'), {mechanism, username: 'user', password: 'pass'});
  }
  assert.deepEqual(parseInterBrokerSasl('PLAIN', undefined, undefined, undefined, undefined, undefined,
    'Broker', 'module required username="user name" password="p\\\"ass";'),
  {mechanism: 'plain', username: 'user name', password: 'p"ass'});
  assert.deepEqual(parseInterBrokerSasl('SCRAM-SHA-256', 'override', undefined, undefined, undefined, undefined,
    'Broker', 'module required username=ignored password=from-jaas;'),
  {mechanism: 'scram-sha-256', username: 'override', password: 'from-jaas'});
  assert.deepEqual(parseInterBrokerSasl('GSSAPI', undefined, undefined, 'kafka', undefined, undefined,
    'Controller', 'module required principal="kafka/host" keyTab="/keys/krb5.keytab";'),
  {mechanism: 'gssapi', serviceName: 'kafka', principal: 'kafka/host', keytabPath: '/keys/krb5.keytab'});
  assert.deepEqual(parseInterBrokerSasl('GSSAPI'), {mechanism: 'gssapi'});
  const tokenProvider = async () => ({value: 'token'});
  assert.deepEqual(parseInterBrokerSasl('OAUTHBEARER', undefined, undefined, undefined, undefined, tokenProvider),
    {mechanism: 'oauthbearer', tokenProvider});
  assert.throws(() => parseInterBrokerSasl('GSSAPI', 'user'), /GSSAPI does not use/u);
  assert.throws(() => parseInterBrokerSasl('OAUTHBEARER'), /requires an OAuth token provider/u);
  assert.throws(() => parseInterBrokerSasl('OAUTHBEARER', 'user', undefined, undefined, undefined, tokenProvider),
    /no username\/password/u);
  assert.throws(() => parseInterBrokerSasl('PLAIN', 'user'), /requires a mechanism, username, and password/u);
  assert.throws(() => parseInterBrokerSasl('OTHER', 'user', 'pass'), /mechanism accepts/u);
});

test('SASL module loading resolves named and default exports and reports failures', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-sasl-module-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const named = join(root, 'named.mjs');
  const fallback = join(root, 'default.mjs');
  const invalid = join(root, 'invalid.mjs');
  await writeFile(named, 'export function provider() { return "named"; }\n');
  await writeFile(fallback, 'export default function () { return "default"; }\n');
  await writeFile(invalid, 'export const provider = 42;\n');
  assert.equal(await loadSaslModuleExport(undefined, 'provider', '--provider'), undefined);
  assert.equal((await loadSaslModuleExport(named, 'provider', '--provider'))(), 'named');
  assert.equal((await loadSaslModuleExport(fallback, 'provider', '--provider'))(), 'default');
  await assert.rejects(loadSaslModuleExport('', 'provider', '--provider'), /requires a module path/u);
  await assert.rejects(loadSaslModuleExport(join(root, 'missing.mjs'), 'provider', '--provider'), /Could not load/u);
  await assert.rejects(loadSaslModuleExport(invalid, 'provider', '--provider'), /must export provider/u);
});
