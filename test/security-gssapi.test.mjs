import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test, { after, beforeEach } from 'node:test';
import { native } from './fixtures/gssapi-runtime.mjs';

const runtimeUrl = new URL('./fixtures/gssapi-runtime.mjs', import.meta.url).href;
const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    return specifier === 'koffi' ? { url: runtimeUrl, shortCircuit: true } : nextResolve(specifier, context);
  },
});
after(() => hooks.deregister());
beforeEach(() => native.reset());
const load = () => import('../dist/security/gssapi.js');
const options = { serviceName: 'kafka', serviceHost: 'broker.example' };

test('GSSAPI validates client and server options before loading a library', async () => {
  const { createKafkaGssapiClientContext: client, createKafkaGssapiServerProvider: server } = await load();
  for (const input of [null, { unknown: 'x' }, { serviceName: '' }, { serviceHost: 'a\0b' }, { serviceName: 'kafka/host' }]) {
    await assert.rejects(client(input), /GSSAPI/u);
  }
  await assert.rejects(server({ ...options, credentialCache: 'cache' }), /only available to clients/u);
  assert.deepEqual(native.calls, []);
});

test('GSSAPI retries loading after library configuration or availability errors', async () => {
  const saved = process.env.KAFKA_GSSAPI_LIBRARY;
  const { createKafkaGssapiClientContext } = await load();
  try {
    process.env.KAFKA_GSSAPI_LIBRARY = ' ';
    await assert.rejects(createKafkaGssapiClientContext(options), /must name a GSSAPI library/u);
    process.env.KAFKA_GSSAPI_LIBRARY = 'test-library';
    native.failLoads = true;
    await assert.rejects(createKafkaGssapiClientContext(options), /No .*GSSAPI library/u);
    native.failLoads = false;
    const context = await createKafkaGssapiClientContext(options);
    await context.close();
    assert.equal(native.names.size, 0);
  } finally {
    if (saved === undefined) { delete process.env.KAFKA_GSSAPI_LIBRARY; }
    else { process.env.KAFKA_GSSAPI_LIBRARY = saved; }
  }
});

test('GSSAPI client negotiates, wraps and releases its resources once', async () => {
  const { createKafkaGssapiClientContext } = await load();
  const context = await createKafkaGssapiClientContext({ ...options, principal: 'user@EXAMPLE.COM',
    credentialCache: 'cache', keytabPath: 'client.keytab' });
  assert.equal(context.complete, false);
  assert.equal(Buffer.from(await context.step(Buffer.alloc(0))).toString(), 'client-hello');
  assert.equal(context.complete, false);
  assert.equal(Buffer.from(await context.step(Buffer.from('reply'))).toString(), 'client-finish');
  assert.equal(context.complete, true);
  await assert.rejects(context.step(Buffer.alloc(0)), /already complete/u);
  assert.equal(Buffer.from(await context.unwrap(await context.wrap(Buffer.from('layer')))).toString(), 'layer');
  await Promise.all([context.close(), context.close()]);
  assert.equal(native.calls.filter((name) => name === 'gss_delete_sec_context').length, 1);
  assert.ok(native.calls.includes('gss_acquire_cred_from'));
  assert.ok(native.calls.includes('gss_release_oid_set'));
  assert.ok(native.calls.includes('gss_release_cred'));
  assert.equal(native.names.size, 0);
  await assert.rejects(context.wrap(Buffer.alloc(0)), /not been established/u);
});

test('GSSAPI server exposes the principal and closes outstanding contexts', async () => {
  const { createKafkaGssapiServerProvider } = await load();
  const provider = await createKafkaGssapiServerProvider({ ...options, keytabPath: 'server.keytab' });
  const first = provider.createContext();
  const second = provider.createContext();
  assert.equal(first.principal, undefined);
  assert.equal(Buffer.from(await first.step(Buffer.from('hello'))).toString(), 'server-finish');
  assert.equal(first.complete, true);
  assert.equal(first.principal, 'user@EXAMPLE.COM');
  await assert.rejects(first.step(Buffer.alloc(0)), /already complete/u);
  assert.deepEqual(await first.unwrap(await first.wrap(Uint8Array.of(1, 2))), Uint8Array.of(1, 2));
  await second.close();
  await Promise.all([provider.close(), provider.close()]);
  assert.throws(() => provider.createContext(), /provider is closed/u);
  assert.equal(native.names.size, 0);
  assert.equal(native.calls.filter((name) => name === 'gss_release_cred').length, 1);
});

test('GSSAPI reports native failures and releases partially acquired resources', async () => {
  const { createKafkaGssapiClientContext, createKafkaGssapiServerProvider } = await load();
  native.handlers.set('gss_acquire_cred', (args) => { args[0][0] = 7; args[5][0] = 42n; return 13; });
  await assert.rejects(createKafkaGssapiServerProvider(options), /credential acquisition.*13, 7/u);
  assert.ok(native.calls.includes('gss_release_cred'));
  native.handlers.clear();
  const context = await createKafkaGssapiClientContext(options);
  await assert.rejects(context.wrap(Buffer.alloc(0)), /not been established/u);
  native.handlers.set('gss_init_sec_context', (args) => { args[0][0] = 4; return 9; });
  await assert.rejects(context.step(Buffer.alloc(0)), /client context step.*9, 4/u);
  native.handlers.set('gss_init_sec_context', (args) => {
    args[2][0] = 50n;
    args[9][0] = { length: 1, elements: Buffer.of(0) };
    return 0;
  });
  await assert.rejects(context.step(Buffer.alloc(0)), /other than Kerberos/u);
  native.handlers.set('gss_init_sec_context', (args) => { args[11][0] = 0; return 0; });
  await assert.rejects(context.step(Buffer.alloc(0)), /integrity-capable/u);
  await context.close();
});

test('GSSAPI server and security layers report native status and confidentiality', async () => {
  const { createKafkaGssapiServerProvider } = await load();
  const provider = await createKafkaGssapiServerProvider(options);
  const context = provider.createContext();
  native.handlers.set('gss_accept_sec_context', (args) => { args[0][0] = 2; return 8; });
  await assert.rejects(context.step(Buffer.alloc(0)), /server context step.*8, 2/u);
  native.handlers.set('gss_accept_sec_context', (args) => { args[8][0] = 32; return 0; });
  await assert.rejects(context.step(Buffer.alloc(0)), /no authenticated client principal/u);
  await context.close();
  const established = provider.createContext();
  native.handlers.delete('gss_accept_sec_context');
  await established.step(Buffer.alloc(0));
  native.handlers.set('gss_wrap', (args) => { args[5][0] = 1; return 0; });
  await assert.rejects(established.wrap(Buffer.of(1)), /unexpectedly enabled confidentiality/u);
  native.handlers.set('gss_unwrap', (args) => { args[4][0] = 1; return 0; });
  await assert.rejects(established.unwrap(Buffer.of(1)), /confidential security-layer/u);
  native.handlers.set('gss_wrap', () => 10);
  native.handlers.set('gss_unwrap', () => 11);
  await assert.rejects(established.wrap(Buffer.of(1)), /wrap failed.*10/u);
  await assert.rejects(established.unwrap(Buffer.of(1)), /unwrap failed.*11/u);
  await provider.close();
});

