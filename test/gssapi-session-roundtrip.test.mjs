import assert from 'node:assert/strict';
import { registerHooks } from 'node:module';
import test from 'node:test';
import { createKafkaSaslSession, handleSaslAuthenticate, handleSaslHandshake } from '../dist/broker/scram-authenticator.js';
import { authenticateKafkaConnection } from '../dist/client/sasl.js';
import { decodeSaslAuthenticateResponse, encodeSaslAuthenticateRequest, encodeSaslHandshakeRequest } from '../dist/protocol/sasl.js';
import { createKafkaGssapiServerProvider } from '../dist/security/gssapi.js';
import { native } from './fixtures/gssapi-runtime.mjs';

test('GSSAPI client and broker complete an in-memory session', async () => {
  const runtimeUrl = new URL('./fixtures/gssapi-runtime.mjs', import.meta.url).href;
  const hooks = registerHooks({
    resolve(specifier, context, nextResolve) {
      return specifier === 'koffi' ? { url: runtimeUrl, shortCircuit: true } : nextResolve(specifier, context);
    },
  });
  native.reset();
  let provider;
  try {
    let step = 0;
    native.handlers.set('gss_init_sec_context', (args) => {
      const first = step++ === 0;
      args[2][0] = 42n;
      const oid = Buffer.from([0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02]);
      args[9][0] = { length: oid.length, elements: oid };
      args[11][0] = 32;
      args[10].value = first ? Buffer.from('client-hello') : Buffer.alloc(0);
      args[10].length = args[10].value.length;
      return first ? 1 : 0;
    });
    provider = await createKafkaGssapiServerProvider({ serviceName: 'kafka', serviceHost: 'broker.example' });
    for (const [version, customMapping] of [[0, false], [1, true], [2, true]]) {
      step = 0;
      const session = createKafkaSaslSession(['GSSAPI']);
      const mapped = [];
      const connection = {
        host: 'broker.example',
        async requestAuthentication(request) {
          if (request.apiKey === 17) {
            return { body: handleSaslHandshake(session, request.apiVersion, request.body) };
          }
          assert.equal(request.apiKey, 36);
          return { body: await handleSaslAuthenticate(session, request.apiVersion, request.body, {},
            undefined, undefined, '127.0.0.1', undefined, 0, provider, customMapping ? (credentials) => {
              mapped.push(credentials);
              return 'User:example';
            } : undefined) };
        },
      };
      await authenticateKafkaConnection(connection, [
        { apiKey: 17, minVersion: 0, maxVersion: 1 }, { apiKey: 36, minVersion: 0, maxVersion: version },
      ], { mechanism: 'gssapi', ...(customMapping ? { authorizationId: 'example' } : {}) });
      assert.equal(session.authenticated, true);
      assert.equal(session.principal, customMapping ? 'User:example' : 'User:user@EXAMPLE.COM');
      assert.equal(session.gssapiContext, undefined);
      assert.deepEqual(mapped, customMapping ? [
        { principal: 'user@EXAMPLE.COM', authorizationId: 'example', clientHost: '127.0.0.1' },
      ] : []);
    }
  } finally {
    await provider?.close();
    native.reset();
    hooks.deregister();
  }
});

test('GSSAPI broker offers the security layer when context completion has no token', async () => {
  for (const version of [0, 1, 2]) {
    let complete = false;
    let closed = 0;
    const context = {
      principal: 'user@EXAMPLE.COM',
      get complete() { return complete; },
      async step() { complete = true; return new Uint8Array(); },
      async wrap(bytes) { return Uint8Array.from(bytes); },
      async unwrap(bytes) { return Uint8Array.from(bytes); },
      async close() { closed += 1; },
    };
    const session = createKafkaSaslSession(['GSSAPI']);
    handleSaslHandshake(session, 1, encodeSaslHandshakeRequest('GSSAPI'));
    const authenticate = async (bytes) => decodeSaslAuthenticateResponse(version, await handleSaslAuthenticate(
      session, version, encodeSaslAuthenticateRequest(version, bytes), {},
      undefined, undefined, '', undefined, 0, { createContext: () => context },
    ));
    const offer = await authenticate(Uint8Array.of(1));
    assert.equal(offer.errorCode, 0);
    assert.deepEqual(offer.authBytes, Uint8Array.of(1, 1, 0, 0));
    assert.equal((await authenticate(Uint8Array.of(1, 0, 0, 0))).errorCode, 0);
    assert.equal(session.principal, 'User:user@EXAMPLE.COM');
    assert.equal(closed, 1);
  }
});
