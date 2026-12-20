import assert from 'node:assert/strict';
import { createHmac, pbkdf2Sync } from 'node:crypto';
import test from 'node:test';
import { authenticateKafkaConnection } from '../dist/client/sasl.js';
import { KafkaBrokerError, KafkaProtocolError } from '../dist/errors.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import {
  decodeSaslAuthenticateRequest,
  decodeSaslAuthenticateRequestV0,
  encodeSaslAuthenticateResponse,
  encodeSaslAuthenticateResponseV0,
  encodeSaslHandshakeResponse,
} from '../dist/protocol/sasl.js';

const apiVersions = [
  { apiKey: 17, minVersion: 0, maxVersion: 1 },
  { apiKey: 36, minVersion: 0, maxVersion: 0 },
];
const apiVersionsV2 = [
  { apiKey: 17, minVersion: 0, maxVersion: 1 },
  { apiKey: 36, minVersion: 0, maxVersion: 2 },
];

function makeConnection({
  mechanisms = ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512', 'OAUTHBEARER'],
  handshakeError = 0,
  authenticate,
  authenticationError = 0,
  authenticationMessage = null,
  sessionLifetimeMs = 0n,
} = {}) {
  const requests = [];
  let reauthenticationHandler;
  let reauthenticationLifetimeMs;
  return {
    requests,
    get reauthenticationLifetimeMs() { return reauthenticationLifetimeMs; },
    async reauthenticate() {
      assert.ok(reauthenticationHandler);
      return reauthenticationHandler();
    },
    connection: {
      setSaslReauthenticationHandler(handler, lifetimeMs) {
        reauthenticationHandler = handler;
        reauthenticationLifetimeMs = lifetimeMs;
      },
      async request(request) {
        requests.push(request);
        if (request.apiKey === 17) {
          return { body: encodeSaslHandshakeResponse(request.apiVersion, { errorCode: handshakeError, mechanisms }) };
        }
        assert.equal(request.apiKey, 36);
        const authBytes = decodeSaslAuthenticateRequest(request.apiVersion, request.body);
        const responseBytes = authenticate ? await authenticate(authBytes, requests.length - 1) : new Uint8Array();
        return {
          body: encodeSaslAuthenticateResponse(request.apiVersion, {
            errorCode: authenticationError,
            errorMessage: authenticationMessage,
            authBytes: responseBytes,
            sessionLifetimeMs,
          }),
        };
      },
    },
  };
}

function scramFinal(password, mechanism, clientFirst, serverFirst, clientFinal) {
  const [digest, length] = mechanism === 'scram-sha-256'
    ? ['sha256', 32]
    : ['sha512', 64];
  const attributes = new Map(serverFirst.split(',').map((part) => [part[0], part.slice(2)]));
  const authMessage = `${clientFirst},${serverFirst},${clientFinal}`;
  const saltedPassword = pbkdf2Sync(password, Buffer.from(attributes.get('s'), 'base64'), Number(attributes.get('i')), length, digest);
  const serverKey = createHmac(digest, saltedPassword).update('Server Key').digest();
  const signature = createHmac(digest, serverKey).update(authMessage).digest();
  return Buffer.from(`v=${signature.toString('base64')}`);
}

function validScramServer(mechanism, password, serverFirstOverride, serverFinalOverride) {
  const salt = Buffer.from('server salt');
  let firstMessage;
  let serverFirst;
  let serverNonce;
  let count = 0;
  return (bytes) => {
    const message = Buffer.from(bytes).toString('utf8');
    count += 1;
    if (count === 1) {
      assert.ok(message.startsWith('n,,n='));
      firstMessage = message.slice(3);
      const nonce = new Map(firstMessage.split(',').map((part) => [part[0], part.slice(2)])).get('r');
      serverNonce = `${nonce}server`;
      serverFirst = serverFirstOverride?.(serverNonce, salt, nonce) ?? `r=${serverNonce},s=${salt.toString('base64')},i=4096`;
      return Buffer.from(serverFirst);
    }
    assert.ok(firstMessage);
    assert.ok(serverFirst);
    assert.ok(serverNonce);
    const finalWithoutProof = `c=biws,r=${serverNonce}`;
    assert.ok(message.startsWith(`${finalWithoutProof},p=`));
    if (serverFinalOverride) {return serverFinalOverride(serverNonce, salt, firstMessage, serverFirst, finalWithoutProof);}
    return scramFinal(password, mechanism, firstMessage, serverFirst, finalWithoutProof);
  };
}

test('SASL is a no-op without credentials and validates credentials before networking', async () => {
  const unused = makeConnection();
  await authenticateKafkaConnection(unused.connection, apiVersions, undefined);
  assert.equal(unused.requests.length, 0);

  for (const options of [
    { mechanism: 'plain', username: '', password: 'secret' },
    { mechanism: 'plain', username: 'u\0ser', password: 'secret' },
    { mechanism: 'plain', username: 'user', password: 'sec\0ret' },
    { mechanism: 'scram-sha-256', username: 'user', password: 'secret', tokenAuth: 'yes' },
    { mechanism: 'oauthbearer', token: '' },
    { mechanism: 'oauthbearer', token: 'token with spaces' },
    { mechanism: 'oauthbearer', token: 'token', authorizationId: 'user\0name' },
    { mechanism: 'oauthbearer', token: 'token', extensions: { auth: 'Bearer duplicate' } },
    { mechanism: 'oauthbearer', token: 'token', extensions: { scope: 'bad\u0001value' } },
  ]) {
    await assert.rejects(authenticateKafkaConnection(unused.connection, apiVersions, options), KafkaProtocolError);
  }
  assert.equal(unused.requests.length, 0);
});

test('PLAIN sends the expected protocol payload and authenticates successfully', async () => {
  let payload;
  const fake = makeConnection({
    authenticate(bytes) {
      payload = Buffer.from(bytes);
      return Buffer.from('ok');
    },
  });
  await authenticateKafkaConnection(fake.connection, apiVersions, {
    mechanism: 'plain', username: 'user03', password: 's3cret',
  });
  assert.deepEqual(payload, Buffer.from([0, ...Buffer.from('user03'), 0, ...Buffer.from('s3cret')]));
  assert.deepEqual(fake.requests.map(({ apiKey, apiVersion, requestHeaderVersion, responseHeaderVersion }) => ({
    apiKey, apiVersion, requestHeaderVersion, responseHeaderVersion,
  })), [
    { apiKey: 17, apiVersion: 1, requestHeaderVersion: 1, responseHeaderVersion: 0 },
    { apiKey: 36, apiVersion: 0, requestHeaderVersion: 1, responseHeaderVersion: 0 },
  ]);
});

test('OAUTHBEARER sends the RFC client response and authenticates successfully', async () => {
  let payload;
  const fake = makeConnection({
    authenticate(bytes) {
      payload = Buffer.from(bytes);
      return Buffer.alloc(0);
    },
  });
  await authenticateKafkaConnection(fake.connection, apiVersions, {
    mechanism: 'oauthbearer',
    token: 'eyJhbGciOi.test-token',
    authorizationId: 'User:a,b=c',
    extensions: { scope: 'topic.read' },
  });
  assert.equal(payload.toString('utf8'),
    'n,a=User:a=2Cb=3Dc,\u0001auth=Bearer eyJhbGciOi.test-token\u0001scope=topic.read\u0001\u0001');
  assert.deepEqual(fake.requests.map(({ apiKey }) => apiKey), [17, 36]);
});

test('OAUTHBEARER refreshes its token during SaslAuthenticate v2 re-authentication', async () => {
  const tokens = [];
  const fake = makeConnection({
    sessionLifetimeMs: 1_000n,
    authenticate(bytes) {
      tokens.push(Buffer.from(bytes).toString('utf8'));
      return Buffer.alloc(0);
    },
  });
  let tokenNumber = 0;
  await authenticateKafkaConnection(fake.connection, apiVersionsV2, {
    mechanism: 'oauthbearer',
    tokenProvider: () => `fresh-token-${++tokenNumber}`,
  });

  assert.equal(fake.reauthenticationLifetimeMs, 1_000);
  await fake.reauthenticate();
  assert.equal(tokens.length, 2);
  assert.match(tokens[0], /Bearer fresh-token-1/u);
  assert.match(tokens[1], /Bearer fresh-token-2/u);
  assert.deepEqual(fake.requests.map(({ apiKey }) => apiKey), [17, 36, 17, 36]);
  assert.deepEqual(fake.requests.filter(({ apiKey }) => apiKey === 36).map((request) => ({
    apiVersion: request.apiVersion,
    requestHeaderVersion: request.requestHeaderVersion,
    responseHeaderVersion: request.responseHeaderVersion,
  })), [
    { apiVersion: 2, requestHeaderVersion: 2, responseHeaderVersion: 1 },
    { apiVersion: 2, requestHeaderVersion: 2, responseHeaderVersion: 1 },
  ]);
});

test('OAUTHBEARER completes the failure challenge exchange', async () => {
  const requests = [];
  let authenticateRequests = 0;
  const fake = makeConnection();
  fake.connection.request = async (request) => {
    requests.push(request);
    if (request.apiKey === 17) {
      return { body: encodeSaslHandshakeResponse(1, { errorCode: 0, mechanisms: ['OAUTHBEARER'] }) };
    }
    authenticateRequests += 1;
    const authBytes = decodeSaslAuthenticateRequestV0(request.body);
    if (authenticateRequests === 1) {
      assert.ok(Buffer.from(authBytes).toString('utf8')
        .startsWith(`n,,${String.fromCharCode(1)}auth=Bearer`));
      return { body: encodeSaslAuthenticateResponseV0({
        errorCode: 0, errorMessage: null, authBytes: Buffer.from('{"status":"invalid_token"}'),
      }) };
    }
    assert.deepEqual(Buffer.from(authBytes), Buffer.from([1]));
    return { body: encodeSaslAuthenticateResponseV0({
      errorCode: 58, errorMessage: '{"status":"invalid_token"}', authBytes: Buffer.alloc(0),
    }) };
  };

  await assert.rejects(authenticateKafkaConnection(fake.connection, apiVersions, {
    mechanism: 'oauthbearer', token: 'expired.token',
  }), (error) => error instanceof KafkaBrokerError && error.errorCode === 58);
  assert.deepEqual(requests.map(({ apiKey }) => apiKey), [17, 36, 36]);
});

test('SASL handshake and authentication errors surface broker details', async () => {
  const handshakeFailure = makeConnection({ handshakeError: 33 });
  await assert.rejects(
    authenticateKafkaConnection(handshakeFailure.connection, apiVersions, {
      mechanism: 'plain', username: 'user03', password: 'secret',
    }),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 33,
  );

  const noMechanism = makeConnection({ mechanisms: ['SCRAM-SHA-256'] });
  await assert.rejects(
    authenticateKafkaConnection(noMechanism.connection, apiVersions, {
      mechanism: 'plain', username: 'user03', password: 'secret',
    }),
    /does not offer SASL mechanism PLAIN/u,
  );

  const authFailure = makeConnection({ authenticationError: 58, authenticationMessage: 'bad password' });
  await assert.rejects(
    authenticateKafkaConnection(authFailure.connection, apiVersions, {
      mechanism: 'plain', username: 'user03', password: 'secret',
    }),
    (error) => error instanceof KafkaBrokerError && /58: bad password/u.test(error.message),
  );
});

test('SCRAM authenticates SHA-256 and SHA-512 exchanges, escaping names and supporting token auth', async () => {
  for (const [mechanism, options] of [
    ['scram-sha-256', { username: 'a,b=c', tokenAuth: true }],
    ['scram-sha-512', { username: 'user03' }],
  ]) {
    const password = 'correct horse battery staple';
    const fake = makeConnection({ authenticate: validScramServer(mechanism, password) });
    await authenticateKafkaConnection(fake.connection, apiVersions, {
      mechanism, username: options.username, password, ...options,
    });
    const first = Buffer.from(decodeSaslAuthenticateRequestV0(fake.requests[1].body)).toString('utf8');
    assert.ok(first.startsWith('n,,n='));
    if (options.tokenAuth) {assert.match(first, /,tokenauth=true$/u);}
    if (options.username.includes(',')) {assert.match(first, /n=a=2Cb=3Dc/u);}
    assert.equal(fake.requests.length, 3);
  }
});

test('SCRAM rejects malformed, replayed, unsupported, and unverifiable server exchanges', async () => {
  const cases = [
    { label: 'malformed attribute', first: (nonce) => `r=${nonce},x` },
    { label: 'repeated attribute', first: (nonce) => `r=${nonce},r=duplicate,s=c2FsdA==,i=4096` },
    { label: 'mandatory extension', first: (nonce) => `m=required,r=${nonce},s=c2FsdA==,i=4096` },
    { label: 'missing nonce', first: () => 's=c2FsdA==,i=4096' },
    { label: 'short nonce', first: (_serverNonce, _salt, nonce) => `r=${nonce},s=c2FsdA==,i=4096` },
    { label: 'invalid salt syntax', first: (nonce) => `r=${nonce},s=***,i=4096` },
    { label: 'invalid salt encoding', first: (nonce) => `r=${nonce},s=AB==,i=4096` },
    { label: 'missing salt', first: (nonce) => `r=${nonce},i=4096` },
    { label: 'missing iterations', first: (nonce) => `r=${nonce},s=c2FsdA==` },
    { label: 'invalid iteration', first: (nonce) => `r=${nonce},s=c2FsdA==,i=4095` },
    { label: 'too many iterations', first: (nonce) => `r=${nonce},s=c2FsdA==,i=16385` },
    { label: 'noninteger iterations', first: (nonce) => `r=${nonce},s=c2FsdA==,i=NaN` },
  ];
  for (const entry of cases) {
    const fake = makeConnection({
      authenticate: validScramServer('scram-sha-256', 'password', (nonce, salt, clientNonce) =>
        entry.first(nonce, salt, clientNonce)),
    });
    await assert.rejects(authenticateKafkaConnection(fake.connection, apiVersions, {
      mechanism: 'scram-sha-256', username: 'user03', password: 'password',
    }), { name: 'KafkaProtocolError' }, entry.label);
  }

  const invalidUtf8 = makeConnection({ authenticate: () => Buffer.from([0xff]) });
  await assert.rejects(authenticateKafkaConnection(invalidUtf8.connection, apiVersions, {
    mechanism: 'scram-sha-256', username: 'user03', password: 'password',
  }), /invalid UTF-8/u);

  const signatureMismatch = makeConnection({
    authenticate: validScramServer('scram-sha-256', 'password', undefined, () =>
      Buffer.from(`v=${Buffer.alloc(32, 0x7f).toString('base64')}`)),
  });
  await assert.rejects(authenticateKafkaConnection(signatureMismatch.connection, apiVersions, {
    mechanism: 'scram-sha-256', username: 'user03', password: 'password',
  }), /signature did not match/u);

  const serverError = makeConnection();
  let calls = 0;
  serverError.connection.request = async (request) => {
    serverError.requests.push(request);
    if (request.apiKey === 17) {
      return { body: encodeSaslHandshakeResponse(1, { errorCode: 0, mechanisms: ['SCRAM-SHA-256'] }) };
    }
    calls += 1;
    const authBytes = decodeSaslAuthenticateRequestV0(request.body);
    if (calls === 1) {
      const first = Buffer.from(authBytes).toString('utf8');
      const nonce = new Map(first.slice(3).split(',').map((part) => [part[0], part.slice(2)])).get('r');
      return { body: encodeSaslAuthenticateResponseV0({
        errorCode: 0, errorMessage: null,
        authBytes: Buffer.from(`r=${nonce}-server,s=c2FsdA==,i=4096`),
      }) };
    }
    return { body: encodeSaslAuthenticateResponseV0({
      errorCode: 0, errorMessage: null,
      authBytes: Buffer.from('e=invalid-proof'),
    }) };
  };
  await assert.rejects(authenticateKafkaConnection(serverError.connection, apiVersions, {
    mechanism: 'scram-sha-256', username: 'user03', password: 'password',
  }), /authentication failed: invalid-proof/u);
});

test('SASL response decoders preserve broker payloads', () => {
  const request = new KafkaEncoder().writeBytes(Buffer.from('response')).toUint8Array();
  assert.deepEqual(Array.from(decodeSaslAuthenticateRequestV0(request)), Array.from(Buffer.from('response')));
  const handshake = new KafkaDecoder(encodeSaslHandshakeResponse(1, { errorCode: 0, mechanisms: ['PLAIN'] }));
  assert.equal(handshake.readInt16(), 0);
  assert.deepEqual(handshake.readArray((input) => input.readString()), ['PLAIN']);
  handshake.expectEnd('handshake');
});
