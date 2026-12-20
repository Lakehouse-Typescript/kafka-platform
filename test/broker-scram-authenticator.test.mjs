import assert from 'node:assert/strict';
import { createHash, createHmac, pbkdf2Sync } from 'node:crypto';
import test from 'node:test';
import { createKafkaSaslSession, handleSaslAuthenticate, handleSaslHandshake } from '../dist/broker/scram-authenticator.js';
import {
  decodeSaslAuthenticateResponse,
  decodeSaslAuthenticateResponseV0,
  decodeSaslHandshakeResponse,
  encodeSaslAuthenticateRequest,
  encodeSaslAuthenticateRequestV0,
  encodeSaslHandshakeRequest,
} from '../dist/protocol/sasl.js';

function scramCredential(user = 'user03', password = 's3cret', name = 'SCRAM-SHA-256') {
  const sha256 = name === 'SCRAM-SHA-256';
  const digest = sha256 ? 'sha256' : 'sha512';
  const keyLength = sha256 ? 32 : 64;
  const salt = Buffer.from('fixed salt for test');
  const saltedPassword = pbkdf2Sync(password, salt, 4096, keyLength, digest);
  const clientKey = createHmac(digest, saltedPassword).update('Client Key').digest();
  const storedKey = createHash(digest).update(clientKey).digest();
  const serverKey = createHmac(digest, saltedPassword).update('Server Key').digest();
  return {
    type: 'user-scram-credential', name: user, mechanism: sha256 ? 1 : 2,
    salt, storedKey, serverKey, iterations: 4096,
  };
}

function logManager({ credential, token } = {}) {
  return {
    getScramCredential(user, mechanism) {
      return credential?.name === user && credential.mechanism === mechanism ? credential : undefined;
    },
    getDelegationToken(user) {
      return token?.user === user ? token : undefined;
    },
  };
}

function sessionFor(mechanism = 'SCRAM-SHA-256') {
  const session = createKafkaSaslSession([mechanism]);
  const response = decodeSaslHandshakeResponse(handleSaslHandshake(
    session, 1, encodeSaslHandshakeRequest(mechanism),
  ));
  assert.deepEqual(response, { errorCode: 0, mechanisms: [mechanism] });
  return session;
}

function auth(session, authBytes, manager = logManager(), secret) {
  return decodeSaslAuthenticateResponseV0(handleSaslAuthenticate(
    session, 0, encodeSaslAuthenticateRequestV0(authBytes), manager, secret,
  ));
}

function begin(session, manager = logManager(), first = 'n,,n=user03,r=clientNonce', secret) {
  return auth(session, Buffer.from(first, 'utf8'), manager, secret);
}

function validProof(firstBare, serverFirst, password, mechanism = 'SCRAM-SHA-256') {
  const sha256 = mechanism === 'SCRAM-SHA-256';
  const digest = sha256 ? 'sha256' : 'sha512';
  const keyLength = sha256 ? 32 : 64;
  const attrs = new Map(serverFirst.split(',').map((part) => [part[0], part.slice(2)]));
  const noProof = `c=biws,r=${attrs.get('r')}`;
  const authMessage = `${firstBare},${serverFirst},${noProof}`;
  const saltedPassword = pbkdf2Sync(password, Buffer.from(attrs.get('s'), 'base64'), Number(attrs.get('i')), keyLength, digest);
  const clientKey = createHmac(digest, saltedPassword).update('Client Key').digest();
  const storedKey = createHash(digest).update(clientKey).digest();
  const signature = createHmac(digest, storedKey).update(authMessage).digest();
  const proof = Buffer.from(clientKey.map((byte, index) => byte ^ signature[index]));
  const serverKey = createHmac(digest, saltedPassword).update('Server Key').digest();
  const serverSignature = createHmac(digest, serverKey).update(authMessage).digest();
  return { message: `${noProof},p=${proof.toString('base64')}`, serverSignature };
}

test('SASL sessions and handshake state report errors and allowed mechanisms', () => {
  const anonymous = createKafkaSaslSession();
  assert.deepEqual(anonymous, {
    mechanisms: [], required: false, authenticated: true, principal: 'User:ANONYMOUS', failed: false,
    tlsAuthenticated: false, tlsEncrypted: false,
    selectedMechanism: undefined, tokenAuthenticated: false, scramExchange: undefined, oauthBearerError: undefined,
    clientSoftwareName: null, clientSoftwareVersion: null, reauthenticating: false, sessionLifetimeMs: 0,
    credentialSessionLifetimeMs: undefined, reauthenticationDeadlineMs: undefined,
    gssapiContext: undefined, gssapiPhase: undefined,
  });
  const required = createKafkaSaslSession(['SCRAM-SHA-256']);
  assert.equal(required.required, true);
  assert.equal(required.authenticated, false);

  const malformed = createKafkaSaslSession(['SCRAM-SHA-256']);
  const malformedResponse = decodeSaslHandshakeResponse(handleSaslHandshake(malformed, 2, new Uint8Array()));
  assert.equal(malformedResponse.errorCode, 42);
  assert.equal(malformed.failed, true);

  const unsupported = createKafkaSaslSession(['SCRAM-SHA-256']);
  assert.equal(decodeSaslHandshakeResponse(handleSaslHandshake(
    unsupported, 1, encodeSaslHandshakeRequest('PLAIN'),
  )).errorCode, 33);
  assert.equal(unsupported.failed, true);

  const repeated = sessionFor();
  assert.equal(decodeSaslHandshakeResponse(handleSaslHandshake(
    repeated, 1, encodeSaslHandshakeRequest('SCRAM-SHA-256'),
  )).errorCode, 34);
  assert.equal(repeated.failed, true);
});

test('SASL authenticate validates version, state, and request framing', () => {
  const session = createKafkaSaslSession(['SCRAM-SHA-256']);
  assert.equal(decodeSaslAuthenticateResponse(1, handleSaslAuthenticate(
    session, 1, new Uint8Array(), logManager(),
  )).errorCode, 34);
  assert.equal(session.failed, true);

  assert.equal(auth(session, Buffer.from('n,,n=user03,r=nonce')).errorCode, 34);
  assert.equal(session.failed, true);

  const malformed = sessionFor();
  assert.equal(decodeSaslAuthenticateResponseV0(handleSaslAuthenticate(
    malformed, 0, Uint8Array.of(0, 0, 0, 5, 1), logManager(),
  )).errorCode, 42);
  assert.equal(malformed.failed, true);

  const authenticated = createKafkaSaslSession();
  assert.equal(auth(authenticated, Buffer.from('anything')).errorCode, 34);
});

test('SaslAuthenticate reports bounded lifetimes and permits a completed re-authentication', async () => {
  const session = sessionFor('OAUTHBEARER');
  const clientResponse = Buffer.from('n,,\u0001auth=Bearer first.token\u0001\u0001', 'utf8');
  const authenticate = async (maxReauthenticationMs) => decodeSaslAuthenticateResponse(2,
    await handleSaslAuthenticate(
      session,
      2,
      encodeSaslAuthenticateRequest(2, clientResponse),
      logManager(),
      undefined,
      undefined,
      '127.0.0.1',
      async () => ({ principal: 'User:user03', sessionLifetimeMs: 250 }),
      maxReauthenticationMs,
    ));

  const first = await authenticate(500);
  assert.equal(first.errorCode, 0);
  assert.equal(first.sessionLifetimeMs, 250n);
  assert.equal(session.authenticated, true);

  const handshake = decodeSaslHandshakeResponse(handleSaslHandshake(
    session, 1, encodeSaslHandshakeRequest('OAUTHBEARER'),
  ));
  assert.equal(handshake.errorCode, 0);
  assert.equal(session.authenticated, false);
  assert.equal(session.reauthenticating, true);

  const second = await authenticate(500);
  assert.equal(second.errorCode, 0);
  assert.equal(second.sessionLifetimeMs, 250n);
  assert.equal(session.authenticated, true);
  assert.equal(session.reauthenticating, false);

  const capped = sessionFor('OAUTHBEARER');
  const cappedResponse = decodeSaslAuthenticateResponse(2, await handleSaslAuthenticate(
    capped,
    2,
    encodeSaslAuthenticateRequest(2, clientResponse),
    logManager(),
    undefined,
    undefined,
    '127.0.0.1',
    async () => ({ principal: 'User:user03', sessionLifetimeMs: 250 }),
    100,
  ));
  assert.equal(cappedResponse.sessionLifetimeMs, 100n);
});

test('PLAIN authenticates through the configured callback and records its principal', async () => {
  const session = sessionFor('PLAIN');
  const seen = [];
  const response = decodeSaslAuthenticateResponseV0(await handleSaslAuthenticate(
    session,
    0,
    encodeSaslAuthenticateRequestV0(Buffer.from('service\0user03\0s3cret', 'utf8')),
    logManager(),
    undefined,
    async (credentials) => {
      seen.push(credentials);
      return credentials.username === 'user03' && credentials.password === 's3cret'
        ? 'User:user03'
        : null;
    },
    '192.0.2.8',
  ));

  assert.equal(response.errorCode, 0);
  assert.deepEqual(Buffer.from(response.authBytes), Buffer.alloc(0));
  assert.deepEqual(seen, [{
    authorizationId: 'service', username: 'user03', password: 's3cret', clientHost: '192.0.2.8',
  }]);
  assert.equal(session.authenticated, true);
  assert.equal(session.principal, 'User:user03');
  assert.equal(session.tokenAuthenticated, false);
  assert.equal(session.failed, false);
});

test('PLAIN rejects malformed payloads, rejected credentials, and callback errors', async () => {
  const invalidPayloads = [
    Buffer.from('user03\0s3cret', 'utf8'),
    Buffer.from('\0\0s3cret', 'utf8'),
    Buffer.from('\0user03\0s3cret\0extra', 'utf8'),
    Buffer.from([0, 0xff, 0, 1]),
  ];
  for (const payload of invalidPayloads) {
    const session = sessionFor('PLAIN');
    const response = decodeSaslAuthenticateResponseV0(await handleSaslAuthenticate(
      session, 0, encodeSaslAuthenticateRequestV0(payload), logManager(), undefined,
      () => assert.fail('malformed credentials must not reach the callback'),
    ));
    assert.equal(response.errorCode, 58);
    assert.equal(response.errorMessage, 'PLAIN authentication failed.');
    assert.equal(session.failed, true);
  }

  for (const authenticator of [() => null, async () => { throw new Error('credential store unavailable'); }]) {
    const session = sessionFor('PLAIN');
    const response = decodeSaslAuthenticateResponseV0(await handleSaslAuthenticate(
      session, 0, encodeSaslAuthenticateRequestV0(Buffer.from('\0user03\0bad', 'utf8')),
      logManager(), undefined, authenticator,
    ));
    assert.equal(response.errorCode, 58);
    assert.equal(response.errorMessage, 'PLAIN authentication failed.');
    assert.equal(session.failed, true);
  }
});

test('OAUTHBEARER validates the bearer exchange and maps the token principal', async () => {
  const session = sessionFor('OAUTHBEARER');
  const seen = [];
  const firstMessage = 'n,a=User:a=2Cb=3Dc,\u0001auth=Bearer eyJhbGciOi.test.signature' +
    '\u0001scope=topic.read\u0001\u0001';
  const response = decodeSaslAuthenticateResponseV0(await handleSaslAuthenticate(
    session,
    0,
    encodeSaslAuthenticateRequestV0(Buffer.from(firstMessage, 'utf8')),
    logManager(),
    undefined,
    undefined,
    '192.0.2.9',
    async (credentials) => {
      seen.push(credentials);
      return credentials.token === 'eyJhbGciOi.test.signature' ? credentials.authorizationId : null;
    },
  ));

  assert.equal(response.errorCode, 0);
  assert.deepEqual(Buffer.from(response.authBytes), Buffer.alloc(0));
  assert.deepEqual(seen, [{
    token: 'eyJhbGciOi.test.signature',
    authorizationId: 'User:a,b=c',
    extensions: { scope: 'topic.read' },
    clientHost: '192.0.2.9',
  }]);
  assert.equal(session.authenticated, true);
  assert.equal(session.principal, 'User:a,b=c');
  assert.equal(session.failed, false);
});

test('OAUTHBEARER rejects invalid tokens with its challenge and validates framing', async () => {
  const denied = sessionFor('OAUTHBEARER');
  let calls = 0;
  const firstResponse = decodeSaslAuthenticateResponseV0(await handleSaslAuthenticate(
    denied,
    0,
    encodeSaslAuthenticateRequestV0(Buffer.from('n,,\u0001auth=Bearer expired.jwt\u0001\u0001', 'utf8')),
    logManager(),
    undefined,
    undefined,
    '127.0.0.1',
    () => {
      calls += 1;
      return null;
    },
  ));
  assert.equal(firstResponse.errorCode, 0);
  assert.equal(Buffer.from(firstResponse.authBytes).toString('utf8'), '{"status":"invalid_token"}');
  assert.equal(denied.failed, false);

  const completed = decodeSaslAuthenticateResponseV0(await handleSaslAuthenticate(
    denied,
    0,
    encodeSaslAuthenticateRequestV0(Uint8Array.of(1)),
    logManager(),
    undefined,
    undefined,
    '127.0.0.1',
    () => assert.fail('the token validator must not be called again'),
  ));
  assert.equal(completed.errorCode, 58);
  assert.equal(completed.errorMessage, '{"status":"invalid_token"}');
  assert.equal(calls, 1);
  assert.equal(denied.failed, true);

  for (const payload of [
    'n,,auth=Bearer token',
    'n,,\u0001auth=Basic token\u0001\u0001',
    'n,,\u0001auth=Bearer bad token\u0001\u0001',
    'n,,\u0001auth=Bearer token\u0001auth=Bearer duplicate\u0001\u0001',
  ]) {
    const session = sessionFor('OAUTHBEARER');
    const response = decodeSaslAuthenticateResponseV0(await handleSaslAuthenticate(
      session,
      0,
      encodeSaslAuthenticateRequestV0(Buffer.from(payload, 'utf8')),
      logManager(),
      undefined,
      undefined,
      '',
      () => assert.fail('malformed token data must not reach the callback'),
    ));
    assert.equal(response.errorCode, 58);
    assert.equal(session.failed, true);
  }

  for (const authenticator of [
    () => 'User:actual',
    async () => { throw new Error('token service unavailable'); },
  ]) {
    const session = sessionFor('OAUTHBEARER');
    const response = decodeSaslAuthenticateResponseV0(await handleSaslAuthenticate(
      session,
      0,
      encodeSaslAuthenticateRequestV0(Buffer.from(
        'n,a=User:requested,\u0001auth=Bearer valid.jwt\u0001\u0001', 'utf8',
      )),
      logManager(),
      undefined,
      undefined,
      '',
      authenticator,
    ));
    assert.equal(response.errorCode, 58);
    assert.equal(session.failed, true);
  }
});

test('SCRAM client-first validation handles encoding, GS2, attributes, usernames, and nonces', () => {
  const cases = [
    [Buffer.from([0xff]), /not valid UTF-8/],
    [Buffer.from('y,,n=user03,r=clientNonce'), /GS2 header/],
    [Buffer.from('n,,n=user03,r=clientNonce,bad'), /invalid attributes/],
    [Buffer.from('n,,n=user03,n=user06,r=clientNonce'), /invalid attributes/],
    [Buffer.from('n,,m=required,n=user03,r=clientNonce'), /invalid attributes/],
    [Buffer.from('n,,r=clientNonce'), /invalid user or nonce/],
    [Buffer.from('n,,n=user03,r=bad nonce'), /invalid user or nonce/],
    [Buffer.from('n,,n=user03=2,r=clientNonce'), /user name is invalid/],
    [Buffer.from('n,,n=,r=clientNonce'), /invalid user or nonce/],
    [Buffer.from('n,,n=bad\0name,r=clientNonce'), /user name is invalid/],
  ];
  for (const [first, message] of cases) {
    const session = sessionFor();
    const response = auth(session, first);
    assert.equal(response.errorCode, 58);
    assert.match(response.errorMessage, message);
    assert.equal(session.failed, true);
  }
});

test('stored SCRAM credentials complete SHA-256 and SHA-512 proofs', () => {
  for (const mechanism of ['SCRAM-SHA-256', 'SCRAM-SHA-512']) {
    const credential = scramCredential('user03', 'correct horse', mechanism);
    const manager = logManager({ credential });
    const session = sessionFor(mechanism);
    const firstBare = 'n=user03,r=clientNonce';
    const first = begin(session, manager, `n,,${firstBare}`);
    assert.equal(first.errorCode, 0);
    const serverFirst = Buffer.from(first.authBytes).toString('utf8');
    const proof = validProof(firstBare, serverFirst, 'correct horse', mechanism);
    const finish = auth(session, Buffer.from(proof.message), manager);
    assert.equal(finish.errorCode, 0);
    assert.deepEqual(Buffer.from(finish.authBytes), Buffer.from(`v=${proof.serverSignature.toString('base64')}`));
    assert.equal(session.authenticated, true);
    assert.equal(session.principal, 'User:user03');
    assert.equal(session.failed, false);
    assert.equal(session.scramExchange, undefined);
  }
});

test('SCRAM client-first fails closed for unknown credentials and inactive tokens', () => {
  const unknown = sessionFor();
  const challenge = begin(unknown, logManager(), 'n,,n=user03,r=nonce');
  assert.equal(challenge.errorCode, 0);
  const serverFirst = Buffer.from(challenge.authBytes).toString('utf8');
  const proof = validProof('n=user03,r=nonce', serverFirst, 'password');
  const failed = auth(unknown, Buffer.from(proof.message));
  assert.equal(failed.errorCode, 58);
  assert.match(failed.errorMessage, /authentication failed/);

  let tokenLookup = 0;
  const expiredManager = {
    ...logManager(),
    getDelegationToken() {
      tokenLookup += 1;
      return { owner: 'User:user03', expirationTimestamp: 0n, maxTimestamp: 0n };
    },
  };
  const expired = sessionFor();
  const expiredChallenge = begin(expired, expiredManager, 'n,,n=user03,r=nonce,tokenauth=true', 'secret');
  assert.equal(expiredChallenge.errorCode, 0);
  assert.equal(tokenLookup, 1);
  const expiredFirst = Buffer.from(expiredChallenge.authBytes).toString('utf8');
  const expiredProof = validProof('n=user03,r=nonce,tokenauth=true', expiredFirst, 'anything');
  assert.equal(auth(expired, Buffer.from(expiredProof.message)).errorCode, 58);
});

test('SCRAM client-final validation covers UTF-8, attributes, challenge, proof, and authentication failures', () => {
  const malformedCases = [
    [Buffer.from([0xff]), /not valid UTF-8/],
    [Buffer.from('c=biws,r=serverNonce'), /does not match/],
    [Buffer.from('c=biws,r=serverNonce,x=extra,p=AA=='), /does not match/],
    [Buffer.from('c=biws,r=other,p=AA=='), /does not match/],
    [Buffer.from('c=biws,r=serverNonce,p=abc'), /proof is invalid/],
    [Buffer.from(`c=biws,r=serverNonce,p=${Buffer.alloc(31).toString('base64')}`), /proof is invalid/],
    [Buffer.from(`c=biws,r=serverNonce,p=${Buffer.alloc(32).toString('base64').replace(/=$/u, '')}`), /proof is invalid/],
  ];
  for (const [last, message] of malformedCases) {
    const session = sessionFor();
    begin(session, logManager({ credential: scramCredential() }));
    const exchange = session.scramExchange;
    const tailored = last.toString('utf8').replaceAll('serverNonce', exchange.serverNonce);
    const response = auth(session, Buffer.isBuffer(last) && last.includes(0xff) ? last : Buffer.from(tailored));
    assert.equal(response.errorCode, 58);
    assert.match(response.errorMessage, message);
  }

  const repeatedProof = sessionFor();
  begin(repeatedProof, logManager({ credential: scramCredential() }));
  const repeatedExchange = repeatedProof.scramExchange;
  const duplicate = `c=biws,r=${repeatedExchange.serverNonce},p=${Buffer.alloc(32).toString('base64')},p=AA==`;
  assert.match(auth(repeatedProof, Buffer.from(duplicate)).errorMessage, /invalid attributes/);

  const invalidProof = sessionFor();
  begin(invalidProof, logManager({ credential: scramCredential() }));
  const invalidExchange = invalidProof.scramExchange;
  const proofText = `c=biws,r=${invalidExchange.serverNonce},p=${Buffer.alloc(32, 0xff).toString('base64')}`;
  assert.match(auth(invalidProof, Buffer.from(proofText)).errorMessage, /authentication failed/);
});

test('delegation-token SCRAM derives a credential and sets the owner principal', () => {
  const owner = 'User:delegated-owner';
  const tokenSecret = 'test-only-secret';
  const manager = logManager({ token: {
    user: 'user03', owner,
    expirationTimestamp: BigInt(Date.now() + 60_000),
    maxTimestamp: BigInt(Date.now() + 60_000),
  } });
  const session = sessionFor();
  const firstBare = 'n=user03,r=tokenNonce,tokenauth=true';
  const challenge = begin(session, manager, `n,,${firstBare}`, tokenSecret);
  assert.equal(challenge.errorCode, 0);
  const serverFirst = Buffer.from(challenge.authBytes).toString('utf8');
  const tokenPassword = createHmac('sha512', tokenSecret).update('user03', 'utf8').digest().toString('base64');
  const proof = validProof(firstBare, serverFirst, tokenPassword);
  assert.equal(auth(session, Buffer.from(proof.message), manager).errorCode, 0);
  assert.equal(session.principal, owner);
  assert.equal(session.tokenAuthenticated, true);
});

test('SCRAM falls back to the user principal for tokens without an owner', () => {
  const manager = logManager({ token: {
    user: 'user03', owner: undefined,
    expirationTimestamp: BigInt(Date.now() + 60_000),
    maxTimestamp: BigInt(Date.now() + 60_000),
  } });
  const session = sessionFor();
  const firstBare = 'n=user03,r=nonce,tokenauth=true';
  const challenge = begin(session, manager, `n,,${firstBare}`, 'secret');
  const serverFirst = Buffer.from(challenge.authBytes).toString('utf8');
  const tokenPassword = createHmac('sha512', 'secret').update('user03', 'utf8').digest().toString('base64');
  const proof = validProof(firstBare, serverFirst, tokenPassword);
  assert.equal(auth(session, Buffer.from(proof.message), manager).errorCode, 0);
  assert.equal(session.principal, 'User:user03');
});

test('SCRAM malformed and failed sessions reject any further authentication', () => {
  const session = sessionFor();
  begin(session, logManager(), 'n,,n=user03,r=bad nonce');
  assert.equal(auth(session, Buffer.from('anything')).errorCode, 34);
});
