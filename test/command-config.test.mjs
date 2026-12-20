import assert from 'node:assert/strict';
import { createPrivateKey, generateKeyPairSync, verify } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { createServer as createHttpsServer } from 'node:https';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  kafkaCommandConnectionOptions,
  loadKafkaCommandConnectionOptions,
  loadKafkaCommandProperties,
} from '../dist/bin/command-config.js';

async function temporaryDirectory(t) {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-command-config-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return directory;
}

async function options(values) {
  return kafkaCommandConnectionOptions(new Map(Object.entries(values)));
}

async function oauth(values) {
  return (await options({ 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'OAUTHBEARER', ...values })).sasl;
}

async function tokenEndpoint(t, handler) {
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) {chunks.push(chunk);}
    await handler(request, response, Buffer.concat(chunks).toString('utf8'));
  });
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => {server.closeAllConnections(); server.close(resolve);}));
  return `http://127.0.0.1:${server.address().port}/token`;
}

function jwt(claims) {
  return [Buffer.from(JSON.stringify({ alg: 'test' })).toString('base64url'),
    Buffer.from(JSON.stringify(claims)).toString('base64url'), 'signature'].join('.');
}

test('command properties load, override and validate connection settings', async (t) => {
  const root = await temporaryDirectory(t);
  const file = join(root, 'client.properties');
  await writeFile(file, 'security.protocol=PLAINTEXT\nclient.id=original\n');
  const properties = await loadKafkaCommandProperties(file, ['client.id=updated', 'extra=a=b']);
  assert.equal(properties.get('client.id'), 'updated');
  assert.equal(properties.get('extra'), 'a=b');
  assert.deepEqual(await loadKafkaCommandConnectionOptions(file), {});
  for (const entry of ['missing', '=value', '  =value']) {
    await assert.rejects(loadKafkaCommandProperties(undefined, [entry]), /property/u);
  }
  await assert.rejects(options({ 'security.protocol': 'OTHER' }), /security.protocol/u);
  await assert.rejects(options({ 'security.protocol': 'SSL', 'ssl.certificate.location': file }), /both/u);
  await assert.rejects(options({ 'security.protocol': 'SSL', 'ssl.truststore.type': 'JKS' }), /PEM/u);
  await assert.rejects(options({ 'security.protocol': 'SSL', 'ssl.ca.location': join(root, 'missing') }), /could not be read/u);

  const tls = await options({
    'security.protocol': 'SSL', 'ssl.ca.location': file, 'ssl.certificate.location': file,
    'ssl.key.location': file, 'ssl.key.password': 'example', 'ssl.endpoint.identification.algorithm': 'none',
    'ssl.truststore.type': 'PEM', 'ssl.keystore.type': 'PEM',
  });
  assert.deepEqual(tls.tls.ca, await readFile(file));
  assert.deepEqual(tls.tls.cert, tls.tls.key);
  assert.equal(tls.tls.passphrase, 'example');
  assert.equal(tls.tls.rejectUnauthorized, false);
  assert.equal(tls.tls.checkServerIdentity(), undefined);

  for (const [mechanism, expected] of [['PLAIN', 'plain'], ['SCRAM-SHA-256', 'scram-sha-256'], ['SCRAM-SHA-512', 'scram-sha-512']]) {
    const sasl = (await options({ 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': mechanism,
      'sasl.jaas.config': 'module required username="user03" password="a\\\"b";' })).sasl;
    assert.deepEqual(sasl, { mechanism: expected, username: 'user03', password: 'a"b' });
  }
  const gssapi = await options({ 'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'GSSAPI',
    'sasl.jaas.config': 'module required useTicketCache=true ticketCache="/cache" useKeyTab=true keyTab="/key" principal="user@REALM" serviceName="kafka";',
    'sasl.kerberos.service.host': 'broker', 'sasl.kerberos.authorization.id': 'user' });
  assert.equal(gssapi.tls.rejectUnauthorized, true);
  assert.deepEqual(gssapi.sasl, { mechanism: 'gssapi', serviceName: 'kafka', serviceHost: 'broker',
    principal: 'user@REALM', credentialCache: '/cache', keytabPath: '/key', authorizationId: 'user' });
  await assert.rejects(options({ 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'PLAIN' }), /requires/u);
  await assert.rejects(options({ 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'OTHER' }), /supports/u);
  await assert.rejects(options({ 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'GSSAPI',
    'sasl.jaas.config': 'module required useTicketCache=maybe;' }), /true or false/u);
});

test('OAuth file tokens are reread and validated', async (t) => {
  const root = await temporaryDirectory(t);
  const file = join(root, 'token');
  const sasl = await oauth({ 'sasl.oauthbearer.token.endpoint.url': new URL(`file://${file}`).href });
  const first = jwt({ exp: Math.floor(Date.now() / 1000) + 300 });
  await writeFile(file, first);
  const result = await sasl.tokenProvider();
  assert.equal(result.token, first);
  assert.ok(result.expiresInMs > 0);
  const second = jwt({ sub: 'second' });
  await writeFile(file, second);
  assert.deepEqual(await sasl.tokenProvider(), { token: second });
  for (const invalid of ['bad', 'a.b.c', `${Buffer.from('[]').toString('base64url')}.e30.sig`, 'e30.e30.!']) {
    await writeFile(file, invalid);
    await assert.rejects(sasl.tokenProvider(), /JWT/u);
  }
  await rm(file);
  await assert.rejects(sasl.tokenProvider(), /could not be read/u);
  assert.deepEqual(await oauth({ 'sasl.oauthbearer.token': first }), { mechanism: 'oauthbearer', token: first });
  for (const endpoint of ['invalid', 'ftp://localhost/token', 'http://user@localhost/token', 'file:///tmp/token?query']) {
    await assert.rejects(oauth({ 'sasl.oauthbearer.token.endpoint.url': endpoint }), /OAUTHBEARER/u);
  }
  await assert.rejects(oauth({}), /requires/u);
  await assert.rejects(oauth({ 'sasl.oauthbearer.token.endpoint.url': 'http://localhost',
    'sasl.oauthbearer.jwt.retriever.class': 'unknown' }), /retriever/u);
  await assert.rejects(oauth({ 'sasl.oauthbearer.token.endpoint.url': 'http://localhost',
    'sasl.oauthbearer.jwt.retriever.class': 'org.apache.kafka.common.security.oauthbearer.FileJwtRetriever' }), /file:\/\//u);
});

test('OAuth client credentials handle responses, retries and request settings', async (t) => {
  let reply = (response) => response.writeHead(200).end(JSON.stringify({ access_token: 'token', token_type: 'Bearer', expires_in: 60 }));
  const requests = [];
  const endpoint = await tokenEndpoint(t, (request, response, body) => {
    requests.push({ method: request.method, headers: request.headers, body });
    reply(response);
  });
  const config = {
    'sasl.oauthbearer.token.endpoint.url': endpoint,
    'sasl.oauthbearer.client.credentials.client.id': 'client id',
    'sasl.oauthbearer.client.credentials.client.secret': 'example secret',
    'sasl.oauthbearer.scope': 'read write',
    'sasl.oauthbearer.header.urlencode': 'true',
    'sasl.login.retry.backoff.ms': '1',
    'sasl.login.retry.backoff.max.ms': '1000',
  };
  const sasl = await oauth(config);
  assert.equal((await sasl.tokenProvider()).token, 'token');
  const request = requests[0];
  assert.equal(request.method, 'POST');
  assert.equal(request.headers.authorization, 'Basic ' + Buffer.from('client+id:example+secret').toString('base64'));
  assert.equal(new URLSearchParams(request.body).get('scope'), 'read write');
  let count = 0;
  reply = (response) => ++count === 1
    ? response.writeHead(503).end()
    : response.writeHead(201).end(JSON.stringify({ access_token: 'retried' }));
  assert.equal((await sasl.tokenProvider()).token, 'retried');
  assert.equal(count, 2);
  for (const [status, body, message] of [
    [400, '', /HTTP 400/u], [200, '{', /invalid JSON/u], [200, '{}', /access_token/u],
    [200, '{"access_token":"a","token_type":"other"}', /Bearer token/u],
    [200, '{"access_token":"a","expires_in":0}', /expires_in/u],
    [200, 'x'.repeat(1_048_577), /exceeds 1 MiB/u],
  ]) {
    reply = (response) => response.writeHead(status).end(body);
    await assert.rejects(sasl.tokenProvider(), message);
  }
  reply = (response) => response.writeHead(503).end();
  const noRetry = await oauth({ ...config, 'sasl.login.retry.backoff.max.ms': '0', 'sasl.login.retry.backoff.ms': '0' });
  await assert.rejects(noRetry.tokenProvider(), /HTTP 503/u);
  await assert.rejects(oauth({ ...config, 'sasl.login.read.timeout.ms': 'bad' }), /timeout.ms/u);
  await assert.rejects(oauth({ ...config, 'sasl.login.retry.backoff.max.ms': '0' }), /at least/u);
  await assert.rejects(oauth({ 'sasl.oauthbearer.token.endpoint.url': endpoint }), /client credentials/u);
});

test('OAuth endpoint TLS is independent of the Kafka broker transport', async (t) => {
  const certPath = new URL('./fixtures/controller-ca.crt', import.meta.url);
  const keyPath = new URL('./fixtures/controller-client.key', import.meta.url);
  const [cert, key] = await Promise.all([readFile(certPath), readFile(keyPath)]);
  const root = await temporaryDirectory(t);
  const encryptedKeyPath = join(root, 'client-key.pem');
  const passphrase = 'test-passphrase';
  const encryptedKey = Buffer.from(createPrivateKey(key).export({
    type: 'pkcs8', format: 'pem', cipher: 'aes-256-cbc', passphrase,
  }));
  await writeFile(encryptedKeyPath, encryptedKey);
  let authenticated = 0;
  const server = createHttpsServer({ ca: cert, cert, key, requestCert: true, rejectUnauthorized: true }, (request, response) => {
    if (request.socket.authorized) {authenticated += 1;}
    request.resume();
    request.once('end', () => response.writeHead(200).end(JSON.stringify({ access_token: 'token' })));
  });
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => {server.closeAllConnections(); server.close(resolve);}));
  const config = {
    'sasl.mechanism': 'OAUTHBEARER',
    'sasl.oauthbearer.token.endpoint.url': `https://127.0.0.1:${server.address().port}/token`,
    'sasl.oauthbearer.client.credentials.client.id': 'client',
    'sasl.oauthbearer.client.credentials.client.secret': 'example',
    'ssl.ca.location': fileURLToPath(certPath),
    'ssl.certificate.location': fileURLToPath(certPath),
    'ssl.key.location': encryptedKeyPath,
    'ssl.key.password': passphrase,
  };
  for (const protocol of ['SASL_PLAINTEXT', 'SASL_SSL']) {
    const connection = await options({ ...config, 'security.protocol': protocol });
    assert.equal((await connection.sasl.tokenProvider()).token, 'token');
    if (protocol === 'SASL_PLAINTEXT') {assert.equal(connection.tls, undefined);}
    else {assert.deepEqual(connection.tls, { ca: cert, cert, key: encryptedKey, passphrase, rejectUnauthorized: true });}
  }
  assert.equal(authenticated, 2);
});

test('OAuth assertion requests use configured files and sign local JWTs', async (t) => {
  const root = await temporaryDirectory(t);
  let form;
  const endpoint = await tokenEndpoint(t, (_request, response, body) => {
    form = new URLSearchParams(body);
    response.writeHead(200).end(JSON.stringify({ access_token: 'token' }));
  });
  const assertionFile = join(root, 'assertion');
  await writeFile(assertionFile, 'file-assertion\n');
  const base = { 'sasl.oauthbearer.token.endpoint.url': endpoint, 'sasl.oauthbearer.assertion.file': assertionFile,
    'sasl.oauthbearer.client.credentials.client.id': 'client' };
  const fileSasl = await oauth(base);
  await fileSasl.tokenProvider();
  assert.equal(form.get('client_assertion'), 'file-assertion');
  assert.equal(form.get('client_id'), 'client');
  const bearer = await oauth({ ...base,
    'sasl.oauthbearer.jwt.retriever.class': 'org.apache.kafka.common.security.oauthbearer.JwtBearerJwtRetriever' });
  await bearer.tokenProvider();
  assert.equal(form.get('assertion'), 'file-assertion');
  assert.equal(form.get('grant_type'), 'urn:ietf:params:oauth:grant-type:jwt-bearer');

  const template = join(root, 'template');
  await writeFile(template, JSON.stringify({ header: { kid: 'example' }, payload: { custom: 'claim' } }));
  for (const [algorithm, keyOptions] of [['RS256', ['rsa', { modulusLength: 2048 }]], ['ES256', ['ec', { namedCurve: 'prime256v1' }]]]) {
    const { privateKey, publicKey } = generateKeyPairSync(...keyOptions);
    const keyFile = join(root, algorithm);
    await writeFile(keyFile, privateKey.export({ type: 'pkcs8', format: 'pem' }));
    const sasl = await oauth({
      'sasl.oauthbearer.token.endpoint.url': endpoint,
      'sasl.oauthbearer.assertion.private.key.file': keyFile,
      'sasl.oauthbearer.assertion.algorithm': algorithm,
      'sasl.oauthbearer.assertion.claim.iss': 'issuer',
      'sasl.oauthbearer.assertion.claim.aud': 'audience',
      'sasl.oauthbearer.assertion.claim.jti.include': 'true',
      'sasl.oauthbearer.assertion.template.file': template,
    });
    await sasl.tokenProvider();
    const [header, payload, signature] = form.get('client_assertion').split('.');
    assert.deepEqual(JSON.parse(Buffer.from(header, 'base64url')), { kid: 'example', alg: algorithm, typ: 'JWT' });
    const claims = JSON.parse(Buffer.from(payload, 'base64url'));
    assert.equal(claims.iss, 'issuer');
    assert.equal(claims.aud, 'audience');
    assert.equal(claims.custom, 'claim');
    assert.ok(claims.jti);
    const key = algorithm === 'ES256' ? { key: publicKey, dsaEncoding: 'ieee-p1363' } : publicKey;
    assert.equal(verify('sha256', Buffer.from(`${header}.${payload}`), key, Buffer.from(signature, 'base64url')), true);
  }
});

test('OAuth assertion configuration reports invalid files, keys and templates', async (t) => {
  const root = await temporaryDirectory(t);
  const endpoint = await tokenEndpoint(t, (_request, response) => {
    response.writeHead(200).end(JSON.stringify({access_token: 'token'}));
  });
  const missing = join(root, 'missing');
  const keyFile = join(root, 'key.pem');
  const template = join(root, 'template.json');
  const base = {'sasl.oauthbearer.token.endpoint.url': endpoint};
  const fileAssertion = await oauth({...base, 'sasl.oauthbearer.assertion.file': missing});
  await assert.rejects(fileAssertion.tokenProvider(), /assertion file could not be read/u);
  await assert.rejects(oauth({...base, 'sasl.oauthbearer.assertion.claim.iss': 'issuer'}), /private.key.file/u);

  const local = {...base, 'sasl.oauthbearer.assertion.claim.iss': 'issuer',
    'sasl.oauthbearer.assertion.private.key.file': keyFile};
  await assert.rejects(oauth({...local, 'sasl.oauthbearer.assertion.algorithm': 'HS256'}), /RS256 or ES256/u);
  await assert.rejects(oauth({...local, 'sasl.oauthbearer.assertion.claim.exp.seconds': '86401'}), /0 to 86400/u);
  await assert.rejects(oauth({...local, 'sasl.oauthbearer.assertion.claim.nbf.seconds': 'bad'}), /0 to 3600/u);
  await assert.rejects(oauth({...local, 'sasl.oauthbearer.assertion.claim.jti.include': 'maybe'}), /true or false/u);

  const missingKey = await oauth(local);
  await assert.rejects(missingKey.tokenProvider(), /private key file could not be read/u);
  await writeFile(keyFile, 'invalid key');
  await assert.rejects(missingKey.tokenProvider(), /private key is invalid/u);
  const {privateKey: ecKey} = generateKeyPairSync('ec', {namedCurve: 'prime256v1'});
  await writeFile(keyFile, ecKey.export({type: 'pkcs8', format: 'pem'}));
  await assert.rejects(missingKey.tokenProvider(), /RSA private key/u);
  const {privateKey: rsaKey} = generateKeyPairSync('rsa', {modulusLength: 2048});
  await writeFile(keyFile, rsaKey.export({type: 'pkcs8', format: 'pem'}));
  const wrongCurve = await oauth({...local, 'sasl.oauthbearer.assertion.algorithm': 'ES256'});
  await assert.rejects(wrongCurve.tokenProvider(), /P-256 EC private key/u);

  const withTemplate = await oauth({...local, 'sasl.oauthbearer.assertion.template.file': template});
  await assert.rejects(withTemplate.tokenProvider(), /template file could not be read/u);
  for (const [contents, message] of [
    ['{', /template must contain valid JSON/u],
    ['[]', /template must be a JSON object/u],
    ['{"header":[]}', /header and payload must be JSON objects/u],
    ['{"payload":false}', /header and payload must be JSON objects/u],
  ]) {
    await writeFile(template, contents);
    await assert.rejects(withTemplate.tokenProvider(), message);
  }
});

test('OAuth retriever and timeout settings validate their supported ranges', async (t) => {
  const endpoint = await tokenEndpoint(t, (_request, response) => {
    response.writeHead(200).end(JSON.stringify({access_token: 'token', expires_in: 0.0001}));
  });
  const prefix = 'org.apache.kafka.common.security.oauthbearer.';
  const base = {'sasl.oauthbearer.token.endpoint.url': endpoint,
    'sasl.oauthbearer.client.credentials.client.id': 'client',
    'sasl.oauthbearer.client.credentials.client.secret': 'secret'};
  await assert.rejects(oauth({...base, 'sasl.oauthbearer.jwt.retriever.class': prefix + 'FileJwtRetriever'}),
    /requires a file:\/\//u);
  await assert.rejects(oauth({'sasl.oauthbearer.token.endpoint.url': 'file:///tmp/token',
    'sasl.oauthbearer.jwt.retriever.class': prefix + 'ClientCredentialsJwtRetriever'}), /file token endpoints/u);
  await assert.rejects(oauth({...base, 'sasl.login.connect.timeout.ms': '2147483648'}), /non-negative INT32/u);
  await assert.rejects(oauth({...base, 'sasl.login.retry.backoff.ms': '9007199254740992'}), /safe integer/u);
  const expired = await oauth({...base, 'sasl.oauthbearer.jwt.retriever.class': prefix + 'ClientCredentialsJwtRetriever',
    'sasl.login.connect.timeout.ms': '0', 'sasl.login.read.timeout.ms': '0'});
  await assert.rejects(expired.tokenProvider(), /expired access token/u);
});
