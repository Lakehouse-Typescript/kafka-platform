import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { TLSSocket } from 'node:tls';
import test from 'node:test';
import { createKafkaSaslSession } from '../dist/broker/scram-authenticator.js';
import { KafkaBrokerServer } from '../dist/broker/server.js';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';
import { controllerTestTls } from './fixtures/controller-tls.mjs';

async function reservePort() {
  const server = createServer();
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function certificateSocket(certificate, authorized = true) {
  const socket = Object.create(TLSSocket.prototype);
  Object.defineProperties(socket, {
    authorized: { value: authorized },
    remoteAddress: { value: '127.0.0.1' },
  });
  socket.getPeerCertificate = () => certificate;
  return socket;
}

test('broker listeners apply their own certificate identity and handle optional certificates', async () => {
  const base = { logDirectory: join(tmpdir(), 'kafka-tls-principal-options'), controllerTls: controllerTestTls };
  const optionalTls = { ...controllerTestTls, rejectUnauthorized: false };
  const broker = new KafkaBrokerServer({
    ...base, tls: optionalTls,
    listeners: [
      { name: 'OPTIONAL', host: '127.0.0.1', port: 0, tls: optionalTls },
      { name: 'MAPPED', host: '127.0.0.1', port: 0, tls: controllerTestTls,
        tlsClientPrincipalMapper: async (certificate, host) => `User:${certificate.subject.CN}@${host}` },
    ],
    interBrokerListenerName: 'MAPPED',
  });
  try {
    const anonymous = createKafkaSaslSession();
    assert.equal(await broker.applyTlsClientPrincipal(certificateSocket({}, false), anonymous, 'broker', 'OPTIONAL'), true);
    assert.equal(anonymous.tlsAuthenticated, false);
    const missing = createKafkaSaslSession();
    assert.equal(await broker.applyTlsClientPrincipal(certificateSocket({}), missing, 'broker', 'OPTIONAL'), true);
    const defaultIdentity = createKafkaSaslSession();
    assert.equal(await broker.applyTlsClientPrincipal(certificateSocket({ subject: { CN: 'orders' } }),
      defaultIdentity, 'broker', 'OPTIONAL'), true);
    assert.equal(defaultIdentity.principal, 'User:orders');
    assert.equal(defaultIdentity.tlsAuthenticated, true);
    const mapped = createKafkaSaslSession();
    assert.equal(await broker.applyTlsClientPrincipal(certificateSocket({ subject: { CN: 'orders' } }),
      mapped, 'broker', 'MAPPED'), true);
    assert.equal(mapped.principal, 'User:orders@127.0.0.1');
    assert.equal(mapped.tlsAuthenticated, true);
    assert.equal(await broker.applyTlsClientPrincipal(certificateSocket({}, false),
      createKafkaSaslSession(), 'broker', 'MAPPED'), false);
    assert.equal(await broker.applyTlsClientPrincipal(certificateSocket({}),
      createKafkaSaslSession(), 'broker', 'MAPPED'), false);
    const controller = createKafkaSaslSession();
    assert.equal(await broker.applyTlsClientPrincipal(certificateSocket({ subject: { CN: 'controller' } }),
      controller, 'controller', 'CONTROLLER'), true);
    assert.equal(controller.principal, 'User:controller');
  } finally {
    await broker.close();
  }
});

test('authenticated Kafka requests carry the mapped certificate principal', { timeout: 60_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-tls-principal-'));
  let broker;
  let client;
  t.after(async () => {
    client?.disconnect();
    await broker?.close();
    await rm(root, { recursive: true, force: true });
  });
  const principals = [];
  let address;
  for (let attempt = 0; attempt < 5; attempt += 1) {
    const logDirectory = join(root, `store-${attempt}`);
    await formatKafkaStorage({
      logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await reservePort() },
    });
    broker = new KafkaBrokerServer({
      host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: 0, logDirectory,
      tls: controllerTestTls, controllerTls: controllerTestTls, controlledShutdownEnable: false,
      tlsClientPrincipalMapper: (certificate) => `User:client-${certificate.subject.CN}`,
      authorizer: {
        authorize(_acls, principal, _host, _type, _name, _operation, context) {
          if (context?.listener === 'broker') {principals.push(principal);}
          return true;
        },
        authorizeByResourceType: () => true,
      },
    });
    try {
      address = await broker.start();
      break;
    } catch (cause) {
      await broker.close().catch(() => undefined);
      if (cause?.code !== 'EADDRINUSE' || attempt === 4) {throw cause;}
    }
  }
  assert.ok(address);
  client = new KafkaClient({
    brokers: [`${address.host}:${address.port}`],
    tls: { ca: controllerTestTls.ca, cert: controllerTestTls.cert, key: controllerTestTls.key },
  });
  await client.createTopics({ topics: [{ name: 'orders', numPartitions: 1, replicationFactor: 1 }] });
  assert.ok(principals.length > 0);
  assert.ok(principals.every((principal) => principal === 'User:client-localhost'));
});
