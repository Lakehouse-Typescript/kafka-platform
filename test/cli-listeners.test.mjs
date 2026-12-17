import assert from 'node:assert/strict';
import test from 'node:test';
import { configuredKafkaListenerBindHost, resolveKafkaBrokerListenerOptions } from '../dist/bin/kafka-listeners.js';

const properties = (values) => new Map(Object.entries(values));
const resolve = (values, ...options) => resolveKafkaBrokerListenerOptions(properties(values), ...options);

test('listener configuration resolves broker and controller endpoints and overrides', () => {
  assert.deepEqual(resolve({}), {});
  const result = resolve({
    listeners: 'INTERNAL://:9092,EXTERNAL://[::1]:9094,CONTROLLER://127.0.0.1:9093',
    'advertised.listeners': 'INTERNAL://broker.local:19092,EXTERNAL://[::1]:19094',
    'controller.listener.names': 'controller',
    'inter.broker.listener.name': 'internal',
    'listener.security.protocol.map': 'INTERNAL:PLAINTEXT,EXTERNAL:SASL_SSL,CONTROLLER:PLAINTEXT',
    'listener.name.external.sasl.enabled.mechanisms': 'plain,scram-sha-256',
    'listener.name.external.ssl.keystore.certificate.chain': 'cert\\nline',
    'listener.name.external.ssl.keystore.key': 'key\\nline',
    'listener.name.external.ssl.truststore.certificates': 'ca\\nline',
    'listener.name.external.ssl.key.password': 'secret',
    'listener.name.external.ssl.client.auth': 'required',
  }, undefined, undefined, {bindHost: '127.0.0.2', bindPort: 29092}, true);
  assert.equal(result.interBrokerListenerName, 'INTERNAL');
  assert.deepEqual(result.listeners, [
    {name: 'INTERNAL', host: '127.0.0.2', port: 29092, advertisedHost: 'broker.local', advertisedPort: 19092,
      securityProtocol: 'PLAINTEXT', saslMechanisms: []},
    {name: 'EXTERNAL', host: '::1', port: 9094, advertisedHost: '::1', advertisedPort: 19094,
      securityProtocol: 'SASL_SSL', saslMechanisms: ['PLAIN', 'SCRAM-SHA-256'],
      tls: {cert: 'cert\nline', key: 'key\nline', ca: 'ca\nline', passphrase: 'secret',
        requestCert: true, rejectUnauthorized: true}},
  ]);
  assert.deepEqual(result.controllerListeners, [
    {name: 'CONTROLLER', host: '127.0.0.1', port: 9093, securityProtocol: 'PLAINTEXT', saslMechanisms: []},
  ]);

  const controller = resolve({
    listeners: 'CONTROLLER://:9093',
    'controller.listener.names': 'CONTROLLER',
    'listener.security.protocol.map': 'CONTROLLER:PLAINTEXT',
  }, undefined, undefined, {}, true, undefined, {controllerBindHost: '127.0.0.1'});
  assert.equal(controller.controllerListeners[0].host, '127.0.0.1');
  assert.equal(controller.controllerListeners[0].port, 9093);

  const inherited = resolve({
    listeners: 'SSL://localhost:9092',
    'ssl.truststore.certificates': 'ca\\nline',
    'ssl.client.auth': 'requested',
  }, {cert: 'cert', key: 'key'});
  assert.deepEqual(inherited.listeners[0].tls,
    {cert: 'cert', key: 'key', ca: 'ca\nline', requestCert: true, rejectUnauthorized: false});
  assert.deepEqual(resolve({
    listeners: 'SSL://localhost:9092', 'ssl.client.auth': 'none',
  }, {cert: 'cert', key: 'key'}).listeners[0].tls,
  {cert: 'cert', key: 'key', requestCert: false, rejectUnauthorized: false});
  assert.deepEqual(resolve({listeners: 'SASL_PLAINTEXT://localhost:9092'}, undefined, ['PLAIN'])
    .listeners[0].saslMechanisms, ['PLAIN']);
  assert.deepEqual(resolve({listeners: 'SSL://localhost:9092', 'ssl.keystore.certificate.chain': 'cert',
    'ssl.keystore.key': 'key', 'ssl.keystore.password': 'password'}).listeners[0].tls,
  {cert: 'cert', key: 'key', passphrase: 'password'});
});

test('listener configuration reports malformed and inconsistent settings', () => {
  const cases = [
    [{'advertised.listeners': 'PLAINTEXT://host:9092'}, /requires a matching broker endpoint/u],
    [{listeners: 'PLAINTEXT://host:9092', 'controller.listener.names': 'A,A'}, /unique listener names/u],
    [{listeners: 'PLAINTEXT://host:9092,PLAINTEXT://other:9093'}, /must not repeat/u],
    [{listeners: 'PLAINTEXT://host:9092', 'advertised.listeners': 'OTHER://host:9092'}, /unknown broker listener/u],
    [{listeners: 'PLAINTEXT://host:9092', 'advertised.listeners': 'PLAINTEXT://host:9092,PLAINTEXT://other:9093'}, /must not repeat/u],
    [{listeners: 'PLAINTEXT:host:9092'}, /NAME:\/\/host:port/u],
    [{listeners: 'PLAINTEXT://[::1:9092'}, /invalid IPv6/u],
    [{listeners: 'PLAINTEXT://::1:9092'}, /invalid listener address/u],
    [{listeners: 'PLAINTEXT://host:65536'}, /invalid listener address/u],
    [{listeners: 'PLAINTEXT://host:9092', 'advertised.listeners': 'PLAINTEXT://0.0.0.0:9092'}, /invalid listener address/u],
    [{listeners: 'PLAINTEXT://host:9092', 'advertised.listeners': 'PLAINTEXT://host:0'}, /invalid listener address/u],
    [{listeners: 'CUSTOM://host:9092'}, /must define listener CUSTOM/u],
    [{listeners: 'CUSTOM://host:9092', 'listener.security.protocol.map': 'CUSTOM'}, /NAME:PROTOCOL/u],
    [{listeners: 'CUSTOM://host:9092', 'listener.security.protocol.map': 'CUSTOM:PLAINTEXT,CUSTOM:SSL'}, /repeats listener/u],
    [{listeners: 'CUSTOM://host:9092', 'listener.security.protocol.map': 'CUSTOM:UNKNOWN'}, /does not support/u],
    [{listeners: 'SASL_PLAINTEXT://host:9092'}, /requires sasl.enabled.mechanisms/u],
    [{listeners: 'SSL://host:9092'}, /requires --tls-cert-file/u],
    [{listeners: 'SSL://host:9092', 'ssl.keystore.certificate.chain': 'cert'}, /requires both/u],
    [{listeners: 'SSL://host:9092', 'ssl.keystore.certificate.chain': 'cert', 'ssl.keystore.key': 'key',
      'ssl.client.auth': 'bad'}, /must be none, requested, or required/u],
    [{listeners: 'SSL://host:9092', 'ssl.keystore.certificate.chain': 'cert', 'ssl.keystore.key': 'key',
      'ssl.client.auth': 'required'}, /client authentication requires/u],
  ];
  for (const [values, expected] of cases) {
    assert.throws(() => resolve(values), expected, JSON.stringify(values));
  }
  assert.throws(() => resolve({listeners: 'PLAINTEXT://host:9092', 'controller.listener.names': 'CONTROLLER',
    'listener.security.protocol.map': 'CONTROLLER:PLAINTEXT'}, undefined, undefined, {}, true),
  /no matching controller endpoint/u);
});

test('listener bind host extraction handles wildcard and IPv6 addresses', () => {
  const cases = [
    [undefined, 'A', undefined],
    ['A://:9092', 'A', '0.0.0.0'],
    ['A://127.0.0.1:9092,B://[::1]:9093', 'b', '::1'],
    ['A://localhost:9092', 'A', 'localhost'],
    ['A://[::1:9092', 'A', undefined],
    ['A://host', 'A', undefined],
  ];
  for (const [listeners, name, expected] of cases) {
    assert.equal(configuredKafkaListenerBindHost(listeners, name), expected);
  }
});
