import assert from 'node:assert/strict';
import test from 'node:test';
import { gunzipSync } from 'node:zlib';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaClientTelemetryReporter } from '../dist/client/kafka-client-telemetry.js';
import { KafkaProtocolError } from '../dist/errors.js';
import { invalidRequest, telemetryTooLarge, throttlingQuotaExceeded, unknownSubscriptionId }
  from '../dist/protocol/error-codes.js';

const instanceId = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('client telemetry IDs respect configuration and broker API support', async () => {
  for (const enabled of [false, true]) {
    const client = new KafkaClient({ brokers: ['localhost:9092'], enableMetricsPush: enabled });
    let connections = 0;
    let requested;
    client.connect = async () => { connections += 1; };
    client.telemetryReporter.clientInstanceId = async (timeoutMs) => { requested = timeoutMs; return instanceId; };
    try {
      for (const timeout of [-1, 1.5, 0x8000_0000]) {
        await assert.rejects(client.telemetry.clientInstanceId(timeout), KafkaProtocolError);
      }
      client.apiVersionList = [{ apiKey: 71, minVersion: 0, maxVersion: 0 }];
      assert.equal(await client.telemetry.clientInstanceId(0), null);
      assert.equal(connections, enabled ? 1 : 0);
      client.apiVersionList.push({ apiKey: 72, minVersion: 0, maxVersion: 0 });
      assert.equal(await client.telemetry.clientInstanceId(123), enabled ? instanceId : null);
      assert.equal(requested, enabled ? 123 : undefined);
    } finally {
      client.disconnect();
    }
  }
});

const subscription = (overrides = {}) => ({
  throttleTimeMs: 0, errorCode: 0, clientInstanceId: instanceId, subscriptionId: 4,
  acceptedCompressionTypes: [], pushIntervalMs: 20, telemetryMaxBytes: 1_000_000,
  deltaTemporality: true, requestedMetrics: ['*'], ...overrides,
});

function fields(bytes) {
  const data = Buffer.from(bytes);
  let offset = 0;
  const result = new Map();
  function varint() {
    let value = 0n;
    let shift = 0n;
    for (;;) {
      assert.ok(offset < data.length);
      const byte = data[offset++];
      value |= BigInt(byte & 0x7f) << shift;
      if ((byte & 0x80) === 0) {return value;}
      shift += 7n;
      assert.ok(shift < 70n);
    }
  }
  while (offset < data.length) {
    const tag = Number(varint());
    const wire = tag & 7;
    let value;
    if (wire === 0) {value = varint();}
    else if (wire === 1) {value = data.subarray(offset, offset + 8); offset += 8;}
    else if (wire === 2) {
      const length = Number(varint());
      value = data.subarray(offset, offset + length);
      offset += length;
    } else {throw new Error(`Unexpected wire type ${wire}`);}
    const number = tag >> 3;
    result.set(number, [...(result.get(number) ?? []), value]);
  }
  return result;
}

function metrics(request) {
  const bytes = request.compressionType === 1 ? gunzipSync(request.metrics) : request.metrics;
  return [...(fields(bytes).get(1) ?? [])].map((resource) => {
    const scope = fields(resource).get(2)[0];
    const metric = fields(fields(scope).get(2)[0]);
    const sum = metric.get(7)?.[0];
    const gauge = metric.get(5)?.[0];
    const point = fields(fields(sum ?? gauge).get(1)[0]);
    return { name: metric.get(1)[0].toString(), value: point.get(4)[0].readDoubleLE(),
      temporality: sum ? Number(fields(sum).get(2)[0]) : undefined,
      attributes: (point.get(7) ?? []).map((attribute) => fields(attribute).get(1)[0].toString()) };
  });
}

async function waitFor(promise) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('Telemetry operation timed out')), 5_000);
    })]);
  } finally {clearTimeout(timer);}
}

test('telemetry pushes encoded metrics with delta and cumulative counters', async () => {
  for (const deltaTemporality of [true, false]) {
    let count = 3;
    let complete;
    const twice = new Promise((resolve) => { complete = resolve; });
    const pushes = [];
    const logs = [];
    const reporter = new KafkaClientTelemetryReporter({
      async getSubscriptions(id) {
        assert.equal(id, 'AAAAAAAAAAAAAAAAAAAAAA');
        return subscription({ deltaTemporality, acceptedCompressionTypes: [1] });
      },
      async push(request) {
        pushes.push({ request, samples: metrics(request) });
        count = 7;
        if (pushes.length === 2) {complete();}
        return { errorCode: 0, throttleTimeMs: 0 };
      },
      onLog: (event) => logs.push(event.message),
    });
    reporter.registerMetric({ name: 'app.orders', type: 'counter', value: () => count,
      description: 'Processed orders', unit: '{order}', attributes: { region: 'eu', priority: 2, ratio: 1.5, live: true } });
    const unregister = reporter.registerMetric({ name: 'app.queue', type: 'gauge', value: () => 2 });
    reporter.registerMetric({ name: 'app.invalid', type: 'gauge', value: () => Number.NaN });
    reporter.registerMetric({ name: 'app.failed', type: 'gauge', value: () => {throw new Error('unavailable');} });
    const observe = (apiKey, durationMs, succeeded) => reporter.observeRequest({
      apiKey, apiVersion: 1, brokerId: 2, requestBodyBytes: 10, responseBodyBytes: 20, durationMs, succeeded,
    });
    observe(0, 4, true);
    observe(1, 8, false);
    observe(8, 6, true);
    observe(71, 100, true);
    reporter.observeConnectionCreation('producer');
    reporter.observeConnectionCreation('consumer');
    reporter.observeProducerQueueTime(3);
    reporter.observeProducerThrottleTime(2);
    reporter.observeConsumerRebalanceLatency(5);
    reporter.start();
    try {
      assert.equal(await reporter.clientInstanceId(1_000), instanceId);
      await waitFor(twice);
      unregister();
      await reporter.terminate();
      assert.equal(pushes[0].request.compressionType, 1);
      assert.equal(pushes.at(-1).request.terminating, true);
      const first = pushes[0].samples;
      const second = pushes[1].samples;
      assert.equal(first.find(({ name }) => name === 'app.orders').value, 3);
      assert.equal(second.find(({ name }) => name === 'app.orders').value, deltaTemporality ? 4 : 7);
      assert.equal(first.find(({ name }) => name === 'app.orders').temporality, deltaTemporality ? 1 : 2);
      assert.deepEqual(first.find(({ name }) => name === 'app.orders').attributes, ['live', 'priority', 'ratio', 'region']);
      assert.equal(first.find(({ name }) => name === 'kafka_platform.client.request.total').value, 3);
      assert.ok(first.some(({ name }) => name === 'org.apache.kafka.producer.node.request.latency.avg'));
      assert.ok(first.some(({ name }) => name === 'org.apache.kafka.consumer.coordinator.rebalance.latency.total'));
      assert.equal(first.some(({ name }) => name === 'app.invalid' || name === 'app.failed'), false);
      assert.equal(pushes.at(-1).samples.some(({ name }) => name === 'app.queue'), false);
      assert.ok(logs.some((message) => message.includes('callback failed')));
    } finally {reporter.stop();}
  }
});

test('telemetry validates registrations and handles broker retry and disable responses', async () => {
  let pushes = 0;
  let subscriptions = 0;
  let disabled;
  const disabledLog = new Promise((resolve) => { disabled = resolve; });
  const reporter = new KafkaClientTelemetryReporter({
    async getSubscriptions() {subscriptions++; return subscription({ pushIntervalMs: 2 });},
    async push() {
      pushes++;
      return { throttleTimeMs: 0, errorCode: [telemetryTooLarge, throttlingQuotaExceeded, unknownSubscriptionId, invalidRequest][pushes - 1] };
    },
    onLog: (event) => {if (event.message.includes('disabled')) {disabled();}},
  });
  for (const metric of [null, { name: 'bad', type: 'gauge', value: () => 0 },
    { name: 'org.apache.kafka.custom', type: 'counter', value: () => 0 },
    { name: 'app.bad', type: 'other', value: () => 0 },
    { name: 'app.bad', type: 'gauge', value: () => 0, attributes: { invalid: Infinity } },
    { name: 'app.bad', type: 'gauge', value: () => 0, unit: 'x'.repeat(65) }]) {
    assert.throws(() => reporter.registerMetric(metric));
  }
  await assert.rejects(reporter.clientInstanceId(-1));
  assert.equal(await reporter.clientInstanceId(), null);
  reporter.start();
  try {
    await waitFor(disabledLog);
    assert.equal(pushes, 4);
    assert.ok(subscriptions >= 2);
  } finally {reporter.stop();}
});

function captureSchedule(reporter) {
  const scheduled = [];
  reporter.schedule = (delay, operation) => {scheduled.push({ delay, operation });};
  return async () => {
    assert.equal(scheduled.length, 1);
    const { delay, operation } = scheduled.shift();
    await operation();
    return delay;
  };
}

test('telemetry reduces oversized pushes and skips a metric that cannot fit', async () => {
  const sent = [];
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription({ requestedMetrics: ['app.'] }),
    async push(request) {
      sent.push(metrics(request).map(({ name }) => name));
      return { throttleTimeMs: 0, errorCode: sent.length <= 3 ? telemetryTooLarge : 0 };
    },
  });
  const runScheduled = captureSchedule(reporter);
  for (const name of ['app.a', 'app.b', 'app.c', 'app.d']) {
    reporter.registerMetric({ name, type: 'gauge', value: () => 1 });
  }
  reporter.start();
  try {
    await reporter.inFlight;
    for (let index = 0; index < 5; index++) {await runScheduled();}
    assert.deepEqual(sent, [
      ['app.a', 'app.b', 'app.c', 'app.d'], ['app.a', 'app.b'], ['app.a'], ['app.b'], ['app.b', 'app.c'],
    ]);
  } finally {reporter.stop();}
});

test('telemetry handles invalid subscriptions and an empty rejected payload', async () => {
  const logs = [];
  let attempts = 0;
  const reporter = new KafkaClientTelemetryReporter({
    async getSubscriptions() {
      attempts++;
      if (attempts === 1) {return subscription({ clientInstanceId: '' });}
      if (attempts === 2) {throw new Error('temporarily unavailable');}
      if (attempts === 3) {return subscription({ errorCode: throttlingQuotaExceeded });}
      return subscription({ requestedMetrics: ['app.'], telemetryMaxBytes: 0 });
    },
    async push(request) {
      assert.equal(request.metrics.byteLength, 0);
      return { throttleTimeMs: 0, errorCode: telemetryTooLarge };
    },
    onLog: ({ message }) => logs.push(message),
  });
  const runScheduled = captureSchedule(reporter);
  reporter.registerMetric({ name: 'app.value', type: 'gauge', value: () => 1 });
  reporter.start();
  try {
    await reporter.inFlight;
    await runScheduled();
    await runScheduled();
    assert.equal(await runScheduled(), 20);
    await runScheduled();
    assert.equal(await reporter.clientInstanceId(), instanceId);
    assert.equal(reporter.disabled, true);
    assert.equal(logs.filter((message) => message.includes('subscription refresh failed')).length, 2);
    assert.ok(logs.some((message) => message.includes('empty client telemetry payload')));
  } finally {reporter.stop();}
});

test('telemetry limits custom registrations and releases their slots', () => {
  const reporter = new KafkaClientTelemetryReporter({ getSubscriptions: async () => subscription(),
    push: async () => ({ throttleTimeMs: 0, errorCode: 0 }) });
  const metric = { name: 'app.value', type: 'counter', value: () => 1 };
  const unregister = Array.from({ length: 256 }, () => reporter.registerMetric(metric));
  assert.throws(() => reporter.registerMetric(metric), /256/u);
  unregister[0]();
  const remove = reporter.registerMetric(metric);
  for (const invalid of [
    { ...metric, description: 1 }, { ...metric, unit: 1 },
    { ...metric, attributes: Object.fromEntries(Array.from({ length: 33 }, (_, index) => [`a${index}`, index])) },
    { ...metric, attributes: { 'invalid key': 1 } }, { ...metric, attributes: { value: 'x'.repeat(1025) } },
  ]) {
    assert.throws(() => reporter.registerMetric(invalid));
  }
  remove();
  unregister.forEach((stop) => stop());
  reporter.stop();
});
