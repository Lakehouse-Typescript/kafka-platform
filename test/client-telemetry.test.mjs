import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import { gunzipSync } from 'node:zlib';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaClientTelemetryReporter } from '../dist/client/kafka-client-telemetry.js';
import { KafkaProtocolError } from '../dist/errors.js';
import { invalidRecord, invalidRequest, telemetryTooLarge, throttlingQuotaExceeded, unknownSubscriptionId, unsupportedVersion }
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

test('fatal subscription responses resolve waiting telemetry IDs', async () => {
  for (const errorCode of [invalidRequest, invalidRecord, unsupportedVersion]) {
    const logs = [];
    const reporter = new KafkaClientTelemetryReporter({
      getSubscriptions: async () => subscription({ errorCode }),
      push: async () => {throw new Error('Unexpected push');},
      onLog: ({ message }) => logs.push(message),
    });
    const waiting = reporter.clientInstanceId(5_000);
    reporter.start();
    await reporter.inFlight;
    assert.equal(await waiting, null);
    assert.equal(reporter.disabled, true);
    assert.ok(logs.some((message) => message.includes('subscription error')));
    await reporter.terminate();
  }
});

test('termination releases pending telemetry IDs while a subscription is in flight', async () => {
  const request = Promise.withResolvers();
  const logs = [];
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: () => request.promise,
    push: async () => {throw new Error('Unexpected push');},
    onLog: ({ message }) => logs.push(message),
  });
  const waiting = reporter.clientInstanceId(5_000);
  reporter.start();
  const termination = reporter.terminate();
  try {
    assert.equal(reporter.terminate(), termination);
    const nextTurn = new Promise((resolve) => setImmediate(() => resolve('pending')));
    assert.equal(await Promise.race([waiting, nextTurn]), null);
  } finally {
    request.reject(new Error('subscription unavailable'));
    await termination;
    reporter.stop();
  }
  assert.ok(logs.includes('Kafka client telemetry subscription refresh failed'));
});

test('telemetry resets counter deltas when subscription temporality changes', async () => {
  let delta = true;
  let count = 5;
  const samples = [];
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription({ deltaTemporality: delta, requestedMetrics: ['app.'] }),
    push: async (request) => {samples.push(metrics(request)[0]); return { throttleTimeMs: 0, errorCode: 0 };},
  });
  reporter.schedule = () => {};
  reporter.registerMetric({ name: 'app.orders', type: 'counter', value: () => count });
  reporter.start();
  try {
    await reporter.inFlight;
    await reporter.pushMetrics(false);
    count = 8;
    delta = false;
    await reporter.refreshSubscription();
    await reporter.pushMetrics(false);
    count = 10;
    delta = true;
    await reporter.refreshSubscription();
    await reporter.pushMetrics(false);
    assert.deepEqual(samples.map(({ value, temporality }) => [value, temporality]), [[5, 1], [8, 2], [10, 1]]);
  } finally {reporter.stop();}
});

test('telemetry keeps observations made while a push is in flight', async () => {
  for (const errorCode of [0, throttlingQuotaExceeded]) {
    let release;
    const gate = new Promise((resolve) => {release = resolve;});
    const pushes = [];
    const reporter = new KafkaClientTelemetryReporter({
      getSubscriptions: async () => subscription(),
      push: async (request) => {
        pushes.push(metrics(request));
        if (pushes.length === 1) {
          await gate;
          return { throttleTimeMs: 0, errorCode };
        }
        return { throttleTimeMs: 0, errorCode: 0 };
      },
    });
    reporter.schedule = () => {};
    const observe = (apiKey, durationMs, succeeded = true) => reporter.observeRequest({
      apiKey, apiVersion: 1, brokerId: 2, requestBodyBytes: 10, responseBodyBytes: 20, durationMs, succeeded,
    });
    reporter.start();
    try {
      await reporter.inFlight;
      observe(0, 7);
      observe(1, 10);
      observe(8, 12);
      const pushing = reporter.pushMetrics(false);
      assert.equal(pushes.length, 1);
      observe(0, 2, false);
      observe(1, 3);
      observe(8, 4);
      release();
      await pushing;
      await reporter.pushMetrics(false);
      const values = new Map(pushes[1].map(({ name, value }) => [name, value]));
      const expected = errorCode === 0
        ? { count: 3, average: 3, max: 4, producer: 2, consumer: 3.5, fetch: 3, commit: 4 }
        : { count: 6, average: 38 / 6, max: 12, producer: 4.5, consumer: 7.25, fetch: 6.5, commit: 8 };
      assert.equal(values.get('kafka_platform.client.request.total'), expected.count);
      assert.equal(values.get('kafka_platform.client.request.failure.total'), 1);
      assert.equal(values.get('kafka_platform.client.request.duration.avg'), expected.average);
      assert.equal(values.get('kafka_platform.client.request.duration.max'), expected.max);
      assert.equal(values.get('org.apache.kafka.producer.node.request.latency.avg'), expected.producer);
      assert.equal(values.get('org.apache.kafka.consumer.node.request.latency.avg'), expected.consumer);
      assert.equal(values.get('org.apache.kafka.consumer.fetch.manager.fetch.latency.avg'), expected.fetch);
      assert.equal(values.get('org.apache.kafka.consumer.coordinator.commit.latency.avg'), expected.commit);
    } finally {
      release();
      reporter.stop();
    }
  }
});

test('telemetry retries failed pushes without losing counter deltas', async () => {
  const pushes = [];
  const logs = [];
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription({requestedMetrics: ['app.']}),
    async push(request) {
      pushes.push({terminating: request.terminating, samples: metrics(request)});
      if (pushes.length === 1) {throw new Error('temporarily unavailable');}
      return {throttleTimeMs: 0, errorCode: 0};
    },
    onLog: ({message}) => logs.push(message),
  });
  const runScheduled = captureSchedule(reporter);
  let count = 4;
  reporter.registerMetric({name: 'app.orders', type: 'counter', value: () => count});
  reporter.start();
  try {
    await reporter.inFlight;
    await runScheduled();
    assert.equal(await runScheduled(), 20);
    count = 7;
    await reporter.terminate();
    assert.deepEqual(pushes.map(({terminating, samples}) => [terminating, samples[0].value]),
      [[false, 4], [false, 4], [true, 3]]);
    assert.ok(logs.includes('Kafka client telemetry push failed'));
  } finally {reporter.stop();}
});

test('telemetry shutdown reports encoding failures and completes', async (t) => {
  const logs = [];
  const failure = new Error('encoding unavailable');
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription({requestedMetrics: ['app.']}),
    push: async () => {throw new Error('Unexpected push');},
    onLog: (entry) => logs.push(entry),
  });
  reporter.schedule = () => {};
  reporter.start();
  try {
    await reporter.inFlight;
    t.mock.method(reporter, 'encodePayload', () => {throw failure;});
    await reporter.terminate();
    assert.ok(logs.some(({ message, cause }) => message === 'Kafka final client telemetry push failed' && cause === failure));
    await reporter.terminate();
  } finally {reporter.stop();}
});

test('telemetry logs unexpected background failures', async (t) => {
  const logs = [];
  const failure = new Error('background operation failed');
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription(), push: async () => ({throttleTimeMs: 0, errorCode: 0}),
    onLog: (entry) => logs.push(entry),
  });
  t.mock.method(reporter, 'refreshSubscription', async () => {throw failure;});
  reporter.start();
  try {
    await reporter.inFlight;
    assert.ok(logs.some(({ message, cause }) => message === 'Kafka client telemetry operation failed' && cause === failure));
  } finally {reporter.stop();}
});

test('telemetry preserves duration samples when only request counts are subscribed', async () => {
  let requestedMetrics = ['kafka_platform.client.request.total'];
  const pushes = [];
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription({ requestedMetrics }),
    push: async (request) => {pushes.push(metrics(request)); return { throttleTimeMs: 0, errorCode: 0 };},
  });
  reporter.schedule = () => {};
  reporter.start();
  try {
    await reporter.inFlight;
    const observe = (durationMs) => reporter.observeRequest({
      apiKey: 0, apiVersion: 1, requestBodyBytes: 0, responseBodyBytes: 0, durationMs, succeeded: true,
    });
    observe(2);
    observe(6);
    await reporter.pushMetrics(false);
    requestedMetrics = ['kafka_platform.client.request.duration.'];
    await reporter.refreshSubscription();
    observe(4);
    await reporter.pushMetrics(false);
    assert.deepEqual(pushes[0].map(({ name, value }) => [name, value]), [['kafka_platform.client.request.total', 2]]);
    assert.deepEqual(pushes[1].map(({ name, value }) => [name, value]), [
      ['kafka_platform.client.request.duration.avg', 4], ['kafka_platform.client.request.duration.max', 6],
    ]);
    await reporter.pushMetrics(false);
    assert.deepEqual(pushes[2].map(({ value }) => value), [0, 0]);
  } finally {reporter.stop();}
});

test('invalid timing observations do not contaminate telemetry', async () => {
  const pushes = [];
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription({ deltaTemporality: false }),
    push: async (request) => {pushes.push(metrics(request)); return { throttleTimeMs: 0, errorCode: 0 };},
  });
  reporter.schedule = () => {};
  reporter.start();
  try {
    await reporter.inFlight;
    for (const duration of [-1, Number.NaN, Infinity, -Infinity, 0, 6]) {
      reporter.observeProducerQueueTime(duration);
      reporter.observeProducerThrottleTime(duration);
      reporter.observeConsumerRebalanceLatency(duration);
    }
    await reporter.pushMetrics(false);
    const value = (name) => pushes[0].find((metric) => metric.name === name)?.value;
    for (const name of ['org.apache.kafka.producer.record.queue.time',
      'org.apache.kafka.producer.produce.throttle.time',
      'org.apache.kafka.consumer.coordinator.rebalance.latency']) {
      assert.equal(value(name + '.avg'), 3);
      assert.equal(value(name + '.max'), 6);
    }
    assert.equal(value('org.apache.kafka.consumer.coordinator.rebalance.latency.total'), 6);
  } finally {reporter.stop();}
});

test('telemetry fits encoded metrics within the subscription byte limit', async () => {
  for (const compression of [[], [1]]) {
    let sent;
    const reporter = new KafkaClientTelemetryReporter({
      getSubscriptions: async () => subscription({ acceptedCompressionTypes: compression, telemetryMaxBytes: 180 }),
      push: async (request) => {sent = request; return { throttleTimeMs: 0, errorCode: 0 };},
    });
    reporter.schedule = () => {};
    for (let index = 0; index < 20; index++) {
      reporter.registerMetric({ name: `app.metric${index}`, type: 'gauge', value: () => index });
    }
    reporter.start();
    try {
      await reporter.inFlight;
      await reporter.pushMetrics(false);
      assert.ok(sent.metrics.byteLength <= 180);
      assert.equal(sent.compressionType, compression.length ? 1 : 0);
      const count = metrics(sent).length;
      assert.ok(count > 0 && count < 20);
    } finally {reporter.stop();}
  }
});

test('compressed telemetry handles a limit smaller than an empty payload', async () => {
  const pushes = [];
  const logs = [];
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription({ acceptedCompressionTypes: [1], telemetryMaxBytes: 0 }),
    push: async (request) => {
      pushes.push(request);
      return { throttleTimeMs: 0, errorCode: telemetryTooLarge };
    },
    onLog: ({ message }) => logs.push(message),
  });
  reporter.schedule = () => {};
  reporter.start();
  try {
    await reporter.inFlight;
    await reporter.pushMetrics(false);
    assert.equal(pushes[0].compressionType, 0);
    assert.equal(pushes[0].metrics.byteLength, 0);
    assert.equal(reporter.disabled, true);
    assert.ok(logs.some((message) => message.includes('empty client telemetry payload')));
  } finally {reporter.stop();}
});

test('connection creation rates expire independently of their cumulative totals', async () => {
  let now = 0;
  const originalNow = Object.getOwnPropertyDescriptor(performance, 'now');
  Object.defineProperty(performance, 'now', { configurable: true, value: () => now });
  const pushes = [];
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription({ deltaTemporality: false }),
    push: async (request) => {pushes.push(metrics(request)); return { throttleTimeMs: 0, errorCode: 0 };},
  });
  reporter.schedule = () => {};
  reporter.start();
  try {
    await reporter.inFlight;
    for (let index = 0; index < 129; index++) {reporter.observeConnectionCreation('producer');}
    reporter.observeConnectionCreation('consumer');
    now = 60_000;
    await reporter.pushMetrics(false);
    now = 60_500;
    reporter.observeConnectionCreation('producer');
    now = 61_500;
    await reporter.pushMetrics(false);
    const value = (push, name) => pushes[push].find((metric) => metric.name === name)?.value;
    const producer = 'org.apache.kafka.producer.connection.creation';
    const consumer = 'org.apache.kafka.consumer.connection.creation';
    assert.equal(value(0, producer + '.rate'), 0);
    assert.equal(value(0, producer + '.total'), 129);
    assert.equal(value(1, producer + '.rate'), 1);
    assert.equal(value(1, producer + '.total'), 130);
    assert.equal(value(1, consumer + '.rate'), 0);
    assert.equal(value(1, consumer + '.total'), 1);
  } finally {
    reporter.stop();
    if (originalNow) {Object.defineProperty(performance, 'now', originalNow);}
    else {delete performance.now;}
  }
});

test('telemetry replaces and clears scheduled work on shutdown or disable', async (t) => {
  const clear = t.mock.method(globalThis, 'clearTimeout');
  for (const finish of ['stop', 'terminate', 'disable']) {
    let response = subscription({ requestedMetrics: [], pushIntervalMs: 60_000 });
    const reporter = new KafkaClientTelemetryReporter({
      getSubscriptions: async () => response,
      push: async () => {throw new Error('Unexpected push');},
      onLog: () => {},
    });
    reporter.start();
    try {
      await reporter.inFlight;
      const first = reporter.timer;
      assert.ok(first);
      assert.equal(first.hasRef(), false);
      await reporter.refreshSubscription();
      const second = reporter.timer;
      assert.notEqual(second, first);
      assert.ok(clear.mock.calls.some(({ arguments: args }) => args[0] === first));
      if (finish === 'disable') {
        response = subscription({ errorCode: invalidRequest });
        await reporter.refreshSubscription();
        assert.equal(reporter.disabled, true);
      } else {
        await reporter[finish]();
      }
      assert.equal(reporter.timer, undefined);
      assert.ok(clear.mock.calls.some(({ arguments: args }) => args[0] === second));
    } finally {reporter.stop();}
  }
});

test('stopping telemetry while a subscription is in flight does not schedule a push', async () => {
  let complete;
  let pushes = 0;
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: () => new Promise((resolve) => {complete = resolve;}),
    push: async () => {pushes += 1; return {throttleTimeMs: 0, errorCode: 0};},
  });
  reporter.start();
  const pending = reporter.inFlight;
  reporter.stop();
  complete(subscription());
  await pending;
  assert.equal(reporter.timer, undefined);
  assert.equal(pushes, 0);
});

test('a telemetry ID wait expires without stopping the reporter', async () => {
  const reporter = new KafkaClientTelemetryReporter({
    getSubscriptions: async () => subscription(),
    push: async () => ({ throttleTimeMs: 0, errorCode: 0 }),
  });
  let keepAlive;
  try {
    const hold = new Promise((resolve) => {keepAlive = setTimeout(resolve, 100);});
    assert.equal(await reporter.clientInstanceId(5), null);
    await hold;
    reporter.start();
    await reporter.inFlight;
    assert.equal(await reporter.clientInstanceId(), instanceId);
  } finally {
    clearTimeout(keepAlive);
    reporter.stop();
  }
});
