import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';
import {
  isRetryableBootstrapConnectionFailure, KafkaBrokerConnectionError, waitForAbort,
} from '../dist/client/kafka-client-shared.js';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';

test('client operations release abort listeners on completion and cancellation', async () => {
  const failure = new Error('cancelled');
  const operation = Promise.resolve('ready');
  assert.equal(waitForAbort(operation), operation);

  const completed = new AbortController();
  assert.equal(await waitForAbort(operation, completed.signal), 'ready');
  assert.equal(getEventListeners(completed.signal, 'abort').length, 0);
  await assert.rejects(waitForAbort(Promise.reject(failure), completed.signal), (error) => error === failure);
  assert.equal(getEventListeners(completed.signal, 'abort').length, 0);

  const cancelled = new AbortController();
  const pending = waitForAbort(new Promise(() => {}), cancelled.signal);
  assert.equal(getEventListeners(cancelled.signal, 'abort').length, 1);
  cancelled.abort(failure);
  await assert.rejects(pending, (error) => error === failure);
  await assert.rejects(waitForAbort(Promise.reject(new Error('late failure')), cancelled.signal), (error) => error === failure);
  assert.equal(getEventListeners(cancelled.signal, 'abort').length, 0);
});

test('bootstrap retry classification handles aggregate connection failures', () => {
  const transport = new KafkaTransportError('offline');
  const broker = new KafkaBrokerConnectionError(1, transport);
  assert.equal(broker.cause, transport);
  assert.equal(new KafkaBrokerConnectionError(2, 'unavailable').cause.message, 'unavailable');
  assert.equal(isRetryableBootstrapConnectionFailure(transport), true);
  assert.equal(isRetryableBootstrapConnectionFailure(new AggregateError([transport, broker])), true);
  assert.equal(isRetryableBootstrapConnectionFailure(new AggregateError([])), false);
  assert.equal(isRetryableBootstrapConnectionFailure(new AggregateError([transport, new KafkaProtocolError('invalid')])), false);
  assert.equal(isRetryableBootstrapConnectionFailure(new Error('other')), false);
});
