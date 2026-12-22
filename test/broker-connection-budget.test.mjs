import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { KafkaBrokerConnectionManager } from '../dist/broker/connection-manager.js';

function budgetManager() {
  return new KafkaBrokerConnectionManager({
    maxBufferedRequestBytes: 100, maxBufferedRequestBytesPerIp: 60,
    maxBufferedResponseBytes: 100, maxBufferedResponseBytesPerIp: 60,
  });
}

test('connection budgets respect per-address ordering and release cancelled reservations', async () => {
  for (const kind of ['request', 'response']) {
    const manager = budgetManager();
    const signal = new AbortController().signal;
    const reserve = (bytes, address, reservationSignal = signal) => kind === 'request'
      ? manager.reserveBufferedRequestBytes(bytes, reservationSignal, 0, address)
      : manager.reserveBufferedResponseBytes(bytes, reservationSignal, address);
    const release = (bytes, address) => kind === 'request'
      ? manager.releaseBufferedRequestBytes(bytes, address)
      : manager.releaseBufferedResponseBytes(bytes, address);
    const used = () => kind === 'request' ? manager.bufferedRequestBytesValue : manager.bufferedResponseBytesValue;
    await assert.rejects(reserve(-1, 'a'), /aggregate/u);
    await assert.rejects(reserve(101, 'a'), /aggregate/u);
    await assert.rejects(reserve(61, 'a'), /per-IP/u);
    const aborted = new AbortController();
    aborted.abort();
    await assert.rejects(reserve(1, 'a', aborted.signal), /aborted/u);
    await reserve(0, 'a', aborted.signal);

    await reserve(35, 'a');
    const controller = new AbortController();
    const blocked = reserve(30, 'a', controller.signal);
    const rejected = assert.rejects(blocked, /aborted/u);
    let nextGranted = false;
    const next = reserve(5, 'a').then(() => {nextGranted = true;});
    await reserve(20, 'b');
    assert.equal(nextGranted, false);
    assert.equal(used(), 55);
    controller.abort();
    await rejected;
    await next;
    assert.equal(used(), 60);
    release(40, 'a');
    release(20, 'b');
    assert.equal(used(), 0);

    await reserve(60, 'a');
    await reserve(40, 'b');
    const waiting = [reserve(20, 'c'), reserve(10, 'd')];
    release(60, 'a');
    await Promise.all(waiting);
    assert.equal(used(), 70);
    release(40, 'b');
    release(20, 'c');
    release(10, 'd');
    assert.equal(used(), 0);
  }
});

test('request buffer timeouts unblock later reservations from the same address', async () => {
  const manager = budgetManager();
  const signal = new AbortController().signal;
  await manager.reserveBufferedRequestBytes(40, signal, 0, 'a');
  const timedOut = assert.rejects(manager.reserveBufferedRequestBytes(30, signal, 10, 'a'), /timed out/u);
  const next = manager.reserveBufferedRequestBytes(10, signal, 0, 'a');
  await Promise.all([timedOut, delay(25), next]);
  assert.equal(manager.bufferedRequestBytesValue, 50);
  manager.releaseBufferedRequestBytes(50, 'a');
  assert.equal(manager.bufferedRequestBytesValue, 0);
});

test('closing during a request reservation releases the granted bytes', async () => {
  for (const closeOnReservation of [1, 2]) {
    const manager = new KafkaBrokerConnectionManager({
      maxBufferedRequestBytes: 4096, maxBufferedRequestBytesPerIp: 4096, requestReceiveTimeoutMs: 0,
      isClosing: () => false,
    });
    const controller = new AbortController();
    const state = {
      socket: { destroyed: false }, abortController: controller, address: 'client', listener: 'broker',
      connectionBufferedRequestBytes: 0, queuedRequestBytes: 0,
      decoder: { push: () => [new Uint8Array(2)] },
      clearIncompleteFrameTimer() {},
    };
    const reserve = manager.reserveBufferedRequestBytes.bind(manager);
    let reservations = 0;
    manager.reserveBufferedRequestBytes = async (...args) => {
      await reserve(...args);
      if (++reservations === closeOnReservation) {
        controller.abort();
        manager.releaseBufferedRequestBytes(state.connectionBufferedRequestBytes, state.address);
        state.connectionBufferedRequestBytes = 0;
      }
    };
    await manager.processInputChunk(state, new Uint8Array(6));
    assert.equal(manager.bufferedRequestBytesValue, 0);
    assert.equal(manager.bufferedRequestBytesByAddress.size, 0);
  }
});
