import { setTimeout as sleep } from 'node:timers/promises';
import { KafkaClient } from '../../dist/client/index.js';

let sequence = 0;
let releaseFirstSend;
const secondSendFinished = new Promise((resolve) => {releaseFirstSend = resolve;});

KafkaClient.prototype.send = async function ({ messages }) {
  const id = ++sequence;
  process.send?.(process.env.CONSOLE_PRODUCER_RECORDS === 'full'
    ? { event: 'send', id, message: messages[0] }
    : { event: 'send', id, value: messages[0].value });
  const failure = process.env.CONSOLE_PRODUCER_FAILURE;
  if (failure === 'second-before-first' && id === 1) {
    await secondSendFinished;
    await sleep(1);
  } else {
    await sleep(failure === 'second-before-first' && id === 2 ? 1 : 40);
  }
  if ((failure === 'first' && id === 1) || (failure === 'second-before-first' && id === 2)) {
    process.send?.({ event: 'failure', id });
    if (failure === 'second-before-first') {setImmediate(releaseFirstSend);}
    throw new Error('delivery failed');
  }
  process.send?.({ event: 'delivered', id });
};

KafkaClient.prototype.disconnectAsync = async function () {
  process.send?.({ event: 'disconnect' });
};
