import { createTestBrokerServer } from './broker-test-harness.mjs';
import { controllerTestTls } from './controller-tls.mjs';

const options = JSON.parse(process.env.KAFKA_TEST_SERVER_OPTIONS);
const broker = createTestBrokerServer({ ...options, controllerTls: controllerTestTls });
let closing = false;

async function close() {
  if (closing) {
    return;
  }
  closing = true;
  try {
    await broker.close();
  } finally {
    process.exit(0);
  }
}

process.on('SIGTERM', () => { void close(); });
process.on('disconnect', () => { void close(); });
process.on('message', ({ id, topic }) => {
  const metadata = broker.logManager?.getTopicPartitionMetadata(topic)[0];
  process.send?.({
    id,
    controllerLeader: broker.controller?.leaderId,
    controllerEpoch: broker.controller?.epoch,
    metadata: metadata && { leaderId: metadata.leaderId, isr: metadata.isr },
  });
});

try {
  await broker.start();
  process.send?.({ ready: true });
} catch (error) {
  process.send?.({ error: String(error.stack ?? error) });
  await close();
}
