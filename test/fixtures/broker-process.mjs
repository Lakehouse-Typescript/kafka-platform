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
process.on('message', ({ id, topic, diagnostics }) => {
  const metadata = broker.logManager?.getTopicPartitionMetadata(topic)[0];
  let details;
  if (diagnostics && metadata) {
    const logManager = broker.logManager;
    const tracker = broker.replicaProgressTracker;
    const key = tracker.partitionKey(topic, 0, logManager);
    const log = logManager.getTopic(topic)?.[0];
    const topicId = logManager.getTopicId(topic);
    const record = topicId === undefined ? undefined : logManager.getPartitionRecord(topicId, 0);
    details = {
      brokerEpoch: broker.brokerEpochValue?.toString(),
      brokerFenced: broker.brokerLifecycle?.brokerFenced,
      heartbeatRunning: broker.brokerLifecycle?.brokerHeartbeatTask !== undefined,
      lastHeartbeatAt: broker.brokerLifecycle?.lastSuccessfulHeartbeatAt,
      leaderEpoch: metadata.leaderEpoch,
      partitionEpoch: record?.partitionEpoch,
      leaderRecoveryState: record?.leaderRecoveryState,
      replicas: metadata.replicas.map((nodeId) => {
        const registration = logManager.getBrokerRegistration(nodeId);
        return { nodeId, epoch: registration?.brokerEpoch?.toString(),
          fenced: registration?.fenced, controlledShutdown: registration?.inControlledShutdown };
      }),
      logEnd: log?.logEndOffset.toString(),
      highWatermark: log?.highWatermark.toString(),
      fetchOffsets: [...(tracker.replicaFetchOffsets.get(key) ?? [])].map(([node, offset]) => [node, offset.toString()]),
      fetchEpochs: [...(tracker.replicaFetchBrokerEpochs.get(key) ?? [])].map(([node, epoch]) => [node, epoch.toString()]),
      fetchContacts: [...(tracker.replicaFetchContactTimes.get(key) ?? [])],
      workers: [...(broker.replicaManager?.workers.values() ?? [])].map((worker) => ({
        leaderId: worker.leaderId, failureReported: worker.failureReported,
        failedPartitions: [...worker.partitionFailuresReported],
      })),
    };
  }
  process.send?.({
    id,
    controllerLeader: broker.controller?.leaderId,
    controllerEpoch: broker.controller?.epoch,
    metadata: metadata && { leaderId: metadata.leaderId, isr: metadata.isr },
    ...(details === undefined ? {} : { diagnostics: details }),
  });
});

try {
  await broker.start();
  process.send?.({ ready: true });
} catch (error) {
  process.send?.({ error: String(error.stack ?? error) });
  await close();
}
