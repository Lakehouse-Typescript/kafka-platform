import { writeFileSync } from 'node:fs';
import { KafkaBrokerServer } from '../../dist/broker/server.js';

let keepAlive;
KafkaBrokerServer.prototype.start = async function () {
  if (process.env.SERVER_CLI_OUTCOME === 'start-failed' || process.env.SERVER_CLI_OUTCOME === 'cleanup-failed') {
    throw new Error('start failed');
  }
  if (process.env.SERVER_CLI_OPTIONS_FILE) {
    const { logDirectory, logDirectories, logRetentionMs, logSegmentMs, brokers, replicaSelector, minInSyncReplicas, advertisedPort,
      maxBufferedRequestBytesPerIp, maxBufferedResponseBytesPerIp, interBrokerSasl, controllerSasl,
      saslGssapi, aclAuthorizer, delegationTokenMaxLifetimeMs, delegationTokenExpiryTimeMs,
      delegationTokenExpiryCheckIntervalMs, groupStreamsRackAwareAssignmentTags, authorizer } = this.options;
    writeFileSync(process.env.SERVER_CLI_OPTIONS_FILE, JSON.stringify({ logDirectory, logDirectories, brokers,
      logRetentionMs: logRetentionMs?.toString(), logSegmentMs: logSegmentMs?.toString(),
      replicaSelector, minInSyncReplicas, advertisedPort, maxBufferedRequestBytesPerIp, maxBufferedResponseBytesPerIp,
      interBrokerMechanism: interBrokerSasl?.mechanism, controllerMechanism: controllerSasl?.mechanism,
      saslGssapi, aclAuthorizer, delegationTokenMaxLifetimeMs, delegationTokenExpiryTimeMs, groupStreamsRackAwareAssignmentTags,
      delegationTokenExpiryCheckIntervalMs, hasAuthorizer: authorizer !== undefined }));
  }
  keepAlive = setInterval(() => {}, 1_000);
  setImmediate(() => process.stdout.write('server fixture ready\n'));
  return { host: '127.0.0.1', port: 9092 };
};
KafkaBrokerServer.prototype.close = async function () {
  clearInterval(keepAlive);
  if (process.env.SERVER_CLI_OUTCOME === 'cleanup-failed' || process.env.SERVER_CLI_OUTCOME === 'close-failed') {
    throw new Error('close failed');
  }
};
Object.defineProperty(KafkaBrokerServer.prototype, 'controllerListenerAddresses', {
  configurable: true,
  get() {
    return [
      { name: 'CONTROLLER', host: '127.0.0.1', port: 9093 },
      { name: 'SECOND', host: '127.0.0.1', port: 9094 },
    ];
  },
});
