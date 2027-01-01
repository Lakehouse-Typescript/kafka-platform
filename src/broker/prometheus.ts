import { createServer } from 'node:http';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';

function label(value: string): string {
  return value.replaceAll('\\', '\\\\').replaceAll('"', '\\"').replaceAll('\n', '\\n');
}

export function brokerMetrics(log: KafkaLogManager, groups: KafkaGroupCoordinator | undefined, requests: () => number) {
  async function scrape() {
    const lines = [
      '# TYPE kafka_broker_requests_total counter',
      'kafka_broker_requests_total ' + requests(),
      '# TYPE kafka_partition_available gauge',
    ];
    for (const { name } of log.listTopics()) {
      for (const { partition, leaderId } of log.getTopicPartitionMetadata(name)) {
        lines.push(`kafka_partition_available{topic="${label(name)}",partition="${partition}"} ${leaderId >= 0 ? 1 : 0}`);
      }
    }
    lines.push('# TYPE kafka_consumer_lag gauge');
    for (const { groupId } of groups?.listGroups([], []) ?? []) {
      const offsets = await groups!.fetchOffsetsResult(groupId, null);
      if (offsets.errorCode) {continue;}
      for (const { name, partitions } of offsets.topics) {
        const logs = log.getTopic(name);
        for (const { partitionIndex, committedOffset, errorCode } of partitions) {
          const high = logs?.[partitionIndex]?.highWatermark;
          if (errorCode || high === undefined || committedOffset < 0n) {continue;}
          const lag = high > committedOffset ? high - committedOffset : 0n;
          lines.push(`kafka_consumer_lag{group="${label(groupId)}",topic="${label(name)}",partition="${partitionIndex}"} ${lag}`);
        }
      }
    }
    return lines.join('\n') + '\n';
  }
  return createServer((req, res) => {
    if (req.method !== 'GET' || req.url !== '/metrics') {res.writeHead(404).end(); return;}
    void scrape().then(body => res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' }).end(body),
      () => res.writeHead(503).end());
  });
}
