import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/kafka-client.js';

function record(value) {
  if (process.env.ELECTION_CALLS) {appendFileSync(process.env.ELECTION_CALLS, JSON.stringify(value) + '\n');}
}

KafkaClient.prototype.electLeaders = async (request) => {
  record(request);
  if (process.env.ELECTION_FAILURE === 'request') {throw new Error('controller unavailable');}
  return { results: [
    { name: 'orders', partitions: [
      { partitionIndex: 2, errorCode: 0, errorMessage: null },
      { partitionIndex: 0, errorCode: 84, errorMessage: null },
      ...(process.env.ELECTION_FAILURE === 'results' ? [
        { partitionIndex: 3, errorCode: 3, errorMessage: 'missing partition' },
        { partitionIndex: 4, errorCode: 6, errorMessage: null },
        { partitionIndex: 5, errorCode: 999, errorMessage: null },
      ] : []),
    ] },
    { name: 'alerts', partitions: [{ partitionIndex: 1, errorCode: 0, errorMessage: null }] },
  ] };
};

KafkaClient.prototype.disconnect = () => {record('disconnect');};
