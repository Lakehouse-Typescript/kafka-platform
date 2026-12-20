import { KafkaClient } from '../../dist/client/kafka-client.js';
import { KafkaBrokerError } from '../../dist/errors.js';

async function unregister(id) {
  if (id !== 3) {throw new Error('Unexpected node ID');}
  if (process.env.KAFKA_CLUSTER_RESULT === 'unsupported') {throw new KafkaBrokerError(35, 'Unsupported version');}
  if (process.env.KAFKA_CLUSTER_RESULT === 'failed') {throw new Error('Node is still active');}
}

KafkaClient.prototype.unregisterBroker = unregister;
KafkaClient.prototype.unregisterController = unregister;
