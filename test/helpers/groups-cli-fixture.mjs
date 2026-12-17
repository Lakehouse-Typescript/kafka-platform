import { KafkaClient } from '../../dist/client/index.js';
import { KafkaBrokerError } from '../../dist/errors.js';

KafkaClient.prototype.listGroups = async () => {
  if (process.env.KAFKA_GROUPS_CLI_FAILURE === 'broker') {throw new KafkaBrokerError(15, 'Coordinator unavailable');}
  if (process.env.KAFKA_GROUPS_CLI_FAILURE === 'connection') {throw new Error('Connection closed');}
  return [
    { groupId: 'classic-group', type: 'classic', protocolType: 'consumer' },
    { groupId: 'consumer-group', type: 'consumer', protocolType: '' },
    { groupId: 'share-group', type: 'share', protocolType: 'share' },
    { groupId: 'streams-group', type: 'streams', protocolType: 'streams' },
    { groupId: 'unknown-group', protocolType: 'custom' },
  ];
};
