import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import type { KafkaSASLOptions } from '../client/sasl.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaRemoteLogMetadataRecord } from '../protocol/remote-log-metadata.js';
import { KafkaRaftPeerClient } from '../raft/peer-client.js';
import type { KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';

interface KafkaRemoteLogMetadataConnection {
  readonly endpoint: KafkaControllerEndpoint | undefined;
  readonly brokerEpoch: bigint | undefined;
  readonly tls: KafkaTLSOptions | undefined;
  readonly sasl: KafkaSASLOptions | undefined;
}

export function createKafkaRemoteLogMetadataForwarder(
  connection: () => KafkaRemoteLogMetadataConnection,
): (record: KafkaRemoteLogMetadataRecord, leaderEpoch: number) => Promise<bigint> {
  return async (record, leaderEpoch) => {
    const { endpoint, brokerEpoch, tls, sasl } = connection();
    if (!endpoint || brokerEpoch === undefined) {
      throw new KafkaProtocolError('Kafka remote metadata controller is unavailable');
    }
    const response = await new KafkaRaftPeerClient({
      endpoint,
      ...(tls === undefined ? {} : { tls }),
      ...(sasl === undefined ? {} : { sasl }),
    }).commitRemoteLogMetadata({ brokerEpoch, leaderEpoch, record });
    if (response.errorCode !== 0) {
      throw new KafkaBrokerError(response.errorCode, 'Kafka remote metadata update was rejected');
    }
    if (response.committedOffset < 0n) {
      throw new KafkaProtocolError('Kafka remote metadata response has no committed offset');
    }
    return response.committedOffset;
  };
}
