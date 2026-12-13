import type { KafkaConnection } from '../network/kafka-connection.js';
import {
  apiVersionsKey,
  decodeApiVersionsResponseBody,
  encodeApiVersionsRequestBodyV3,
  type KafkaApiVersion,
  type KafkaApiVersionsResponse,
} from '../protocol/api-versions.js';
import { requestKafkaAdminOnController } from './kafka-client-shared.js';

export async function describeKafkaFeatures(
  connection: KafkaConnection,
  apiVersions: readonly KafkaApiVersion[],
): Promise<KafkaApiVersionsResponse> {
  const result = await requestKafkaAdminOnController(
    connection,
    apiVersions,
    apiVersionsKey,
    { minimum: 3, maximum: 3 },
    () => encodeApiVersionsRequestBodyV3(),
  );
  return decodeApiVersionsResponseBody(result.apiVersion, result.response.body);
}
