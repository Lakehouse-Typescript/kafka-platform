import assert from 'node:assert/strict';
import test from 'node:test';
import { encodeApiVersionsResponse } from '../dist/broker/protocol.js';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';

test('feature descriptions use the selected bootstrap endpoint', async (t) => {
  const client = new KafkaClient({ brokers: ['broker:9092'] });
  const versions = [{ apiKey: 18, minVersion: 0, maxVersion: 3 }];
  const requests = [];
  const connection = (endpoint) => ({
    async request(request) {
      requests.push([endpoint, request.apiKey, request.apiVersion]);
      return { body: encodeApiVersionsResponse(3, 0, versions) };
    },
  });
  t.after(async () => {
    client.connection = undefined;
    await client.disconnect();
  });
  client.connect = async () => {
    client.connection = connection('broker');
    client.apiVersionList = versions;
  };
  client.connectionForControllerBootstrap = async () => ({ connection: connection('controller'), apiVersions: versions });

  for (const endpointType of [undefined, 1, 2]) {
    const response = await client.describeFeatures({ endpointType });
    assert.deepEqual(response.versions, versions);
    assert.ok(response.supportedFeatures.length > 0);
  }
  assert.deepEqual(requests, [['broker', 18, 3], ['broker', 18, 3], ['controller', 18, 3]]);
  await assert.rejects(client.describeFeatures({ endpointType: 3 }), KafkaProtocolError);
  client.connection = undefined;
  client.connect = async () => {};
  await assert.rejects(client.describeFeatures(), KafkaTransportError);
});
