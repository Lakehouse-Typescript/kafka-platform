import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { decodeUpdateFeaturesRequest, encodeUpdateFeaturesResponse } from '../dist/protocol/update-features.js';

test('controller-only clients negotiate and send administration requests to the controller', async (t) => {
  const client = new KafkaClient({ brokers: [], controllers: ['controller:9093'] });
  const requests = [];
  const connection = {
    connected: true,
    async request(request) {
      requests.push(request);
      return { body: encodeUpdateFeaturesResponse(request.apiVersion, {
        throttleTimeMs: 0, errorCode: 0, errorMessage: null,
        results: [{ feature: 'example.version', errorCode: 0, errorMessage: null }],
      }) };
    },
    close() { this.connected = false; },
  };
  client.controllerBootstrapConnection = { connection, apiVersions: [{ apiKey: 57, minVersion: 0, maxVersion: 1 }] };
  t.after(() => client.disconnect());

  const response = await client.updateFeatures({
    timeoutMs: 1500, validateOnly: true, featureUpdates: [{ feature: 'example.version', maxVersionLevel: 2 }],
  });
  assert.deepEqual(response.results, [{ feature: 'example.version', errorCode: 0, errorMessage: null }]);
  assert.equal(requests.length, 1);
  assert.equal(requests[0].apiKey, 57);
  assert.equal(requests[0].apiVersion, 1);
  const request = decodeUpdateFeaturesRequest(1, requests[0].body);
  assert.equal(request.timeoutMs, 1500);
  assert.equal(request.validateOnly, true);
  assert.equal(request.featureUpdates[0].maxVersionLevel, 2);

  const result = await client.requestAdminBrokerWithVersion(57, { minimum: 0, maximum: 1 },
    () => requests[0].body, 7000);
  assert.equal(result.apiVersion, 1);
  assert.equal(requests[1].minimumTimeoutMs, 7000);
  client.controllerBootstrapConnection.apiVersions = [];
  await assert.rejects(client.updateFeatures({ featureUpdates: [] }));
  assert.equal(requests.length, 2);
});
