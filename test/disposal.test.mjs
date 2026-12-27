import assert from 'node:assert/strict';
import { test } from 'node:test';
import { KafkaBrokerServer, KafkaClient, KafkaShareConsumer, KafkaStreams } from 'kafka-platform';

for (const Resource of [KafkaBrokerServer, KafkaShareConsumer, KafkaStreams]) {
  test(`${Resource.name} forwards close failures on disposal`, async () => {
    const resource = Object.create(Resource.prototype);
    const failure = new Error('Cleanup failed');
    let calls = 0;
    resource.close = async () => {
      calls++;
      throw failure;
    };
    await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
    assert.equal(calls, 1);
  });
}

test('KafkaClient forwards disconnectAsync failures on disposal', async () => {
  const resource = Object.create(KafkaClient.prototype);
  const failure = new Error('Cleanup failed');
  let calls = 0;
  resource.disconnectAsync = async () => {
    calls++;
    throw failure;
  };
  await assert.rejects(resource[Symbol.asyncDispose](), error => error === failure);
  assert.equal(calls, 1);
});
