import { KafkaClient } from '../../dist/client/index.js';

const scenario = process.env.KAFKA_FEATURES_SCENARIO;
KafkaClient.prototype.disconnect = () => {};
KafkaClient.prototype.describeCluster = async () => ({
  brokers: [{ brokerId: 2, host: '::1', port: 9093 }],
});
KafkaClient.prototype.describeFeatures = async (options) => {
  if (scenario === 'controller' && options?.endpointType === undefined) {
    throw new Error('Expected controller endpoint');
  }
  return {
    finalizedFeaturesEpoch: -1n,
    supportedFeatures: [
      { name: 'metadata.version', minVersion: 0, maxVersion: 32767 },
      { name: 'share.version', minVersion: 0, maxVersion: 2 },
    ],
    finalizedFeatures: [{ name: 'share.version', maxVersionLevel: 1 }],
  };
};
KafkaClient.prototype.updateFeaturesWithResults = async (options) => {
  if (scenario === 'release' && !options.featureUpdates.some((entry) => entry.feature === 'metadata.version')) {
    throw new Error('Expected metadata version update');
  }
  if (scenario === 'unsafe' && options.featureUpdates.some((entry) => entry.upgradeType !== 3 || !entry.allowDowngrade)) {
    throw new Error('Expected unsafe downgrade');
  }
  return { results: [
    ...options.featureUpdates.map(({ feature }) => ({
      feature, errorCode: scenario === 'partial' && feature === 'bad' ? 9999 : 0, errorMessage: null,
    })),
    { feature: 'unrequested', errorCode: 0, errorMessage: null },
  ] };
};
