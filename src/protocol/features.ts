export interface KafkaFeatureCapability {
  readonly name: string;
  readonly minSupportedVersion: number;
  readonly maxSupportedVersion: number;
  readonly finalizedVersion: number;
}

export interface KafkaApiVersionsFeatureState {
  readonly supportedFeatures: readonly {
    readonly name: string;
    readonly minVersion: number;
    readonly maxVersion: number;
  }[];
  readonly finalizedFeatures: readonly {
    readonly name: string;
    readonly minVersionLevel: number;
    readonly maxVersionLevel: number;
  }[];
  readonly finalizedFeaturesEpoch: bigint;
  readonly zkMigrationReady: boolean;
}

export interface Kafka44MetadataVersion {
  readonly featureLevel: number;
  readonly releaseVersion: string;
  readonly version: string;
}

export interface Kafka44FeatureDependency {
  readonly name: string;
  readonly featureLevel: number;
  readonly metadataVersion?: Kafka44MetadataVersion;
}

export interface Kafka44FeatureOverride {
  readonly name: string;
  readonly featureLevel: number;
}

export const kafka44FeatureCapabilities = [
  { name: 'metadata.version', minSupportedVersion: 7, maxSupportedVersion: 33, finalizedVersion: 33 },
  { name: 'kraft.version', minSupportedVersion: 0, maxSupportedVersion: 1, finalizedVersion: 1 },
  { name: 'eligible.leader.replicas.version', minSupportedVersion: 0, maxSupportedVersion: 1, finalizedVersion: 1 },
  { name: 'group.version', minSupportedVersion: 0, maxSupportedVersion: 1, finalizedVersion: 1 },
  { name: 'share.version', minSupportedVersion: 0, maxSupportedVersion: 2, finalizedVersion: 2 },
  { name: 'streams.version', minSupportedVersion: 0, maxSupportedVersion: 1, finalizedVersion: 1 },
  { name: 'transaction.version', minSupportedVersion: 0, maxSupportedVersion: 2, finalizedVersion: 2 },
] as const satisfies readonly KafkaFeatureCapability[];

export const kafka44MetadataVersions = [
  { featureLevel: 7, releaseVersion: '3.3', version: '3.3-IV3' },
  { featureLevel: 8, releaseVersion: '3.4', version: '3.4-IV0' },
  { featureLevel: 9, releaseVersion: '3.5', version: '3.5-IV0' },
  { featureLevel: 10, releaseVersion: '3.5', version: '3.5-IV1' },
  { featureLevel: 11, releaseVersion: '3.5', version: '3.5-IV2' },
  { featureLevel: 12, releaseVersion: '3.6', version: '3.6-IV0' },
  { featureLevel: 13, releaseVersion: '3.6', version: '3.6-IV1' },
  { featureLevel: 14, releaseVersion: '3.6', version: '3.6-IV2' },
  { featureLevel: 15, releaseVersion: '3.7', version: '3.7-IV0' },
  { featureLevel: 16, releaseVersion: '3.7', version: '3.7-IV1' },
  { featureLevel: 17, releaseVersion: '3.7', version: '3.7-IV2' },
  { featureLevel: 18, releaseVersion: '3.7', version: '3.7-IV3' },
  { featureLevel: 19, releaseVersion: '3.7', version: '3.7-IV4' },
  { featureLevel: 20, releaseVersion: '3.8', version: '3.8-IV0' },
  { featureLevel: 21, releaseVersion: '3.9', version: '3.9-IV0' },
  { featureLevel: 22, releaseVersion: '4.0', version: '4.0-IV0' },
  { featureLevel: 23, releaseVersion: '4.0', version: '4.0-IV1' },
  { featureLevel: 24, releaseVersion: '4.0', version: '4.0-IV2' },
  { featureLevel: 25, releaseVersion: '4.0', version: '4.0-IV3' },
  { featureLevel: 26, releaseVersion: '4.1', version: '4.1-IV0' },
  { featureLevel: 27, releaseVersion: '4.1', version: '4.1-IV1' },
  { featureLevel: 28, releaseVersion: '4.2', version: '4.2-IV0' },
  { featureLevel: 29, releaseVersion: '4.2', version: '4.2-IV1' },
  { featureLevel: 30, releaseVersion: '4.3', version: '4.3-IV0' },
  { featureLevel: 31, releaseVersion: '4.4', version: '4.4-IV0' },
  { featureLevel: 32, releaseVersion: '4.4', version: '4.4-IV1' },
  { featureLevel: 33, releaseVersion: '4.4', version: '4.4-IV2' },
] as const satisfies readonly Kafka44MetadataVersion[];

export function resolveKafka44MetadataVersion(version: string): Kafka44MetadataVersion {
  const exactVersion = kafka44MetadataVersions.find((candidate) => candidate.version === version);
  if (exactVersion) {
    return exactVersion;
  }
  const releaseVersions = kafka44MetadataVersions.filter((candidate) => candidate.releaseVersion === version);
  const releaseVersion = releaseVersions.at(-1);
  if (releaseVersion) {
    return releaseVersion;
  }
  throw new Error(`Unsupported Kafka 4.4 release version ${version}`);
}

export function kafka44MetadataVersionForLevel(featureLevel: number): Kafka44MetadataVersion {
  const version = kafka44MetadataVersions.find((candidate) => candidate.featureLevel === featureLevel);
  if (!version) {
    throw new Error(`Unknown metadata.version ${featureLevel}`);
  }
  return version;
}

export function kafka44FeatureLevelsForMetadataVersion(metadataVersion: number): readonly (readonly [string, number])[] {
  kafka44MetadataVersionForLevel(metadataVersion);
  const levelAtOrBelow = (version: number): boolean => metadataVersion >= version;
  const featureLevels: readonly (readonly [string, number])[] = [
    ['kraft.version', levelAtOrBelow(21) ? 1 : 0],
    ['transaction.version', levelAtOrBelow(24) ? 2 : 0],
    ['group.version', levelAtOrBelow(22) ? 1 : 0],
    ['eligible.leader.replicas.version', levelAtOrBelow(26) ? 1 : 0],
    ['share.version', shareVersionForMetadataVersion(metadataVersion)],
    ['streams.version', levelAtOrBelow(29) ? 1 : 0],
  ];
  return [['metadata.version', metadataVersion], ...featureLevels];
}

export function resolveKafka44InitialFeatureLevels(
  metadataVersion: number,
  featureOverrides: readonly Kafka44FeatureOverride[] = [],
  kraftVersion?: number,
): ReadonlyMap<string, number> {
  const metadata = kafka44MetadataVersionForLevel(metadataVersion);
  const defaults = new Map(kafka44FeatureLevelsForMetadataVersion(metadataVersion));
  const featureLevels = new Map(defaults);
  const seen = new Set<string>();

  for (const override of featureOverrides) {
    if (override.name === 'metadata.version') {
      throw new Error('Select metadata.version with --release-version or a metadata.version feature value');
    }
    if (seen.has(override.name)) {
      throw new Error(`Feature ${override.name} is specified more than once`);
    }
    seen.add(override.name);

    const capability = kafka44FeatureCapabilities.find(({ name }) => name === override.name);
    if (!capability) {
      throw new Error(`Unsupported Kafka 4.4 feature ${override.name}`);
    }
    const minimumFeatureLevel = override.name === 'kraft.version' ? 0 : capability.minSupportedVersion;
    if (!Number.isSafeInteger(override.featureLevel) || override.featureLevel < minimumFeatureLevel ||
      override.featureLevel > capability.maxSupportedVersion) {
      throw new Error(`Feature level ${override.featureLevel} is not supported for feature ${override.name}`);
    }
    const defaultLevel = defaults.get(override.name);
    if (defaultLevel === undefined) {
      throw new Error(`Feature ${override.name} has no Kafka 4.4 default`);
    }
    if (override.featureLevel > defaultLevel) {
      const metadataDependency = kafka44FeatureDependencies(override.name, override.featureLevel)
        .find((dependency) => dependency.name === 'metadata.version');
      if (metadataDependency && metadataVersion >= metadataDependency.featureLevel) {
        featureLevels.set(override.name, override.featureLevel);
        continue;
      }
      throw new Error(
        `Feature ${override.name}=${override.featureLevel} requires a newer metadata.version than ${metadata.version}`,
      );
    }
    featureLevels.set(override.name, override.featureLevel);
  }

  if (kraftVersion !== undefined) {
    if (kraftVersion !== 0 && kraftVersion !== 1) {
      throw new Error(`Unsupported KRaft feature level ${kraftVersion}`);
    }
    const defaultKraftVersion = defaults.get('kraft.version') ?? 0;
    if (kraftVersion > defaultKraftVersion) {
      throw new Error(
        `KRaft version ${kraftVersion} requires a newer metadata.version than ${metadata.version}`,
      );
    }
    const requestedKraftVersion = featureLevels.get('kraft.version');
    if (seen.has('kraft.version') && requestedKraftVersion !== kraftVersion) {
      throw new Error(`Feature kraft.version=${requestedKraftVersion} does not match the configured KRaft quorum`);
    }
    featureLevels.set('kraft.version', kraftVersion);
  }

  return featureLevels;
}

function shareVersionForMetadataVersion(metadataVersion: number): number {
  if (metadataVersion >= 31) {
    return 2;
  }
  if (metadataVersion >= 28) {
    return 1;
  }
  return 0;
}

export function kafka44FeatureDependencies(name: string, featureLevel: number): readonly Kafka44FeatureDependency[] {
  if (name === 'metadata.version') {
    kafka44MetadataVersionForLevel(featureLevel);
    return [];
  }
  const capability = kafka44FeatureCapabilities.find((candidate) => candidate.name === name);
  if (!capability) {
    throw new Error(`Unknown feature: ${name}`);
  }
  const minimumFeatureLevel = name === 'kraft.version' ? 0 : capability.minSupportedVersion;
  if (!Number.isSafeInteger(featureLevel) || featureLevel < minimumFeatureLevel ||
    featureLevel > capability.maxSupportedVersion) {
    throw new Error(`Feature level ${featureLevel} is not supported for feature ${name}`);
  }
  if (name === 'eligible.leader.replicas.version' && featureLevel === 1) {
    return [{
      name: 'metadata.version',
      featureLevel: 23,
      metadataVersion: resolveKafka44MetadataVersion('4.0-IV1'),
    }];
  }
  return [];
}

export const kafka44FinalizedFeatureLevels = kafka44FeatureCapabilities.map(({ name, finalizedVersion }) =>
  [name, finalizedVersion] as const);

export const kafka44SnapshotFeatureLevels = kafka44FinalizedFeatureLevels.filter(([name]) => name !== 'kraft.version');

export const kafka44BootstrapFeatureLevels = kafka44SnapshotFeatureLevels.filter(([name]) =>
  name !== 'metadata.version');

export const kafka44FeatureCapabilityMap: ReadonlyMap<string, number> = new Map(kafka44FinalizedFeatureLevels);

export const kafka44ApiVersionsFeatureState: KafkaApiVersionsFeatureState = {
  supportedFeatures: kafka44FeatureCapabilities.map(({ name, minSupportedVersion, maxSupportedVersion }) => ({
    name,
    minVersion: minSupportedVersion,
    maxVersion: maxSupportedVersion,
  })),
  finalizedFeatures: kafka44FinalizedFeatureLevels.map(([name, versionLevel]) => ({
    name,
    minVersionLevel: versionLevel,
    maxVersionLevel: versionLevel,
  })),
  finalizedFeaturesEpoch: 0n,
  zkMigrationReady: false,
};
