const supportedTopicConfigs = new Set([
  'cleanup.policy',
  'remote.storage.enable',
  'segment.bytes',
  'segment.ms',
  'retention.ms',
  'retention.bytes',
  'local.retention.ms',
  'local.retention.bytes',
  'remote.copy.lag.ms',
  'remote.copy.lag.bytes',
  'errors.deadletterqueue.group.enable',
  'delete.retention.ms',
  'min.insync.replicas',
  'min.cleanable.dirty.ratio',
  'min.compaction.lag.ms',
  'max.compaction.lag.ms',
]);

function validateCleanupPolicy(value: string): string | null {
  const policies = value.split(',').map((policy) => policy.trim());
  const invalidPolicy = policies.some((policy) => policy !== 'delete' && policy !== 'compact');
  if (value !== '' && (invalidPolicy || new Set(policies).size !== policies.length || policies.length === 0)) {
    return "Topic config 'cleanup.policy' must be empty, 'delete', 'compact', or 'delete,compact'.";
  }
  return null;
}

function validatePositiveTopicInt32(name: string, value: string, minimum: number, message: string): string | null {
  if (!/^\d+$/u.test(value)) {
    return name === 'segment.bytes'
      ? "Topic config 'segment.bytes' must be a positive INT32."
      : "Topic config 'min.insync.replicas' must be a positive INT32.";
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum || parsed > 0x7fff_ffff) {
    return message;
  }
  return null;
}

function isTopicInt64Config(name: string): boolean {
  return name === 'segment.ms' || name === 'retention.ms' || name === 'retention.bytes' ||
    name === 'local.retention.ms' || name === 'local.retention.bytes' ||
    name === 'remote.copy.lag.ms' || name === 'remote.copy.lag.bytes' ||
    name === 'delete.retention.ms' || name === 'min.compaction.lag.ms' || name === 'max.compaction.lag.ms';
}

function minimumTopicInt64(name: string): bigint {
  if (name === 'segment.ms' || name === 'max.compaction.lag.ms') {
    return 1n;
  }
  if (name === 'local.retention.ms' || name === 'local.retention.bytes') {
    return -2n;
  }
  if (name === 'delete.retention.ms' || name === 'min.compaction.lag.ms') {
    return 0n;
  }
  return -1n;
}

function validateTopicInt64(name: string, value: string): string | null {
  if (!/^-?\d+$/u.test(value)) {
    return `Topic config '${name}' must be an INT64.`;
  }
  let parsed: bigint;
  try {
    parsed = BigInt(value);
  } catch {
    return `Topic config '${name}' must be an INT64.`;
  }
  if (parsed < minimumTopicInt64(name) || parsed > 0x7fff_ffff_ffff_ffffn) {
    return `Topic config '${name}' is outside its valid range.`;
  }
  return null;
}

function validateTopicConfigValue(name: string, value: string | null): string | null {
  if (value === null) {
    return null;
  }
  if (name === 'cleanup.policy') {
    return validateCleanupPolicy(value);
  }
  if ((name === 'remote.storage.enable' || name === 'errors.deadletterqueue.group.enable') &&
    value.trim().toLowerCase() !== 'true' && value.trim().toLowerCase() !== 'false') {
    return `Topic config '${name}' must be 'true' or 'false'.`;
  }
  if (name === 'segment.bytes') {
    return validatePositiveTopicInt32(name, value, 1024 * 1024,
      "Topic config 'segment.bytes' must be at least 1 MiB and fit an INT32.");
  }
  if (name === 'min.insync.replicas') {
    return validatePositiveTopicInt32(name, value, 1,
      "Topic config 'min.insync.replicas' must be a positive INT32.");
  }
  if (isTopicInt64Config(name)) {
    return validateTopicInt64(name, value);
  }
  if (name === 'min.cleanable.dirty.ratio') {
    const parsed = Number(value);
    if (value.trim().length === 0 || !Number.isFinite(parsed) || parsed < 0 || parsed > 1) {
      return "Topic config 'min.cleanable.dirty.ratio' must be between 0 and 1.";
    }
  }
  return null;
}

export function validateTopicConfigs(
  configs: readonly { readonly name: string; readonly value: string | null }[],
): { readonly values: Map<string, string>; readonly error: string | null } {
  const values = new Map<string, string>();
  const seen = new Set<string>();
  for (const config of configs) {
    if (config.name.length === 0 || seen.has(config.name)) {
      return { values, error: `Topic config '${config.name}' is empty or appears more than once.` };
    }
    if (!supportedTopicConfigs.has(config.name)) {
      return { values, error: `Topic config '${config.name}' is not supported by this broker.` };
    }
    seen.add(config.name);
    const error = validateTopicConfigValue(config.name, config.value);
    if (error) {
      return { values, error };
    }
    if (config.value !== null) {
      values.set(config.name, config.value);
    }
  }
  return { values, error: null };
}

export function validateRemoteStorageTopicConfig(
  values: ReadonlyMap<string, string>,
  remoteStorageAvailable: boolean,
): string | null {
  if (values.get('remote.storage.enable')?.trim().toLowerCase() !== 'true') {
    return null;
  }
  for (const [localName, retentionName] of [
    ['local.retention.ms', 'retention.ms'],
    ['local.retention.bytes', 'retention.bytes'],
  ] as const) {
    const localValue = values.get(localName);
    const retentionValue = values.get(retentionName);
    if (localValue === undefined || retentionValue === undefined) {
      continue;
    }
    const localRetention = BigInt(localValue);
    const retention = BigInt(retentionValue);
    const effectiveLocalRetention = localRetention === -2n ? retention : localRetention;
    if (retention >= 0n && (effectiveLocalRetention < 0n || effectiveLocalRetention > retention)) {
      return `Topic config '${localName}' must not exceed '${retentionName}'.`;
    }
  }
  for (const [lagName, localName, retentionName] of [
    ['remote.copy.lag.ms', 'local.retention.ms', 'retention.ms'],
    ['remote.copy.lag.bytes', 'local.retention.bytes', 'retention.bytes'],
  ] as const) {
    const lag = BigInt(values.get(lagName) ?? (lagName.endsWith('.ms') ? '0' : '-1'));
    if (lag <= 0n) {
      continue;
    }
    const localValue = BigInt(values.get(localName) ?? '-2');
    const retention = BigInt(values.get(retentionName) ?? '-1');
    const effectiveLocalRetention = localValue === -2n ? retention : localValue;
    if (effectiveLocalRetention >= 0n && lag > effectiveLocalRetention) {
      return "Topic config '" + lagName + "' must not exceed effective '" + localName + "'.";
    }
  }
  if (!remoteStorageAvailable) {
    return "Topic config 'remote.storage.enable' requires a configured remote log storage provider.";
  }
  const cleanupPolicies = (values.get('cleanup.policy') ?? 'delete').split(',').map((policy) => policy.trim());
  if (cleanupPolicies.includes('compact')) {
    return "Topic config 'remote.storage.enable' does not support compacted topics.";
  }
  return null;
}

export function clientMetricsList(value: string | undefined, emptyMeansAll = false): string[] {
  if (value === undefined || value.trim() === '') {
    return emptyMeansAll && value !== undefined ? ['*'] : [];
  }
  return value.split(',').map((entry) => entry.trim()).filter(Boolean);
}
