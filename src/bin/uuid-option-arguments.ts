export function normalizeKafkaUuidOptionArguments(args: readonly string[], option: string, shortOption: string): string[] {
  const normalized = [...args];
  const longName = `--${option}`;
  for (let index = 0; index < normalized.length - 1; index += 1) {
    const name = normalized[index];
    const value = normalized[index + 1];
    if (name === '--') {break;}
    // A base64url UUID can start with a dash, which parseArgs treats as an option.
    if ((name === longName || name === `-${shortOption}`) && value?.startsWith('-') &&
      value.length === 22 && Buffer.from(value, 'base64url').toString('base64url') === value) {
      normalized.splice(index, 2, `${longName}=${value}`);
    }
  }
  return normalized;
}
