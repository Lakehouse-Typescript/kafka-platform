export function isKafkaTopicName(name: string): boolean {
  return typeof name === 'string' && name.length > 0 && name.length <= 249 &&
    name !== '.' && name !== '..' && /^[a-zA-Z0-9._-]+$/u.test(name);
}
