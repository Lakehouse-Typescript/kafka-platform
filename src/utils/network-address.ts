import { isIP } from 'node:net';

export function isWildcardNetworkHost(host: string): boolean {
  const address = host.replace(/^\[|\]$/gu, '');
  if (address === '0.0.0.0') {
    return true;
  }
  return isIP(address) === 6 && /^[0:]+$/u.test(address);
}
