import { basename } from 'node:path';
import { parseArgs as parseNodeArgs, type ParseArgsConfig } from 'node:util';
import { kafkaPlatformVersion } from '../version.js';

export const commandName = basename(process.argv[1] ?? 'kafka').replace(/\.js$/u, '');

export function printVersion(): void {
  process.stdout.write(`Kafka Platform ${kafkaPlatformVersion}\n`);
}

export function parseArgs<T extends ParseArgsConfig>(config: T): ReturnType<typeof parseNodeArgs<T>> {
  const args = config.args ?? process.argv.slice(2);
  if (args.length === 1 && args[0] === '--version' && !config.options?.version) {
    printVersion();
    process.exit(0);
  }
  try {
    return parseNodeArgs(config);
  } catch (error) {
    if (!(error instanceof Error) || !('code' in error) || !String(error.code).startsWith('ERR_PARSE_ARGS_')) {
      throw error;
    }
    const message = error.message.split('. To specify a positional argument')[0];
    process.stderr.write(`${commandName}: ${message}\nRun ${commandName} --help for usage.\n`);
    process.exit(1);
  }
}
