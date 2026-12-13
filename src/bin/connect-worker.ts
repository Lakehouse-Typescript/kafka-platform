import type { KafkaConnectWorkerMode } from '../connect/worker.js';
import { launchKafkaConnectWorker } from '../connect/worker.js';

function showHelp(mode: KafkaConnectWorkerMode): void {
  const command = mode === 'mirror-maker' ? 'connect-mirror-maker' : `connect-${mode}`;
  const tail = mode === 'standalone' ? ' [connector-config ...]' : ' [options]';
  process.stdout.write(
    `Usage: ${command} <worker-config>${tail}\n\n` +
    'Start the Apache Kafka Connect worker from the Kafka distribution in KAFKA_CONNECT_HOME.\n' +
    'All arguments after the worker config are passed to the distribution launcher.\n',
  );
}

export function runKafkaConnectWorkerCommand(mode: KafkaConnectWorkerMode, args: readonly string[]): void {
  if (args.length === 0 || args[0] === '--help' || args[0] === '-h') {
    showHelp(mode);
    return;
  }
  const [config, ...workerArgs] = args;
  if (config === undefined) {
    showHelp(mode);
    process.exitCode = 2;
    return;
  }

  let child;
  try {
    child = launchKafkaConnectWorker({ mode, config, args: workerArgs });
  } catch (cause) {
    process.stderr.write(`${cause instanceof Error ? cause.message : String(cause)}\n`);
    process.exitCode = 1;
    return;
  }

  const forwardInterrupt = (): void => {
    child.kill('SIGINT');
  };
  const forwardTermination = (): void => {
    child.kill('SIGTERM');
  };
  const cleanup = (): void => {
    process.off('SIGINT', forwardInterrupt);
    process.off('SIGTERM', forwardTermination);
  };
  process.once('SIGINT', forwardInterrupt);
  process.once('SIGTERM', forwardTermination);
  child.once('error', (cause) => {
    cleanup();
    process.stderr.write(`${cause.message}\n`);
    process.exitCode = 1;
  });
  child.once('close', (code, signal) => {
    cleanup();
    if (code !== null) {
      process.exitCode = code;
    } else if (signal === 'SIGINT') {
      process.exitCode = 130;
    } else if (signal === 'SIGTERM') {
      process.exitCode = 143;
    } else {
      process.exitCode = 1;
    }
  });
}
