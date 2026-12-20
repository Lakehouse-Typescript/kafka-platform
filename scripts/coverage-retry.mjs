import { readFile, writeFile } from 'node:fs/promises';

export async function runWithCoverageRetry(run, logPath, onRetry = () => {}) {
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    try {
      await run(attempt === 1 ? 2 : 1);
      const log = await readFile(logPath, 'utf8');
      if (log.includes('Could not report code coverage.')) {
        throw new Error(`Coverage reporting failed. See ${logPath}`);
      }
      return;
    } catch (cause) {
      const log = await readFile(logPath, 'utf8').catch(() => '');
      // Retry reporter failures only when every test passed. Preserve the first report for diagnosis.
      if (attempt === 3 || !log.includes('Could not report code coverage.') ||
        !/^ℹ fail 0$/m.test(log) || !/^ℹ cancelled 0$/m.test(log)) {
        throw cause;
      }
      await writeFile(`${logPath}.attempt-${attempt}`, log);
      onRetry();
    }
  }
}
