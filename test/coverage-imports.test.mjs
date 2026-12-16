import assert from 'node:assert/strict';
import test from 'node:test';
import { readdir } from 'node:fs/promises';

const distributionRoot = new URL('../dist/', import.meta.url);

async function sourceModules(directory = distributionRoot, relativeDirectory = '') {
  const entries = await readdir(directory, { withFileTypes: true });
  const modules = [];
  for (const entry of entries) {
    if (entry.isDirectory()) {
      if (entry.name === 'bin') {continue;}
      modules.push(...await sourceModules(new URL(`${entry.name}/`, directory), `${relativeDirectory}${entry.name}/`));
    } else if (entry.isFile() && entry.name.endsWith('.js')) {
      modules.push(new URL(entry.name, directory).href);
    }
  }
  return modules;
}

test('all non-CLI production modules import successfully', async () => {
  const modules = await sourceModules();
  assert.ok(modules.length > 0);
  for (const moduleUrl of modules.sort()) {
    await import(moduleUrl);
  }
});
