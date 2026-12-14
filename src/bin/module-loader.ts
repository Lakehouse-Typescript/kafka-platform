import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

export async function loadModuleExport(
  modulePath: string | undefined,
  exportName: string,
  optionName: string,
): Promise<unknown> {
  if (modulePath === undefined) {
    return undefined;
  }
  if (modulePath.trim().length === 0) {
    throw new Error(`${optionName} requires a module path`);
  }
  const absolutePath = resolve(modulePath);
  let imported: Record<string, unknown>;
  try {
    imported = await import(pathToFileURL(absolutePath).href) as Record<string, unknown>;
  } catch (cause) {
    throw new Error(
      `Could not load ${optionName} module ${absolutePath}: ${cause instanceof Error ? cause.message : String(cause)}`,
    );
  }
  const moduleExport = imported[exportName] ?? imported.default;
  if (typeof moduleExport !== 'function') {
    throw new Error(`${optionName} module must export ${exportName} or a default function`);
  }
  return moduleExport;
}
