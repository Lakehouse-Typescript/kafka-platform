export class SchemaRegistryError extends Error {
  override readonly name = 'SchemaRegistryError';

  constructor(
    readonly status: number,
    readonly errorCode: number,
    message: string,
  ) {
    super(message);
  }
}

export function invalidSchema(message: string): SchemaRegistryError {
  return new SchemaRegistryError(422, 42201, message);
}

export function invalidVersion(message: string): SchemaRegistryError {
  return new SchemaRegistryError(422, 42202, message);
}

export function incompatibleSchema(messages: readonly string[]): SchemaRegistryError {
  return new SchemaRegistryError(
    409,
    409,
    messages.length > 0 ? messages.join('; ') : 'Schema is incompatible with an existing version',
  );
}

export function subjectNotFound(subject: string): SchemaRegistryError {
  return new SchemaRegistryError(404, 40401, `Subject '${subject}' not found`);
}

export function versionNotFound(subject: string, version: number | string): SchemaRegistryError {
  return new SchemaRegistryError(404, 40402, `Version ${version} not found for subject '${subject}'`);
}

export function schemaNotFound(): SchemaRegistryError {
  return new SchemaRegistryError(404, 40403, 'Schema not found');
}

export function configNotFound(subject?: string): SchemaRegistryError {
  return new SchemaRegistryError(
    404,
    40408,
    subject ? `Configuration not found for subject '${subject}'` : 'Configuration not found',
  );
}

export function modeNotFound(subject?: string): SchemaRegistryError {
  return new SchemaRegistryError(
    404,
    40409,
    subject ? `Mode not found for subject '${subject}'` : 'Mode not found',
  );
}

export function contextNotEmpty(context: string): SchemaRegistryError {
  return new SchemaRegistryError(422, 42211, `Context ${context} is not empty`);
}
