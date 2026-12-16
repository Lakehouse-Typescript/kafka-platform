import { SchemaRegistryError } from '../domain/errors.js';
import type {
  AssociationCreateOrUpdateInfo,
  AssociationGetRequest,
  RegistryAssociation,
  RegistryState,
} from '../domain/types.js';
import {
  associationError,
  associationSubject,
  contextForSubject,
  qualifyAssociationSubject,
  qualifySubjectWithContext,
} from './registry-service-utils.js';

export function validateAssociationQuery(query: AssociationGetRequest) {
  if (!query || typeof query !== 'object' || Array.isArray(query)) {
    throw associationError('request', 'must be an object');
  }
  const resourceId = typeof query.resourceId === 'string' && query.resourceId !== '' ? query.resourceId : undefined;
  const resourceName = typeof query.resourceName === 'string' && query.resourceName !== '' ? query.resourceName : undefined;
  const resourceNamespace = typeof query.resourceNamespace === 'string' && query.resourceNamespace !== ''
    ? query.resourceNamespace : undefined;
  if (!resourceId && !resourceName) {
    throw associationError('resourceId', 'either resourceId or resourceName must be specified');
  }
  if (resourceName && !resourceNamespace) {
    throw associationError('resourceNamespace', 'resourceNamespace is required when resourceName is specified');
  }
  if (query.lifecycle !== undefined && query.lifecycle !== 'STRONG' && query.lifecycle !== 'WEAK') {
    throw associationError('lifecycle', 'must be STRONG or WEAK');
  }
  if (query.associationTypes !== undefined && (!Array.isArray(query.associationTypes) ||
    query.associationTypes.some((type: unknown) => typeof type !== 'string'))) {
    throw associationError('associationTypes', 'must be an array of strings');
  }
  const resourceType = query.resourceType || 'topic';
  const filters = {
    resourceType,
    ...(query.associationTypes === undefined ? {} : { associationTypes: query.associationTypes }),
    ...(query.lifecycle === undefined ? {} : { lifecycle: query.lifecycle }),
  };
  return { resourceId, resourceName, resourceNamespace, resourceType, filters };
}

interface AssociationNormalization {
  existing: readonly RegistryAssociation[];
  update: boolean;
  resourceId: string;
  resourceName: string;
  resourceNamespace: string;
  context: string | undefined;
  validateSubject: (subject: string) => void;
}

function associationTypeFor(info: AssociationCreateOrUpdateInfo, seen: Set<string>, options: AssociationNormalization) {
  const associationType = info.associationType || 'value';
  if (associationType !== 'key' && associationType !== 'value') {
    throw associationError('associationType', "must be either 'key' or 'value'");
  }
  if (seen.has(associationType)) {throw associationError('associations', `repeats associationType '${associationType}'`);}
  seen.add(associationType);
  const current = options.existing.find((association) => association.associationType === associationType);
  if (!options.update && current) {
    throw new SchemaRegistryError(409, 40903, `An association of type '${associationType}' already exists for resource '${options.resourceId}'`);
  }
  if (options.update && info.schema) {
    throw associationError('schema', 'cannot be provided when adding an association to an existing resource');
  }
  return { associationType, current };
}

function associationLifecycle(info: AssociationCreateOrUpdateInfo, current: RegistryAssociation | undefined) {
  const lifecycle = info.lifecycle ?? (info.schema ? 'STRONG' : current?.lifecycle ?? 'WEAK');
  if (lifecycle !== 'STRONG' && lifecycle !== 'WEAK') {throw associationError('lifecycle', 'must be STRONG or WEAK');}
  if (info.schema && lifecycle !== 'STRONG') {throw associationError('lifecycle', 'cannot be WEAK when schema is provided');}
  const frozen = info.frozen ?? current?.frozen ?? lifecycle === 'STRONG';
  if (frozen !== (lifecycle === 'STRONG')) {
    throw associationError('frozen', `association with lifecycle ${lifecycle} cannot be frozen=${frozen}`);
  }
  return { lifecycle, frozen };
}

export function normalizeAssociations(infos: readonly AssociationCreateOrUpdateInfo[], options: AssociationNormalization) {
  const seen = new Set<string>();
  return infos.map((info) => {
    const { associationType, current } = associationTypeFor(info, seen, options);
    const { lifecycle, frozen } = associationLifecycle(info, current);
    const defaultSubject = associationSubject(options.resourceNamespace, options.resourceName, associationType);
    const subject = info.subject == null
      ? current?.subject ?? (lifecycle === 'STRONG' ? defaultSubject : undefined)
      : qualifyAssociationSubject(info.subject, options.context);
    if (!subject) {throw associationError('subject', 'must be provided for WEAK associations');}
    options.validateSubject(subject);
    if (lifecycle === 'STRONG' && subject !== defaultSubject) {
      throw associationError('subject', `STRONG associations must use subject '${defaultSubject}'`);
    }
    if (lifecycle === 'WEAK' && subject === defaultSubject) {
      throw associationError('subject', `WEAK associations cannot use subject '${defaultSubject}'`);
    }
    if (current?.frozen && (subject !== current.subject || lifecycle !== current.lifecycle || frozen !== current.frozen)) {
      throw new SchemaRegistryError(409, 40908, `The association of type '${associationType}' is frozen for subject '${current.subject}'`);
    }
    return { info, associationType, lifecycle, frozen, subject, current };
  });
}

type NormalizedAssociation = ReturnType<typeof normalizeAssociations>[number];

export function assertUniqueAssociationSubjects(normalized: readonly NormalizedAssociation[],
  allAssociations: readonly RegistryAssociation[], resourceId: string): void {
  for (const entry of normalized) {
    const duplicate = allAssociations.find((association) => association.subject === entry.subject &&
      (association.resourceId !== resourceId || association.associationType !== entry.associationType));
    if (!duplicate) {continue;}
    const isStrongConflict = entry.lifecycle === 'STRONG' && duplicate.lifecycle === 'STRONG';
    throw new SchemaRegistryError(409, isStrongConflict ? 40905 : 40904,
      `${isStrongConflict ? 'A strong association already exists' : 'An association already exists'} for subject '${entry.subject}'`);
  }
}

export function assertStrongAssociationReferences(state: Readonly<RegistryState>, normalized: readonly NormalizedAssociation[]): void {
  for (const strong of normalized) {
    if (strong.lifecycle !== 'STRONG') {continue;}
    const referencedInState = Object.values(state.schemas).some((schema) =>
      schema.references.some((reference) =>
        qualifySubjectWithContext(schema.context, reference.subject) === strong.subject));
    const referencedInRequest = normalized.some((referrer) => {
      const references = referrer.info.schema?.references;
      return Array.isArray(references) && references.some((reference) =>
        reference && typeof reference.subject === 'string' &&
        qualifySubjectWithContext(contextForSubject(referrer.subject), reference.subject) === strong.subject);
    });
    if (referencedInState || referencedInRequest) {
      const unqualifiedSubject = /^:[^:]*:(.*)$/u.exec(strong.subject)?.[1] ?? strong.subject;
      throw new SchemaRegistryError(422, 42206,
        `One or more references exist to the schema ${unqualifiedSubject}.`);
    }
  }
}
