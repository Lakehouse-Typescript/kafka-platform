import type { AssociationLifecycle, RegistryAssociation, RegistryState } from '../domain/types.js';

interface AssociationListingOptions {
  resourceType?: string;
  associationTypes?: readonly string[];
  lifecycles?: readonly ('NONE' | AssociationLifecycle)[];
}

export function matchingSchemaAssociations(state: Readonly<RegistryState>, subject: string,
  options: AssociationListingOptions): RegistryAssociation[] | undefined | null {
  const lifecycles = options.lifecycles ?? [];
  const filterByAssociation = (options.associationTypes?.length ?? 0) > 0 ||
    options.resourceType !== undefined || lifecycles.length > 0;
  if (!filterByAssociation) {return undefined;}
  const matching = state.associations.filter((association) =>
    association.subject === subject &&
    (options.resourceType === undefined || association.resourceType === options.resourceType) &&
    (!options.associationTypes?.length || options.associationTypes.includes(association.associationType)));
  if (matching.length === 0) {return lifecycles.includes('NONE') ? undefined : null;}
  const requested = new Set(lifecycles.filter((lifecycle): lifecycle is AssociationLifecycle =>
    lifecycle === 'STRONG' || lifecycle === 'WEAK'));
  if (requested.size === 0) {return lifecycles.length > 0 ? null : matching;}
  const selected = matching.filter((association) => requested.has(association.lifecycle));
  return selected.length ? selected : null;
}
