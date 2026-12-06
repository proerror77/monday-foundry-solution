// The code Monday V2 runs inside MDN Foundry: the catalogue's source projections and the action that makes
// every relation of one provider's discovered resources match what their keys say.
//
// Loaded by the engine from its exact bytes, so this file imports nothing.

const CATALOGUE_TYPES = [
  'CloudProvider', 'CloudAccount', 'CloudScope', 'CloudRegion', 'InfrastructureResource', 'ComputePool',
  'ComputeInstance', 'StorageResource', 'ResourceQuota', 'CredentialBinding', 'ProviderAdapterBinding', 'ResourceCapability',
];

/** The relations the resource catalogue holds: every key of a type it feeds, in Ontology order. */
export const RELATIONS = [
  { type: 'CloudAccount', key: 'providerRef', link: 'CloudProviderHasAccounts', name: 'provider', to: 'CloudProvider', many: false },
  { type: 'CloudScope', key: 'accountRef', link: 'CloudAccountContainsScopes', name: 'account', to: 'CloudAccount', many: false },
  { type: 'CloudScope', key: 'parentScopeRef', link: 'CloudScopeContainsScopes', name: 'parentScope', to: 'CloudScope', many: false },
  { type: 'CloudRegion', key: 'providerRef', link: 'CloudRegionProvider', name: 'provider', to: 'CloudProvider', many: false },
  { type: 'InfrastructureResource', key: 'providerRef', link: 'InfrastructureResourceProvider', name: 'provider', to: 'CloudProvider', many: false },
  { type: 'InfrastructureResource', key: 'scopeRef', link: 'CloudScopeOwnsResources', name: 'scope', to: 'CloudScope', many: false },
  { type: 'InfrastructureResource', key: 'regionRef', link: 'InfrastructureResourceLocatedIn', name: 'region', to: 'CloudRegion', many: false },
  { type: 'InfrastructureResource', key: 'capabilityRefs', link: 'InfrastructureResourceExposesCapabilities', name: 'capabilities', to: 'ResourceCapability', many: true },
  { type: 'ComputePool', key: 'scopeRef', link: 'ComputePoolScope', name: 'scope', to: 'CloudScope', many: false },
  { type: 'ComputePool', key: 'capabilityRefs', link: 'ComputePoolCapabilities', name: 'capabilities', to: 'ResourceCapability', many: true },
  { type: 'StorageResource', key: 'scopeRef', link: 'StorageResourceScope', name: 'scope', to: 'CloudScope', many: false },
  { type: 'StorageResource', key: 'regionRef', link: 'StorageResourceRegion', name: 'region', to: 'CloudRegion', many: false },
  { type: 'StorageResource', key: 'accessBindingRef', link: 'StorageResourceAccessBinding', name: 'accessBinding', to: 'CredentialBinding', many: false },
  { type: 'ResourceCapability', key: 'providerAdapterRef', link: 'ResourceCapabilityImplementedBy', name: 'providerAdapter', to: 'ProviderAdapterBinding', many: false },
  { type: 'ProviderAdapterBinding', key: 'providerRef', link: 'ProviderAdapterBindingProvider', name: 'provider', to: 'CloudProvider', many: false },
  { type: 'ProviderAdapterBinding', key: 'credentialBindingRefs', link: 'ProviderAdapterBindingAuthorizedBy', name: 'credentialBindings', to: 'CredentialBinding', many: true },
  { type: 'CredentialBinding', key: 'providerScopeRef', link: 'CredentialBindingProviderScope', name: 'providerScope', to: 'CloudScope', many: false },
  { type: 'ResourceQuota', key: 'scopeRef', link: 'ResourceQuotaScope', name: 'scope', to: 'CloudScope', many: false },
];

/**
 * The link changes needed so one object's relation matches its key property, linking only targets that exist.
 * Unlinks stale edges first so single-cardinality replacements never collide, and creates no duplicates.
 */
export function plan(object, relation, current, targets) {
  const raw = object?.properties?.[relation.key];
  const declared = relation.many
    ? (Array.isArray(raw) ? raw : [])
    : (typeof raw === 'string' && raw ? [raw] : []);
  const wanted = new Set();
  for (const id of declared) if (typeof id === 'string' && id && targets.has(id)) wanted.add(id);
  const existing = new Set(current);
  const unlink = [];
  for (const id of existing) if (!wanted.has(id)) unlink.push({ type: relation.link, from: object.ref, to: { type: relation.to, id } });
  const link = [];
  for (const id of wanted) if (!existing.has(id)) link.push({ type: relation.link, from: object.ref, to: { type: relation.to, id } });
  return { unlink, link };
}

async function allOf(graph, type) {
  const items = [];
  for (let cursor; ;) {
    const page = await graph.query({ type, limit: 100, cursor });
    items.push(...page.items);
    if (!(cursor = page.cursor)) return items;
  }
}

async function ReadResourceCatalogue() {
  throw new Error('The resource catalogue is fed through Data Connections and Pipelines; nothing pulls it directly');
}

async function RelateProviderResources({ provider }, context) {
  if (!provider || provider.type !== 'CloudProvider' || typeof provider.id !== 'string' || !provider.id) {
    throw new Error('RelateProviderResources requires a CloudProvider reference');
  }
  return context.edit(provider, async graph => {
    await graph.read(provider);
    const types = [...new Set(RELATIONS.flatMap(r => [r.type, r.to]))];
    const byType = new Map();
    const idsByType = new Map();
    for (const type of types) {
      const items = await allOf(graph, type);
      items.sort((a, b) => a.ref.id.localeCompare(b.ref.id));
      byType.set(type, items);
      idsByType.set(type, new Set(items.map(item => item.ref.id)));
    }
    const prefix = `${provider.id}:`;
    const unlinks = [];
    const links = [];
    for (const relation of RELATIONS) {
      const targets = idsByType.get(relation.to) ?? new Set();
      for (const object of byType.get(relation.type) ?? []) {
        if (!object.ref.id.startsWith(prefix)) continue;
        const current = (await graph.follow(object.ref, relation.name)).map(target => target.ref.id);
        const changes = plan(object, relation, current, targets);
        unlinks.push(...changes.unlink);
        links.push(...changes.link);
      }
    }
    for (const edge of unlinks) await graph.unlink(edge);
    for (let i = 0; i < links.length; i += 500) await graph.linkBatch(links.slice(i, i + 500));
  });
}

const catalogueProjection = {
  async assertCurrent() {},
  async apply() {
    throw new Error('The resource catalogue is fed through Data Connections and Pipelines');
  },
};

export function register() {
  return {
    handlers: new Map([
      ['ReadResourceCatalogue', ReadResourceCatalogue],
      ['RelateProviderResources', RelateProviderResources],
    ]),
    sources: new Map(CATALOGUE_TYPES.map(type => [`${type}Catalogue`, catalogueProjection])),
  };
}
