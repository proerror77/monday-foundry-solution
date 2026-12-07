// Rows of the resource catalogue: one object each, keyed as the Ontology keys it. Empty values are left out, so a value
// that was not read is absent rather than zero or blank.
import { ADAPTERS, CAPABILITIES, checkAdapterVersion, PROVIDERS } from '../resources/catalogue.mjs';

const present = value => value !== undefined && value !== null && value !== '' && !(Array.isArray(value) && value.length === 0);

/** One catalogue row. The key is also the object's identity property, named as the type names it. */
export const row = (kind, id, key, properties) => ({
  kind, key, properties: Object.fromEntries(Object.entries({ [id]: key, ...properties }).filter(([, value]) => present(value))),
});

/** The last segment of a resource URL or path. */
export const tail = value => String(value ?? '').split('/').filter(Boolean).at(-1);

/** Labels as key=value, in order. */
export const labelsOf = labels => Object.entries(labels ?? {}).map(([k, v]) => `${k}=${v}`).sort();

/** Rows on the same object are merged; a later value fills in, it does not erase. */
export function merged(rows) {
  const byKey = new Map();
  for (const item of rows) {
    const id = `${item.kind} ${item.key}`;
    const known = byKey.get(id);
    byKey.set(id, known ? { ...known, properties: { ...known.properties, ...item.properties } } : item);
  }
  return [...byKey.values()];
}

/**
 * The provider, its adapter at the version found, and the contract of each operation. An operation is available only
 * when something runs it today, at a compatible CLI version (same major / pre-1.0 minor as `verifiedWith`), and
 * everything it read was understood. Compatible patch/minor drift records both detectedVersion and verifiedWith.
 */
export function contractRows(provider, { version, at, understood, allowed, credentialBindingRefs = [], grantedPermissions, computeValidated = true }) {
  const { name, providerKind, supportedResourceKinds } = PROVIDERS[provider];
  const adapter = ADAPTERS[provider];
  const versionCheck = checkAdapterVersion(provider, version);
  const adapterId = `${provider}:${adapter.name}/${version ?? 'unknown'}`;
  const adapterTitle = versionCheck.compatible && !versionCheck.exactMatch
    ? `${adapter.title} ${versionCheck.detectedVersion} (verifiedWith ${adapter.verifiedWith})`
    : `${adapter.title} ${version ?? '(version unknown)'}`;
  const availabilityOf = c => {
    if (!c.executor) return 'unavailable';
    if (c.executor === 'colab-compute') {
      if (!computeValidated) return 'unavailable';
      if (Array.isArray(grantedPermissions) && c.requiredPermissions.some(p => !grantedPermissions.includes(p))) return 'unavailable';
    }
    return versionCheck.compatible && understood ? 'available' : 'unknown';
  };
  return [
    row('CloudProvider', 'providerId', provider, { name, providerKind, supportedResourceKinds }),
    row('ProviderAdapterBinding', 'adapterId', adapterId, {
      title: adapterTitle, providerRef: provider, runnerRef: adapter.runner, adapterVersion: version ?? 'unknown',
      executionMethod: 'cli', allowedOperations: allowed.map(command => [adapter.program, ...command].join(' ')),
      credentialBindingRefs,
    }),
    ...CAPABILITIES.filter(c => c.provider === provider).map(c => {
      const availabilityState = availabilityOf(c);
      return row('ResourceCapability', 'capabilityId', `${provider}:${c.operation}`, {
        title: c.title, semanticOperation: c.operation, version: c.version, providerAdapterRef: adapterId, resourceSelector: c.resourceSelector,
        inputSchema: JSON.stringify(c.input), outputSchema: JSON.stringify(c.output), executionMode: c.executionMode,
        requiredPermissions: c.requiredPermissions, safetyClass: c.safetyClass, idempotency: c.idempotency, resultVerification: c.resultVerification,
        availabilityState,
        lastProbedAt: c.executor && availabilityState !== 'unavailable' ? at : undefined,
      });
    }),
  ];
}

/** How the workstation reaches a scope: a reference to where the credential is kept, never the credential. */
export const credentialRow = (provider, scope, permittedOperationSet) => {
  const { credential } = ADAPTERS[provider];
  return row('CredentialBinding', 'bindingId', `${scope}:${credential.name}`, {
    title: credential.title, principalRef: 'operator', providerScopeRef: scope, secretRef: credential.secretRef, permittedOperationSet,
    rotationState: 'current',
  });
};
