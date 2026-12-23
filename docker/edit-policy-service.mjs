// Registers field-level `propertyPolicies` and `sourcePriorities` parameters on the gateway
// `edit_policy` service and delegates persistence exclusively to `@mdn-foundry/engine`'s `setConflictPolicy`.
import { requireScope } from '@mdn-foundry/engine/packages/core/identity.js';
import { Access } from '@mdn-foundry/engine/packages/runtime/access.js';
import {
  conflictPolicySchema,
  propertyPoliciesSchema,
  setConflictPolicy,
  sourcePrioritiesSchema,
} from '@mdn-foundry/engine/packages/runtime/edit-history.js';
import { OntologyServiceCache } from '@mdn-foundry/engine/packages/runtime/services.js';
import { z } from 'zod';

const fieldLevelEditPolicySchema = z.strictObject({
  type: z.string(),
  policy: conflictPolicySchema,
  propertyPolicies: propertyPoliciesSchema.optional(),
  sourcePriorities: sourcePrioritiesSchema.optional(),
});

const upgradedServiceMaps = new WeakSet();

function buildEditPolicyOptions(parsed) {
  const hasOptions = parsed.propertyPolicies !== undefined || parsed.sourcePriorities !== undefined;
  if (!hasOptions) return undefined;
  return {
    ...(parsed.propertyPolicies !== undefined ? { propertyPolicies: parsed.propertyPolicies } : {}),
    ...(parsed.sourcePriorities !== undefined ? { sourcePriorities: parsed.sourcePriorities } : {}),
  };
}

export function upgradeEditPolicyServiceMap(services, { db, metadata, ontologyId }) {
  if (!services || upgradedServiceMaps.has(services)) return services;
  const existing = services.get('edit_policy');
  if (!existing || !db || !metadata) return services;

  const extraShape = {
    propertyPolicies: propertyPoliciesSchema.optional(),
    sourcePriorities: sourcePrioritiesSchema.optional(),
  };
  const schema = existing.schema.extend(extraShape);
  const mcpInputSchema = existing.mcpInputSchema.extend(extraShape);

  const invoke = async (principal, raw, organizationId) => {
    requireScope(principal, 'ontology:write');
    let access = await Access.load(db, principal);
    if (organizationId !== undefined) {
      access = access.forOrganization(organizationId);
      access.requireWriteScope(access.principal.owner);
    }
    const parsed = schema.parse(raw);
    const model = await metadata.active(ontologyId);
    return setConflictPolicy(db, access, model, parsed.type, parsed.policy, buildEditPolicyOptions(parsed));
  };

  services.set('edit_policy', {
    ...existing,
    schema,
    mcpInputSchema,
    invoke,
  });
  upgradedServiceMaps.add(services);
  return services;
}

export function attachFieldLevelEditPolicySupport(capabilities, db) {
  const prevRegisterServices = capabilities.registerServices;
  capabilities.registerServices = (register, runtimeDb, metadata, actions) => {
    prevRegisterServices?.(register, runtimeDb, metadata, actions);
    OntologyServiceCache.prototype.__mondayEditPolicyCtx = { db: runtimeDb, metadata };
    register(
      'edit_policy',
      'Configure source and user edit conflict resolution.',
      fieldLevelEditPolicySchema,
      true,
      async (access, input) => setConflictPolicy(
        runtimeDb,
        access,
        await metadata.active(),
        input.type,
        input.policy,
        buildEditPolicyOptions(input),
      ),
    );
  };

  const origGet = OntologyServiceCache.prototype.get;
  if (!origGet.__mondayFieldLevelEditPolicyInstalled) {
    const wrappedGet = function getWithFieldLevelEditPolicy(targetOntologyId) {
      const targetId = targetOntologyId || this.defaultOntologyId;
      const map = origGet.call(this, targetOntologyId);
      const ctx = this.__mondayEditPolicyCtx;
      if (ctx) {
        upgradeEditPolicyServiceMap(map, {
          db: ctx.db,
          metadata: ctx.metadata,
          ontologyId: targetId,
        });
      }
      return map;
    };
    wrappedGet.__mondayFieldLevelEditPolicyInstalled = true;
    OntologyServiceCache.prototype.get = wrappedGet;
  }

  return (host) => {
    if (!OntologyServiceCache.prototype.__mondayEditPolicyCtx) {
      OntologyServiceCache.prototype.__mondayEditPolicyCtx = { db, metadata: host.metadata };
    }
    return host;
  };
}

export async function bootstrapDeclaredEditPolicies({ db, access, model, editPolicies = [] }) {
  let configured = 0;
  for (const ep of editPolicies) {
    if (!ep?.type || !ep?.policy) continue;
    await setConflictPolicy(db, access, model, ep.type, ep.policy, buildEditPolicyOptions(ep));
    configured += 1;
  }
  return configured;
}
