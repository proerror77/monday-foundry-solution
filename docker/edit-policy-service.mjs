// Wires field-level `propertyPolicies` and `sourcePriorities` on the `edit_policy` service
// to `@mdn-foundry/engine@0.20.2`'s native `setConflictPolicy(db, access, model, type, policy, options)`
// without modifying the byte-pinned vendor archive (`vendor/mdn-foundry/mdn-foundry-engine-0.20.2.tgz`).
import { Conflict, requireScope } from '@mdn-foundry/engine/packages/core/identity.js';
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

/**
 * Installs gateway-wide field-level `edit_policy` support across both the primary ontology
 * (`MondayV3`, including MCP tool schema registration) and dynamically installed Apollo
 * namespaces (`MondayV3Apollo`, etc.).
 */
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

/**
 * Validates and persists declarative `editPolicies` from `operations.json` during administrative
 * container bootstrap (`monday_admin`), matching `setConflictPolicy` schema & property checks.
 */
export async function bootstrapDeclaredEditPolicies({ db, model, editPolicies = [] }) {
  let configured = 0;
  for (const ep of editPolicies) {
    if (!ep?.type || !ep?.policy) continue;
    const objectDef = model.object(ep.type);
    const parsedPolicy = conflictPolicySchema.parse(ep.policy);
    const parsedPropertyPolicies = ep.propertyPolicies ? propertyPoliciesSchema.parse(ep.propertyPolicies) : {};
    const parsedSourcePriorities = ep.sourcePriorities ? sourcePrioritiesSchema.parse(ep.sourcePriorities) : {};
    for (const prop of [...Object.keys(parsedPropertyPolicies), ...Object.keys(parsedSourcePriorities)]) {
      if (!objectDef.properties[prop]) {
        throw new Conflict(`Unknown property "${prop}" on object type "${ep.type}"`);
      }
    }
    await db.query(
      `INSERT INTO ${db.schema}.edit_policies(ontology,type,policy,property_policies,source_priorities)
       VALUES($1,$2,$3,$4::jsonb,$5::jsonb)
       ON CONFLICT(ontology,type) DO UPDATE SET
         policy=EXCLUDED.policy,
         property_policies=EXCLUDED.property_policies,
         source_priorities=EXCLUDED.source_priorities
       WHERE (${db.schema}.edit_policies.policy, ${db.schema}.edit_policies.property_policies, ${db.schema}.edit_policies.source_priorities)
         IS DISTINCT FROM (EXCLUDED.policy, EXCLUDED.property_policies, EXCLUDED.source_priorities)`,
      [
        model.document.id,
        ep.type,
        parsedPolicy,
        JSON.stringify(parsedPropertyPolicies),
        JSON.stringify(parsedSourcePriorities),
      ],
    );
    configured += 1;
  }
  return configured;
}
