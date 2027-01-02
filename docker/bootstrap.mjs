// One administrative run, then it exits: install storage, publish the definition, give the runtime
// role least privilege, and set who may do what. Safe to run again.
import { existsSync, readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Access, businessGrants, resource, setGrants } from '@mdn-foundry/engine/packages/runtime/access.js';
import { Automation } from '@mdn-foundry/engine/packages/runtime/automation.js';
import { connectionSecretResource } from '@mdn-foundry/engine/packages/runtime/data-connections.js';
import { loadInstallation } from '@mdn-foundry/engine/packages/runtime/installation.js';
import { openInstallation } from '@mdn-foundry/engine/packages/runtime/open-installation.js';
import { Organizations } from '@mdn-foundry/engine/packages/runtime/organizations.js';
import { objectPolicySchema } from '@mdn-foundry/engine/packages/runtime/security.js';
import { manageInstallation } from '@mdn-foundry/engine/scripts/manage-installation.js';
import { bootstrapDeclaredEditPolicies } from './edit-policy-service.mjs';
import { ensureInventory } from './inventory.mjs';

// The image ships only this bootstrap and the six sealed package files. The unified
// installer imports the same policy compiler without starting a database bootstrap.
const profileNames = new Map([
  ['market-intelligence-agent', 'MarketIntelligenceAgent'],
  ['research-agent', 'ResearchAgent'],
  ['independent-evaluator', 'IndependentEvaluatorAgent'],
  ['portfolio-risk-agent', 'PortfolioRiskAgent'],
  ['strategy-deployment-agent', 'StrategyDeploymentAgent'],
  ['trading-operations-agent', 'TradingOperationsAgent'],
]);

// New sources are private by default. Governance, receipts, decisions and portfolio
// mirrors require a separately designed importer even if listed in ingestSources.
const delegableSources = new Set(['UnderlyingSource', 'InstrumentSource', 'MarketSource', 'MarketRegimeSource']);

export function validateIngestSources(model, name, role) {
  const { submits = [], ingestSources = [] } = role;
  const operator = name === 'operator' && role.organizationRole === 'admin' && role.actions === 'all';
  if (!Array.isArray(submits)) throw new Error(`${name}: submits must be an array`);
  if (!Array.isArray(ingestSources)) throw new Error(`${name}: ingestSources must be an array`);
  for (const source of ingestSources) {
    if (typeof source !== 'string' || !model.sources.has(source)) {
      throw new Error(`${name}: ingestSources names an unknown source: ${source}`);
    }
    if (!operator && !delegableSources.has(source)) {
      throw new Error(`${name}: ingestSources forbids governance source ${source}`);
    }
  }
  // Old sealed releases carry agent submits arrays. Never expand those into
  // grants, including while bootstrapping an unmodified upgrade baseline.
  return operator ? submits : [];
}

export function mondayV3BusinessGrants(model, roles, name, subject, organizationId) {
  const role = roles.principals[name];
  const submitDomains = validateIngestSources(model, name, role);
  const all = role.actions === 'all';
  if (all && name !== 'operator') throw new Error(`${name}: only operator may have all actions`);
  const actions = new Set(all ? model.actions.keys() : role.actions ?? []);
  const groups = new Map(model.document.objectTypes.map(type => [type.apiName, type.groups ?? []]));
  const domains = new Set([...groups.values()].flat());
  for (const domain of [...role.reads ?? [], ...role.submits ?? []]) {
    if (!domains.has(domain)) throw new Error(`${name} names an unknown Domain: ${domain}`);
  }

  const functions = new Set();
  for (const actionName of actions) {
    const action = model.actions.get(actionName);
    if (!action) throw new Error(`${name} names an unknown action: ${actionName}`);
    if (action.function) functions.add(action.function);
    for (const condition of action.submissionCriteria) functions.add(condition.function);
    if (action.rules?.some(rule => rule.op === 'applyScenario'
        || (rule.op === 'reviewScenario' && rule.review.kind !== 'submit'))) {
      for (const policy of model.document.decisionPolicies) {
        functions.add(policy.matchFunction);
        functions.add(policy.evaluateOutcomeFunction);
      }
    }
  }
  const profile = model.document.agentProfiles.find(p => p.apiName === profileNames.get(name));
  for (const fn of profile?.functions ?? []) {
    const definition = model.functions.get(fn);
    if (!definition || definition.edits || definition.typeClasses?.some(t => t.name === 'submission-guard')) {
      throw new Error(`${name} names an invalid query function: ${fn}`);
    }
    functions.add(fn);
  }
  if (functions.has('QueryResearchKnowledgeNetwork')) functions.add('embedTextLocal');

  const ontology = model.document.id;
  const grants = businessGrants(model).filter(grant => {
    const key = grant.resource.split('/').at(-1);
    if (grant.permission === 'view_objects') return !role.reads || groups.get(key)?.some(g => role.reads.includes(g));
    if (grant.permission === 'apply_action') return actions.has(key);
    if (grant.permission === 'execute_function') {
      const restricted = roles.restrictedFunctions?.[key];
      return (all || functions.has(key)) && (!restricted || restricted.includes(name));
    }
    return true;
  });
  for (const source of model.sources.values()) {
    if (role.ingestSources?.includes(source.apiName) || submitDomains.some(g => groups.get(source.objectType)?.includes(g))) {
      grants.push({ resource: resource(ontology, 'datasource', source.apiName), permission: 'ingest_source' });
    }
  }
  // An explicit stream grant does not convey the sealed inventory reader.
  if (submitDomains.length) {
    for (const owner of [subject, `org:${organizationId}`]) {
      grants.push({ resource: connectionSecretResource(ontology, owner, 'postgres_readonly', 'inventory-reader'), permission: 'ingest_source' });
    }
  }
  return grants;
}

export function automationRule(rule, workflow) {
  return {
    name: rule.name, workflow, query: rule.query, enabled: rule.enabled,
    ...(rule.onModified ? { onModified: rule.onModified } : {}),
    ...(rule.onRemoved !== undefined ? { onRemoved: rule.onRemoved } : {}),
  };
}

async function bootstrap() {
  const { OAUTH_ISSUER: issuer, MONDAY_TENANT: tenant } = process.env;
  // MondayV3 packages its own least-privilege roles.json alongside manifest.json.
  const roles = JSON.parse(readFileSync('/app/solution/roles.json', 'utf8'));
  const ownerOf = name => digest([issuer, tenant, name]);

  // Provision or upgrade the discovery inventory store and roles idempotently before serving.
  await ensureInventory();

  const installation = await loadInstallation(process.env.EIGOS_SOLUTION_MANIFEST);
  const { db, metadata } = openInstallation(installation);
  const { model } = installation;
  const s = db.schema;

  const tables = await db.query('SELECT to_regclass($1) AS ontology', [`${s}.ontology`]);
  const active = tables.rows[0].ontology
    ? (await db.query(`SELECT r.definition_digest, r.runtime_id, r.bindings FROM ${s}.ontology o JOIN ${s}.releases r ON r.digest=o.release WHERE o.id=$1`, [model.document.id])).rows[0]
    : undefined;
  for (let attempt = 1; ; attempt += 1) {
    try {
      await manageInstallation(installation, [active ? 'upgrade' : 'initialize']);
      break;
    } catch (error) {
      if (error?.code !== '40P01' || attempt >= 5) throw error;
      await delay(250 * attempt);
    }
  }
  await manageInstallation(installation, ['enable-owner-isolation']);
  // A release identifies what is served. Starting again serves the same thing, so it publishes nothing.
  const same = active && active.definition_digest === model.digest && active.runtime_id === db.runtimeId
    && digest(active.bindings) === digest(installation.assemble(db).describe(model));
  if (!same) await manageInstallation(installation, ['publish']);
  // The ledger says which engine wrote it, so a backup can say so too.
  await db.query(`COMMENT ON SCHEMA ${s} IS 'engine ${JSON.parse(readFileSync('/app/engine.json', 'utf8')).sha256}'`);

  // The runtime may read and write the graph. It may not change definitions, grants, policies or receipts.
  const PROTECTED = ['ontology', 'releases', 'storage_identity', 'resource_grants', 'property_security', 'object_policies',
    'security_memberships', 'security_epoch', 'bundle_activation_receipts', 'schema_migrations',
    'applied_component_packages', 'applied_component_history'];
  await db.query(`
    GRANT USAGE ON SCHEMA ${s} TO monday_runtime;
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${s} TO monday_runtime;
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${s} TO monday_runtime;
    GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA ${s} TO monday_runtime;`);
  for (const table of PROTECTED) {
    const exists = (await db.query('SELECT to_regclass($1) AS found', [`${s}.${table}`])).rows[0].found;
    if (exists) await db.query(`REVOKE INSERT, UPDATE, DELETE ON ${s}.${table} FROM monday_runtime`);
  }

  for (const [type, markingsProperty] of Object.entries(roles.markedTypes)) {
    const policy = JSON.stringify(objectPolicySchema.parse({ markingsProperty }));
    await db.query(`INSERT INTO ${s}.object_policies(ontology,type,policy) VALUES($1,$2,$3::jsonb)
      ON CONFLICT (ontology,type) DO UPDATE SET policy=EXCLUDED.policy WHERE ${s}.object_policies.policy IS DISTINCT FROM EXCLUDED.policy`, [model.document.id, type, policy]);
  }

  const restrictedFunctions = new Map(
    Object.entries(roles.restrictedFunctions ?? {}).map(([fn, allowedPrincipals]) => {
      if (!model.functions.has(fn)) throw new Error(`restrictedFunctions names an unknown function: ${fn}`);
      if (!Array.isArray(allowedPrincipals) || allowedPrincipals.length === 0) {
        throw new Error(`restrictedFunctions[${fn}] must be a non-empty array of principal names`);
      }
      for (const pName of allowedPrincipals) {
        if (!roles.principals[pName]) throw new Error(`restrictedFunctions[${fn}] names an unknown principal: ${pName}`);
      }
      return [fn, new Set(allowedPrincipals)];
    }),
  );
  for (const [name, role] of Object.entries(roles.principals)) {
    await setGrants(db, ownerOf(name), mondayV3BusinessGrants(model, roles, name, ownerOf(name), roles.organization.id));
    // A modeler explores the workbench and drafts definitions. Activating one needs a second identity,
    // and a role started from this image accepts only the definition it was built with.
    if (role.modeler) await manageInstallation(installation, ['grant-modeler', ownerOf(name)]);
    await db.query(`DELETE FROM ${s}.security_memberships WHERE subject=$1 AND kind='marking' AND NOT name=ANY($2::text[])`, [ownerOf(name), role.markings]);
    for (const marking of role.markings)
      await db.query(`INSERT INTO ${s}.security_memberships(subject,kind,name) VALUES($1,'marking',$2) ON CONFLICT DO NOTHING`, [ownerOf(name), marking]);
  }
  // Sweep and revoke any stale or group-level execute_function grants on restrictedFunctions across all subjects.
  for (const [fnName, allowedSet] of restrictedFunctions.entries()) {
    const fnResource = resource(model.document.id, 'function', fnName);
    const allowedSubjects = [...allowedSet].map(pName => ownerOf(pName));
    await db.query(
      `DELETE FROM ${s}.resource_grants WHERE resource=$1 AND permission='execute_function' AND NOT (subject=ANY($2::text[]))`,
      [fnResource, allowedSubjects],
    );
  }

  const operator = await Access.load(db, { owner: ownerOf('operator'), scopes: ['ontology:read', 'ontology:write'] });
  const organizations = new Organizations(db);
  const exists = (await db.query(`SELECT 1 FROM ${s}.organizations WHERE id=$1`, [roles.organization.id])).rowCount;
  if (!exists) await db.withOwner(ownerOf('operator'), () => organizations.create(operator, roles.organization));
  for (const [name, role] of Object.entries(roles.principals)) if (name !== 'operator')
    await db.withOwner(ownerOf('operator'), () => organizations.setMember(operator, { organizationId: roles.organization.id, memberOwner: ownerOf(name), role: role.organizationRole }));

  // Provision declarative Automate workflows and rules idempotently when a Solution ships automate.json (V2 P3+).
  let automateCount = 0;
  if (existsSync('/app/solution/automate.json')) {
    const specs = JSON.parse(readFileSync('/app/solution/automate.json', 'utf8'));
    const capabilities = installation.assemble(db);
    const automation = new Automation(db, metadata, capabilities.actions);
    const published = await metadata.active();
    const opAccess = await Access.load(db, { owner: ownerOf('operator'), scopes: ['ontology:read', 'ontology:write'] });
    const existingWorkflows = new Map((await db.query(
      `SELECT id, name, body, revision FROM ${s}.workflows WHERE owner=$1 AND ontology=$2`,
      [ownerOf('operator'), model.document.id],
    )).rows.map(r => [r.name, r]));
    const existingRules = new Map((await db.query(
      `SELECT id, name, body, revision, enabled FROM ${s}.object_rules WHERE owner=$1 AND ontology=$2`,
      [ownerOf('operator'), model.document.id],
    )).rows.map(r => [r.name, r]));
    for (const spec of specs) {
      const wfRow = existingWorkflows.get(spec.workflow.name);
      let workflowId = wfRow?.id;
      const wfSame = wfRow && digest({ name: wfRow.body.name, description: wfRow.body.description ?? '', steps: wfRow.body.steps })
        === digest({ name: spec.workflow.name, description: spec.workflow.description ?? '', steps: spec.workflow.steps });
      if (!wfSame) {
        const saved = await db.withOwner(ownerOf('operator'), () => automation.workflow(opAccess, published, {
          ...(wfRow ? { id: wfRow.id, revision: Number(wfRow.revision) } : { revision: 0 }),
          ...spec.workflow,
        }));
        workflowId = saved.id;
      }
      const ruleRow = existingRules.get(spec.rule.name);
      const desiredRule = automationRule(spec.rule, workflowId);
      const ruleSame = ruleRow && ruleRow.enabled === desiredRule.enabled
        && digest(automationRule(ruleRow.body, ruleRow.body.workflow))
        === digest(desiredRule);
      if (!ruleSame) {
        await db.withOwner(ownerOf('operator'), () => automation.rule(opAccess, published, {
          ...(ruleRow ? { id: ruleRow.id, revision: Number(ruleRow.revision) } : { revision: 0 }),
          ...desiredRule,
        }));
      }
      automateCount += 1;
    }
  }

  let editPoliciesConfigured = 0;
  if (existsSync('/app/solution/operations.json')) {
    const ops = JSON.parse(readFileSync('/app/solution/operations.json', 'utf8'));
    if (Array.isArray(ops.editPolicies) && ops.editPolicies.length > 0) {
      const publisherOwner = process.env.FOUNDRY_PUBLISHER_SUBJECT ?? process.env.EIGOS_PUBLISHER_SUBJECT ?? 'deployment';
      const publisherAccess = await Access.load(db, { owner: publisherOwner, scopes: ['ontology:read', 'ontology:write'] });
      const publishedModel = await metadata.active();
      editPoliciesConfigured = await db.withOwner(publisherOwner, () => bootstrapDeclaredEditPolicies({
        db,
        access: publisherAccess,
        model: publishedModel,
        editPolicies: ops.editPolicies,
      }));
    }
  }

  console.log(JSON.stringify({ ontology: model.document.id, version: model.document.version, definition: model.digest, principals: Object.keys(roles.principals), automateRules: automateCount, editPolicies: editPoliciesConfigured }));
  await db.close();
}

// docker/run.mjs imports this module for the bootstrap role.
if (process.argv[1] === fileURLToPath(import.meta.url)
    || (process.argv[1] === fileURLToPath(new URL('./run.mjs', import.meta.url)) && process.argv[2] === 'bootstrap')) {
  await bootstrap();
}
