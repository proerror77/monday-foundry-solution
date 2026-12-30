// Unit and packaging tests for MondayV3 MDN-Apollo v0.7.0 packager, Site Rollout Adapter,
// and unified MDN Foundry SolutionPackage installer (`scripts/install-monday-v3.mjs`).
import assert from 'node:assert/strict';
import { holdTestSlot } from '../../scripts/test-slot.mjs';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { registerComputeEndpointSchema } from '@mdn-foundry/engine/packages/runtime/compute-registry.js';
import { resolveSolutionForCustomer } from '@mdn-foundry/engine/packages/runtime/solution-packages.js';
import { ISSUER, TENANT } from '../../scripts/environment.mjs';
import {
  buildApolloV3ContractManifest,
  buildMondayV3Overlay,
  buildMondayV3RoleReconciliationSql,
  buildMondayV3SolutionPackage,
  computeMondayV3RoleGrants,
  computeRestrictedFunctionsDigest,
  DEFAULT_V3_ONTOLOGY,
  DEFAULT_V3_SOLUTION_ID,
  installMondayV3,
  loadBuiltMondayV3Package,
  packApolloV3Release,
  parseV3InstallArgs,
  quarantineFailedFreshRestrictedInstall,
  REQUIRED_V3_PACKAGE_FILES,
  RestrictedFunctionsGovernanceError,
  rollbackActivatedMondayV3Upgrade,
  runApolloAdapter,
} from '../../scripts/install-monday-v3.mjs';
import { V3_AUTOMATE_RULES } from '../automate/rules.mjs';

holdTestSlot();
const SHA_SOURCE = 'a'.repeat(40);

function createMockFoundryClient({ loaded, strictLegacyEditPolicy = false }) {
  const orgs = [];
  const deletedOrgs = new Set();
  const installations = new Map();
  const jobs = [];
  const workflows = new Map();
  const workflowRevisions = [];
  const workflowPublications = [];
  const workflowGraphReceipts = [];
  const workflowRuns = [];
  const rules = new Map();
  const savedSets = new Map();
  const objectViews = new Map();
  const semanticIndexes = new Map();
  const computeEndpoints = new Map();
  const healthChecks = new Map();
  const editPolicies = new Map();
  const preparedUpgrades = new Map();
  const bundleEvaluations = new Map();
  const activationReceipts = new Map();
  const docByRelease = new Map();
  const activeReleaseByOntology = new Map();
  let lastRuleOrgScope = null;
  let idSeq = 1;
  let activeOntologyDoc = loaded.ontologyPackage.document;

  const make = (orgScope = 'monday', ontScope = DEFAULT_V3_ONTOLOGY) => ({
    base: 'http://127.0.0.1:3313',
    organization: orgScope,
    ontology: ontScope,
    withOrganization: (nextOrg) => make(nextOrg, ontScope),
    withOntology: (nextOnt) => make(orgScope, nextOnt),
    async service(name, input = {}) {
      if (orgScope && deletedOrgs.has(orgScope)) {
        const err = new Error(`403 Principal is not an active member of organization ${orgScope}`);
        err.status = 403;
        throw err;
      }
      switch (name) {
        case 'list_organizations':
          return { items: orgs };
        case 'create_organization':
          deletedOrgs.delete(input.id);
          orgs.push({ id: input.id, displayName: input.displayName, status: 'active' });
          return orgs.at(-1);
        case 'list_solution_installations':
          return {
            items: [...installations.values()].filter(
              (item) => (!input.customerId || item.customerId === input.customerId)
                && (!input.solutionId || item.solutionId === input.solutionId),
            ),
          };
        case 'get_solution_installation':
          return installations.get(input.installationId);
        case 'install_solution_package': {
          const resolved = resolveSolutionForCustomer(input.package, input.overlay);
          const id = `inst-${idSeq++}`;
          const jobId = `job-attempt-${id}`;
          const rec = {
            id,
            customerId: input.overlay.customerId,
            solutionId: input.package.solutionId,
            ontology: resolved.resolvedDocument.id,
            owner: input.overlay.organizationId ? `org:${input.overlay.organizationId}` : 'personal',
            state: 'installed',
            packageDigest: input.package.packageDigest,
            solutionConfigDigest: resolved.solutionConfigDigest,
            ontologyRelease: `rel-${id}`,
            bundleDigest: `bnd-${id}`,
          };
          installations.set(id, rec);
          jobs.push({
            id: jobId,
            attempt: jobId,
            installationId: id,
            targetOntology: rec.ontology,
            customerId: rec.customerId,
            solutionId: rec.solutionId,
            solutionConfigDigest: rec.solutionConfigDigest,
            state: 'installed',
            updatedAt: '2026-12-26T20:00:00.000Z',
          });
          activationReceipts.set(rec.ontologyRelease, {
            release: rec.ontologyRelease,
            bundleDigest: rec.bundleDigest,
            activatedAt: '2026-12-26T20:00:00.000Z',
          });
          activeOntologyDoc = resolved.resolvedDocument;
          activeReleaseByOntology.set(rec.ontology, rec.ontologyRelease);
          docByRelease.set(rec.ontologyRelease, structuredClone(resolved.resolvedDocument));
          return rec;
        }
        case 'prepare_solution_upgrade': {
          const resolved = resolveSolutionForCustomer(input.package, input.overlay);
          const id = `upg-${idSeq++}`;
          const prepared = {
            installation: {
              id,
              customerId: input.overlay.customerId,
              solutionId: input.package.solutionId,
              owner: input.overlay.organizationId ? `org:${input.overlay.organizationId}` : 'personal',
              state: 'upgrade_prepared',
              ontology: resolved.resolvedDocument.id,
              packageDigest: input.package.packageDigest,
              solutionConfigDigest: resolved.solutionConfigDigest,
              ontologyRelease: `rel-${id}`,
              bundleDigest: `bnd-${id}`,
            },
            preparedRelease: `rel-${id}`,
            bundleDigest: `bnd-${id}`,
            resolvedDocument: resolved.resolvedDocument,
          };
          preparedUpgrades.set(id, prepared);
          docByRelease.set(prepared.preparedRelease, structuredClone(resolved.resolvedDocument));
          return {
            installation: prepared.installation,
            preparedRelease: prepared.preparedRelease,
            bundleDigest: prepared.bundleDigest,
          };
        }
        case 'record_bundle_evaluation': {
          const list = bundleEvaluations.get(input.bundleDigest) ?? [];
          list.push(input);
          bundleEvaluations.set(input.bundleDigest, list);
          return { bundleDigest: input.bundleDigest, policy: input.policy, passed: Boolean(input.passed) };
        }
        case 'evaluate_bundle_gate': {
          const evals = bundleEvaluations.get(input.bundleDigest) ?? [];
          return { bundleDigest: input.bundleDigest, passed: evals.length > 0 && evals.every((e) => e.passed) };
        }
        case 'activate_solution_upgrade': {
          const prepared = preparedUpgrades.get(input.installationId);
          if (!prepared) throw new Error(`Prepared upgrade ${input.installationId} not found`);
          let baseInstallationId = null;
          for (const rec of installations.values()) {
            if (rec.ontology === prepared.installation.ontology && rec.state === 'installed') {
              rec.state = 'superseded';
              baseInstallationId = rec.id;
            }
          }
          const activated = {
            ...prepared.installation,
            state: 'installed',
            details: {
              ...(prepared.installation.details ?? {}),
              ...(baseInstallationId ? { baseInstallationId } : {}),
            },
          };
          installations.set(activated.id, activated);
          activationReceipts.set(activated.ontologyRelease, {
            release: activated.ontologyRelease,
            bundleDigest: activated.bundleDigest,
            activatedAt: '2026-12-26T20:05:00.000Z',
          });
          activeOntologyDoc = prepared.resolvedDocument;
          activeReleaseByOntology.set(activated.ontology, activated.ontologyRelease);
          docByRelease.set(activated.ontologyRelease, structuredClone(prepared.resolvedDocument));
          return {
            installation: activated,
            ontologyRelease: activated.ontologyRelease,
          };
        }
        case 'rollback_solution_upgrade_to_baseline': {
          const targetOntology = input.targetOntologyId ?? ontScope;
          const observedActiveRelease = activeReleaseByOntology.get(targetOntology) ?? null;
          const failedRec = installations.get(input.activatedInstallationId);
          const otherInstalled = [...installations.values()].some(
            (r) => r.ontology === targetOntology && r.state === 'installed' && r.id !== input.activatedInstallationId,
          );
          if (
            !observedActiveRelease
            || observedActiveRelease !== input.activatedRelease
            || otherInstalled
            || !failedRec
            || failedRec.state !== 'installed'
            || failedRec.ontologyRelease !== input.activatedRelease
          ) {
            return {
              casMatched: false,
              refusedReason: 'superseded_by_concurrent_release',
              writesExecuted: 0,
              observedActiveRelease,
            };
          }
          const baseRec = installations.get(input.baselineInstallationId);
          if (!baseRec || baseRec.state !== 'superseded' || baseRec.ontologyRelease !== input.baselineRelease) {
            return {
              casMatched: false,
              refusedReason: 'baseline_ownership_mismatch',
              writesExecuted: 0,
              observedActiveRelease,
            };
          }
          const matchingJob = jobs.find(
            (j) => j.targetOntology === targetOntology
              && j.installationId === input.activatedInstallationId
              && (j.attempt === input.failedJobId || j.id === input.failedJobId),
          );
          if (failedRec.bundleDigest !== input.failedJobId && !matchingJob) {
            return {
              casMatched: false,
              refusedReason: 'job_ownership_mismatch',
              writesExecuted: 0,
              observedActiveRelease,
            };
          }
          failedRec.state = 'upgrade_prepared';
          failedRec.details = structuredClone(input.preparedOriginalDetails ?? {});
          baseRec.state = 'installed';
          // Preserve immutable bundle_activation_receipts audit trail.
          if (matchingJob) matchingJob.state = 'failed';
          activeReleaseByOntology.set(targetOntology, input.baselineRelease);
          const baseDoc = docByRelease.get(input.baselineRelease);
          if (baseDoc) activeOntologyDoc = structuredClone(baseDoc);
          return {
            casMatched: true,
            writesExecuted: 3,
            installation: baseRec,
            ontologyRelease: baseRec.ontologyRelease,
          };
        }
        case 'quarantine_failed_fresh_install': {
          const targetOntology = input.ontology;
          const observedActiveRelease = activeReleaseByOntology.get(targetOntology) ?? null;
          const failedRec = installations.get(input.installationId);
          const otherInstalled = [...installations.values()].some(
            (r) => r.ontology === targetOntology && r.state === 'installed' && r.id !== input.installationId,
          );
          if (
            !observedActiveRelease
            || observedActiveRelease !== input.failedReleaseDigest
            || otherInstalled
            || !failedRec
            || failedRec.state !== 'installed'
            || failedRec.ontologyRelease !== input.failedReleaseDigest
          ) {
            return {
              casMatched: false,
              refusedReason: 'superseded_by_concurrent_release',
              writesExecuted: 0,
              observedActiveRelease,
            };
          }
          const targetJob = jobs.find(
            (j) => j.targetOntology === targetOntology
              && j.installationId === input.installationId
              && (j.attempt === input.failedJobId || j.id === input.failedJobId),
          );
          if (!targetJob) {
            return {
              casMatched: false,
              refusedReason: 'job_ownership_mismatch',
              writesExecuted: 0,
              observedActiveRelease,
            };
          }
          failedRec.state = 'superseded';
          targetJob.state = 'failed';
          // Preserve immutable bundle_activation_receipts, workflows, workflow_revisions,
          // workflow_publications, workflow_graph_receipts, workflow_runs, and pre-existing rules!
          activeReleaseByOntology.delete(targetOntology);
          activeOntologyDoc = null;

          const aa = input.attemptArtifacts ?? {};
          const ruleIdsToDisable = new Set(aa.ruleIdsToDisable ?? []);
          const disabledAttemptRuleIds = [];
          for (const rule of rules.values()) {
            if (rule.ontology === targetOntology && ruleIdsToDisable.has(rule.id) && rule.enabled === true) {
              rule.enabled = false;
              rule.revision = (rule.revision ?? 1) + 1;
              disabledAttemptRuleIds.push(rule.id);
            }
          }
          const createdSetIds = new Set(aa.createdObjectSetIds ?? []);
          for (const [k, sRow] of savedSets.entries()) {
            if (createdSetIds.has(sRow.id)) savedSets.delete(k);
          }
          const createdHealthIds = new Set(aa.createdDataHealthCheckIds ?? []);
          for (const hc of healthChecks.values()) {
            if (createdHealthIds.has(hc.id)) hc.enabled = false;
          }
          const createdEpIds = new Set(aa.createdComputeEndpointIds ?? []);
          for (const ep of computeEndpoints.values()) {
            if (createdEpIds.has(ep.id)) ep.status = 'disabled';
          }
          for (const [k, idx] of semanticIndexes.entries()) {
            if (idx.release === input.failedReleaseDigest) semanticIndexes.delete(k);
          }

          const deletedOrganizationIds = [];
          const preservedOrganizationIds = [];
          for (const delOrg of input.insertedOrganizations ?? []) {
            const orgOwner = `org:${delOrg}`;
            const hasRemainingInstalled = [...installations.values()].some(
              (r) => r.state === 'installed' && r.owner === orgOwner,
            );
            const hasWorkflowOrOpsRefs =
              [...workflows.values()].some((w) => w.owner === orgOwner)
              || workflowRevisions.some((r) => r.owner === orgOwner)
              || workflowPublications.some((p) => p.owner === orgOwner)
              || workflowGraphReceipts.some((g) => g.owner === orgOwner)
              || workflowRuns.some((r) => r.owner === orgOwner)
              || [...rules.values()].some((r) => r.owner === orgOwner)
              || [...healthChecks.values()].some((h) => h.owner === orgOwner)
              || [...computeEndpoints.values()].some((c) => c.owner === orgOwner)
              || [...objectViews.values()].some((v) => v.owner === orgOwner);
            if (!hasRemainingInstalled && !hasWorkflowOrOpsRefs) {
              const idx = orgs.findIndex((o) => o.id === delOrg);
              if (idx >= 0) orgs.splice(idx, 1);
              deletedOrgs.add(delOrg);
              deletedOrganizationIds.push(delOrg);
            } else {
              preservedOrganizationIds.push(delOrg);
            }
          }

          const preservedAuditTables = ['releases', 'solution_installations', 'solution_install_jobs'];
          if (activationReceipts.has(input.failedReleaseDigest)) preservedAuditTables.push('bundle_activation_receipts');
          if ([...workflows.values()].some((w) => w.ontology === targetOntology)) preservedAuditTables.push('workflows');
          if (workflowRevisions.some((r) => r.ontology === targetOntology)) preservedAuditTables.push('workflow_revisions');
          if (workflowPublications.some((p) => p.ontology === targetOntology)) preservedAuditTables.push('workflow_publications');
          if (workflowGraphReceipts.some((g) => g.ontology === targetOntology)) preservedAuditTables.push('workflow_graph_receipts');
          if (workflowRuns.some((r) => r.ontology === targetOntology)) preservedAuditTables.push('workflow_runs');
          if ([...rules.values()].some((r) => r.ontology === targetOntology)) preservedAuditTables.push('object_rules');

          return {
            casMatched: true,
            writesExecuted: 3 + disabledAttemptRuleIds.length,
            quarantined: true,
            disabledAttemptRuleIds,
            deletedOrganizationIds,
            preservedOrganizationIds,
            preservedAuditTables,
          };
        }
        case 'list_solution_install_jobs':
          return {
            items: jobs.filter(
              (j) => (!input.targetOntology || j.targetOntology === input.targetOntology)
                && (!input.customerId || j.customerId === input.customerId)
                && (!input.solutionId || j.solutionId === input.solutionId),
            ),
          };
        case 'raw_definition':
          if (!activeOntologyDoc) {
            const err = new Error('404 Published Ontology is unavailable');
            err.status = 404;
            throw err;
          }
          return activeOntologyDoc;
        case 'validate_action':
          if (input.action && !loaded.model.actions.has(input.action)) {
            return { valid: false, release: 'rel-inst-1' };
          }
          return { valid: true, release: 'rel-inst-1' };
        case 'workflows':
          return { items: [...workflows.values()].filter((w) => !ontScope || w.ontology === ontScope) };
        case 'save_workflow': {
          const id = input.id ?? `wf-${idSeq++}`;
          const row = {
            ...input,
            id,
            ontology: ontScope,
            owner: orgScope ? `org:${orgScope}` : 'personal',
            revision: (input.revision ?? 0) + 1,
          };
          workflows.set(`${ontScope}:${row.name}`, row);
          workflowRevisions.push({
            workflowId: id,
            ontology: ontScope,
            owner: row.owner,
            revision: row.revision,
          });
          return row;
        }
        case 'rules':
          return { items: [...rules.values()].filter((r) => !ontScope || r.ontology === ontScope) };
        case 'save_rule': {
          lastRuleOrgScope = orgScope;
          const id = input.id ?? `rule-${idSeq++}`;
          const row = {
            ...input,
            id,
            ontology: ontScope,
            owner: orgScope ? `org:${orgScope}` : 'personal',
            revision: (input.revision ?? 0) + 1,
          };
          rules.set(`${ontScope}:${row.name}`, row);
          return row;
        }
        case 'object_view': {
          const existing = objectViews.get(`${ontScope}:${input.type}`);
          if (existing) return existing;
          return { type: input.type, title: input.type, properties: [], links: [], actions: [], revision: 0 };
        }
        case 'save_object_view': {
          const row = {
            ...input,
            ontology: ontScope,
            owner: orgScope ? `org:${orgScope}` : 'personal',
            revision: (input.revision ?? 0) + 1,
          };
          objectViews.set(`${ontScope}:${row.type}`, row);
          return row;
        }
        case 'semantic_status': {
          const existing = semanticIndexes.get(`${ontScope}:${input.name}`);
          if (!existing) {
            const err = new Error(`Semantic index ${input.name} not found`);
            err.status = 404;
            throw err;
          }
          return existing;
        }
        case 'semantic_configure': {
          const row = { ...input, ontology: ontScope, release: activeReleaseByOntology.get(ontScope) ?? 'rel-inst-1', autoIndex: false };
          semanticIndexes.set(`${ontScope}:${row.name}`, row);
          return row;
        }
        case 'semantic_enable_auto_index': {
          const existing = semanticIndexes.get(`${ontScope}:${input.name}`);
          if (existing) existing.autoIndex = true;
          return { name: input.name, state: 'active', backfill: Boolean(input.backfill) };
        }
        case 'list_sets': {
          const all = [...savedSets.values()].filter((sRow) => !ontScope || sRow.ontology === ontScope);
          const start = input.cursor ? Number(input.cursor) : 0;
          const pageSize = Math.min(input.limit ?? 100, 4);
          const slice = all.slice(start, start + pageSize);
          const nextCursor = start + pageSize < all.length ? String(start + pageSize) : undefined;
          return { items: slice, ...(nextCursor ? { cursor: nextCursor } : {}) };
        }
        case 'save_set': {
          const id = input.id ?? `00000000-0000-4000-8000-${String(idSeq++).padStart(12, '0')}`;
          const row = {
            id,
            ontology: ontScope,
            owner: orgScope ? `org:${orgScope}` : 'personal',
            name: input.name,
            mode: input.mode,
            expression: input.set,
            readers: input.readers ?? [],
            revision: (input.revision ?? 0) + 1,
          };
          savedSets.set(`${ontScope}:${row.name}`, row);
          return row;
        }
        case 'list_compute_endpoints':
          return { items: [...computeEndpoints.values()].filter((ep) => !ontScope || ep.ontology === ontScope) };
        case 'register_compute_endpoint': {
          const parsed = registerComputeEndpointSchema.parse(input);
          const row = {
            id: `ep-${idSeq++}`,
            ontology: ontScope,
            owner: orgScope ? `org:${orgScope}` : 'personal',
            status: 'active',
            ...parsed,
          };
          computeEndpoints.set(`${ontScope}:${row.name}`, row);
          return row;
        }
        case 'list_data_health_checks':
          return { items: [...healthChecks.values()].filter((hc) => !ontScope || hc.ontology === ontScope) };
        case 'register_data_health_check': {
          const row = {
            id: `hc-${idSeq++}`,
            ontology: ontScope,
            owner: orgScope ? `org:${orgScope}` : 'personal',
            enabled: true,
            ...input,
          };
          healthChecks.set(`${ontScope}:${row.name}`, row);
          return row;
        }
        case 'edit_policy': {
          if (strictLegacyEditPolicy && (input.propertyPolicies || input.sourcePriorities)) {
            const err = new Error('400 Invalid request');
            err.status = 400;
            throw err;
          }
          editPolicies.set(input.type, { ...input });
          return { ...input };
        }
        default:
          throw new Error(`Unexpected mock service call: ${name}`);
      }
    },
  });

  return {
    client: make(),
    getLastRuleOrgScope: () => lastRuleOrgScope,
    getRule: (name, ont = DEFAULT_V3_ONTOLOGY) => rules.get(`${ont}:${name}`),
    getEditPolicy: (type) => editPolicies.get(type),
    seedPreExistingUnrelatedAutomateAudit({ ontology = DEFAULT_V3_ONTOLOGY, owner = 'org:monday' } = {}) {
      const wf = {
        id: 'wf-preexisting-unrelated',
        ontology,
        owner,
        name: 'PreExistingUnrelatedWorkflow',
        revision: 2,
        steps: [],
      };
      const rev = {
        workflowId: wf.id,
        ontology,
        owner,
        revision: 2,
      };
      const pub = {
        workflowId: wf.id,
        generation: 1,
        ontology,
        owner,
        kind: 'publish',
      };
      const receipt = {
        id: 'rcpt-preexisting-unrelated',
        ontology,
        owner,
        receiptDigest: 'a'.repeat(64),
      };
      const run = {
        id: 'run-preexisting-unrelated',
        ontology,
        owner,
        workflowId: wf.id,
        state: 'succeeded',
      };
      const rule = {
        id: 'rule-preexisting-unrelated',
        ontology,
        owner,
        name: 'PreExistingUnrelatedEnabledRule',
        workflow: wf.id,
        enabled: true,
        revision: 1,
      };
      workflows.set(`${ontology}:${wf.name}`, wf);
      workflowRevisions.push(rev);
      workflowPublications.push(pub);
      workflowGraphReceipts.push(receipt);
      workflowRuns.push(run);
      rules.set(`${ontology}:${rule.name}`, rule);
      return structuredClone({ wf, rev, pub, receipt, run, rule });
    },
    setInstalledConfigDigest(newDigest, baselineDoc = null) {
      for (const rec of installations.values()) {
        rec.solutionConfigDigest = newDigest;
        if (baselineDoc) {
          activeOntologyDoc = structuredClone(baselineDoc);
          activeReleaseByOntology.set(rec.ontology, rec.ontologyRelease);
          docByRelease.set(rec.ontologyRelease, structuredClone(baselineDoc));
        }
      }
    },
    seedHistoricalAuditState({ ontology = DEFAULT_V3_ONTOLOGY, customerId = 'monday', solutionId = DEFAULT_V3_SOLUTION_ID } = {}) {
      const histInst = {
        id: 'inst-hist-0',
        customerId,
        solutionId,
        ontology,
        owner: 'org:monday',
        state: 'superseded',
        packageDigest: '1'.repeat(64),
        solutionConfigDigest: '2'.repeat(64),
        ontologyRelease: 'rel-hist-0',
        bundleDigest: 'bnd-hist-0',
      };
      const histJob = {
        id: 'job-attempt-hist-0',
        attempt: 'job-attempt-hist-0',
        installationId: 'inst-hist-0',
        targetOntology: ontology,
        customerId,
        solutionId,
        solutionConfigDigest: '2'.repeat(64),
        state: 'installed',
        updatedAt: '2026-12-01T00:00:00.000Z',
      };
      const histReceipt = {
        release: 'rel-hist-0',
        bundleDigest: 'bnd-hist-0',
        activatedAt: '2026-12-01T00:00:00.000Z',
      };
      installations.set(histInst.id, histInst);
      jobs.push(histJob);
      activationReceipts.set(histReceipt.release, histReceipt);
      return { histInst: structuredClone(histInst), histJob: structuredClone(histJob), histReceipt: structuredClone(histReceipt) };
    },
    simulateConcurrentSuccessorRelease({ ontology = DEFAULT_V3_ONTOLOGY, customerId = 'monday', solutionId = DEFAULT_V3_SOLUTION_ID, doc = null } = {}) {
      for (const rec of installations.values()) {
        if (rec.ontology === ontology && rec.state === 'installed') {
          rec.state = 'superseded';
        }
      }
      const succId = `inst-concurrent-${idSeq++}`;
      const succRel = `rel-${succId}`;
      const succJobId = `job-attempt-${succId}`;
      const succDoc = doc ?? loaded.ontologyPackage.document;
      const succRec = {
        id: succId,
        customerId,
        solutionId,
        ontology,
        owner: 'org:monday',
        state: 'installed',
        packageDigest: 'c'.repeat(64),
        solutionConfigDigest: 'd'.repeat(64),
        ontologyRelease: succRel,
        bundleDigest: `bnd-${succId}`,
      };
      installations.set(succId, succRec);
      jobs.push({
        id: succJobId,
        attempt: succJobId,
        installationId: succId,
        targetOntology: ontology,
        customerId,
        solutionId,
        solutionConfigDigest: succRec.solutionConfigDigest,
        state: 'installed',
        updatedAt: '2026-12-26T21:00:00.000Z',
      });
      activationReceipts.set(succRel, {
        release: succRel,
        bundleDigest: succRec.bundleDigest,
        activatedAt: '2026-12-26T21:00:00.000Z',
      });
      activeOntologyDoc = structuredClone(succDoc);
      activeReleaseByOntology.set(ontology, succRel);
      docByRelease.set(succRel, structuredClone(succDoc));
      return { succId, succRel, succJobId };
    },
    snapshotCatalogState() {
      return structuredClone({
        orgs,
        activeReleaseByOntology: Object.fromEntries(activeReleaseByOntology.entries()),
        installations: [...installations.values()],
        jobs,
        activationReceipts: [...activationReceipts.values()],
        bundleEvaluations: Object.fromEntries(bundleEvaluations.entries()),
        workflows: [...workflows.values()],
        workflowRevisions: [...workflowRevisions],
        workflowPublications: [...workflowPublications],
        workflowGraphReceipts: [...workflowGraphReceipts],
        workflowRuns: [...workflowRuns],
        rules: [...rules.values()],
        savedSets: [...savedSets.values()],
        objectViews: [...objectViews.values()],
        semanticIndexes: [...semanticIndexes.values()],
        healthChecks: [...healthChecks.values()],
        editPolicies: [...editPolicies.values()],
      });
    },
  };
}

test('MondayV3 SolutionPackage & Overlay seal deterministically and dry-run succeeds offline', async () => {
  const loaded = loadBuiltMondayV3Package();
  assert.deepEqual(Object.keys(loaded.files).sort(), [...REQUIRED_V3_PACKAGE_FILES].sort());
  assert.equal(loaded.ontologyPackage.document.id, 'MondayV3');
  assert.equal(loaded.ontologyPackage.version, '3.20.3');

  const pkg = buildMondayV3SolutionPackage({ loaded });
  assert.equal(pkg.format, 'mdn-solution-package-v1');
  assert.equal(pkg.solutionId, DEFAULT_V3_SOLUTION_ID);
  assert.equal(pkg.version, '3.20.3');
  assert.equal(pkg.views.length, 11);
  assert.deepEqual(
    pkg.views.map((v) => v.id).sort(),
    [
      'decision-logs', 'instruments', 'markets', 'operational-reviews', 'opportunities',
      'portfolios', 'position-groups', 'studies', 'trading-mandates', 'underlyings', 'venue-api-notices',
    ],
  );

  const overlay = buildMondayV3Overlay({ loaded });
  assert.equal(overlay.format, 'mdn-solution-overlay-v1');
  assert.equal(overlay.ontologyId, DEFAULT_V3_ONTOLOGY);
  const resolved = resolveSolutionForCustomer(pkg, overlay);
  assert.equal(resolved.resolvedDocument.id, 'MondayV3');
  assert.equal(resolved.resolvedOntologyDigest, loaded.model.digest);

  const opts = parseV3InstallArgs(['--dry-run']);
  const first = await installMondayV3(opts);
  const second = await installMondayV3(opts);
  assert.equal(first.format, 'mdn-apollo-solution-release-v1');
  assert.equal(first.action, 'dry-run');
  assert.equal(first.manifestSha256, second.manifestSha256);
  assert.equal(first.verification.ok, true);
  assert.deepEqual(first.migration, { mode: 'online', reversible: false, minFromVersion: '2.5.0' });
});

test('packApolloV3Release produces content-addressed MDN-Apollo v0.7.0 archive conforming to contracts.md', () => {
  const outDir = mkdtempSync(join(tmpdir(), 'monday-v3-pack-test-'));
  const extractDir = mkdtempSync(join(tmpdir(), 'monday-v3-extract-test-'));
  try {
    const receipt = packApolloV3Release({ outDir, sourceSha: SHA_SOURCE, channel: 'rc' });
    assert.equal(receipt.format, 'mdn-apollo-pack-receipt-v1');
    assert.equal(receipt.solutionId, 'monday-v3');
    assert.equal(receipt.solutionVersion, '3.20.3');
    assert.equal(receipt.kind, 'solution');
    assert.equal(receipt.channel, 'rc');
    assert.match(receipt.archiveSha256, /^[a-f0-9]{64}$/);
    assert.equal(
      createHash('sha256').update(readFileSync(receipt.archivePath)).digest('hex'),
      receipt.archiveSha256,
    );

    execFileSync('tar', ['-xzf', receipt.archivePath, '-C', extractDir]);
    const release = JSON.parse(readFileSync(join(extractDir, 'release.json'), 'utf8'));
    assert.equal(release.format, 'monday-apollo-solution-v1');
    assert.equal(release.solutionId, 'monday-v3');
    assert.equal(release.solutionVersion, '3.20.3');
    assert.equal(release.kind, 'solution');
    assert.equal(release.channel, 'rc');
    assert.equal(release.source, SHA_SOURCE);
    assert.match(release.foundry.version, /^\d+\.\d+\.\d+/);
    assert.equal(release.ontology.id, 'MondayV3');
    assert.equal(release.ontology.version, '3.20.3');
    assert.deepEqual(release.migration, { mode: 'online', reversible: false, minFromVersion: '2.5.0' });
    const manifest = JSON.parse(readFileSync(join(extractDir, 'apollo-release-manifest.json'), 'utf8'));
    assert.deepEqual(manifest.migration, release.migration);
    assert.deepEqual(receipt.migration, release.migration);
    assert.deepEqual(release.namespace.coexistsWith, ['Monday', 'MondayV2']);
    assert.equal(release.dependencies['mdn-foundry'], '>=0.20.2 <1.0.0');
    assert.equal(release.compatibility.foundry, '>=0.20.2 <1.0.0');
    assert.equal(release.compatibility.postgres, '>=17.0.0');

    // Extracted package must compile and match release.json ontology digest exactly.
    const extractedPkg = loadBuiltMondayV3Package(join(extractDir, 'package'));
    const compiled = new Ontology(extractedPkg.ontologyPackage.document);
    assert.equal(compiled.digest, release.ontology.digest);
    assert.equal(extractedPkg.files['implementation.mjs'].sha256, release.digests.implementationSha256);

    // Contract manifest helper matches packed release.json byte-for-byte.
    const standaloneRelease = JSON.parse(readFileSync(receipt.releaseJsonPath, 'utf8'));
    assert.deepEqual(standaloneRelease, release);
    const rebuilt = buildApolloV3ContractManifest({
      loaded: extractedPkg,
      pkg: buildMondayV3SolutionPackage({ loaded: extractedPkg }),
      overlay: buildMondayV3Overlay({ loaded: extractedPkg }),
      resolved: resolveSolutionForCustomer(
        buildMondayV3SolutionPackage({ loaded: extractedPkg }),
        buildMondayV3Overlay({ loaded: extractedPkg }),
      ),
      channel: 'rc',
      sourceSha: SHA_SOURCE,
      foundryVersion: release.foundry.version,
    });
    assert.deepEqual(rebuilt, release);
  } finally {
    rmSync(outDir, { recursive: true, force: true });
    rmSync(extractDir, { recursive: true, force: true });
  }
});

test('installMondayV3 & runApolloAdapter execute full install -> noop -> verify -> upgrade-prepared lifecycle and fail closed on bad digest', async () => {
  const loaded = loadBuiltMondayV3Package();
  const ownerOf = (name) => digest([ISSUER, TENANT, name]);
  const mock = createMockFoundryClient({ loaded });
  const getClient = async () => mock.client;
  const adminStore = { securityEpoch: 1, resourceGrants: [] };
  const getPrincipalClient = async (principalName) => ({
    async call(fnName) {
      const subject = ownerOf(principalName);
      const hasGrant = (adminStore.resourceGrants ?? []).some(
        (g) => g.subject === subject
          && g.permission === 'execute_function'
          && g.resource === `MondayV3/function/${fnName}`,
      );
      if (!hasGrant) {
        const err = new Error(`403 PermissionDenied: ${principalName} lacks execute_function on ${fnName}`);
        err.status = 403;
        throw err;
      }
      return { ok: true };
    },
  });

  const outDir = mkdtempSync(join(tmpdir(), 'monday-v3-adapter-test-'));
  try {
    const packed = packApolloV3Release({ outDir, sourceSha: SHA_SOURCE });

    // 1. Fail closed if archive SHA-256 does not match.
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs(['--apollo-adapter', 'apply', 'monday-prod-site', '0'.repeat(64), packed.archivePath]),
        { getClient, adminStore, getPrincipalClient },
      ),
      /archive SHA-256 mismatch/i,
    );

    // 2. Apollo Site Rollout Adapter apply -> installs MondayV3 + reconciles V3 roles + verifies 14/14 restrictedFunctions 403 + provisions Automate + verifies readback.
    const applied = await runApolloAdapter(
      parseV3InstallArgs(['--apollo-adapter', 'apply', 'monday-prod-site', packed.archiveSha256, packed.archivePath]),
      { getClient, adminStore, getPrincipalClient },
    );
    assert.equal(applied.target, 'monday-prod-site');
    assert.equal(applied.digest, packed.archiveSha256);
    assert.equal(applied.installation.projection, 'MondayV3');
    assert.equal(applied.installation.components['monday-v3'], '3.20.3');
    assert.equal(applied.manifest.action, 'install');
    assert.equal(applied.manifest.automate.workflowsSaved, V3_AUTOMATE_RULES.length);
    assert.equal(applied.manifest.automate.rulesSaved, V3_AUTOMATE_RULES.length);
    assert.equal(mock.getLastRuleOrgScope(), 'monday', 'Automate rules must bind to organization scope');
    assert.ok(mock.getRule('ReviewMarginBufferDrop')?.onModified, 'provisionAutomateRules must forward onModified');
    assert.equal(applied.manifest.operations.savedObjectSets.created, loaded.operations.savedObjectSets.length);
    assert.equal(applied.manifest.operations.objectViews.saved, loaded.operations.objectViews.length);
    assert.equal(applied.manifest.operations.semanticSearchIndexes.configured, loaded.operations.semanticSearchIndexes.length);
    assert.equal(applied.manifest.operations.computeEndpoints.registered, loaded.operations.multiCloudComputeEndpoints.length);
    assert.equal(applied.manifest.operations.dataHealthChecks.registered, loaded.operations.dataHealthChecks.length);
    assert.equal(applied.manifest.operations.editPolicies.configured, loaded.operations.editPolicies.length);
    assert.equal(applied.manifest.operations.editPolicies.propertyPoliciesSupported, true);
    assert.deepEqual(mock.getEditPolicy('Opportunity'), {
      type: 'Opportunity',
      policy: 'user_wins',
      propertyPolicies: {
        rejectionReason: 'latest_value',
        riskState: 'latest_value',
        costBreakdown: 'latest_value',
      },
    });
    assert.equal(applied.manifest.verification.ok, true);

    // 3. Apollo Site Rollout Adapter verify -> pure readback verification (including dynamic Object Sets & restrictedFunctions RBAC).
    const verified = await runApolloAdapter(
      parseV3InstallArgs(['--apollo-adapter', 'verify', 'monday-prod-site', packed.archiveSha256, packed.archivePath]),
      { getClient, getPrincipalClient },
    );
    assert.equal(verified.manifest.action, 'verify-only');
    assert.equal(verified.manifest.verification.ok, true);
    assert.ok(verified.manifest.verification.checks.some((c) => c.name === 'operations_dynamic_sets' && c.ok));

    // 4. Direct second install -> idempotent noop with zero Automate, Dynamic Set, or role epoch mutations when --apply-roles is omitted.
    const epochBeforeNoop = adminStore.securityEpoch;
    const second = await installMondayV3(parseV3InstallArgs([]), { getClient });
    assert.equal(second.action, 'noop-already-installed');
    assert.equal(adminStore.securityEpoch, epochBeforeNoop, 'noop without --apply-roles must not mutate roles');
    assert.equal(second.automate.workflowsSaved, 0);
    assert.equal(second.automate.rulesSaved, 0);
    assert.equal(second.automate.unchanged, V3_AUTOMATE_RULES.length);
    assert.equal(second.operations.savedObjectSets.created, 0);
    assert.equal(second.operations.savedObjectSets.updated, 0);
    assert.equal(second.operations.savedObjectSets.unchanged, loaded.operations.savedObjectSets.length);
    assert.equal(second.operations.objectViews.saved, 0);
    assert.equal(second.operations.objectViews.unchanged, loaded.operations.objectViews.length);
    assert.equal(second.operations.semanticSearchIndexes.configured, 0);
    assert.equal(second.operations.semanticSearchIndexes.unchanged, loaded.operations.semanticSearchIndexes.length);
    assert.equal(second.verification.ok, true);

    // 5. Digest drift triggers native prepare_solution_upgrade (prepare-only does NOT activate or rewrite roles).
    mock.setInstalledConfigDigest('f'.repeat(64));
    const upgraded = await installMondayV3(parseV3InstallArgs([]), { getClient });
    assert.equal(upgraded.action, 'upgrade-prepared');
    assert.equal(upgraded.verification.ok, true);

    // 6. Fail-closed: if a target Foundry engine rejects per-property propertyPolicies, installer rejects rather than silently freezing fields under blanket user_wins.
    const legacyMock = createMockFoundryClient({ loaded, strictLegacyEditPolicy: true });
    await assert.rejects(
      installMondayV3(parseV3InstallArgs([]), {
        getClient: async () => legacyMock.client,
        adminStore: { securityEpoch: 1, resourceGrants: [] },
        getPrincipalClient,
      }),
      (err) => Number(err?.cause?.status ?? err?.status) === 400,
    );
  } finally {
    rmSync(outDir, { recursive: true, force: true });
  }
});

test('official installMondayV3 & runApolloAdapter enforce roles.restrictedFunctions, revoke stale pre-upgrade execute_function grants, preserve coexisting MondayV2 grants, and fail closed on RBAC violation', async () => {
  const loaded = loadBuiltMondayV3Package();
  const ownerOf = (name) => digest([ISSUER, TENANT, name]);

  // 1. Package, Overlay, and Release Manifests cryptographically pin restrictedFunctionsSha256;
  //    mutating restrictedFunctions changes packageDigest, overlayDigest, and solutionConfigDigest.
  const rfDigest = computeRestrictedFunctionsDigest(loaded.roles, loaded.model);
  assert.match(rfDigest, /^[a-f0-9]{64}$/);
  const basePkg = buildMondayV3SolutionPackage({ loaded });
  const baseOverlay = buildMondayV3Overlay({ loaded });
  assert.equal(baseOverlay.parameters.restrictedFunctionsSha256, rfDigest);
  const baseResolved = resolveSolutionForCustomer(basePkg, baseOverlay);

  const widenedLoaded = {
    ...loaded,
    roles: {
      ...structuredClone(loaded.roles),
      restrictedFunctions: {
        ...structuredClone(loaded.roles.restrictedFunctions),
        QueryFactorFactoryStatus: ['operator', 'research-agent', 'independent-evaluator', 'trading-operations-agent'],
      },
    },
  };
  const widenedPkg = buildMondayV3SolutionPackage({ loaded: widenedLoaded });
  const widenedOverlay = buildMondayV3Overlay({ loaded: widenedLoaded });
  const widenedResolved = resolveSolutionForCustomer(widenedPkg, widenedOverlay);
  assert.notEqual(widenedOverlay.parameters.restrictedFunctionsSha256, rfDigest);
  assert.notEqual(widenedPkg.packageDigest, basePkg.packageDigest);
  assert.notEqual(widenedResolved.overlayDigest, baseResolved.overlayDigest);
  assert.notEqual(widenedResolved.solutionConfigDigest, baseResolved.solutionConfigDigest);

  // 2. computeMondayV3RoleGrants enforces exact least-privilege grants across all 7 principals + NBA shock & P0-P2 parity.
  const plan = computeMondayV3RoleGrants({
    model: loaded.model,
    roles: loaded.roles,
    ontologyId: 'MondayV3',
    organizationId: 'monday',
  });
  const hasFnGrant = (principal, fnName) =>
    plan.principals[principal].grants.some(
      (g) => g.permission === 'execute_function' && g.resource === `MondayV3/function/${fnName}`,
    );

  // P3 QueryFactorFactoryStatus: allowed ONLY for operator, research-agent, independent-evaluator
  for (const allowed of ['operator', 'research-agent', 'independent-evaluator']) {
    assert.equal(hasFnGrant(allowed, 'QueryFactorFactoryStatus'), true, `${allowed} must hold QueryFactorFactoryStatus`);
  }
  for (const denied of ['trading-operations-agent', 'market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent']) {
    assert.equal(hasFnGrant(denied, 'QueryFactorFactoryStatus'), false, `${denied} must NOT hold QueryFactorFactoryStatus`);
  }
  // P3 CanRecordFactorFactoryRun: allowed ONLY for operator, research-agent
  assert.equal(hasFnGrant('operator', 'CanRecordFactorFactoryRun'), true);
  assert.equal(hasFnGrant('research-agent', 'CanRecordFactorFactoryRun'), true);
  for (const denied of ['independent-evaluator', 'trading-operations-agent', 'market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent']) {
    assert.equal(hasFnGrant(denied, 'CanRecordFactorFactoryRun'), false);
  }
  // P3 CanReviewFactorCandidateAdmission: allowed ONLY for operator, independent-evaluator
  assert.equal(hasFnGrant('operator', 'CanReviewFactorCandidateAdmission'), true);
  assert.equal(hasFnGrant('independent-evaluator', 'CanReviewFactorCandidateAdmission'), true);
  for (const denied of ['research-agent', 'trading-operations-agent', 'market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent']) {
    assert.equal(hasFnGrant(denied, 'CanReviewFactorCandidateAdmission'), false);
  }
  // P4 QueryResearcherImprovementStatus & ResolveActiveResearcherVersion: allowed ONLY for operator, research-agent, independent-evaluator
  for (const fn of ['QueryResearcherImprovementStatus', 'ResolveActiveResearcherVersion']) {
    for (const allowed of ['operator', 'research-agent', 'independent-evaluator']) {
      assert.equal(hasFnGrant(allowed, fn), true, `${allowed} must hold ${fn}`);
    }
    for (const denied of ['trading-operations-agent', 'market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent']) {
      assert.equal(hasFnGrant(denied, fn), false, `${denied} must NOT hold ${fn}`);
    }
  }
  // P4 CanRecordResearchTrajectory: allowed ONLY for operator, research-agent
  assert.equal(hasFnGrant('operator', 'CanRecordResearchTrajectory'), true);
  assert.equal(hasFnGrant('research-agent', 'CanRecordResearchTrajectory'), true);
  for (const denied of ['independent-evaluator', 'trading-operations-agent', 'market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent']) {
    assert.equal(hasFnGrant(denied, 'CanRecordResearchTrajectory'), false);
  }
  // P4 CanRegisterResearcherVersion, CanRecordResearchEfficiency, CanRecordImprovementDecision: allowed ONLY for operator, independent-evaluator
  for (const fn of ['CanRegisterResearcherVersion', 'CanRecordResearchEfficiency', 'CanRecordImprovementDecision']) {
    assert.equal(hasFnGrant('operator', fn), true);
    assert.equal(hasFnGrant('independent-evaluator', fn), true);
    for (const denied of ['research-agent', 'trading-operations-agent', 'market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent']) {
      assert.equal(hasFnGrant(denied, fn), false);
    }
  }
  // Existing NBA shock & P0-P2 read-only functions retain zero-regression permissions
  for (const p of ['market-intelligence-agent', 'research-agent', 'independent-evaluator', 'operator']) {
    assert.equal(hasFnGrant(p, 'InspectPreGameShockOpportunities'), true);
  }
  for (const fn of ['QueryResearchKnowledgeNetwork', 'QueryFactorAssets', 'QueryModelFactorLineage']) {
    assert.equal(hasFnGrant('research-agent', fn), true);
    assert.equal(hasFnGrant('independent-evaluator', fn), true);
    assert.equal(hasFnGrant('operator', fn), true);
  }

  // SQL generation rejects unsafe schema identifiers, scopes managed deletes strictly to target Ontology,
  // never deletes security_memberships markings/groups on shared subjects, and never overwrites existing organization_members roles!
  assert.throws(
    () => buildMondayV3RoleReconciliationSql(plan, { pgSchema: 'bad-schema; DROP TABLE x' }),
    /Invalid PostgreSQL schema identifier/,
  );
  const sql = buildMondayV3RoleReconciliationSql(plan, { pgSchema: 'eigos_monday' });
  assert.match(sql, /DELETE FROM "eigos_monday"\.resource_grants g\s+USING rules r/);
  assert.match(sql, /starts_with\(g\.resource, 'MondayV3\/function\/'\)/);
  assert.match(sql, /g\.resource = 'MondayV3' OR starts_with\(g\.resource, 'MondayV3\/'\)/);
  assert.doesNotMatch(sql, /DELETE FROM "eigos_monday"\.security_memberships/);
  assert.match(sql, /INSERT INTO "eigos_monday"\.organization_members[\s\S]*?ON CONFLICT \(organization_id, member_owner\) DO NOTHING/);
  assert.doesNotMatch(sql, /ON CONFLICT \(organization_id, member_owner\) DO UPDATE/);
  assert.match(sql, /DELETE FROM "eigos_monday"\.object_policies\s+WHERE ontology = 'MondayV3'/);
  assert.match(sql, /pg_notify\('eigos_security_epoch'/);

  // 3. Official upgrade path (--activate-upgrade --apply-roles --verify-rbac):
  //    Simulates upgrading an existing pre-P3 installation holding stale over-broad execute_function grants
  //    (across all 7 principals + group:eigos-members) plus ALL FOUR same-subject cross-ontology sentinels.
  const mock = createMockFoundryClient({ loaded });
  const getClient = async () => mock.client;
  const sharedSentinelSubjects = [
    'operator',
    'research-agent',
    'market-intelligence-agent',
    'trading-operations-agent',
  ];
  const expectedV2ResourceGrants = sharedSentinelSubjects.map((p) => ({
    subject: ownerOf(p),
    resource: `MondayV2/function/SentinelV2_${p}`,
    permission: 'execute_function',
  }));
  const expectedV2Memberships = sharedSentinelSubjects.flatMap((p) => [
    { subject: ownerOf(p), kind: 'marking', name: 'v2-confidential-sentinel' },
    { subject: ownerOf(p), kind: 'group', name: 'v2-ops-sentinel' },
  ]);
  const expectedPreExistingOrgRoles = [
    { organizationId: 'monday', principalName: 'operator', memberOwner: ownerOf('operator'), role: 'admin', addedBy: 'v2-bootstrap' },
    { organizationId: 'monday', principalName: 'research-agent', memberOwner: ownerOf('research-agent'), role: 'admin', addedBy: 'v2-bootstrap' },
    { organizationId: 'monday', principalName: 'market-intelligence-agent', memberOwner: ownerOf('market-intelligence-agent'), role: 'editor', addedBy: 'v2-bootstrap' },
    { organizationId: 'monday', principalName: 'trading-operations-agent', memberOwner: ownerOf('trading-operations-agent'), role: 'editor', addedBy: 'v2-bootstrap' },
  ];
  const expectedV2ObjectPolicies = [
    { ontology: 'MondayV2', type: 'EvaluationReport', policy: { markingsProperty: 'v2Markings', properties: {} } },
    { ontology: 'Monday', type: 'LegacySecret', policy: { markingsProperty: 'legacyMarkings', properties: {} } },
  ];
  const adminStore = {
    securityEpoch: 10,
    resourceGrants: [
      ...structuredClone(expectedV2ResourceGrants),
      // Stale pre-upgrade broad execute_function grants across all 7 principals + group:eigos-members
      ...Object.keys(loaded.roles.restrictedFunctions).flatMap((fn) => [
        ...Object.keys(loaded.roles.principals).map((p) => ({
          subject: ownerOf(p),
          resource: `MondayV3/function/${fn}`,
          permission: 'execute_function',
        })),
        {
          subject: 'group:eigos-members',
          resource: `MondayV3/function/${fn}`,
          permission: 'execute_function',
        },
      ]),
    ],
    securityMemberships: structuredClone(expectedV2Memberships),
    organizationMembers: structuredClone(expectedPreExistingOrgRoles),
    objectPolicies: structuredClone(expectedV2ObjectPolicies),
  };
  const extractCrossOntologySentinels = () => ({
    v2Grants: adminStore.resourceGrants
      .filter((g) => g.resource.startsWith('MondayV2/'))
      .sort((a, b) => a.subject.localeCompare(b.subject) || a.resource.localeCompare(b.resource)),
    nonV3Memberships: adminStore.securityMemberships
      .filter((m) => m.name === 'v2-confidential-sentinel' || m.name === 'v2-ops-sentinel')
      .sort((a, b) => a.subject.localeCompare(b.subject) || a.kind.localeCompare(b.kind) || a.name.localeCompare(b.name)),
    sharedOrgRoles: adminStore.organizationMembers
      .filter((m) => sharedSentinelSubjects.some((p) => ownerOf(p) === m.memberOwner))
      .sort((a, b) => a.memberOwner.localeCompare(b.memberOwner)),
    nonV3Policies: adminStore.objectPolicies
      .filter((p) => p.ontology !== 'MondayV3')
      .sort((a, b) => a.ontology.localeCompare(b.ontology) || a.type.localeCompare(b.type)),
  });
  const sentinelsBeforeUpgrade = structuredClone(extractCrossOntologySentinels());

  const getPrincipalClient = async (principalName) => ({
    async call(fnName) {
      const subject = ownerOf(principalName);
      const hasGrant = adminStore.resourceGrants.some(
        (g) => (g.subject === subject || g.subject === 'group:eigos-members')
          && g.permission === 'execute_function'
          && g.resource === `MondayV3/function/${fnName}`,
      );
      if (!hasGrant) {
        const err = new Error(`403 PermissionDenied: ${principalName} lacks execute_function on ${fnName}`);
        err.status = 403;
        throw err;
      }
      return { ok: true };
    },
  });

  const makeBaselinePreP3Doc = () => {
    const doc = structuredClone(loaded.ontologyPackage.document);
    doc.functionTypes = doc.functionTypes.filter((f) => f.apiName !== 'QueryFactorFactoryStatus');
    for (const prof of doc.agentProfiles ?? []) {
      prof.functions = (prof.functions ?? []).filter((fn) => fn !== 'QueryFactorFactoryStatus');
      prof.instructions = (prof.instructions ?? []).filter((inst) => inst.function !== 'QueryFactorFactoryStatus');
    }
    return doc;
  };

  const outDir = mkdtempSync(join(tmpdir(), 'monday-v3-upgrade-rbac-test-'));
  try {
    const packed = packApolloV3Release({ outDir, sourceSha: SHA_SOURCE });
    const baselineStore = { securityEpoch: 1, resourceGrants: [] };
    const baselinePrincipalClient = async (principalName) => ({
      async call(fnName) {
        const subject = ownerOf(principalName);
        const hasGrant = baselineStore.resourceGrants.some(
          (g) => g.subject === subject
            && g.permission === 'execute_function'
            && g.resource === `MondayV3/function/${fnName}`,
        );
        if (!hasGrant) {
          const err = new Error('403 PermissionDenied');
          err.status = 403;
          throw err;
        }
        return { ok: true };
      },
    });
    await installMondayV3(parseV3InstallArgs([]), {
      getClient,
      getPrincipalClient: baselinePrincipalClient,
      adminStore: baselineStore,
    });
    mock.setInstalledConfigDigest('9'.repeat(64), makeBaselinePreP3Doc());

    const upgraded = await runApolloAdapter(
      parseV3InstallArgs([
        '--activate-upgrade',
        '--apply-roles',
        '--verify-rbac',
        '--apollo-adapter', 'apply', 'monday-prod-site', packed.archiveSha256, packed.archivePath,
      ]),
      { getClient, getPrincipalClient, adminStore },
    );
    assert.equal(upgraded.manifest.action, 'upgrade-activated');
    assert.equal(upgraded.manifest.verification.ok, true);
    // 42 unauthorized principal grants + 9 group:eigos-members across all 9 restrictedFunctions = 51 revoked!
    assert.equal(upgraded.manifest.roleGrants.revokedStaleGrantsCount, 51);
    assert.equal(upgraded.manifest.roleGrants.securityEpoch, '11');
    const rbacCheck = upgraded.manifest.verification.checks.find((c) => c.name === 'restricted_functions_rbac');
    assert.ok(rbacCheck?.ok);
    assert.equal(rbacCheck.probesExecuted, 42);
    assert.equal(rbacCheck.denied403Verified, 42);

    // ALL FOUR cross-ontology sentinels on the EXACT SAME shared subjects MUST remain 100% byte-for-byte intact after upgrade!
    const sentinelsAfterUpgrade = structuredClone(extractCrossOntologySentinels());
    assert.deepEqual(sentinelsAfterUpgrade, sentinelsBeforeUpgrade);

    // Re-running apply-roles is idempotent (0 stale grants left to revoke) AND preserves all 4 sentinels byte-for-byte!
    const idempotent = await installMondayV3(
      parseV3InstallArgs(['--apply-roles', '--verify-rbac']),
      { getClient, getPrincipalClient, adminStore },
    );
    assert.equal(idempotent.action, 'noop-already-installed');
    assert.equal(idempotent.roleGrants.revokedStaleGrantsCount, 0);
    assert.equal(idempotent.verification.ok, true);
    const sentinelsAfterRerun = structuredClone(extractCrossOntologySentinels());
    assert.deepEqual(sentinelsAfterRerun, sentinelsBeforeUpgrade);

    // 4. Negative proof: if an unauthorized execute_function grant leaks back in, --verify-only --verify-rbac fails closed!
    adminStore.resourceGrants.push({
      subject: ownerOf('trading-operations-agent'),
      resource: 'MondayV3/function/QueryFactorFactoryStatus',
      permission: 'execute_function',
    });
    const badVerify = await installMondayV3(
      parseV3InstallArgs(['--verify-only', '--verify-rbac']),
      { getClient, getPrincipalClient },
    );
    assert.equal(badVerify.verification.ok, false);
    const failedRbac = badVerify.verification.checks.find((c) => c.name === 'restricted_functions_rbac');
    assert.equal(failedRbac.ok, false);
    assert.deepEqual(failedRbac.failures, ['trading-operations-agent->QueryFactorFactoryStatus:expected_403_got_200']);
  } finally {
    rmSync(outDir, { recursive: true, force: true });
  }
});

test('Blocker 1 & Blocker 2 Governance Gate: pre-activation preflight rejects missing capabilities/skip flags, automatic rollback recovers from role-reconciliation & RBAC verification failures, and FOUNDRY_ADMIN_DATABASE_URL env var never triggers implicit role rewrites', async () => {
  const loaded = loadBuiltMondayV3Package();
  const ownerOf = (name) => digest([ISSUER, TENANT, name]);
  const baselineDoc = structuredClone(loaded.ontologyPackage.document);
  baselineDoc.functionTypes = baselineDoc.functionTypes.filter((f) => f.apiName !== 'QueryFactorFactoryStatus');
  for (const prof of baselineDoc.agentProfiles ?? []) {
    prof.functions = (prof.functions ?? []).filter((fn) => fn !== 'QueryFactorFactoryStatus');
    prof.instructions = (prof.instructions ?? []).filter((inst) => inst.function !== 'QueryFactorFactoryStatus');
  }
  const baselineDigest = new Ontology(baselineDoc).digest;

  const outDir = mkdtempSync(join(tmpdir(), 'monday-v3-preflight-rollback-test-'));
  try {
    const packed = packApolloV3Release({ outDir, sourceSha: SHA_SOURCE });

    // Pos 4: --dry-run, --verify-only, prepare-only (no --activate-upgrade), and noop-already-installed
    //        WITH FOUNDRY_ADMIN_DATABASE_URL set in env perform ZERO role/grant/marking/org mutations and ZERO activations!
    const envWithAdminDb = {
      ...process.env,
      FOUNDRY_ADMIN_DATABASE_URL: 'postgres://unreachable-admin-host.invalid:5432/monday',
    };
    const dryWithEnv = await installMondayV3(parseV3InstallArgs(['--dry-run'], envWithAdminDb));
    assert.equal(dryWithEnv.action, 'dry-run');
    assert.equal(dryWithEnv.verification.ok, true);

    const mock = createMockFoundryClient({ loaded });
    const getClient = async () => mock.client;
    const adminStore = {
      securityEpoch: 20,
      resourceGrants: [
        { subject: ownerOf('research-agent'), resource: 'MondayV2/function/ListStudies', permission: 'execute_function' },
      ],
      securityMemberships: [
        { subject: ownerOf('research-agent'), kind: 'marking', name: 'v2-confidential-sentinel' },
        { subject: ownerOf('research-agent'), kind: 'group', name: 'v2-ops-sentinel' },
      ],
      organizationMembers: [
        { organizationId: 'monday', memberOwner: ownerOf('research-agent'), role: 'admin', addedBy: 'v2-init' },
      ],
      objectPolicies: [
        { ontology: 'MondayV2', type: 'Study', policy: { markingsProperty: 'v2Markings', properties: {} } },
      ],
    };
    const getPrincipalClient = async (principalName) => ({
      async call(fnName) {
        const subject = ownerOf(principalName);
        const hasGrant = adminStore.resourceGrants.some(
          (g) => g.subject === subject
            && g.permission === 'execute_function'
            && g.resource === `MondayV3/function/${fnName}`,
        );
        if (!hasGrant) {
          const err = new Error(`403 PermissionDenied`);
          err.status = 403;
          throw err;
        }
        return { ok: true };
      },
    });

    // Neg 1A (Fresh install preflight rejects BEFORE activation):
    //   - missing admin DB, missing verifier, and conflicting skip flags (--skip-roles, --skip-verify-rbac)
    const freshMock = createMockFoundryClient({ loaded });
    for (const [args, deps, expectedReason] of [
      [['--foundry-url', 'http://127.0.0.1:3313', '--token', 'tok'], { getClient: async () => freshMock.client, getPrincipalClient }, 'missing_role_reconciliation_capability'],
      [['--foundry-url', 'http://127.0.0.1:3313', '--token', 'tok'], { getClient: async () => freshMock.client, adminStore }, 'missing_rbac_verifier_capability'],
      [['--skip-roles'], { getClient: async () => freshMock.client, adminStore, getPrincipalClient }, 'conflicting_skip_roles_flag'],
      [['--no-apply-roles'], { getClient: async () => freshMock.client, adminStore, getPrincipalClient }, 'conflicting_skip_roles_flag'],
      [['--skip-verify-rbac'], { getClient: async () => freshMock.client, adminStore, getPrincipalClient }, 'conflicting_skip_verify_rbac_flag'],
      [['--no-verify-rbac'], { getClient: async () => freshMock.client, adminStore, getPrincipalClient }, 'conflicting_skip_verify_rbac_flag'],
    ]) {
      let caught = null;
      await assert.rejects(
        installMondayV3(parseV3InstallArgs(args), deps),
        (err) => {
          caught = err;
          return err instanceof RestrictedFunctionsGovernanceError;
        },
      );
      assert.equal(caught.code, 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED');
      assert.equal(caught.reason, expectedReason);
      assert.equal(caught.recovery.rollbackAttempted, false);
      const installs = await freshMock.client.service('list_solution_installations', {});
      assert.equal(installs.items.length, 0, 'Fresh install preflight reject must install 0 receipts');
    }

    // Seed clean baseline installation on `mock`, then switch mock to pre-P3 74a4bcc8 baseline state
    const baseStore = { securityEpoch: 1, resourceGrants: [] };
    const initialInstall = await installMondayV3(parseV3InstallArgs([]), {
      getClient,
      getPrincipalClient: async () => ({
        async call() {
          const err = new Error('403 PermissionDenied');
          err.status = 403;
          throw err;
        },
      }),
      adminStore: baseStore,
    });
    const baselineRelease = initialInstall.installation.ontologyRelease;
    mock.setInstalledConfigDigest('7'.repeat(64), baselineDoc);

    // Pos 4 continued: noop & prepare-only with FOUNDRY_ADMIN_DATABASE_URL set in env do NOT touch unreachable admin DB or adminStore!
    const snapshotAdminBeforePrepare = structuredClone(adminStore);
    const preparedOnlyWithEnv = await installMondayV3(
      parseV3InstallArgs(['--foundry-url', 'http://127.0.0.1:3313', '--token', 'tok'], envWithAdminDb),
      { getClient },
    );
    assert.equal(preparedOnlyWithEnv.action, 'upgrade-prepared');
    assert.deepEqual(adminStore, snapshotAdminBeforePrepare);
    assert.equal(new Ontology(await mock.client.service('raw_definition', {})).digest, baselineDigest);

    // Neg 1B (--activate-upgrade & runApolloAdapter preflight rejects BEFORE activation; live active release stays 74a4bcc8 baseline):
    for (const [fnCall, expectedReason] of [
      [
        () => installMondayV3(
          parseV3InstallArgs(['--foundry-url', 'http://127.0.0.1:3313', '--token', 'tok', '--activate-upgrade']),
          { getClient, getPrincipalClient },
        ),
        'missing_role_reconciliation_capability',
      ],
      [
        () => runApolloAdapter(
          parseV3InstallArgs(['--foundry-url', 'http://127.0.0.1:3313', '--token', 'tok', '--activate-upgrade', '--apollo-adapter', 'apply', 'site-a', packed.archiveSha256, packed.archivePath]),
          { getClient, adminStore },
        ),
        'missing_rbac_verifier_capability',
      ],
      [
        () => runApolloAdapter(
          parseV3InstallArgs(['--activate-upgrade', '--skip-roles', '--apollo-adapter', 'apply', 'site-a', packed.archiveSha256, packed.archivePath]),
          { getClient, adminStore, getPrincipalClient },
        ),
        'conflicting_skip_roles_flag',
      ],
      [
        () => runApolloAdapter(
          parseV3InstallArgs(['--activate-upgrade', '--skip-verify-rbac', '--apollo-adapter', 'apply', 'site-a', packed.archiveSha256, packed.archivePath]),
          { getClient, adminStore, getPrincipalClient },
        ),
        'conflicting_skip_verify_rbac_flag',
      ],
    ]) {
      let caught = null;
      await assert.rejects(fnCall(), (err) => {
        caught = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      });
      assert.equal(caught.code, 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED');
      assert.equal(caught.reason, expectedReason);
      assert.equal(caught.recovery.rollbackAttempted, false);
      assert.equal(caught.recovery.activeReleaseAfterRecovery, baselineRelease);
      assert.equal(new Ontology(await mock.client.service('raw_definition', {})).digest, baselineDigest);
    }

    // Neg 2 (Injected role reconciliation failure AFTER activation -> automatic rollback restores baselineRelease & sentinels!):
    let neg2Err = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs(['--activate-upgrade', '--apply-roles', '--verify-rbac', '--apollo-adapter', 'apply', 'site-a', packed.archiveSha256, packed.archivePath]),
        {
          getClient,
          adminStore,
          getPrincipalClient,
          injectRoleReconciliationFailure: 'Simulated PostgreSQL deadlock/rollback during role reconciliation',
        },
      ),
      (err) => {
        neg2Err = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(neg2Err.code, 'RESTRICTED_FUNCTIONS_RECONCILIATION_FAILED');
    assert.equal(neg2Err.recovery.rollbackAttempted, true);
    assert.equal(neg2Err.recovery.rollbackSucceeded, true);
    assert.equal(neg2Err.recovery.activeReleaseAfterRecovery, baselineRelease);
    assert.equal(neg2Err.recovery.activeDefinitionDigestAfterRecovery, baselineDigest);
    assert.equal(new Ontology(await mock.client.service('raw_definition', {})).digest, baselineDigest);
    assert.deepEqual(
      adminStore.securityMemberships.filter((m) => m.subject === ownerOf('research-agent')),
      snapshotAdminBeforePrepare.securityMemberships,
    );
    assert.deepEqual(adminStore.organizationMembers, snapshotAdminBeforePrepare.organizationMembers);

    // Neg 3 (Injected post-activation RBAC verification failure -> automatic rollback restores baselineRelease & strips rogue grant!):
    let neg3Err = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs(['--activate-upgrade', '--apply-roles', '--verify-rbac', '--apollo-adapter', 'apply', 'site-a', packed.archiveSha256, packed.archivePath]),
        {
          getClient,
          adminStore,
          getPrincipalClient,
          afterRoleReconciliation: async () => {
            adminStore.resourceGrants.push({
              subject: ownerOf('trading-operations-agent'),
              resource: 'MondayV3/function/QueryFactorFactoryStatus',
              permission: 'execute_function',
            });
          },
        },
      ),
      (err) => {
        neg3Err = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(neg3Err.code, 'RESTRICTED_FUNCTIONS_VERIFICATION_FAILED');
    assert.equal(neg3Err.reason, 'post_activation_rbac_verification_failed');
    assert.equal(neg3Err.recovery.rollbackAttempted, true);
    assert.equal(neg3Err.recovery.rollbackSucceeded, true);
    assert.equal(neg3Err.recovery.activeReleaseAfterRecovery, baselineRelease);
    assert.equal(neg3Err.recovery.activeDefinitionDigestAfterRecovery, baselineDigest);
    assert.equal(new Ontology(await mock.client.service('raw_definition', {})).digest, baselineDigest);
    assert.equal(
      adminStore.resourceGrants.some(
        (g) => g.subject === ownerOf('trading-operations-agent') && g.resource === 'MondayV3/function/QueryFactorFactoryStatus',
      ),
      false,
      'Rogue restrictedFunction grant must be stripped during automatic rollback',
    );
    assert.deepEqual(
      adminStore.securityMemberships,
      snapshotAdminBeforePrepare.securityMemberships,
      'Zero residual newly-inserted security_memberships may survive a rolled-back Neg 3 attempt',
    );
    assert.deepEqual(
      adminStore.organizationMembers,
      snapshotAdminBeforePrepare.organizationMembers,
      'Zero residual newly-inserted organization_members may survive a rolled-back Neg 3 attempt',
    );
  } finally {
    rmSync(outDir, { recursive: true, force: true });
  }
});

test('Blocker A & Blocker B: attempt-scoped CAS recovery ownership, historical job/receipt preservation, missing-identity write refusal, concurrent successor protection, and zero residual newly-inserted shared memberships', async () => {
  const loaded = loadBuiltMondayV3Package();
  const ownerOf = (name) => digest([ISSUER, TENANT, name]);
  const outDir = mkdtempSync(join(tmpdir(), 'monday-v3-cas-recovery-test-'));
  try {
    const packed = packApolloV3Release({ outDir, sourceSha: SHA_SOURCE });

    // -------------------------------------------------------------------------
    // Matrix 1 & 4A: Fresh-install quarantine preserves 100% of historical jobs/installations/receipts
    //                AND leaves ZERO residual newly-inserted security_memberships / organization_members!
    // -------------------------------------------------------------------------
    const freshMock = createMockFoundryClient({ loaded });
    await freshMock.client.service('create_organization', { id: 'monday', displayName: 'Monday' });
    const seededHistFresh = freshMock.seedHistoricalAuditState({ ontology: 'MondayV3' });
    const freshT0Store = {
      securityEpoch: 10,
      organizations: [{ id: 'monday', displayName: 'Monday', status: 'active' }],
      resourceGrants: [
        { subject: ownerOf('operator'), resource: 'MondayV2/function/SentinelV2', permission: 'execute_function' },
        { subject: ownerOf('portfolio-risk-agent'), resource: 'MondayV2/function/SentinelRiskV2', permission: 'execute_function' },
      ],
      objectPolicies: [
        { ontology: 'MondayV2', type: 'TradeOrder', policy: { markingsProperty: 'v2Markings', properties: {} } },
      ],
      securityMemberships: [
        { subject: ownerOf('operator'), kind: 'marking', name: 'v2-confidential-sentinel' },
        { subject: ownerOf('operator'), kind: 'group', name: 'v2-ops-sentinel' },
        // Note: portfolio-risk-agent and research-agent initially have ZERO V3 markings!
      ],
      organizationMembers: [
        { organizationId: 'monday', memberOwner: ownerOf('operator'), role: 'admin', addedBy: 't0-bootstrap' },
        // Note: portfolio-risk-agent and research-agent initially have ZERO organization_members rows!
      ],
    };
    const freshStore = structuredClone(freshT0Store);
    const getFreshPrincipal = async (principalName) => ({
      async call(fnName) {
        const subject = ownerOf(principalName);
        const hasGrant = (freshStore.resourceGrants ?? []).some(
          (g) => g.subject === subject && g.permission === 'execute_function' && g.resource === `MondayV3/function/${fnName}`,
        );
        if (!hasGrant) {
          const err = new Error('403 PermissionDenied');
          err.status = 403;
          throw err;
        }
        return { ok: true };
      },
    });

    let midAttemptInsertedCount = 0;
    let freshNegErr = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs(['--apollo-adapter', 'apply', 'site-fresh', packed.archiveSha256, packed.archivePath]),
        {
          getClient: async () => freshMock.client,
          adminStore: freshStore,
          getPrincipalClient: getFreshPrincipal,
          afterRoleReconciliation: async ({ roleGrants }) => {
            midAttemptInsertedCount =
              roleGrants.insertedSecurityMemberships.length + roleGrants.insertedOrganizationMembers.length;
            assert.ok(roleGrants.insertedOrganizationMembers.length >= 6, 'Newly inserted org members must be tracked mid-attempt');
            assert.ok(roleGrants.insertedSecurityMemberships.length > 0, 'Newly inserted V3 markings must be tracked mid-attempt');
            // Inject post-reconcile RBAC violation to trigger fresh-install quarantine
            freshStore.resourceGrants.push({
              subject: ownerOf('portfolio-risk-agent'),
              resource: 'MondayV3/function/QueryFactorFactoryStatus',
              permission: 'execute_function',
            });
          },
        },
      ),
      (err) => {
        freshNegErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.ok(midAttemptInsertedCount > 6);
    assert.equal(freshNegErr.recovery.rollbackAttempted, true);
    assert.equal(freshNegErr.recovery.rollbackSucceeded, true);
    assert.equal(freshNegErr.recovery.freshInstallQuarantined, true);

    // Every shared table in freshStore matches T0 row-by-row (0 residual markings/org memberships; pre-existing sentinels untouched)!
    assert.deepEqual(freshStore.resourceGrants, freshT0Store.resourceGrants);
    assert.deepEqual(freshStore.objectPolicies, freshT0Store.objectPolicies);
    assert.deepEqual(freshStore.securityMemberships, freshT0Store.securityMemberships);
    assert.deepEqual(freshStore.organizationMembers, freshT0Store.organizationMembers);
    assert.deepEqual(freshStore.organizations, freshT0Store.organizations);

    // Historical job, installation, and activation receipt on MondayV3 are 100% untouched!
    const freshSnapAfter = freshMock.snapshotCatalogState();
    assert.deepEqual(
      freshSnapAfter.jobs.find((j) => j.id === seededHistFresh.histJob.id),
      seededHistFresh.histJob,
      'Historical succeeded job must not be rewritten to failed during fresh-install quarantine',
    );
    assert.deepEqual(
      freshSnapAfter.installations.find((i) => i.id === seededHistFresh.histInst.id),
      seededHistFresh.histInst,
    );
    assert.deepEqual(
      freshSnapAfter.activationReceipts.find((r) => r.release === seededHistFresh.histReceipt.release),
      seededHistFresh.histReceipt,
    );

    // -------------------------------------------------------------------------
    // Matrix 3: Missing Recovery Identity Refuses All Writes (writesExecuted === 0, 0 rows altered)
    // -------------------------------------------------------------------------
    const snapBeforeMissing = freshMock.snapshotCatalogState();
    const storeBeforeMissing = structuredClone(freshStore);
    for (const missingCase of [
      { targetOntologyId: '', failedReleaseDigest: 'a'.repeat(64), failedInstallationId: 'inst-1', failedJobId: 'job-1' },
      { targetOntologyId: 'MondayV3', failedReleaseDigest: '', failedInstallationId: 'inst-1', failedJobId: 'job-1' },
      { targetOntologyId: 'MondayV3', failedReleaseDigest: 'a'.repeat(64), failedInstallationId: null, failedJobId: 'job-1' },
      { targetOntologyId: 'MondayV3', failedReleaseDigest: 'a'.repeat(64), failedInstallationId: 'inst-1', failedJobId: '' },
    ]) {
      const qRefused = await quarantineFailedFreshRestrictedInstall({
        controlClient: freshMock.client,
        loaded,
        deps: { adminStore: freshStore },
        ...missingCase,
      });
      assert.equal(qRefused.rollbackSucceeded, false);
      assert.equal(qRefused.writesExecuted, 0);
      assert.equal(qRefused.refusedReason, 'missing_recovery_identity');
    }
    for (const missingRbCase of [
      { targetOntologyId: '', failedReleaseDigest: 'a'.repeat(64), failedInstallationId: 'upg-2', failedJobId: 'bnd-2', baselineReleaseDigest: 'b'.repeat(64), baselineInstallationId: 'inst-1' },
      { targetOntologyId: 'MondayV3', failedReleaseDigest: null, failedInstallationId: 'upg-2', failedJobId: 'bnd-2', baselineReleaseDigest: 'b'.repeat(64), baselineInstallationId: 'inst-1' },
      { targetOntologyId: 'MondayV3', failedReleaseDigest: 'a'.repeat(64), failedInstallationId: '', failedJobId: 'bnd-2', baselineReleaseDigest: 'b'.repeat(64), baselineInstallationId: 'inst-1' },
      { targetOntologyId: 'MondayV3', failedReleaseDigest: 'a'.repeat(64), failedInstallationId: 'upg-2', failedJobId: null, baselineReleaseDigest: 'b'.repeat(64), baselineInstallationId: 'inst-1' },
      { targetOntologyId: 'MondayV3', failedReleaseDigest: 'a'.repeat(64), failedInstallationId: 'upg-2', failedJobId: 'bnd-2', baselineReleaseDigest: '', baselineInstallationId: 'inst-1' },
      { targetOntologyId: 'MondayV3', failedReleaseDigest: 'a'.repeat(64), failedInstallationId: 'upg-2', failedJobId: 'bnd-2', baselineReleaseDigest: 'b'.repeat(64), baselineInstallationId: '' },
    ]) {
      const rbRefused = await rollbackActivatedMondayV3Upgrade({
        controlClient: freshMock.client,
        orgClient: freshMock.client,
        loaded,
        deps: { adminStore: freshStore },
        ...missingRbCase,
      });
      assert.equal(rbRefused.rollbackSucceeded, false);
      assert.equal(rbRefused.writesExecuted, 0);
      assert.equal(rbRefused.refusedReason, 'missing_recovery_identity');
    }
    assert.deepEqual(freshMock.snapshotCatalogState(), snapBeforeMissing);
    assert.deepEqual(freshStore, storeBeforeMissing);

    // -------------------------------------------------------------------------
    // Matrix 2: Concurrent Successor Release Protection (CAS Conflict Refuses All Writes on BOTH Quarantine & Upgrade Rollback)
    // -------------------------------------------------------------------------
    // 2A. Fresh-install quarantine superseded by concurrent successor release right before recovery:
    const casFreshMock = createMockFoundryClient({ loaded });
    const casFreshStore = { securityEpoch: 1, resourceGrants: [], objectPolicies: [], securityMemberships: [], organizations: [], organizationMembers: [] };
    let snapAtConcurrentFresh = null;
    let storeAtConcurrentFresh = null;
    let concurrentFreshRel = null;
    let casFreshErr = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs(['--apollo-adapter', 'apply', 'site-cas-fresh', packed.archiveSha256, packed.archivePath]),
        {
          getClient: async () => casFreshMock.client,
          adminStore: casFreshStore,
          getPrincipalClient: async () => ({ async call() { return { ok: true }; } }),
          beforeRecovery: async () => {
            const succ = casFreshMock.simulateConcurrentSuccessorRelease({ ontology: 'MondayV3' });
            concurrentFreshRel = succ.succRel;
            snapAtConcurrentFresh = casFreshMock.snapshotCatalogState();
            storeAtConcurrentFresh = structuredClone(casFreshStore);
          },
        },
      ),
      (err) => {
        casFreshErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(casFreshErr.recovery.rollbackAttempted, true);
    assert.equal(casFreshErr.recovery.rollbackSucceeded, false);
    assert.equal(casFreshErr.recovery.writesExecuted, 0);
    assert.equal(casFreshErr.recovery.refusedReason, 'superseded_by_concurrent_release');
    assert.equal(casFreshErr.recovery.observedActiveRelease, concurrentFreshRel);
    assert.deepEqual(casFreshMock.snapshotCatalogState(), snapAtConcurrentFresh, 'Concurrent successor release catalog rows must be 100% untouched');
    assert.deepEqual(casFreshStore, storeAtConcurrentFresh, 'Concurrent successor release security rows must be 100% untouched');

    // 2B. Upgrade rollback superseded by concurrent successor release right before recovery:
    const casUpgMock = createMockFoundryClient({ loaded });
    const baselineSetupStore = { securityEpoch: 1, resourceGrants: [] };
    await runApolloAdapter(
      parseV3InstallArgs(['--apollo-adapter', 'apply', 'site-cas-upg', packed.archiveSha256, packed.archivePath]),
      {
        getClient: async () => casUpgMock.client,
        adminStore: baselineSetupStore,
        getPrincipalClient: async (p) => ({
          async call(fn) {
            const ok = baselineSetupStore.resourceGrants.some(
              (g) => g.subject === ownerOf(p) && g.permission === 'execute_function' && g.resource === `MondayV3/function/${fn}`,
            );
            if (!ok) {
              const e = new Error('403');
              e.status = 403;
              throw e;
            }
            return { ok: true };
          },
        }),
      },
    );
    const seededHistUpg = casUpgMock.seedHistoricalAuditState({ ontology: 'MondayV3' });
    casUpgMock.setInstalledConfigDigest('e'.repeat(64));
    const casUpgStore = structuredClone(baselineSetupStore);
    let snapAtConcurrentUpg = null;
    let storeAtConcurrentUpg = null;
    let concurrentUpgRel = null;
    let casUpgErr = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs(['--activate-upgrade', '--apply-roles', '--verify-rbac', '--apollo-adapter', 'apply', 'site-cas-upg', packed.archiveSha256, packed.archivePath]),
        {
          getClient: async () => casUpgMock.client,
          adminStore: casUpgStore,
          getPrincipalClient: async () => ({ async call() { return { ok: true }; } }),
          beforeRecovery: async () => {
            const succ = casUpgMock.simulateConcurrentSuccessorRelease({ ontology: 'MondayV3' });
            concurrentUpgRel = succ.succRel;
            snapAtConcurrentUpg = casUpgMock.snapshotCatalogState();
            storeAtConcurrentUpg = structuredClone(casUpgStore);
          },
        },
      ),
      (err) => {
        casUpgErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(casUpgErr.recovery.rollbackAttempted, true);
    assert.equal(casUpgErr.recovery.rollbackSucceeded, false);
    assert.equal(casUpgErr.recovery.writesExecuted, 0);
    assert.equal(casUpgErr.recovery.refusedReason, 'superseded_by_concurrent_release');
    assert.equal(casUpgErr.recovery.observedActiveRelease, concurrentUpgRel);
    assert.deepEqual(casUpgMock.snapshotCatalogState(), snapAtConcurrentUpg);
    assert.deepEqual(casUpgStore, storeAtConcurrentUpg);
    assert.deepEqual(
      casUpgMock.snapshotCatalogState().jobs.find((j) => j.id === seededHistUpg.histJob.id),
      seededHistUpg.histJob,
    );

    // -------------------------------------------------------------------------
    // Round-5 [P1-2]: Fresh-install quarantine with non-empty T0 MondayV3 resourceGrants
    //   (MondayV3 manage_definition + pre-existing AUTHORIZED execute_function + stale UNAUTHORIZED execute_function)
    //   -> 0 ReferenceError, rollbackSucceeded === true, authorized T0 grants preserved, stale unauthorized stripped!
    // -------------------------------------------------------------------------
    const p12Mock = createMockFoundryClient({ loaded });
    await p12Mock.client.service('create_organization', { id: 'monday', displayName: 'Monday' });
    const p12AuthorizedT0Grants = [
      { subject: ownerOf('operator'), resource: 'MondayV2/function/SentinelV2', permission: 'execute_function' },
      { subject: ownerOf('operator'), resource: 'MondayV3', permission: 'manage_definition' },
      { subject: ownerOf('operator'), resource: 'MondayV3/function/QueryFactorFactoryStatus', permission: 'execute_function' },
    ];
    const p12T0Store = {
      securityEpoch: 20,
      organizations: [{ id: 'monday', displayName: 'Monday', status: 'active' }],
      resourceGrants: [
        ...structuredClone(p12AuthorizedT0Grants),
        // Pre-existing stale unauthorized grant on restricted function must be stripped even on quarantine!
        { subject: ownerOf('trading-operations-agent'), resource: 'MondayV3/function/QueryFactorFactoryStatus', permission: 'execute_function' },
      ],
      objectPolicies: [
        { ontology: 'MondayV2', type: 'TradeOrder', policy: { markingsProperty: 'v2Markings', properties: {} } },
      ],
      securityMemberships: [
        { subject: ownerOf('operator'), kind: 'marking', name: 'v2-confidential-sentinel' },
      ],
      organizationMembers: [
        { organizationId: 'monday', memberOwner: ownerOf('operator'), role: 'admin', addedBy: 't0-bootstrap' },
      ],
    };
    const p12Store = structuredClone(p12T0Store);
    const getP12Principal = async (principalName) => ({
      async call(fnName) {
        const subject = ownerOf(principalName);
        const hasGrant = (p12Store.resourceGrants ?? []).some(
          (g) => g.subject === subject && g.permission === 'execute_function' && g.resource === `MondayV3/function/${fnName}`,
        );
        if (!hasGrant) {
          const err = new Error('403 PermissionDenied');
          err.status = 403;
          throw err;
        }
        return { ok: true };
      },
    });
    let p12Err = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs(['--apollo-adapter', 'apply', 'site-p1-2', packed.archiveSha256, packed.archivePath]),
        {
          getClient: async () => p12Mock.client,
          adminStore: p12Store,
          getPrincipalClient: getP12Principal,
          afterRoleReconciliation: async () => {
            p12Store.resourceGrants.push({
              subject: ownerOf('portfolio-risk-agent'),
              resource: 'MondayV3/function/QueryFactorFactoryStatus',
              permission: 'execute_function',
            });
          },
        },
      ),
      (err) => {
        p12Err = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(p12Err.recovery.rollbackAttempted, true);
    assert.equal(p12Err.recovery.rollbackSucceeded, true);
    assert.equal(p12Err.recovery.freshInstallQuarantined, true);
    assert.equal(p12Err.recovery.rollbackError, undefined);
    assert.deepEqual(
      p12Store.resourceGrants,
      p12AuthorizedT0Grants,
      'Pre-existing authorized T0 MondayV3 grants must be preserved and stale unauthorized grant stripped',
    );
    assert.deepEqual(p12Store.securityMemberships, p12T0Store.securityMemberships);
    assert.deepEqual(p12Store.organizationMembers, p12T0Store.organizationMembers);

    // -------------------------------------------------------------------------
    // Round-5 [P1-1]: Default fresh-install quarantine into a brand-new org (orgExists === false,
    //   NO --skip-automate, NO --skip-operations):
    //   Sub-case A: RBAC verification runs BEFORE Automate/Operations (0 workflows/rules provisioned on RBAC fail)
    //     and post-commit unpublication verification does NOT call org-scoped client on deleted org (rollbackSucceeded === true).
    //   Sub-case B: Failure AFTER Automate/Operations provisioning cleans all workflows/rules/views/sets/checks/policies
    //     and deletes newly-created org cleanly (rollbackSucceeded === true, orgExists === false, T0 === T_after).
    // -------------------------------------------------------------------------
    const brandNewOrg = 'monday-brand-new';
    const packedBrandNew = packApolloV3Release({
      outDir,
      sourceSha: SHA_SOURCE,
      customerId: brandNewOrg,
      organizationId: brandNewOrg,
      ontologyId: 'MondayV3BrandNew',
    });

    // Sub-case A: RBAC failure BEFORE Automate/Operations under default flags
    const p11AMock = createMockFoundryClient({ loaded });
    const p11AT0Store = {
      securityEpoch: 30,
      organizations: [],
      resourceGrants: [
        { subject: ownerOf('operator'), resource: 'MondayV3BrandNew', permission: 'manage_definition' },
        { subject: ownerOf('operator'), resource: 'MondayV3BrandNew/function/QueryFactorFactoryStatus', permission: 'execute_function' },
      ],
      objectPolicies: [],
      securityMemberships: [],
      organizationMembers: [],
    };
    const p11AStore = structuredClone(p11AT0Store);
    const getP11APrincipal = async (principalName) => ({
      async call(fnName) {
        const subject = ownerOf(principalName);
        const hasGrant = (p11AStore.resourceGrants ?? []).some(
          (g) => g.subject === subject && g.permission === 'execute_function' && g.resource === `MondayV3BrandNew/function/${fnName}`,
        );
        if (!hasGrant) {
          const err = new Error('403 PermissionDenied');
          err.status = 403;
          throw err;
        }
        return { ok: true };
      },
    });
    let workflowsBeforeRbacFailQuarantine = -1;
    let rulesBeforeRbacFailQuarantine = -1;
    let p11AErr = null;
    await assert.rejects(
      installMondayV3(
        parseV3InstallArgs([
          '--foundry-url', 'http://127.0.0.1:3313',
          '--token', 'tok',
          '--org', brandNewOrg,
          '--customer', brandNewOrg,
          '--ontology', 'MondayV3BrandNew',
          '--apply-roles',
          '--verify-rbac',
        ]),
        {
          getClient: async () => p11AMock.client.withOrganization(brandNewOrg).withOntology('MondayV3BrandNew'),
          adminStore: p11AStore,
          getPrincipalClient: getP11APrincipal,
          afterRoleReconciliation: async () => {
            p11AStore.resourceGrants.push({
              subject: ownerOf('market-intelligence-agent'),
              resource: 'MondayV3BrandNew/function/QueryFactorFactoryStatus',
              permission: 'execute_function',
            });
          },
          beforeRecovery: async () => {
            const snapMid = p11AMock.snapshotCatalogState();
            workflowsBeforeRbacFailQuarantine = snapMid.workflows.length;
            rulesBeforeRbacFailQuarantine = snapMid.rules.length;
          },
        },
      ),
      (err) => {
        p11AErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(workflowsBeforeRbacFailQuarantine, 0, 'verifyRestrictedFunctionsRbac must run BEFORE provisionAutomateRules');
    assert.equal(rulesBeforeRbacFailQuarantine, 0, 'verifyRestrictedFunctionsRbac must run BEFORE provisionAutomateRules');
    assert.equal(p11AErr.recovery.rollbackAttempted, true);
    assert.equal(p11AErr.recovery.rollbackSucceeded, true);
    assert.equal(p11AErr.recovery.freshInstallQuarantined, true);
    const snapAfterP11A = p11AMock.snapshotCatalogState();
    assert.equal(snapAfterP11A.orgs.some((o) => o.id === brandNewOrg), false);
    assert.equal(snapAfterP11A.workflows.length, 0);
    assert.equal(snapAfterP11A.rules.length, 0);
    assert.deepEqual(p11AStore.resourceGrants, p11AT0Store.resourceGrants);
    assert.deepEqual(p11AStore.securityMemberships, p11AT0Store.securityMemberships);
    assert.deepEqual(p11AStore.organizationMembers, p11AT0Store.organizationMembers);
    assert.deepEqual(p11AStore.organizations, p11AT0Store.organizations);

    // Sub-case B: RBAC passes, Automate & Operations provision under default flags, then post-Automate health check fails.
    //   Non-negotiable immutability rules:
    //   - Pre-existing unrelated workflows/revisions/publications/runs/graph receipts/enabled rules on the SAME ontology
    //     MUST remain 100% row-for-row intact (`T0 === T_after`)!
    //   - Attempt-created workflows/revisions/rules remain intact as immutable audit trail;
    //     ONLY attempt-created/enabled object_rules are disabled (`enabled = false`);
    //   - Newly-created org with immutable workflow/audit rows is preserved (never force-deleted),
    //     while newly-inserted organization_members & security_memberships are still 100% compensated;
    //   - Recovery explicitly & honestly reports incomplete revert (`recoveryComplete: false`,
    //     `rollbackSucceeded: false`, `recoveryStatus: 'quarantined_recovery_incomplete'`,
    //     `executionBlocked: true`, `immutableAuditPreserved: true`).
    const p11BMock = createMockFoundryClient({ loaded });
    const preSeededSameOnt = p11BMock.seedPreExistingUnrelatedAutomateAudit({
      ontology: 'MondayV3BrandNew',
      owner: 'org:monday-preexisting-owner',
    });
    const p11BT0Store = structuredClone(p11AT0Store);
    const p11BStore = structuredClone(p11BT0Store);
    const getP11BPrincipal = async (principalName) => ({
      async call(fnName) {
        const subject = ownerOf(principalName);
        const hasGrant = (p11BStore.resourceGrants ?? []).some(
          (g) => g.subject === subject && g.permission === 'execute_function' && g.resource === `MondayV3BrandNew/function/${fnName}`,
        );
        if (!hasGrant) {
          const err = new Error('403 PermissionDenied');
          err.status = 403;
          throw err;
        }
        return { ok: true };
      },
    });
    let workflowsBeforePostAutomateQuarantine = 0;
    let rulesBeforePostAutomateQuarantine = 0;
    let p11BErr = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs([
          '--org', brandNewOrg,
          '--customer', brandNewOrg,
          '--ontology', 'MondayV3BrandNew',
          '--apollo-adapter', 'apply', 'site-p1-1b', packedBrandNew.archiveSha256, packedBrandNew.archivePath,
        ]),
        {
          getClient: async () => p11BMock.client.withOrganization(brandNewOrg).withOntology('MondayV3BrandNew'),
          adminStore: p11BStore,
          getPrincipalClient: getP11BPrincipal,
          actionProbe: { action: 'SimulatedPostAutomateInvalidAction', input: {} },
          beforeRecovery: async () => {
            const snapMid = p11BMock.snapshotCatalogState();
            workflowsBeforePostAutomateQuarantine = snapMid.workflows.length;
            rulesBeforePostAutomateQuarantine = snapMid.rules.length;
          },
        },
      ),
      (err) => {
        p11BErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(workflowsBeforePostAutomateQuarantine, V3_AUTOMATE_RULES.length + 1);
    assert.equal(rulesBeforePostAutomateQuarantine, V3_AUTOMATE_RULES.length + 1);
    assert.equal(p11BErr.recovery.rollbackAttempted, true);
    assert.equal(p11BErr.recovery.recoveryComplete, false, 'Post-Automate quarantine MUST honestly report recoveryComplete=false');
    assert.equal(p11BErr.recovery.rollbackSucceeded, false, 'Post-Automate quarantine MUST NOT claim spotless rollbackSucceeded=true');
    assert.equal(p11BErr.recovery.recoveryStatus, 'quarantined_recovery_incomplete');
    assert.equal(p11BErr.recovery.executionBlocked, true);
    assert.equal(p11BErr.recovery.immutableAuditPreserved, true);
    assert.equal(p11BErr.recovery.freshInstallQuarantined, true);
    assert.equal(p11BErr.recovery.disabledAttemptRuleIds.length, V3_AUTOMATE_RULES.length);
    assert.ok(p11BErr.recovery.preservedAuditTables.includes('workflows'));
    assert.ok(p11BErr.recovery.preservedAuditTables.includes('workflow_revisions'));
    assert.ok(p11BErr.recovery.preservedAuditTables.includes('workflow_publications'));
    assert.ok(p11BErr.recovery.preservedAuditTables.includes('workflow_graph_receipts'));
    assert.ok(p11BErr.recovery.preservedAuditTables.includes('workflow_runs'));
    assert.ok(p11BErr.recovery.preservedAuditTables.includes('object_rules'));
    assert.ok(p11BErr.recovery.preservedAuditTables.includes('bundle_activation_receipts'));
    assert.deepEqual(p11BErr.recovery.preservedOrganizationIds, [brandNewOrg]);
    assert.ok(p11BErr.recovery.unrevertedArtifactIds.includes(`organization:${brandNewOrg}`));

    const snapAfterP11B = p11BMock.snapshotCatalogState();
    // Pre-existing unrelated rows on the SAME ontology are 100% row-for-row intact!
    assert.deepEqual(snapAfterP11B.workflows.find((w) => w.id === preSeededSameOnt.wf.id), preSeededSameOnt.wf);
    assert.deepEqual(snapAfterP11B.workflowRevisions.find((r) => r.workflowId === preSeededSameOnt.wf.id), preSeededSameOnt.rev);
    assert.deepEqual(snapAfterP11B.workflowPublications, [preSeededSameOnt.pub]);
    assert.deepEqual(snapAfterP11B.workflowGraphReceipts, [preSeededSameOnt.receipt]);
    assert.deepEqual(snapAfterP11B.workflowRuns, [preSeededSameOnt.run]);
    assert.deepEqual(snapAfterP11B.rules.find((r) => r.id === preSeededSameOnt.rule.id), preSeededSameOnt.rule);
    assert.equal(snapAfterP11B.rules.find((r) => r.id === preSeededSameOnt.rule.id).enabled, true, 'Pre-existing unrelated enabled rule must remain enabled');
    // Every attempt-created rule is disabled (enabled === false), while immutable attempt workflows/revisions remain intact!
    const attemptRulesAfterB = snapAfterP11B.rules.filter((r) => r.id !== preSeededSameOnt.rule.id);
    assert.equal(attemptRulesAfterB.length, V3_AUTOMATE_RULES.length);
    assert.ok(attemptRulesAfterB.every((r) => r.enabled === false), 'Every attempt-created rule must be disabled');
    assert.equal(snapAfterP11B.workflows.length, V3_AUTOMATE_RULES.length + 1, 'Immutable attempt workflows must remain preserved');
    assert.equal(snapAfterP11B.savedSets.length, 0, 'Exact attempt-created object_sets IDs are cleaned up');
    assert.ok(snapAfterP11B.healthChecks.every((h) => h.enabled === false), 'Attempt-created data health checks are disabled');
    // Brand-new org preserved due to immutable audit rows, while shared memberships & grants are 100% compensated!
    assert.equal(snapAfterP11B.orgs.some((o) => o.id === brandNewOrg), true);
    assert.deepEqual(p11BStore.resourceGrants, p11BT0Store.resourceGrants);
    assert.deepEqual(p11BStore.securityMemberships, p11BT0Store.securityMemberships);
    assert.deepEqual(p11BStore.organizationMembers, p11BT0Store.organizationMembers);
  } finally {
    rmSync(outDir, { recursive: true, force: true });
  }
});

test('Static Immutability Guard: scripts/install-monday-v3.mjs contains ZERO trigger bypasses and ZERO DELETE statements on immutable/append-only audit tables', () => {
  const installerSrc = readFileSync(new URL('../../scripts/install-monday-v3.mjs', import.meta.url), 'utf8');
  assert.doesNotMatch(installerSrc, /DISABLE\s+TRIGGER/i, 'scripts/install-monday-v3.mjs must NEVER contain DISABLE TRIGGER');
  assert.doesNotMatch(installerSrc, /ENABLE\s+TRIGGER/i, 'scripts/install-monday-v3.mjs must NEVER contain ENABLE TRIGGER');
  assert.doesNotMatch(installerSrc, /session_replication_role/i, 'scripts/install-monday-v3.mjs must NEVER contain session_replication_role');
  for (const immutableTable of [
    'workflow_graph_receipts',
    'workflow_publications',
    'workflow_revisions',
    'workflow_runs',
    'workflow_trial_receipts',
    'workflow_outcomes',
    'workflow_steps',
    'workflow_monitor_alerts',
    'workflow_monitor_reports',
    'workflow_monitor_schedule',
    'workflows',
    'object_rules',
    'bundle_activation_receipts',
    'solution_install_jobs',
    'solution_installations',
    'releases',
  ]) {
    assert.doesNotMatch(
      installerSrc,
      new RegExp(`DELETE\\s+FROM\\s+[^;\\n]*\\.${immutableTable}\\b`, 'i'),
      `scripts/install-monday-v3.mjs must NEVER DELETE from immutable/audit table ${immutableTable}`,
    );
  }
});
