// Unit and packaging tests for MondayV3 MDN-Apollo v0.7.0 packager, Site Rollout Adapter,
// and unified MDN Foundry SolutionPackage installer (`scripts/install-monday-v3.mjs`).
import assert from 'node:assert/strict';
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
  REQUIRED_V3_PACKAGE_FILES,
  runApolloAdapter,
} from '../../scripts/install-monday-v3.mjs';
import { V3_AUTOMATE_RULES } from '../automate/rules.mjs';

const SHA_SOURCE = 'a'.repeat(40);

function createMockFoundryClient({ loaded, strictLegacyEditPolicy = false }) {
  const orgs = [];
  const installations = new Map();
  const jobs = [];
  const workflows = new Map();
  const rules = new Map();
  const savedSets = new Map();
  const objectViews = new Map();
  const semanticIndexes = new Map();
  const computeEndpoints = new Map();
  const healthChecks = new Map();
  const editPolicies = new Map();
  const preparedUpgrades = new Map();
  const bundleEvaluations = new Map();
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
      switch (name) {
        case 'list_organizations':
          return { items: orgs };
        case 'create_organization':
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
          jobs.push({ id: `job-${id}`, targetOntology: rec.ontology, customerId: rec.customerId, solutionId: rec.solutionId, solutionConfigDigest: rec.solutionConfigDigest, state: 'installed' });
          activeOntologyDoc = resolved.resolvedDocument;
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
          activeOntologyDoc = prepared.resolvedDocument;
          return {
            installation: activated,
            ontologyRelease: activated.ontologyRelease,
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
          return activeOntologyDoc;
        case 'validate_action':
          return { valid: true, release: 'rel-inst-1' };
        case 'workflows':
          return { items: [...workflows.values()] };
        case 'save_workflow': {
          const id = input.id ?? `wf-${idSeq++}`;
          const row = { ...input, id, revision: (input.revision ?? 0) + 1 };
          workflows.set(row.name, row);
          return row;
        }
        case 'rules':
          return { items: [...rules.values()] };
        case 'save_rule': {
          lastRuleOrgScope = orgScope;
          const id = input.id ?? `rule-${idSeq++}`;
          const row = { ...input, id, revision: (input.revision ?? 0) + 1 };
          rules.set(row.name, row);
          return row;
        }
        case 'object_view': {
          const existing = objectViews.get(input.type);
          if (existing) return existing;
          return { type: input.type, title: input.type, properties: [], links: [], actions: [], revision: 0 };
        }
        case 'save_object_view': {
          const row = { ...input, revision: (input.revision ?? 0) + 1 };
          objectViews.set(row.type, row);
          return row;
        }
        case 'semantic_status': {
          const existing = semanticIndexes.get(input.name);
          if (!existing) {
            const err = new Error(`Semantic index ${input.name} not found`);
            err.status = 404;
            throw err;
          }
          return existing;
        }
        case 'semantic_configure': {
          const row = { ...input, release: 'rel-inst-1', autoIndex: false };
          semanticIndexes.set(row.name, row);
          return row;
        }
        case 'semantic_enable_auto_index': {
          const existing = semanticIndexes.get(input.name);
          if (existing) existing.autoIndex = true;
          return { name: input.name, state: 'active', backfill: Boolean(input.backfill) };
        }
        case 'list_sets': {
          const all = [...savedSets.values()];
          const start = input.cursor ? Number(input.cursor) : 0;
          const pageSize = Math.min(input.limit ?? 100, 4);
          const slice = all.slice(start, start + pageSize);
          const nextCursor = start + pageSize < all.length ? String(start + pageSize) : undefined;
          return { items: slice, ...(nextCursor ? { cursor: nextCursor } : {}) };
        }
        case 'save_set': {
          const id = input.id ?? `00000000-0000-4000-8000-${String(idSeq++).padStart(12, '0')}`;
          const row = { id, name: input.name, mode: input.mode, expression: input.set, readers: input.readers ?? [], revision: (input.revision ?? 0) + 1 };
          savedSets.set(row.name, row);
          return row;
        }
        case 'list_compute_endpoints':
          return { items: [...computeEndpoints.values()] };
        case 'register_compute_endpoint': {
          const parsed = registerComputeEndpointSchema.parse(input);
          const row = { id: `ep-${idSeq++}`, ...parsed };
          computeEndpoints.set(row.name, row);
          return row;
        }
        case 'list_data_health_checks':
          return { items: [...healthChecks.values()] };
        case 'register_data_health_check': {
          const row = { id: `hc-${idSeq++}`, ...input };
          healthChecks.set(row.name, row);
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
    getRule: (name) => rules.get(name),
    getEditPolicy: (type) => editPolicies.get(type),
    setInstalledConfigDigest(newDigest) {
      for (const rec of installations.values()) rec.solutionConfigDigest = newDigest;
    },
  };
}

test('MondayV3 SolutionPackage & Overlay seal deterministically and dry-run succeeds offline', async () => {
  const loaded = loadBuiltMondayV3Package();
  assert.deepEqual(Object.keys(loaded.files).sort(), [...REQUIRED_V3_PACKAGE_FILES].sort());
  assert.equal(loaded.ontologyPackage.document.id, 'MondayV3');
  assert.equal(loaded.ontologyPackage.version, '3.11.0');

  const pkg = buildMondayV3SolutionPackage({ loaded });
  assert.equal(pkg.format, 'mdn-solution-package-v1');
  assert.equal(pkg.solutionId, DEFAULT_V3_SOLUTION_ID);
  assert.equal(pkg.version, '3.11.0');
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
  assert.deepEqual(first.migration, { mode: 'online', reversible: true, minFromVersion: '2.5.0' });
});

test('packApolloV3Release produces content-addressed MDN-Apollo v0.7.0 archive conforming to contracts.md', () => {
  const outDir = mkdtempSync(join(tmpdir(), 'monday-v3-pack-test-'));
  const extractDir = mkdtempSync(join(tmpdir(), 'monday-v3-extract-test-'));
  try {
    const receipt = packApolloV3Release({ outDir, sourceSha: SHA_SOURCE, channel: 'rc' });
    assert.equal(receipt.format, 'mdn-apollo-pack-receipt-v1');
    assert.equal(receipt.solutionId, 'monday-v3');
    assert.equal(receipt.solutionVersion, '3.11.0');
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
    assert.equal(release.solutionVersion, '3.11.0');
    assert.equal(release.kind, 'solution');
    assert.equal(release.channel, 'rc');
    assert.equal(release.source, SHA_SOURCE);
    assert.match(release.foundry.version, /^\d+\.\d+\.\d+/);
    assert.equal(release.ontology.id, 'MondayV3');
    assert.equal(release.ontology.version, '3.11.0');
    assert.deepEqual(release.migration, { mode: 'online', reversible: true, minFromVersion: '2.5.0' });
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
  const mock = createMockFoundryClient({ loaded });
  const getClient = async () => mock.client;

  const outDir = mkdtempSync(join(tmpdir(), 'monday-v3-adapter-test-'));
  try {
    const packed = packApolloV3Release({ outDir, sourceSha: SHA_SOURCE });

    // 1. Fail closed if archive SHA-256 does not match.
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs(['--apollo-adapter', 'apply', 'monday-prod-site', '0'.repeat(64), packed.archivePath]),
        { getClient },
      ),
      /archive SHA-256 mismatch/i,
    );

    // 2. Apollo Site Rollout Adapter apply -> installs MondayV3 + provisions Automate + verifies readback.
    const applied = await runApolloAdapter(
      parseV3InstallArgs(['--apollo-adapter', 'apply', 'monday-prod-site', packed.archiveSha256, packed.archivePath]),
      { getClient },
    );
    assert.equal(applied.target, 'monday-prod-site');
    assert.equal(applied.digest, packed.archiveSha256);
    assert.equal(applied.installation.projection, 'MondayV3');
    assert.equal(applied.installation.components['monday-v3'], '3.11.0');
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

    // 3. Apollo Site Rollout Adapter verify -> pure readback verification (including dynamic Object Sets).
    const verified = await runApolloAdapter(
      parseV3InstallArgs(['--apollo-adapter', 'verify', 'monday-prod-site', packed.archiveSha256, packed.archivePath]),
      { getClient },
    );
    assert.equal(verified.manifest.action, 'verify-only');
    assert.equal(verified.manifest.verification.ok, true);
    assert.ok(verified.manifest.verification.checks.some((c) => c.name === 'operations_dynamic_sets' && c.ok));

    // 4. Direct second install -> idempotent noop with zero Automate & Dynamic Set revisions bumped.
    const second = await installMondayV3(parseV3InstallArgs([]), { getClient });
    assert.equal(second.action, 'noop-already-installed');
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

    // 5. Digest drift triggers native prepare_solution_upgrade.
    mock.setInstalledConfigDigest('f'.repeat(64));
    const upgraded = await installMondayV3(parseV3InstallArgs([]), { getClient });
    assert.equal(upgraded.action, 'upgrade-prepared');
    assert.equal(upgraded.verification.ok, true);

    // 6. Fail-closed: if a target Foundry engine rejects per-property propertyPolicies, installer rejects rather than silently freezing fields under blanket user_wins.
    const legacyMock = createMockFoundryClient({ loaded, strictLegacyEditPolicy: true });
    await assert.rejects(
      installMondayV3(parseV3InstallArgs([]), { getClient: async () => legacyMock.client }),
      (err) => err?.status === 400,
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
  // Existing NBA shock & P0-P2 read-only functions retain zero-regression permissions
  for (const p of ['market-intelligence-agent', 'research-agent', 'independent-evaluator', 'operator']) {
    assert.equal(hasFnGrant(p, 'InspectPreGameShockOpportunities'), true);
  }
  for (const fn of ['QueryResearchKnowledgeNetwork', 'QueryFactorAssets', 'QueryModelFactorLineage']) {
    assert.equal(hasFnGrant('research-agent', fn), true);
    assert.equal(hasFnGrant('independent-evaluator', fn), true);
    assert.equal(hasFnGrant('operator', fn), true);
  }

  // SQL generation rejects unsafe schema identifiers and scopes managed deletes strictly to target Ontology
  assert.throws(
    () => buildMondayV3RoleReconciliationSql(plan, { pgSchema: 'bad-schema; DROP TABLE x' }),
    /Invalid PostgreSQL schema identifier/,
  );
  const sql = buildMondayV3RoleReconciliationSql(plan, { pgSchema: 'eigos_monday' });
  assert.match(sql, /DELETE FROM "eigos_monday"\.resource_grants g\s+USING rules r/);
  assert.match(sql, /resource = 'MondayV3' OR resource LIKE 'MondayV3\/%'/);
  assert.match(sql, /pg_notify\('eigos_security_epoch'/);

  // 3. Official upgrade path (--activate-upgrade --apply-roles --verify-rbac):
  //    Simulates upgrading an existing pre-P3 installation holding stale over-broad execute_function grants
  //    (across all 7 principals + group:eigos-members) plus coexisting MondayV2 grants.
  const mock = createMockFoundryClient({ loaded });
  const getClient = async () => mock.client;
  const adminStore = {
    securityEpoch: 10,
    resourceGrants: [
      // Coexisting MondayV2 grant that MUST survive untouched
      { subject: ownerOf('research-agent'), resource: 'MondayV2/function/ListStudies', permission: 'execute_function' },
      { subject: ownerOf('trading-operations-agent'), resource: 'MondayV2/object/Order', permission: 'view_objects' },
      // Stale pre-upgrade broad execute_function grants across all 7 principals + group:eigos-members
      ...['QueryFactorFactoryStatus', 'CanRecordFactorFactoryRun', 'CanReviewFactorCandidateAdmission'].flatMap((fn) => [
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
  };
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

  const outDir = mkdtempSync(join(tmpdir(), 'monday-v3-upgrade-rbac-test-'));
  try {
    const packed = packApolloV3Release({ outDir, sourceSha: SHA_SOURCE });
    // Install baseline receipt, then simulate pre-P3 config digest drift
    await installMondayV3(parseV3InstallArgs([]), { getClient });
    mock.setInstalledConfigDigest('9'.repeat(64));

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
    // 4 denied on QueryFactorFactoryStatus + 5 denied on CanRecordFactorFactoryRun + 5 denied on CanReviewFactorCandidateAdmission + 3 group:eigos-members = 17 revoked!
    assert.equal(upgraded.manifest.roleGrants.revokedStaleGrantsCount, 17);
    assert.equal(upgraded.manifest.roleGrants.securityEpoch, '11');
    const rbacCheck = upgraded.manifest.verification.checks.find((c) => c.name === 'restricted_functions_rbac');
    assert.ok(rbacCheck?.ok);
    assert.equal(rbacCheck.probesExecuted, 14);
    assert.equal(rbacCheck.denied403Verified, 14);

    // Coexisting MondayV2 grants MUST remain intact!
    assert.equal(
      adminStore.resourceGrants.some(
        (g) => g.subject === ownerOf('research-agent') && g.resource === 'MondayV2/function/ListStudies',
      ),
      true,
    );
    assert.equal(
      adminStore.resourceGrants.some(
        (g) => g.subject === ownerOf('trading-operations-agent') && g.resource === 'MondayV2/object/Order',
      ),
      true,
    );

    // Re-running apply-roles is idempotent (0 stale grants left to revoke)
    const idempotent = await installMondayV3(
      parseV3InstallArgs(['--apply-roles', '--verify-rbac']),
      { getClient, getPrincipalClient, adminStore },
    );
    assert.equal(idempotent.action, 'noop-already-installed');
    assert.equal(idempotent.roleGrants.revokedStaleGrantsCount, 0);
    assert.equal(idempotent.verification.ok, true);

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
