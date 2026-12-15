// V2 P7 unit tests:
// 1. Unified MDN Foundry SolutionPackage installer (`install-unified-foundry.mjs`), MDN-Apollo manifest determinism,
//    org/ontology namespace parameterization across all 5 workstation CLIs (`foundry-target.mjs`).
// 2. RSI Research additions: `LearningDirective`, `RecordLearningDirective`, `SupersedeLearningDirective`,
//    least-privilege RBAC, `PlanAddressesActiveDirectives`, `ZeroFitEvidenceExists`, and idempotent `seed-rsi-directives.mjs`.
// 3. Shell-free read-only `aliyun.mjs` discovery adapter: strict `bybit-100usd-paper-tokyo` allowlist,
//    fail-closed `eigos-tokyo-mvp` exclusion at query/filter/post-parse layers, and public/private IPv4/IPv6 + AccessKeyId redaction.
import assert from 'node:assert/strict';
import { AUTOMATE_RULES } from '../automate/rules.mjs';
import { execFile } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { parseColabComputeArgs } from '../../scripts/colab-compute.mjs';
import { parseArgs as parseDiscoverArgs } from '../../scripts/discover.mjs';
import { OntologyError } from '../../scripts/environment.mjs';
import {
  buildMondayV2Overlay, buildMondayV2SolutionPackage, DEFAULT_ACTION_VALIDATION_PROBE,
  installUnifiedFoundry, isRuntimeDriftError, loadBuiltMondayV2Package, parseInstallArgs,
  probeActionValidation,
} from '../../scripts/install-unified-foundry.mjs';
import { parseMigrateArgs } from '../../scripts/migrate-v1.mjs';
import { parseOntologyV2Args } from '../../scripts/ontology-v2.mjs';
import {
  parseSeedDirectivesArgs, RSI_DIRECTIVES_2026_12_06, seedRsiDirectives,
} from '../../scripts/seed-rsi-directives.mjs';
import { parseDomainArgs } from '../../scripts/sync-domains.mjs';
import { guards, register } from '../implementation.mjs';
import {
  ALIYUN, ALIYUN_ALLOWED_INSTANCE_NAMES, ALIYUN_EXCLUDED_INSTANCE_NAMES,
  aliyunRows, assertAllowedInstanceNames, discoverAliyun, filterAliyunInstances, parseAliyunVersion,
} from '../integrations/aliyun.mjs';
import { allowListed, runner } from '../integrations/cli.mjs';
import { discoverAndSync, fixtureExec } from '../integrations/discover.mjs';
import {
  connectionOptionsFromInventoryUrl, readBearerToken, unifiedClient,
} from '../integrations/foundry-target.mjs';
import { buildWriteRunSql, validateCatalogueRows } from '../integrations/inventory.mjs';
import { assertNoIpAddresses, assertNoSecrets, redactAllIps } from '../integrations/redact.mjs';
import { document } from '../ontology/index.mjs';

const model = new Ontology(document);
const roles = JSON.parse(readFileSync(new URL('../policies/roles.json', import.meta.url), 'utf8'));

const SHA_A = 'a'.repeat(64);
const SHA_B = 'b'.repeat(64);
const AT = '2026-12-07T06:00:00.000Z';

function mockObjects(records = {}, links = {}) {
  return {
    async read(ref) {
      const hit = records[`${ref.type}:${ref.id}`];
      if (!hit) throw Object.assign(new Error(`Not found: ${ref.type}:${ref.id}`), { name: 'NotFound', status: 404 });
      return { ref, revision: hit.revision ?? 1, properties: hit.properties ?? hit };
    },
    async follow(ref, nav) {
      const key = `${ref.type}:${ref.id}:${nav}`;
      return (links[key] ?? []).map(item => (item.ref ? item : { ref: { type: item.type, id: item.id }, properties: item.properties ?? {} }));
    },
    async query({ type }) {
      const prefix = `${type}:`;
      const items = Object.entries(records)
        .filter(([k]) => k.startsWith(prefix))
        .map(([k, v]) => ({ ref: { type, id: k.slice(prefix.length) }, properties: v.properties ?? v }));
      return { items };
    },
  };
}

// ============================================================================
// Part A: Unified MDN Foundry Installer & Workstation CLI Parameterization
// ============================================================================

test('install-unified-foundry seals pure MondayV2 SolutionPackage and emits deterministic MDN-Apollo manifest in dry-run', async () => {
  const loaded = loadBuiltMondayV2Package();
  assert.equal(loaded.ontologyPackage.ontology, 'MondayV2');
  assert.equal(loaded.automateSpecs.length, AUTOMATE_RULES.length);

  const pkg = buildMondayV2SolutionPackage({ loaded });
  assert.equal(pkg.format, 'mdn-solution-package-v1');
  assert.equal(pkg.solutionId, 'monday-v2');
  assert.match(pkg.packageDigest, /^[a-f0-9]{64}$/);
  assert.ok(pkg.views.some(v => v.id === 'learning-directives'));

  const overlay = buildMondayV2Overlay({ loaded, customerId: 'monday', organizationId: 'monday', ontologyId: 'MondayV2' });
  assert.equal(overlay.format, 'mdn-solution-overlay-v1');
  assert.equal(overlay.organizationId, 'monday');
  assert.equal(overlay.ontologyId, 'MondayV2');

  const opts = parseInstallArgs([
    '--foundry-url', 'https://foundry.example.internal',
    '--org', 'monday',
    '--ontology', 'MondayV2',
    '--dry-run',
  ]);
  const first = await installUnifiedFoundry(opts);
  const second = await installUnifiedFoundry(opts);

  assert.equal(first.format, 'mdn-apollo-solution-release-v1');
  assert.equal(first.apolloCompatible, true);
  assert.equal(first.runtimeVendorTgzRequired, false);
  assert.equal(first.action, 'dry-run');
  assert.equal(first.target.organizationId, 'monday');
  assert.equal(first.target.ontologyId, 'MondayV2');
  assert.match(first.manifestSha256, /^[a-f0-9]{64}$/);
  assert.equal(first.manifestSha256, second.manifestSha256, 'MDN-Apollo manifest digest is deterministic');
  assert.equal(first.digests.packageDigest, pkg.packageDigest);
  assert.equal(first.files.length, 5);
});

test('install-unified-foundry handles install, idempotent noop, upgrade-prepared, and verify-only flows via native services', async () => {
  const loaded = loadBuiltMondayV2Package();
  const state = {
    orgs: [],
    installations: [],
    jobs: [],
    workflows: [],
    rules: [],
    rawDef: null,
  };
  const calls = [];
  const makeMockClient = (org = 'monday', ont = 'MondayV2') => ({
    withOrganization: nextOrg => makeMockClient(nextOrg, ont),
    withOntology: nextOnt => makeMockClient(org, nextOnt),
    async service(name, input = {}) {
      calls.push({ name, org, ont, input });
      if (name === 'list_organizations') return { items: state.orgs };
      if (name === 'create_organization') {
        state.orgs.push({ id: input.id, displayName: input.displayName, status: 'active' });
        return { id: input.id };
      }
      if (name === 'list_solution_installations') return { items: state.installations };
      if (name === 'get_solution_installation') return state.installations.find(i => i.id === input.installationId);
      if (name === 'list_solution_install_jobs') return { items: state.jobs };
      if (name === 'install_solution_package') {
        const existing = state.installations.find(i => i.state === 'installed' && i.ontology === input.overlay.ontologyId);
        if (existing) {
          return { installation: existing, ontologyRelease: existing.ontologyRelease, bundleDigest: existing.bundleDigest };
        }
        const resolvedOnt = structuredClone(input.package.ontologyPackage.document);
        resolvedOnt.id = input.overlay.ontologyId ?? resolvedOnt.id;
        state.rawDef = resolvedOnt;
        const compiled = new Ontology(resolvedOnt);
        const rec = {
          id: '11111111-1111-4111-8111-111111111111',
          owner: `org:${input.overlay.organizationId}`,
          customerId: input.overlay.customerId,
          ontology: resolvedOnt.id,
          solutionId: input.package.solutionId,
          solutionVersion: input.package.version,
          packageDigest: input.package.packageDigest,
          solutionConfigDigest: loaded ? buildMondayV2Overlay({ loaded, organizationId: input.overlay.organizationId, ontologyId: resolvedOnt.id }) && '' : '',
          ontologyRelease: compiled.digest,
          bundleDigest: SHA_A,
          state: 'installed',
        };
        // Read exact config digest from resolveSolutionForCustomer via packageSolution result stored in test below.
        rec.solutionConfigDigest = expectedConfigDigest;
        state.installations.push(rec);
        state.jobs.push({
          ontology: resolvedOnt.id,
          customerId: input.overlay.customerId,
          solutionId: input.package.solutionId,
          solutionConfigDigest: rec.solutionConfigDigest,
          state: 'installed',
          installationId: rec.id,
        });
        return { installation: rec, ontologyRelease: rec.ontologyRelease, bundleDigest: rec.bundleDigest };
      }
      if (name === 'prepare_solution_upgrade') {
        const rec = {
          id: '22222222-2222-4222-8222-222222222222',
          owner: `org:${input.overlay.organizationId}`,
          customerId: input.overlay.customerId,
          ontology: input.overlay.ontologyId,
          solutionId: input.package.solutionId,
          solutionVersion: input.package.version,
          packageDigest: input.package.packageDigest,
          solutionConfigDigest: expectedConfigDigest,
          ontologyRelease: SHA_B,
          bundleDigest: SHA_B,
          state: 'upgrade_prepared',
        };
        return { installation: rec, preparedRelease: SHA_B, bundleDigest: SHA_B };
      }
      if (name === 'raw_definition') return state.rawDef;
      if (name === 'validate_action') {
        assert.equal(input.action, DEFAULT_ACTION_VALIDATION_PROBE.action);
        return {
          valid: true,
          phase: 'submission',
          action: input.action,
          release: state.installations[0]?.ontologyRelease ?? SHA_A,
        };
      }
      if (name === 'workflows') return { items: state.workflows };
      if (name === 'save_workflow') {
        const idx = state.workflows.findIndex(w => w.name === input.name);
        const item = { ...input, id: input.id ?? `wf-${state.workflows.length + 1}`, revision: (input.revision ?? 0) + 1 };
        if (idx >= 0) state.workflows[idx] = item; else state.workflows.push(item);
        return item;
      }
      if (name === 'rules') return { items: state.rules };
      if (name === 'save_rule') {
        const idx = state.rules.findIndex(r => r.name === input.name);
        const item = { ...input, id: input.id ?? `rule-${state.rules.length + 1}`, revision: (input.revision ?? 0) + 1 };
        if (idx >= 0) state.rules[idx] = item; else state.rules.push(item);
        return item;
      }
      throw new Error(`Unexpected service call: ${name}`);
    },
  });

  const baseOpts = parseInstallArgs(['--foundry-url', 'https://foundry.example.internal', '--org', 'monday', '--ontology', 'MondayV2']);
  const dry = await installUnifiedFoundry({ ...baseOpts, dryRun: true });
  const expectedConfigDigest = dry.digests.solutionConfigDigest;

  // 1. Fresh install creates org, installs SolutionPackage, provisions Automate rules, and verifies readback.
  const installed = await installUnifiedFoundry(baseOpts, { getClient: async () => makeMockClient() });
  assert.equal(installed.action, 'install');
  assert.equal(installed.verification.ok, true);
  assert.equal(installed.automate.workflowsSaved, loaded.automateSpecs.length);
  assert.equal(installed.automate.rulesSaved, loaded.automateSpecs.length);

  // 2. Second run is an idempotent no-op with zero workflow/rule revisions bumped.
  const second = await installUnifiedFoundry(baseOpts, { getClient: async () => makeMockClient() });
  assert.equal(second.action, 'noop-already-installed');
  assert.equal(second.verification.ok, true);
  assert.equal(second.automate.workflowsSaved, 0);
  assert.equal(second.automate.rulesSaved, 0);
  assert.equal(second.automate.unchanged, loaded.automateSpecs.length);

  // 3. --verify-only performs pure readback verification including live validate_action probe.
  const verified = await installUnifiedFoundry({ ...baseOpts, verifyOnly: true }, { getClient: async () => makeMockClient() });
  assert.equal(verified.action, 'verify-only');
  assert.equal(verified.verification.ok, true);
  assert.equal(verified.verification.runtimeDrifted, false);
  assert.equal(
    verified.verification.checks.find(c => c.name === 'live_action_validation')?.ok,
    true,
  );

  // 4. Digest change triggers prepare_solution_upgrade instead of overwriting live install.
  state.installations[0].solutionConfigDigest = '0'.repeat(64);
  const upgraded = await installUnifiedFoundry(baseOpts, { getClient: async () => makeMockClient() });
  assert.equal(upgraded.action, 'upgrade-prepared');
  assert.equal(upgraded.verification.ok, true);
  assert.equal(upgraded.installation.bundleDigest, SHA_B);
});

test('install-unified-foundry --verify-only fails loudly on 409 Historical Actions are read-only and passes on 200 (API + CLI subprocess)', async () => {
  const loaded = loadBuiltMondayV2Package();
  const dry = await installUnifiedFoundry(parseInstallArgs([
    '--foundry-url', 'https://foundry.example.internal', '--org', 'monday', '--ontology', 'MondayV2', '--dry-run',
  ]));
  const expectedConfigDigest = dry.digests.solutionConfigDigest;
  const hostRuntimeId = 'b'.repeat(64);
  const activeRelease = 'c'.repeat(64);
  let drifted = true;

  const server = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {};
    const send = (status, payload) => {
      res.writeHead(status, { 'content-type': 'application/json' });
      res.end(JSON.stringify(payload));
    };
    if (req.method === 'GET' && req.url === '/health') {
      return send(200, { status: 'ok', implementationDigest: hostRuntimeId });
    }
    if (req.method === 'POST' && req.url?.startsWith('/ontology/services/')) {
      const op = req.url.slice('/ontology/services/'.length);
      if (op === 'list_organizations') return send(200, { items: [{ id: 'monday', status: 'active' }] });
      if (op === 'list_solution_installations') {
        return send(200, {
          items: [{
            id: '11111111-1111-4111-8111-111111111111',
            owner: 'org:monday',
            customerId: 'monday',
            ontology: 'MondayV2',
            solutionId: 'monday-v2',
            solutionVersion: loaded.ontologyPackage.version,
            packageDigest: dry.digests.packageDigest,
            solutionConfigDigest: expectedConfigDigest,
            ontologyRelease: activeRelease,
            bundleDigest: SHA_A,
            state: 'installed',
          }],
        });
      }
      if (op === 'list_solution_install_jobs') {
        return send(200, {
          items: [{
            ontology: 'MondayV2',
            customerId: 'monday',
            solutionId: 'monday-v2',
            solutionConfigDigest: expectedConfigDigest,
            state: 'installed',
          }],
        });
      }
      if (op === 'raw_definition') return send(200, loaded.ontologyPackage.document);
      if (op === 'workflows') {
        return send(200, { items: loaded.automateSpecs.map((s, idx) => ({ id: `wf-${idx}`, revision: 1, ...s.workflow })) });
      }
      if (op === 'rules') {
        return send(200, { items: loaded.automateSpecs.map((s, idx) => ({ id: `r-${idx}`, revision: 1, workflow: `wf-${idx}`, ...s.rule })) });
      }
      if (op === 'validate_action') {
        if (drifted) return send(409, { error: 'Historical Actions are read-only' });
        return send(200, { valid: true, phase: 'submission', action: body.action, release: activeRelease });
      }
    }
    return send(404, { error: `Unhandled ${req.method} ${req.url}` });
  });

  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  const baseUrl = `http://127.0.0.1:${port}`;
  const scriptPath = fileURLToPath(new URL('../../scripts/install-unified-foundry.mjs', import.meta.url));
  const runCli = args => new Promise(resolve => {
    execFile(process.execPath, [scriptPath, ...args], { encoding: 'utf8' }, (error, stdout, stderr) => {
      resolve({ status: error ? (typeof error.code === 'number' ? error.code : 1) : 0, stdout, stderr });
    });
  });

  try {
    // 1. When validate_action returns 409 Historical Actions are read-only, --verify-only MUST fail non-zero with runtimeId drift diagnosis.
    const failedCli = await runCli([
      '--foundry-url', baseUrl,
      '--org', 'monday',
      '--ontology', 'MondayV2',
      '--token', 'test-token',
      '--verify-only',
    ]);
    assert.equal(failedCli.status, 1, `Expected exit 1 on 409 drift, got ${failedCli.status}: stderr=${failedCli.stderr}`);
    assert.match(failedCli.stderr, /runtimeId drift/i);
    assert.match(failedCli.stderr, /Historical Actions are read-only/i);
    const failedManifest = JSON.parse(failedCli.stdout);
    assert.equal(failedManifest.verification.ok, false);
    assert.equal(failedManifest.verification.runtimeDrifted, true);
    const actionCheck = failedManifest.verification.checks.find(c => c.name === 'live_action_validation');
    assert.equal(actionCheck?.ok, false);
    assert.match(actionCheck?.detail ?? '', /409 Historical Actions are read-only/);
    assert.match(actionCheck?.detail ?? '', new RegExp(hostRuntimeId));

    // 2. Once validate_action returns 200, --verify-only MUST pass with exit code 0.
    drifted = false;
    const passedCli = await runCli([
      '--foundry-url', baseUrl,
      '--org', 'monday',
      '--ontology', 'MondayV2',
      '--token', 'test-token',
      '--verify-only',
    ]);
    assert.equal(passedCli.status, 0, `Expected exit 0 on 200 validate_action, got ${passedCli.status}: stderr=${passedCli.stderr}`);
    const passedManifest = JSON.parse(passedCli.stdout);
    assert.equal(passedManifest.verification.ok, true);
    assert.equal(passedManifest.verification.runtimeDrifted, false);
    assert.equal(passedManifest.verification.activeRelease, activeRelease);
    const okCheck = passedManifest.verification.checks.find(c => c.name === 'live_action_validation');
    assert.equal(okCheck?.ok, true);
    assert.match(okCheck?.detail ?? '', /status=200 valid=true/);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
});

test('install-unified-foundry performs drift-aware in-place rebind on 409 runtimeId drift and stays a true no-op when runtimeId matches', async () => {
  const loaded = loadBuiltMondayV2Package();
  const baseOpts = parseInstallArgs(['--foundry-url', 'https://foundry.example.internal', '--org', 'monday', '--ontology', 'MondayV2']);
  const dry = await installUnifiedFoundry({ ...baseOpts, dryRun: true });
  const expectedConfigDigest = dry.digests.solutionConfigDigest;

  const projectionId = '3eadad01-06a9-412f-abbd-0755b904f1be';
  const oldRelease = '4'.repeat(64);
  const newRelease = '9'.repeat(64);
  const newBundleDigest = 'd'.repeat(64);
  const hostRuntimeId = 'f'.repeat(64);

  const state = {
    orgs: [{ id: 'monday', status: 'active' }],
    activeRelease: oldRelease,
    activeRuntimeId: '0'.repeat(64), // drifted relative to hostRuntimeId
    installations: [{
      id: '5bf90459-1cca-493a-b024-d587c6bfb5dd',
      owner: 'org:monday',
      customerId: 'monday',
      ontology: 'MondayV2',
      solutionId: 'monday-v2',
      solutionVersion: loaded.ontologyPackage.version,
      packageDigest: dry.digests.packageDigest,
      solutionConfigDigest: expectedConfigDigest,
      ontologyRelease: oldRelease,
      bundleDigest: SHA_A,
      state: 'installed',
    }],
    jobs: [{
      ontology: 'MondayV2',
      customerId: 'monday',
      solutionId: 'monday-v2',
      solutionConfigDigest: expectedConfigDigest,
      state: 'installed',
    }],
    workflows: loaded.automateSpecs.map((s, idx) => ({ id: `wf-${idx + 1}`, revision: 1, ...s.workflow })),
    rules: loaded.automateSpecs.map((s, idx) => ({ id: `rule-${idx + 1}`, revision: 1, workflow: `wf-${idx + 1}`, ...s.rule })),
    branches: [],
    bundles: [],
    evaluations: [],
  };

  let calls = [];
  const makeMockClient = (org = 'monday', ont = 'MondayV2') => ({
    withOrganization: nextOrg => makeMockClient(nextOrg, ont),
    withOntology: nextOnt => makeMockClient(org, nextOnt),
    async service(name, input = {}) {
      calls.push({ name, org, ont, input });
      if (name === 'list_organizations') return { items: state.orgs };
      if (name === 'list_solution_installations') return { items: state.installations };
      if (name === 'get_solution_installation') return state.installations.find(i => i.id === input.installationId);
      if (name === 'list_solution_install_jobs') return { items: state.jobs };
      if (name === 'raw_definition') return loaded.ontologyPackage.document;
      if (name === 'workflows') return { items: state.workflows };
      if (name === 'rules') return { items: state.rules };
      if (name === 'validate_action') {
        if (state.activeRuntimeId !== hostRuntimeId) {
          throw new OntologyError(409, { error: 'Historical Actions are read-only' });
        }
        return { valid: true, phase: 'submission', action: input.action, release: state.activeRelease };
      }
      if (name === 'create_branch') {
        const b = { id: '42b091ca-d812-4074-959b-7a9a5daccb57', revision: 1, base_release: state.activeRelease, name: input.name };
        state.branches.push(b);
        return b;
      }
      if (name === 'prepare_branch') {
        return { id: input.id, revision: input.revision + 1, state: 'submitted', release: newRelease, projection: projectionId };
      }
      if (name === 'create_candidate_bundle') {
        const bdl = { bundleDigest: newBundleDigest, state: 'draft', ontologyRelease: input.ontologyRelease };
        state.bundles.push(bdl);
        return bdl;
      }
      if (name === 'record_bundle_evaluation') {
        state.evaluations.push(input);
        return { bundleState: 'approved', passed: input.passed };
      }
      if (name === 'evaluate_bundle_gate') {
        const ok = state.evaluations.some(e => e.bundleDigest === input.bundleDigest && e.policy === 'monday_v2_static_check' && e.passed);
        return { bundleDigest: input.bundleDigest, passed: ok };
      }
      if (name === 'review_branch') {
        return { id: input.id, revision: input.revision + 1, state: 'approved', release: input.release };
      }
      if (name === 'merge_branch') {
        state.activeRelease = input.release;
        state.activeRuntimeId = hostRuntimeId;
        return { id: input.id, revision: input.revision + 1, state: 'merged', release: input.release };
      }
      throw new Error(`Unexpected service call: ${name}`);
    },
  });

  const getHealth = async () => ({ status: 'ok', implementationDigest: hostRuntimeId });

  // 0. Sanity-check helper classification and --no-rebind-if-drifted opt-out.
  assert.equal(isRuntimeDriftError(new OntologyError(409, { error: 'Historical Actions are read-only' })), true);
  assert.equal(isRuntimeDriftError(new OntologyError(403, { error: 'Permission denied' })), false);
  const noRebind = await installUnifiedFoundry(
    parseInstallArgs(['--foundry-url', 'https://foundry.example.internal', '--org', 'monday', '--ontology', 'MondayV2', '--no-rebind-if-drifted']),
    { getClient: async () => makeMockClient(), getHealth },
  );
  assert.equal(noRebind.action, 'noop-already-installed');
  assert.equal(noRebind.verification.ok, false);
  assert.equal(noRebind.verification.runtimeDrifted, true);
  assert.equal(state.branches.length, 0, '--no-rebind-if-drifted must not mutate branches');

  // 1. Default install:unified detects 409 runtimeId drift despite identical solutionConfigDigest and rebinds in-place!
  calls = [];
  const rebound = await installUnifiedFoundry(baseOpts, { getClient: async () => makeMockClient(), getHealth });
  assert.equal(rebound.action, 'rebind-runtime-in-place');
  assert.equal(rebound.rebind.projection, projectionId);
  assert.equal(rebound.rebind.previousRelease, oldRelease);
  assert.equal(rebound.rebind.ontologyRelease, newRelease);
  assert.equal(rebound.rebind.bundleDigest, newBundleDigest);
  assert.equal(rebound.rebind.runtimeId, hostRuntimeId);
  assert.equal(rebound.verification.ok, true);
  assert.equal(rebound.verification.runtimeDrifted, false);
  assert.equal(rebound.verification.activeRelease, newRelease);
  assert.deepEqual(
    calls.filter(c => ['create_branch', 'prepare_branch', 'create_candidate_bundle', 'record_bundle_evaluation', 'evaluate_bundle_gate', 'review_branch', 'merge_branch'].includes(c.name)).map(c => c.name),
    ['create_branch', 'prepare_branch', 'create_candidate_bundle', 'record_bundle_evaluation', 'evaluate_bundle_gate', 'review_branch', 'merge_branch'],
  );

  // 2. Subsequent run when runtimeId now matches stays a TRUE no-op (zero branch/bundle calls).
  calls = [];
  const noop = await installUnifiedFoundry(baseOpts, { getClient: async () => makeMockClient(), getHealth });
  assert.equal(noop.action, 'noop-already-installed');
  assert.equal(noop.rebind, undefined);
  assert.equal(noop.verification.ok, true);
  assert.equal(noop.verification.runtimeDrifted, false);
  assert.equal(calls.some(c => ['create_branch', 'prepare_branch', 'create_candidate_bundle', 'merge_branch'].includes(c.name)), false);

  // 3. Direct probeActionValidation check returns ok:true on 200.
  const probe = await probeActionValidation(makeMockClient());
  assert.equal(probe.ok, true);
  assert.equal(probe.status, 200);
  assert.equal(probe.runtimeDrifted, false);
});

// A Foundry host that serves several Ontologies gives each one its own runtimeId. Its `/health` reports the primary
// Ontology's runtimeId as `implementationDigest` and every Ontology's runtimeId in `ontologyRuntimeIds`.
const HOST_PRIMARY_RUNTIME_ID = 'f'.repeat(64);
const MONDAY_V2_RUNTIME_ID = 'e'.repeat(64);

function coHostedHealth(ontologyRuntimeIds) {
  return {
    status: 'ok',
    backend: 'postgres',
    ontologyRelease: SHA_A,
    definitionDigest: SHA_B,
    implementationDigest: HOST_PRIMARY_RUNTIME_ID,
    ontologyRuntimeIds,
  };
}

// An installed MondayV2 whose active release was bound to an earlier runtimeId. Like the host, a merge binds the
// new release to the runtimeId that the host keeps for MondayV2, whatever the installer attests.
async function driftedMondayV2Host({ hostRuntimeIdForMondayV2, base = null }) {
  const loaded = loadBuiltMondayV2Package();
  const opts = parseInstallArgs(['--foundry-url', 'https://foundry.example.internal', '--org', 'monday', '--ontology', 'MondayV2']);
  const dry = await installUnifiedFoundry({ ...opts, dryRun: true });
  const state = { activeRelease: '4'.repeat(64), activeRuntimeId: '0'.repeat(64), evaluations: [] };
  const installation = {
    id: '11111111-1111-4111-8111-111111111111',
    owner: 'org:monday',
    customerId: 'monday',
    ontology: 'MondayV2',
    solutionId: 'monday-v2',
    solutionVersion: loaded.ontologyPackage.version,
    packageDigest: dry.digests.packageDigest,
    solutionConfigDigest: dry.digests.solutionConfigDigest,
    ontologyRelease: state.activeRelease,
    bundleDigest: SHA_A,
    state: 'installed',
  };
  const client = () => ({
    base,
    withOrganization: () => client(),
    withOntology: () => client(),
    async service(name, input = {}) {
      if (name === 'list_organizations') return { items: [{ id: 'monday', status: 'active' }] };
      if (name === 'list_solution_installations') return { items: [installation] };
      if (name === 'get_solution_installation') return installation;
      if (name === 'list_solution_install_jobs') {
        return { items: [{ ontology: 'MondayV2', customerId: 'monday', solutionId: 'monday-v2', solutionConfigDigest: dry.digests.solutionConfigDigest, state: 'installed' }] };
      }
      if (name === 'raw_definition') return loaded.ontologyPackage.document;
      if (name === 'workflows') return { items: loaded.automateSpecs.map((s, idx) => ({ id: `wf-${idx}`, revision: 1, ...s.workflow })) };
      if (name === 'rules') return { items: loaded.automateSpecs.map((s, idx) => ({ id: `r-${idx}`, revision: 1, workflow: `wf-${idx}`, ...s.rule })) };
      if (name === 'validate_action') {
        if (state.activeRuntimeId !== hostRuntimeIdForMondayV2) throw new OntologyError(409, { error: 'Historical Actions are read-only' });
        return { valid: true, phase: 'submission', action: input.action, release: state.activeRelease };
      }
      if (name === 'create_branch') return { id: '42b091ca-d812-4074-959b-7a9a5daccb57', revision: 1, base_release: state.activeRelease, name: input.name };
      if (name === 'prepare_branch') return { id: input.id, revision: input.revision + 1, state: 'submitted', release: '9'.repeat(64), projection: '3eadad01-06a9-412f-abbd-0755b904f1be' };
      if (name === 'create_candidate_bundle') return { bundleDigest: 'd'.repeat(64), state: 'draft', ontologyRelease: input.ontologyRelease };
      if (name === 'record_bundle_evaluation') {
        state.evaluations.push(input);
        return { bundleState: 'approved', passed: input.passed };
      }
      if (name === 'evaluate_bundle_gate') return { bundleDigest: input.bundleDigest, passed: state.evaluations.some(e => e.bundleDigest === input.bundleDigest && e.passed) };
      if (name === 'review_branch') return { id: input.id, revision: input.revision + 1, state: 'approved', release: input.release };
      if (name === 'merge_branch') {
        state.activeRelease = input.release;
        state.activeRuntimeId = hostRuntimeIdForMondayV2;
        return { id: input.id, revision: input.revision + 1, state: 'merged', release: input.release };
      }
      throw new Error(`Unexpected service call: ${name}`);
    },
  });
  return { opts, state, getClient: async () => client() };
}

test('install-unified-foundry attests the co-hosted MondayV2 runtimeId, not the primary Ontology runtimeId, when it rebinds', async () => {
  const host = await driftedMondayV2Host({ hostRuntimeIdForMondayV2: MONDAY_V2_RUNTIME_ID });
  const health = coHostedHealth({ HostPrimary: HOST_PRIMARY_RUNTIME_ID, MondayV2: MONDAY_V2_RUNTIME_ID });

  const manifest = await installUnifiedFoundry(host.opts, { getClient: host.getClient, getHealth: async () => health });

  assert.equal(manifest.action, 'rebind-runtime-in-place');
  assert.equal(manifest.rebind.runtimeId, MONDAY_V2_RUNTIME_ID);
  assert.equal(host.state.evaluations.length, 1);
  const [evaluation] = host.state.evaluations;
  assert.equal(evaluation.summary.runtimeId, MONDAY_V2_RUNTIME_ID);
  assert.equal(evaluation.checks.find(c => c.name === 'bindings_contract_compatible')?.detail, `runtimeId=${MONDAY_V2_RUNTIME_ID}`);
  assert.equal(manifest.verification.ok, true);
});

test('install-unified-foundry --verify-only names the co-hosted MondayV2 runtimeId from GET /health in its 409 drift detail', async () => {
  const healthServer = createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/health') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(coHostedHealth({ HostPrimary: HOST_PRIMARY_RUNTIME_ID, MondayV2: MONDAY_V2_RUNTIME_ID })));
      return;
    }
    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: `Unhandled ${req.method} ${req.url}` }));
  });
  await new Promise(resolve => healthServer.listen(0, '127.0.0.1', resolve));
  try {
    const host = await driftedMondayV2Host({
      hostRuntimeIdForMondayV2: MONDAY_V2_RUNTIME_ID,
      base: `http://127.0.0.1:${healthServer.address().port}`,
    });

    const manifest = await installUnifiedFoundry({ ...host.opts, verifyOnly: true }, { getClient: host.getClient });

    assert.equal(manifest.verification.ok, false);
    assert.equal(manifest.verification.runtimeDrifted, true);
    const detail = manifest.verification.checks.find(c => c.name === 'live_action_validation')?.detail ?? '';
    assert.match(detail, new RegExp(`hostRuntimeId=${MONDAY_V2_RUNTIME_ID}`));
    assert.doesNotMatch(detail, new RegExp(HOST_PRIMARY_RUNTIME_ID));
  } finally {
    await new Promise(resolve => healthServer.close(resolve));
  }
});

test('install-unified-foundry attests no runtimeId when /health.ontologyRuntimeIds has no valid entry for MondayV2', async () => {
  const cases = [
    { name: 'entry missing', ontologyRuntimeIds: { HostPrimary: HOST_PRIMARY_RUNTIME_ID } },
    { name: 'entry not a string', ontologyRuntimeIds: { HostPrimary: HOST_PRIMARY_RUNTIME_ID, MondayV2: 42 } },
  ];
  for (const { name, ontologyRuntimeIds } of cases) {
    // The host binds MondayV2 to a runtimeId that `/health` does not show, so the installer cannot know it.
    const host = await driftedMondayV2Host({ hostRuntimeIdForMondayV2: 'c'.repeat(64) });

    const manifest = await installUnifiedFoundry(host.opts, { getClient: host.getClient, getHealth: async () => coHostedHealth(ontologyRuntimeIds) });

    assert.equal(manifest.action, 'rebind-runtime-in-place', name);
    assert.equal(manifest.rebind.runtimeId, undefined, name);
    const [evaluation] = host.state.evaluations;
    assert.equal(evaluation.summary.runtimeId, undefined, name);
    assert.equal(evaluation.checks.find(c => c.name === 'bindings_contract_compatible')?.detail, 'live-host-runtime', name);
    assert.equal(manifest.verification.ok, true, name);
  }
});

test('all 5 workstation CLIs and foundry-target accept unified FOUNDRY_* flags/env while staying backwards compatible', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'monday-p7-token-'));
  try {
    const tokenPath = join(dir, 'foundry.token');
    writeFileSync(tokenPath, 'eyJhbGciOiJFZERTQSJ9.payload.sig\n');
    assert.equal(readBearerToken({ tokenFile: tokenPath }), 'eyJhbGciOiJFZERTQSJ9.payload.sig');

    const env = {
      FOUNDRY_URL: 'https://foundry.example.internal/',
      FOUNDRY_ORG: 'monday-prod',
      FOUNDRY_ONTOLOGY: 'MondayV2Prod',
      FOUNDRY_TOKEN_FILE: tokenPath,
      FOUNDRY_INVENTORY_DATABASE_URL: 'postgresql://inventory_writer:secretpw@db.internal:5433/monday_inventory',
      FOUNDRY_INVENTORY_SECRET_REF: 'monday-inv-reader',
    };

    const disc = parseDiscoverArgs(['--provider', 'all', '--aliyun-region', 'ap-northeast-1'], env);
    assert.equal(disc.foundryUrl, 'https://foundry.example.internal/');
    assert.equal(disc.org, 'monday-prod');
    assert.equal(disc.ontology, 'MondayV2Prod');
    assert.equal(disc.inventoryUrl, env.FOUNDRY_INVENTORY_DATABASE_URL);
    assert.deepEqual(disc.providers, ['gcp', 'colab', 'aliyun']);

    const dom = parseDomainArgs(['--domain', 'Research', '--dry-run'], env);
    assert.equal(dom.foundryUrl, env.FOUNDRY_URL);
    assert.equal(dom.org, 'monday-prod');
    assert.equal(dom.ontology, 'MondayV2Prod');
    assert.equal(dom.inventoryUrl, env.FOUNDRY_INVENTORY_DATABASE_URL);

    const cli = parseOntologyV2Args(['window', 'dataset:usdm', '2026-11-01', '2026-11-05'], env);
    assert.equal(cli.foundryUrl, env.FOUNDRY_URL);
    assert.equal(cli.org, 'monday-prod');
    assert.equal(cli.ontology, 'MondayV2Prod');

    const colab = parseColabComputeArgs(['verify-cli'], env);
    assert.equal(colab.foundryUrl, env.FOUNDRY_URL);
    assert.equal(colab.org, 'monday-prod');
    assert.equal(colab.ontology, 'MondayV2Prod');

    const mig = parseMigrateArgs(['verify', '--in', '/tmp/v1.json'], env);
    assert.equal(mig.foundryUrl, env.FOUNDRY_URL);
    assert.equal(mig.org, 'monday-prod');
    assert.equal(mig.ontology, 'MondayV2Prod');

    // Credential stripping on Postgres inventory connection options.
    const connOpts = connectionOptionsFromInventoryUrl(env.FOUNDRY_INVENTORY_DATABASE_URL, { secretRef: env.FOUNDRY_INVENTORY_SECRET_REF });
    assert.deepEqual(connOpts, { host: 'db.internal', port: 5433, database: 'monday_inventory', secretRef: 'monday-inv-reader' });
    assert.ok(!JSON.stringify(connOpts).includes('secretpw'), 'inventory connectionOptions never include raw password');

    // unifiedClient propagates organization and ontology on apply/query/call/service.
    const sent = [];
    const client = unifiedClient({
      baseUrl: env.FOUNDRY_URL,
      token: 'tok-123',
      organization: 'monday-prod',
      ontology: 'MondayV2Prod',
      fetchImpl: async (url, init) => {
        sent.push({ url, body: JSON.parse(init.body) });
        return { ok: true, json: async () => ({ items: [] }) };
      },
    });
    await client.apply('CreateStudy', { studyId: 's1' }, 'req-1');
    await client.query({ type: 'Study' });
    await client.call('InspectStudyGovernance', { study: { type: 'Study', id: 's1' } });
    await client.service('raw_definition', {});
    assert.equal(sent[0].url, 'https://foundry.example.internal/ontology/actions');
    assert.equal(sent[0].body.organization, 'monday-prod');
    assert.equal(sent[0].body.ontology, 'MondayV2Prod');
    assert.equal(sent[1].body.organization, 'monday-prod');
    assert.equal(sent[1].body.ontology, 'MondayV2Prod');
    assert.equal(sent[2].body.ontology, 'MondayV2Prod');
    assert.equal(sent[3].body._organization, 'monday-prod');
    assert.equal(sent[3].body._ontology, 'MondayV2Prod');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// ============================================================================
// Part B.1: LearningDirective, PlanAddressesActiveDirectives, ZeroFitEvidenceExists, seed:rsi-directives
// ============================================================================

test('LearningDirective schema, links, handlers, and least-privilege RBAC align with Research domain governance', () => {
  const { handlers } = register();
  for (const name of [
    'PlanAddressesActiveDirectives', 'ZeroFitEvidenceExists', 'LearningDirectiveTransitionIsValid',
    'RecordLearningDirective', 'SupersedeLearningDirective',
  ]) {
    assert.ok(handlers.has(name), `handler ${name} registered`);
  }
  assert.ok(model.objects.has('LearningDirective'));
  assert.ok(model.links.has('ResearchPlanVersionAddressedDirectives'));
  assert.ok(model.links.has('LearningDirectiveEvidences'));
  assert.ok(model.links.has('LearningDirectiveFindings'));
  assert.ok(model.links.has('LearningDirectiveSupersededBy'));

  // Least-privilege RBAC: research-agent can record directives but CANNOT supersede/archive them!
  assert.ok(roles.principals['research-agent'].actions.includes('RecordLearningDirective'));
  assert.ok(!roles.principals['research-agent'].actions.includes('SupersedeLearningDirective'));
  assert.ok(roles.principals['independent-evaluator'].actions.includes('RecordLearningDirective'));
  assert.ok(roles.principals['independent-evaluator'].actions.includes('SupersedeLearningDirective'));
  assert.ok(!roles.principals['data-agent'].actions.includes('RecordLearningDirective'));
  assert.ok(!roles.principals['risk-reviewer'].actions.includes('RecordLearningDirective'));
});

test('PlanAddressesActiveDirectives passes when 0 active directives exist and fails closed when any active directive is unaddressed', async () => {
  // 0 active directives -> backwards-compatible pass even without addressedDirectiveRefs.
  const emptyObjs = mockObjects({});
  assert.equal(await guards.PlanAddressesActiveDirectives({}, { objects: emptyObjs }), true);

  // Only superseded/archived directives -> passes cleanly.
  const inactiveObjs = mockObjects({
    'LearningDirective:d-old': { status: 'superseded' },
    'LearningDirective:d-arch': { status: 'archived' },
  });
  assert.equal(await guards.PlanAddressesActiveDirectives({}, { objects: inactiveObjs }), true);

  // 2 active directives -> must reference ALL active directive IDs AND provide non-empty rationale.
  const activeObjs = mockObjects({
    'LearningDirective:d-1': { status: 'active' },
    'LearningDirective:d-2': { status: 'active' },
    'LearningDirective:d-old': { status: 'superseded' },
  });
  assert.equal(await guards.PlanAddressesActiveDirectives({}, { objects: activeObjs }), false, 'missing refs fails closed');
  assert.equal(await guards.PlanAddressesActiveDirectives({ addressedDirectiveRefs: [] }, { objects: activeObjs }), false, 'empty refs fails closed');
  assert.equal(await guards.PlanAddressesActiveDirectives({
    addressedDirectiveRefs: ['d-1'],
    directiveComplianceRationale: 'Only addressed d-1',
  }, { objects: activeObjs }), false, 'omitting d-2 fails closed');
  assert.equal(await guards.PlanAddressesActiveDirectives({
    addressedDirectiveRefs: ['d-1', 'd-2'],
    directiveComplianceRationale: '   ',
  }, { objects: activeObjs }), false, 'blank rationale fails closed');
  assert.equal(await guards.PlanAddressesActiveDirectives({
    addressedDirectiveRefs: ['d-1', 'd-2'],
  }, { objects: activeObjs }), false, 'missing rationale fails closed');
  assert.equal(await guards.PlanAddressesActiveDirectives({
    addressedDirectiveRefs: ['d-1', 'd-2'],
    directiveComplianceRationale: 'Maker-only 15m passive quoting avoids VIP0 10s and 1m-3m taker fee drag.',
  }, { objects: activeObjs }), true, 'all active directives addressed with rationale passes');
});

test('ZeroFitEvidenceExists rejects studies without zero-fit baseline evidence and passes once valid zero-fit evidence is linked', async () => {
  const leaseRef = { type: 'ComputeLease', id: 'lease-1' };
  const studyRef = { type: 'Study', id: 'study-1' };

  // 1. No evidence -> fail closed.
  const noEv = mockObjects(
    { 'ComputeLease:lease-1': { studyRef: 'study-1' } },
    { 'ComputeLease:lease-1:study': [{ ref: studyRef, properties: {} }], 'Study:study-1:evidence': [] },
  );
  assert.equal(await guards.ZeroFitEvidenceExists({ lease: leaseRef }, { objects: noEv }), false);

  // 2. Ordinary backtest evidence without zero-fit kind or report method -> fail closed.
  const nonZeroFit = mockObjects(
    { 'ComputeLease:lease-1': { studyRef: 'study-1' } },
    {
      'ComputeLease:lease-1:study': [{ ref: studyRef, properties: {} }],
      'Study:study-1:evidence': [{ type: 'Evidence', id: 'ev-1', properties: { kind: 'backtest', source: 'colab:job-1', digest: SHA_A } }],
    },
  );
  assert.equal(await guards.ZeroFitEvidenceExists({ lease: leaseRef }, { objects: nonZeroFit }), false);

  // 3. Zero-fit evidence with invalid digest -> fail closed.
  const badDigest = mockObjects(
    { 'ComputeLease:lease-1': { studyRef: 'study-1' } },
    {
      'ComputeLease:lease-1:study': [{ ref: studyRef, properties: {} }],
      'Study:study-1:evidence': [{ type: 'Evidence', id: 'ev-2', properties: { kind: 'zero_fit_baseline', source: 'local:precheck', digest: 'short' } }],
    },
  );
  assert.equal(await guards.ZeroFitEvidenceExists({ lease: leaseRef }, { objects: badDigest }), false);

  // 4. Valid zero-fit baseline evidence -> passes!
  for (const kind of ['zero_fit', 'zero-fit', 'zero_fit_baseline', 'pre_compute_baseline', 'baseline_precheck']) {
    const validEv = mockObjects(
      { 'ComputeLease:lease-1': { studyRef: 'study-1' } },
      {
        'ComputeLease:lease-1:study': [{ ref: studyRef, properties: {} }],
        'Study:study-1:evidence': [{ type: 'Evidence', id: 'ev-zf', properties: { kind, source: 'local:zero-fit-precheck', digest: SHA_A } }],
      },
    );
    assert.equal(await guards.ZeroFitEvidenceExists({ lease: leaseRef }, { objects: validEv }), true, `kind=${kind} passes`);
  }

  // 5. Evidence linked to a BacktestReport whose method is zero_fit_precheck -> passes!
  const viaReport = mockObjects(
    {
      'ComputeLease:lease-1': { studyRef: 'study-1' },
      'BacktestReport:rep-zf': { method: 'zero_fit_baseline_precheck' },
    },
    {
      'ComputeLease:lease-1:study': [{ ref: studyRef, properties: {} }],
      'Study:study-1:evidence': [{ type: 'Evidence', id: 'ev-rep', properties: { kind: 'report', source: 'local:precheck', digest: SHA_A, reportRef: 'rep-zf' } }],
    },
  );
  assert.equal(await guards.ZeroFitEvidenceExists({ lease: leaseRef }, { objects: viaReport }), true);
});

test('LearningDirectiveTransitionIsValid enforces active-only transitions and valid replacement target', async () => {
  const objs = mockObjects({
    'LearningDirective:d-active': { status: 'active' },
    'LearningDirective:d-new': { status: 'active' },
    'LearningDirective:d-archived': { status: 'archived' },
  });
  const activeRef = { type: 'LearningDirective', id: 'd-active' };
  const archivedRef = { type: 'LearningDirective', id: 'd-archived' };

  assert.equal(await guards.LearningDirectiveTransitionIsValid({ directive: archivedRef, status: 'archived' }, { objects: objs }), false);
  assert.equal(await guards.LearningDirectiveTransitionIsValid({ directive: activeRef, status: 'superseded' }, { objects: objs }), false);
  assert.equal(await guards.LearningDirectiveTransitionIsValid({ directive: activeRef, status: 'superseded', supersededByRef: 'd-active' }, { objects: objs }), false);
  assert.equal(await guards.LearningDirectiveTransitionIsValid({ directive: activeRef, status: 'superseded', supersededByRef: 'd-missing' }, { objects: objs }), false);
  assert.equal(await guards.LearningDirectiveTransitionIsValid({ directive: activeRef, status: 'superseded', supersededByRef: 'd-new' }, { objects: objs }), true);
  assert.equal(await guards.LearningDirectiveTransitionIsValid({ directive: activeRef, status: 'archived' }, { objects: objs }), true);
});

test('seed-rsi-directives seeds 2026-12-06 VIP0 10s & 1-3m taker directives idempotently', async () => {
  assert.equal(RSI_DIRECTIVES_2026_12_06.length, 2);
  assert.ok(RSI_DIRECTIVES_2026_12_06.some(d => d.directiveId.includes('vip0-10s-taker')));
  assert.ok(RSI_DIRECTIVES_2026_12_06.some(d => d.directiveId.includes('vip0-1m-3m-taker')));

  const dry = await seedRsiDirectives(parseSeedDirectivesArgs(['--dry-run', '--foundry-url', 'https://foundry.example.internal']));
  assert.equal(dry.mode, 'dry-run');
  assert.equal(dry.total, 2);

  const stored = new Map();
  const mockClient = {
    async query({ where }) {
      const hit = stored.get(where.directiveId);
      return { items: hit ? [{ ref: { type: 'LearningDirective', id: hit.directiveId }, properties: hit }] : [] };
    },
    async apply(action, input) {
      assert.equal(action, 'RecordLearningDirective');
      stored.set(input.directiveId, input);
      return { ref: { type: 'LearningDirective', id: input.directiveId } };
    },
  };

  const run1 = await seedRsiDirectives(parseSeedDirectivesArgs([]), { getClient: async () => mockClient });
  assert.equal(run1.created.length, 2);
  assert.equal(run1.existing.length, 0);

  const run2 = await seedRsiDirectives(parseSeedDirectivesArgs([]), { getClient: async () => mockClient });
  assert.equal(run2.created.length, 0, 'repeated seed run creates zero duplicates');
  assert.equal(run2.existing.length, 2);
});

// ============================================================================
// Part B.2: Shell-Free Read-Only Aliyun Discovery Adapter
// ============================================================================

const DIRTY_ALLOWLISTED_INSTANCE = {
  InstanceId: 'i-bp1bybitpaper001',
  InstanceName: 'bybit-100usd-paper-tokyo',
  RegionId: 'ap-northeast-1',
  ZoneId: 'ap-northeast-1a',
  Status: 'Running',
  InstanceType: 'ecs.c6.large',
  Cpu: 2,
  Memory: 4096,
  InstanceChargeType: 'PostPaid',
  PublicIpAddress: { IpAddress: ['47.91.12.34'] },
  EipAddress: { IpAddress: '8.210.5.9', AllocationId: 'eip-123' },
  InnerIpAddress: { IpAddress: ['10.0.1.99'] },
  VpcAttributes: { PrivateIpAddress: { IpAddress: ['172.16.0.8'] }, VpcId: 'vpc-tokyo' },
  NetworkInterfaces: {
    NetworkInterface: [{
      PrimaryIpAddress: '192.168.10.20',
      Ipv6Sets: { Ipv6Set: [{ Ipv6Address: '2408:4321:180:1701:94c7:bc38:3bfa:0000' }] },
    }],
  },
  Tags: {
    Tag: [
      { TagKey: 'role', TagValue: 'paper-trader' },
      { TagKey: 'owner', TagValue: 'ops@aliyun.example' },
      { TagKey: 'note', TagValue: 'peer 47.91.99.88 and 2001:db8::42 key LTAI5tAbCdEfGhIjKlMnOpQr' },
      { TagKey: 'public_ip', TagValue: '47.91.12.34' },
      { TagKey: 'access_key_secret', TagValue: 'super-secret-value' },
      { TagKey: 'neighbor', TagValue: 'eigos-tokyo-mvp' },
    ],
  },
};

const EXCLUDED_EIGOS_INSTANCE = {
  InstanceId: 'i-bp1eigostokyo999',
  InstanceName: 'eigos-tokyo-mvp',
  RegionId: 'ap-northeast-1',
  ZoneId: 'ap-northeast-1a',
  Status: 'Running',
  InstanceType: 'ecs.c6.xlarge',
  Cpu: 4,
  Memory: 8192,
  PublicIpAddress: { IpAddress: ['47.91.77.77'] },
  VpcAttributes: { PrivateIpAddress: { IpAddress: ['10.0.9.9'] } },
};

test('aliyun.mjs enforces shell-free CLI allowlist, strict bybit-100usd-paper-tokyo scope, and fail-closed eigos-tokyo-mvp exclusion', async () => {
  assert.deepEqual(ALIYUN_ALLOWED_INSTANCE_NAMES, ['bybit-100usd-paper-tokyo']);
  assert.deepEqual(ALIYUN_EXCLUDED_INSTANCE_NAMES, ['eigos-tokyo-mvp']);
  assert.equal(parseAliyunVersion('3.5.1\n'), '3.5.1');

  // Allowlist in cli.mjs blocks all mutating commands and shell injection.
  const calls = [];
  const run = runner(ALIYUN.program, ALIYUN.read, {
    exec: async (program, args) => { calls.push([program, ...args]); return { exitCode: 0, stdout: '{}', stderr: '' }; },
  });
  await run(['ecs', 'DescribeInstances', '--RegionId', 'ap-northeast-1', '--InstanceName', 'bybit-100usd-paper-tokyo', '--PageSize', '50']);
  assert.equal(calls.length, 1);
  for (const forbidden of [
    ['ecs', 'StopInstance', '--InstanceId', 'i-bp1bybitpaper001'],
    ['ecs', 'DeleteInstance', '--InstanceId', 'i-bp1bybitpaper001'],
    ['ecs', 'DescribeInstances', '--RegionId', 'ap-northeast-1;rm -rf ~', '--InstanceName', 'bybit-100usd-paper-tokyo', '--PageSize', '50'],
    ['ecs', 'DescribeInstances', '--RegionId', 'ap-northeast-1'],
  ]) {
    await assert.rejects(run(forbidden), /not on the list/);
  }
  assert.ok(!allowListed(ALIYUN.read)(['ecs', 'StartInstance', '--InstanceId', 'i-1']));

  // Pre-query allowlist rejects eigos-tokyo-mvp and arbitrary names BEFORE invoking CLI.
  assert.throws(() => assertAllowedInstanceNames(['eigos-tokyo-mvp']), /explicitly excluded/);
  assert.throws(() => assertAllowedInstanceNames(['bybit-100usd-paper-tokyo', 'eigos-tokyo-mvp']), /explicitly excluded/);
  assert.throws(() => assertAllowedInstanceNames(['other-random-box']), /not on the Monday allowlist/);
  assert.deepEqual(assertAllowedInstanceNames(['bybit-100usd-paper-tokyo']), ['bybit-100usd-paper-tokyo']);

  // Filter layer strictly drops eigos-tokyo-mvp and any other instance even when raw CLI returns them together!
  const filtered = filterAliyunInstances([
    EXCLUDED_EIGOS_INSTANCE,
    DIRTY_ALLOWLISTED_INSTANCE,
    { InstanceId: 'i-other', InstanceName: 'unrelated-vm', RegionId: 'ap-northeast-1', Status: 'Running' },
  ]);
  assert.equal(filtered.length, 1);
  assert.equal(filtered[0].InstanceName, 'bybit-100usd-paper-tokyo');

  // Full aliyunRows + validateCatalogueRows + buildWriteRunSql with eigos-tokyo-mvp present in raw input.
  const rows = aliyunRows({
    at: AT,
    version: '3.5.1',
    identity: { AccountId: '1234567890123456', Arn: 'acs:ram::1234567890123456:user/ops@aliyun.example' },
    regions: ['ap-northeast-1'],
    instances: [EXCLUDED_EIGOS_INSTANCE, DIRTY_ALLOWLISTED_INSTANCE],
  });
  validateCatalogueRows(rows, 'aliyun');

  const infraRows = rows.filter(r => r.kind === 'InfrastructureResource');
  const instRows = rows.filter(r => r.kind === 'ComputeInstance');
  assert.equal(infraRows.length, 1);
  assert.equal(instRows.length, 1);
  assert.equal(infraRows[0].properties.title, 'bybit-100usd-paper-tokyo');
  assert.equal(instRows[0].properties.title, 'bybit-100usd-paper-tokyo');

  const serialized = JSON.stringify(rows);
  assert.ok(!serialized.toLowerCase().includes('eigos-tokyo-mvp'), 'eigos-tokyo-mvp must NEVER appear in emitted rows');
  assert.ok(!serialized.includes('i-bp1eigostokyo999'), 'excluded instance ID must NEVER appear in emitted rows');

  // SQL payload for inventory.catalogue also contains zero excluded instances or IPs.
  const sql = buildWriteRunSql({
    provider: 'aliyun', scope: 'aliyun ap-northeast-1', adapter: 'aliyun:aliyun-cli/3.5.1',
    at: AT, rows, commands: [], complete: true,
  });
  const b64Match = /decode\('([A-Za-z0-9+/=]+)'/.exec(sql);
  const decodedSqlPayload = Buffer.from(b64Match[1], 'base64').toString('utf8');
  assert.ok(!decodedSqlPayload.toLowerCase().includes('eigos-tokyo-mvp'));
});

test('aliyun.mjs and redact.mjs strip and redact ALL public and private IPv4/IPv6 addresses, AccessKeyIds, credentials, and emails in rows and errors', async () => {
  const fixture = {
    at: AT,
    aliyun: {
      regions: ['ap-northeast-1'],
      responses: {
        version: { stdout: '3.5.1\n' },
        'sts GetCallerIdentity --region ap-northeast-1': {
          json: { AccountId: '1234567890123456', Arn: 'acs:ram::1234567890123456:user/ops@aliyun.example' },
        },
        'ecs DescribeInstances --RegionId ap-northeast-1 --InstanceName bybit-100usd-paper-tokyo --PageSize 50': {
          json: { Instances: { Instance: [EXCLUDED_EIGOS_INSTANCE, DIRTY_ALLOWLISTED_INSTANCE] } },
        },
      },
    },
  };

  const discovered = await discoverAliyun({
    run: runner(ALIYUN.program, ALIYUN.read, { exec: fixtureExec(fixture.aliyun.responses) }),
    regions: ['ap-northeast-1'],
    at: AT,
  });
  assert.equal(discovered.complete, true);
  assert.equal(discovered.provider, 'aliyun');

  const serialized = JSON.stringify(discovered);
  const forbiddenLeaks = [
    'eigos-tokyo-mvp',
    'i-bp1eigostokyo999',
    '47.91.12.34',
    '47.91.99.88',
    '47.91.77.77',
    '8.210.5.9',
    '10.0.1.99',
    '10.0.9.9',
    '172.16.0.8',
    '192.168.10.20',
    '2408:4321:180:1701:94c7:bc38:3bfa:0000',
    '2001:db8::42',
    'LTAI5tAbCdEfGhIjKlMnOpQr',
    'ops@aliyun.example',
    'super-secret-value',
    'access_key_secret',
  ];
  for (const leak of forbiddenLeaks) {
    assert.ok(!serialized.includes(leak), `Aliyun discovery output must never leak ${leak}`);
  }
  assertNoSecrets(discovered.rows, 'aliyun rows');
  assertNoIpAddresses(discovered.rows, 'aliyun rows');

  // Dry-run through discoverAndSync orchestrator also succeeds with zero leaks.
  const dryRun = await discoverAndSync({ providers: ['aliyun'], dryRun: true, fixture });
  assert.equal(dryRun.mode, 'dry-run');
  assert.equal(dryRun.runs.length, 1);
  assert.equal(dryRun.runs[0].provider, 'aliyun');
  assert.equal(dryRun.runs[0].complete, true);
  assert.ok(!JSON.stringify(dryRun).includes('eigos-tokyo-mvp'));

  // Error path redaction: failing CLI stderr containing public IP, private IP, IPv6, AccessKeyId, email is completely redacted!
  const failingRun = runner(ALIYUN.program, ALIYUN.read, {
    exec: async (_prog, args) => args[0] === 'version'
      ? { exitCode: 0, stdout: '3.5.1\n', stderr: '' }
      : {
        exitCode: 1,
        stdout: '',
        stderr: 'SDKError: connect 47.91.12.34 via 10.0.0.5 and 2001:db8::1 failed for LTAI5tAbCdEfGhIjKlMnOpQr ops@aliyun.example',
      },
  });
  await assert.rejects(
    () => discoverAliyun({ run: failingRun, regions: ['ap-northeast-1'], at: AT }),
    err => !err.message.includes('47.91.12.34')
      && !err.message.includes('10.0.0.5')
      && !err.message.includes('2001:db8::1')
      && !err.message.includes('LTAI5tAbCdEfGhIjKlMnOpQr')
      && !err.message.includes('ops@aliyun.example'),
  );

  // Direct redactAllIps + assertNoIpAddresses checks (and ensuring timestamps & externalKeys are never falsely flagged).
  assert.equal(redactAllIps('pub=47.91.12.34 priv=10.1.2.3 v6=2001:db8::1 ak=LTAI5tAbCdEfGhIjKlMnOpQr'), 'pub=[REDACTED] priv=[REDACTED] v6=[REDACTED] ak=[REDACTED]');
  assertNoIpAddresses({ at: '2026-12-07T06:00:00.000Z', key: 'aliyun:123456:ap-northeast-1:instances/i-1', version: '3.5.1' }, 'safe metadata');
  assert.throws(() => assertNoIpAddresses({ note: '47.91.12.34' }), /IPv4/);
  assert.throws(() => assertNoIpAddresses({ note: '2001:db8::1' }), /IPv6/);
});
