#!/usr/bin/env node
// Native unified MDN Foundry SolutionPackage installer & verifier for MondayV2.
//
// Packages the built pure MondayV2 artifacts (`solution-v2/package/{manifest.json,mondayv2.package.json,
// implementation.mjs,roles.json,automate.json}`) into an immutable `mdn-solution-package-v1` sealed by
// `@mdn-foundry/engine`'s `packageSolution`, resolves an RLS-isolated Monday Org/Ontology `SolutionOverlay`,
// installs or prepares an upgrade via native `install_solution_package` / `prepare_solution_upgrade`,
// idempotently provisions Automate rules, verifies readback & namespace isolation, and emits a
// deterministic SHA-256 manifest compatible with MDN-Apollo release tracking (zero runtime vendor `.tgz`).
import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { packageSolution, resolveSolutionForCustomer } from '@mdn-foundry/engine/packages/runtime/solution-packages.js';
import {
  applyTargetOption, createTargetDefaults, DEFAULT_ONTOLOGY, DEFAULT_ORG,
  resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';

export const DEFAULT_SOLUTION_ID = 'monday-v2';
export const DEFAULT_CUSTOMER_ID = 'monday';
export const DEFAULT_PACKAGE_DIR = fileURLToPath(new URL('../solution-v2/package', import.meta.url));
export const REQUIRED_PACKAGE_FILES = [
  'manifest.json',
  'mondayv2.package.json',
  'implementation.mjs',
  'roles.json',
  'automate.json',
];

export const USAGE = `npm run -s install:unified -- [options]

Installs, prepares an upgrade for, or verifies the pure MondayV2 SolutionPackage on a unified
MDN Foundry endpoint inside its own RLS-isolated Organization and Ontology namespace.

Options:
${UNIFIED_TARGET_USAGE}
  --customer <slug>            SolutionOverlay customerId (or FOUNDRY_CUSTOMER; default: monday)
  --solution-id <slug>         SolutionPackage solutionId (default: monday-v2)
  --package-dir <path>         built V2 package directory (default: solution-v2/package)
  --mode <auto|install|upgrade> auto installs or prepares upgrade on digest change (default: auto)
  --skip-automate              skip Automate workflow/rule provisioning & verification
  --dry-run                    validate package, seal SolutionPackage, resolve overlay & emit manifest without calling Foundry
  --verify-only                read-only verification of installed package digest, namespace & Automate parity
  --out <file.json>            write deterministic MDN-Apollo-compatible installation manifest JSON
  --env-project <name>         local Compose test-harness fallback (default: MONDAY_PROJECT or monday-foundry-v2)
  --port <number>              local Compose test-harness port fallback (default: MONDAY_PORT or 3312)
  -h, --help                   show this help message`;

const sha256Hex = bytes => createHash('sha256').update(bytes).digest('hex');

export function parseInstallArgs(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env),
    customer: env.FOUNDRY_CUSTOMER ?? DEFAULT_CUSTOMER_ID,
    solutionId: DEFAULT_SOLUTION_ID,
    packageDir: DEFAULT_PACKAGE_DIR,
    mode: 'auto',
    skipAutomate: false,
    dryRun: false,
    verifyOnly: false,
    outPath: undefined,
    help: false,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      return argv[++i];
    };
    if (applyTargetOption(arg, next, options)) continue;
    switch (arg) {
      case '-h': case '--help': options.help = true; break;
      case '--customer': options.customer = next(); break;
      case '--solution-id': options.solutionId = next(); break;
      case '--package-dir': options.packageDir = resolve(next()); break;
      case '--mode': {
        const mode = next();
        if (!['auto', 'install', 'upgrade'].includes(mode)) {
          throw new Error(`Invalid --mode "${mode}": expected auto, install, or upgrade`);
        }
        options.mode = mode;
        break;
      }
      case '--skip-automate': options.skipAutomate = true; break;
      case '--dry-run': options.dryRun = true; break;
      case '--verify-only': options.verifyOnly = true; break;
      case '--out': options.outPath = next(); break;
      case '--env-project': options.project = next(); break;
      case '--port': options.port = Number(next()); break;
      default: throw new Error(`Unknown option: ${arg}`);
    }
  }
  return options;
}

/**
 * Loads and cryptographically verifies all 5 built MondayV2 package artifacts from `packageDir`.
 */
export function loadBuiltMondayV2Package(packageDir = DEFAULT_PACKAGE_DIR) {
  const dir = resolve(packageDir);
  const files = {};
  const buffers = {};
  for (const name of REQUIRED_PACKAGE_FILES) {
    const absPath = resolve(dir, name);
    const bytes = readFileSync(absPath);
    buffers[name] = bytes;
    files[name] = { path: name, bytes: bytes.length, sha256: sha256Hex(bytes) };
  }

  const manifest = JSON.parse(buffers['manifest.json'].toString('utf8'));
  const ontologyPackage = JSON.parse(buffers['mondayv2.package.json'].toString('utf8'));
  const roles = JSON.parse(buffers['roles.json'].toString('utf8'));
  const automateSpecs = JSON.parse(buffers['automate.json'].toString('utf8'));

  if (manifest.format !== 'ontology-installation-v1') {
    throw new Error(`Unexpected manifest format: ${manifest.format}`);
  }
  if (manifest.implementation?.sha256 !== files['implementation.mjs'].sha256) {
    throw new Error(`implementation.mjs SHA-256 mismatch: manifest=${manifest.implementation?.sha256} actual=${files['implementation.mjs'].sha256}`);
  }
  const model = new Ontology(ontologyPackage.document);
  if (ontologyPackage.digest !== model.digest || manifest.definitionDigest !== model.digest) {
    throw new Error(`Ontology definition digest mismatch: manifest=${manifest.definitionDigest} package=${ontologyPackage.digest} compiled=${model.digest}`);
  }

  return {
    packageDir: dir,
    manifest,
    ontologyPackage,
    roles,
    automateSpecs,
    model,
    files,
  };
}

function defaultViewsFor(model) {
  const candidates = [
    { id: 'studies', title: 'Research Studies', kind: 'list', objectType: 'Study', columns: ['studyId', 'title', 'owner', 'state'] },
    {
      id: 'strategy-deployments', title: 'Strategy Deployments', kind: 'approval_queue',
      objectType: 'StrategyDeployment', action: 'ApproveDeployment',
      columns: ['deploymentId', 'title', 'state', 'desiredState', 'observedState'], where: { state: 'AwaitingApproval' },
    },
    { id: 'compute-leases', title: 'Sandbox Compute Leases', kind: 'list', objectType: 'ComputeLease', columns: ['leaseId', 'title', 'studyRef', 'poolRef', 'state'] },
    { id: 'risk-incidents', title: 'Risk Incidents', kind: 'list', objectType: 'RiskIncident', columns: ['incidentId', 'title', 'severity', 'state'] },
    { id: 'learning-directives', title: 'Learning Directives', kind: 'list', objectType: 'LearningDirective', columns: ['directiveId', 'title', 'status', 'scope'], where: { status: 'active' } },
  ];
  return candidates.filter(view => {
    const ot = model.objects.get(view.objectType);
    if (!ot) return false;
    if (view.action && !model.actions.has(view.action)) return false;
    return [...(view.columns ?? []), ...Object.keys(view.where ?? {})].every(col => Boolean(ot.properties[col]));
  });
}

/**
 * Seals an immutable `mdn-solution-package-v1` for MondayV2 using `@mdn-foundry/engine`'s `packageSolution`.
 */
export function buildMondayV2SolutionPackage({
  loaded,
  packageDir = DEFAULT_PACKAGE_DIR,
  solutionId = DEFAULT_SOLUTION_ID,
  description = 'MondayV2 pure-governance operating Ontology SolutionPackage for unified MDN Foundry',
  requiredPolicies = [{ policy: 'monday_v2_static_check', evaluatorKind: 'static_check' }],
} = {}) {
  const pkgData = loaded ?? loadBuiltMondayV2Package(packageDir);
  return packageSolution({
    solutionId,
    version: pkgData.ontologyPackage.version,
    description,
    ontologyPackage: pkgData.ontologyPackage,
    parameters: [
      { name: 'organizationId', kind: 'string', required: true, default: DEFAULT_ORG, description: 'RLS-isolated Monday Organization partition ID' },
      { name: 'ontologyId', kind: 'string', required: true, default: DEFAULT_ONTOLOGY, description: 'Target MondayV2 Ontology ID in unified Foundry' },
      { name: 'inventorySecretRef', kind: 'secret_ref', required: true, default: 'inventory-reader', description: 'Sealed source secretRef for read-only inventory Postgres' },
      { name: 'implementationSha256', kind: 'string', required: true, default: pkgData.files['implementation.mjs'].sha256, description: 'Pinned SHA-256 of MondayV2 implementation.mjs' },
      { name: 'rolesSha256', kind: 'string', required: true, default: pkgData.files['roles.json'].sha256, description: 'Pinned SHA-256 of MondayV2 RBAC roles.json' },
      { name: 'automateSha256', kind: 'string', required: true, default: pkgData.files['automate.json'].sha256, description: 'Pinned SHA-256 of MondayV2 declarative automate.json' },
    ],
    pipelineTemplates: [],
    requiredPolicies,
    views: defaultViewsFor(pkgData.model),
  });
}

/**
 * Builds the customer `mdn-solution-overlay-v1` targeting Monday's RLS-isolated Org and Ontology namespace.
 */
export function buildMondayV2Overlay({
  loaded,
  customerId = DEFAULT_CUSTOMER_ID,
  organizationId = DEFAULT_ORG,
  ontologyId = DEFAULT_ONTOLOGY,
  inventorySecretRef = 'inventory-reader',
  extraRequiredPolicies = [],
} = {}) {
  const pkgData = loaded ?? loadBuiltMondayV2Package();
  return {
    format: 'mdn-solution-overlay-v1',
    customerId,
    ...(organizationId ? { organizationId } : {}),
    ontologyId,
    parameters: {
      organizationId: organizationId ?? DEFAULT_ORG,
      ontologyId,
      inventorySecretRef,
      implementationSha256: pkgData.files['implementation.mjs'].sha256,
      rolesSha256: pkgData.files['roles.json'].sha256,
      automateSha256: pkgData.files['automate.json'].sha256,
    },
    dataConnections: [],
    datasourcePropertyOverrides: {},
    pipelineInputOverrides: {},
    extraRequiredPolicies,
  };
}

/**
 * Emits a deterministic SHA-256 installation/upgrade manifest compatible with MDN-Apollo release tracking.
 * Zero reliance on per-repo vendored `.tgz` at runtime.
 */
export function buildApolloReleaseManifest({
  loaded,
  pkg,
  overlay,
  resolved,
  target,
  action,
  installation = null,
  automate = null,
  verification = null,
}) {
  const body = {
    format: 'mdn-apollo-solution-release-v1',
    apolloCompatible: true,
    runtimeVendorTgzRequired: false,
    solutionId: pkg.solutionId,
    solutionVersion: pkg.version,
    action,
    target: {
      foundryUrl: target.foundryUrl ?? `http://127.0.0.1:${target.port}`,
      organizationId: overlay.organizationId ?? null,
      ontologyId: resolved.resolvedDocument.id,
      customerId: overlay.customerId,
    },
    digests: {
      ontologyDefinitionDigest: resolved.resolvedOntologyDigest,
      implementationSha256: loaded.files['implementation.mjs'].sha256,
      rolesSha256: loaded.files['roles.json'].sha256,
      automateSha256: loaded.files['automate.json'].sha256,
      packageDigest: pkg.packageDigest,
      overlayDigest: resolved.overlayDigest,
      solutionConfigDigest: resolved.solutionConfigDigest,
    },
    files: Object.values(loaded.files).sort((a, b) => a.path.localeCompare(b.path)),
    requiredPolicies: resolved.requiredPolicies,
    views: resolved.views.map(v => v.id).sort(),
    automateRuleNames: loaded.automateSpecs.map(spec => spec.rule.name).sort(),
    installation: installation ? {
      id: installation.id ?? installation.installation?.id ?? null,
      state: installation.state ?? installation.installation?.state ?? null,
      ontologyRelease: installation.ontologyRelease ?? installation.preparedRelease ?? installation.installation?.ontologyRelease ?? null,
      bundleDigest: installation.bundleDigest ?? installation.installation?.bundleDigest ?? null,
      owner: installation.owner ?? installation.installation?.owner ?? null,
    } : null,
    automate,
    verification,
  };
  return {
    ...body,
    manifestSha256: digest(body),
  };
}

/**
 * Idempotently provisions declarative `automate.json` workflows and object rules via native Foundry
 * HTTP services (`workflows`, `save_workflow`, `rules`, `save_rule`). Zero revisions are bumped when identical.
 */
export async function provisionAutomateRules(client, automateSpecs) {
  const existingWorkflows = new Map(((await client.service('workflows', {})).items ?? []).map(w => [w.name, w]));
  const existingRules = new Map(((await client.service('rules', {})).items ?? []).map(r => [r.name, r]));
  const summary = { total: automateSpecs.length, workflowsSaved: 0, rulesSaved: 0, unchanged: 0, rules: [] };

  for (const spec of automateSpecs) {
    const wfRow = existingWorkflows.get(spec.workflow.name);
    let workflowId = wfRow?.id;
    const wfDesired = { name: spec.workflow.name, description: spec.workflow.description ?? '', steps: spec.workflow.steps };
    const wfSame = Boolean(
      wfRow && digest({ name: wfRow.name, description: wfRow.description ?? '', steps: wfRow.steps }) === digest(wfDesired),
    );
    if (!wfSame) {
      const savedWf = await client.service('save_workflow', {
        ...(wfRow ? { id: wfRow.id, revision: Number(wfRow.revision) } : { revision: 0 }),
        ...spec.workflow,
      });
      workflowId = savedWf.id;
      summary.workflowsSaved += 1;
    }

    const ruleRow = existingRules.get(spec.rule.name);
    const desiredRule = { name: spec.rule.name, workflow: workflowId, query: spec.rule.query, enabled: spec.rule.enabled };
    const ruleSame = Boolean(
      ruleRow
      && ruleRow.enabled === desiredRule.enabled
      && digest({ name: ruleRow.name, workflow: ruleRow.workflow, query: ruleRow.query, enabled: ruleRow.enabled }) === digest(desiredRule),
    );
    if (!ruleSame) {
      await client.service('save_rule', {
        ...(ruleRow ? { id: ruleRow.id, revision: Number(ruleRow.revision) } : { revision: 0 }),
        ...desiredRule,
      });
      summary.rulesSaved += 1;
    } else if (wfSame) {
      summary.unchanged += 1;
    }
    summary.rules.push({ name: spec.rule.name, workflowId, changed: !wfSame || !ruleSame });
  }

  return summary;
}

/**
 * Read-only readback verification of installed SolutionPackage digest, RLS namespace isolation,
 * live Ontology definition parity, and Automate rule parity.
 */
export async function verifyUnifiedInstallation({
  client,
  controlClient = client,
  automateClient = client,
  personalClient,
  loaded,
  pkg,
  overlay,
  resolved,
  skipAutomate = false,
}) {
  const checks = [];
  const check = (name, ok, detail) => {
    checks.push({ name, ok: Boolean(ok), detail });
    return Boolean(ok);
  };

  if (overlay.organizationId) {
    const orgResp = await personalClient.service('list_organizations', {}, null, null);
    const orgList = Array.isArray(orgResp) ? orgResp : (orgResp?.items ?? []);
    const foundOrg = orgList.find(o => o.id === overlay.organizationId);
    check('organization_exists', Boolean(foundOrg && foundOrg.status !== 'suspended'), foundOrg ? `org:${foundOrg.id} (${foundOrg.status ?? 'active'})` : `missing org:${overlay.organizationId}`);
  }

  const installations = await controlClient.service('list_solution_installations', {
    customerId: overlay.customerId,
    solutionId: pkg.solutionId,
  });
  const activeInstall = (installations.items ?? []).find(item => item.state === 'installed' && item.ontology === resolved.resolvedDocument.id);
  check('installation_receipt_present', Boolean(activeInstall), activeInstall ? `id=${activeInstall.id}` : 'no installed receipt found');
  check('package_digest_match', activeInstall?.packageDigest === pkg.packageDigest, `expected=${pkg.packageDigest} actual=${activeInstall?.packageDigest ?? 'none'}`);
  check('config_digest_match', activeInstall?.solutionConfigDigest === resolved.solutionConfigDigest, `expected=${resolved.solutionConfigDigest} actual=${activeInstall?.solutionConfigDigest ?? 'none'}`);
  const expectedOwner = overlay.organizationId ? `org:${overlay.organizationId}` : null;
  if (expectedOwner) {
    check('namespace_owner_isolation', activeInstall?.owner === expectedOwner && activeInstall?.ontology === resolved.resolvedDocument.id,
      `expected=${expectedOwner}/${resolved.resolvedDocument.id} actual=${activeInstall?.owner ?? 'none'}/${activeInstall?.ontology ?? 'none'}`);
  }

  const jobs = await controlClient.service('list_solution_install_jobs', {
    targetOntology: resolved.resolvedDocument.id,
    customerId: overlay.customerId,
    solutionId: pkg.solutionId,
  });
  const installedJob = (jobs.items ?? []).find(j => j.solutionConfigDigest === resolved.solutionConfigDigest && j.state === 'installed');
  check('install_job_recorded', Boolean(installedJob), installedJob ? `state=${installedJob.state}` : 'no matching installed job');

  const rawDef = await client.service('raw_definition', {});
  const compiledLive = new Ontology(rawDef);
  check('live_ontology_digest_match', rawDef.id === resolved.resolvedDocument.id && compiledLive.digest === resolved.resolvedOntologyDigest,
    `id=${rawDef.id} digest=${compiledLive.digest}`);

  if (!skipAutomate) {
    const [wfList, ruleList] = await Promise.all([
      automateClient.service('workflows', {}),
      automateClient.service('rules', {}),
    ]);
    const wfNames = new Set((wfList.items ?? []).map(w => w.name));
    const ruleMap = new Map((ruleList.items ?? []).map(r => [r.name, r]));
    const missingWf = loaded.automateSpecs.filter(s => !wfNames.has(s.workflow.name)).map(s => s.workflow.name);
    const badRules = loaded.automateSpecs.filter(s => {
      const r = ruleMap.get(s.rule.name);
      return !r || r.enabled !== s.rule.enabled;
    }).map(s => s.rule.name);
    check('automate_rules_parity', missingWf.length === 0 && badRules.length === 0,
      `workflows=${wfNames.size} rules=${ruleMap.size} missingWf=${missingWf.length} badRules=${badRules.length}`);
  }

  return {
    ok: checks.every(c => c.ok),
    installation: activeInstall ?? null,
    checks,
  };
}

/**
 * Main installer/verifier orchestrator.
 */
export async function installUnifiedFoundry(opts, { getClient } = {}) {
  const loaded = loadBuiltMondayV2Package(opts.packageDir);
  const pkg = buildMondayV2SolutionPackage({ loaded, solutionId: opts.solutionId });
  const overlay = buildMondayV2Overlay({
    loaded,
    customerId: opts.customer,
    organizationId: opts.org,
    ontologyId: opts.ontology,
    inventorySecretRef: opts.inventorySecretRef ?? 'inventory-reader',
  });
  const resolved = resolveSolutionForCustomer(pkg, overlay);

  if (opts.dryRun) {
    return buildApolloReleaseManifest({
      loaded,
      pkg,
      overlay,
      resolved,
      target: opts,
      action: 'dry-run',
      installation: null,
      automate: { total: loaded.automateSpecs.length, workflowsSaved: 0, rulesSaved: 0, unchanged: 0, skipped: opts.skipAutomate },
      verification: { ok: true, mode: 'offline-dry-run', checks: [{ name: 'solution_package_sealed', ok: true, detail: pkg.packageDigest }] },
    });
  }

  const baseClient = getClient
    ? await getClient('operator')
    : await resolveFoundryClient(opts, 'operator');
  const controlClient = baseClient.withOrganization(opts.org ?? null).withOntology(null);
  const orgClient = baseClient.withOrganization(opts.org ?? null).withOntology(opts.ontology);
  const automateClient = baseClient.withOrganization(null).withOntology(opts.ontology);
  const personalClient = baseClient.withOrganization(null).withOntology(null);

  if (opts.verifyOnly) {
    const verification = await verifyUnifiedInstallation({
      client: orgClient,
      controlClient,
      automateClient,
      personalClient,
      loaded,
      pkg,
      overlay,
      resolved,
      skipAutomate: opts.skipAutomate,
    });
    return buildApolloReleaseManifest({
      loaded,
      pkg,
      overlay,
      resolved,
      target: opts,
      action: 'verify-only',
      installation: verification.installation,
      automate: null,
      verification,
    });
  }

  // 1. Ensure the RLS-isolated Monday Organization exists idempotently before org-scoped install.
  if (opts.org) {
    const orgResp = await personalClient.service('list_organizations', {}, null, null);
    const orgList = Array.isArray(orgResp) ? orgResp : (orgResp?.items ?? []);
    if (!orgList.some(o => o.id === opts.org)) {
      await personalClient.service('create_organization', {
        id: opts.org,
        displayName: loaded.roles.organization?.displayName ?? opts.org,
      }, null, null);
    }
  }

  // 2. Inspect existing installations in the target org scope to choose install vs idempotent no-op vs upgrade.
  const existingList = await controlClient.service('list_solution_installations', {
    customerId: overlay.customerId,
    solutionId: pkg.solutionId,
  });
  const current = (existingList.items ?? []).find(item => item.state === 'installed' && item.ontology === resolved.resolvedDocument.id);

  let action;
  let installResult;
  if (!current) {
    if (opts.mode === 'upgrade') {
      throw new Error(`No existing installed receipt for ${pkg.solutionId} in ${opts.org ?? 'personal'}/${opts.ontology}; run install first`);
    }
    action = 'install';
    installResult = await controlClient.service('install_solution_package', { package: pkg, overlay });
  } else if (current.solutionConfigDigest === resolved.solutionConfigDigest) {
    action = 'noop-already-installed';
    installResult = await controlClient.service('get_solution_installation', { installationId: current.id });
  } else {
    if (opts.mode === 'install') {
      throw new Error(`Existing installation ${current.id} has different solutionConfigDigest (${current.solutionConfigDigest}); re-run with --mode upgrade or auto`);
    }
    action = 'upgrade-prepared';
    installResult = await controlClient.service('prepare_solution_upgrade', { package: pkg, overlay });
  }

  // 3. Provision Automate rules idempotently under the operator principal on the target Ontology
  // (engine worker scans object_rules under rule.owner's actor grants; skip while upgrade awaits D2 gate).
  let automate = null;
  if (!opts.skipAutomate && action !== 'upgrade-prepared') {
    automate = await provisionAutomateRules(automateClient, loaded.automateSpecs);
  }

  // 4. Readback verification (full verification on installed states; bundle/receipt check on upgrade-prepared).
  const verification = action === 'upgrade-prepared'
    ? {
      ok: Boolean(installResult?.installation?.state === 'upgrade_prepared' && installResult?.bundleDigest),
      installation: installResult.installation,
      checks: [
        { name: 'upgrade_prepared', ok: installResult?.installation?.state === 'upgrade_prepared', detail: `id=${installResult?.installation?.id}` },
        { name: 'candidate_bundle_created', ok: Boolean(installResult?.bundleDigest), detail: `bundleDigest=${installResult?.bundleDigest}` },
      ],
    }
    : await verifyUnifiedInstallation({
      client: orgClient,
      controlClient,
      automateClient,
      personalClient,
      loaded,
      pkg,
      overlay,
      resolved,
      skipAutomate: opts.skipAutomate,
    });

  return buildApolloReleaseManifest({
    loaded,
    pkg,
    overlay,
    resolved,
    target: opts,
    action,
    installation: installResult,
    automate,
    verification,
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseInstallArgs(process.argv.slice(2));
    if (opts.help) {
      console.log(USAGE);
      process.exit(0);
    }
    const manifest = await installUnifiedFoundry(opts);
    if (opts.outPath) {
      mkdirSync(dirname(resolve(opts.outPath)), { recursive: true });
      writeFileSync(resolve(opts.outPath), JSON.stringify(manifest, null, 2) + '\n', { mode: 0o600 });
    }
    console.log(JSON.stringify(manifest, null, 2));
    if (manifest.verification && !manifest.verification.ok) {
      process.exitCode = 1;
    }
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
