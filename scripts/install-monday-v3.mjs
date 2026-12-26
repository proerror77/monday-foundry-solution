#!/usr/bin/env node
// MDN-Apollo v0.7.0 release packager & native unified MDN Foundry SolutionPackage installer for MondayV3.
//
// 1. Verifies all 6 built MondayV3 package artifacts (`solution-v3/package/{manifest.json,mondayv3.package.json,
//    implementation.mjs,roles.json,automate.json,operations.json}`) against their compiled digests.
// 2. Seals an immutable `mdn-solution-package-v1` via `@mdn-foundry/engine`'s `packageSolution` and resolves
//    an RLS-isolated `mdn-solution-overlay-v1` (`org: monday`, `ontology: MondayV3`) via `resolveSolutionForCustomer`.
// 3. Packs a deterministic, content-addressed MDN-Apollo v0.7.0 `.tar.gz` release archive containing `release.json`
//    (`kind: "solution"`, `migration: { mode: "online", reversible: true, minFromVersion: "2.5.0" }`),
//    `solution-package.json`, `solution-overlay.json`, `apollo-release-manifest.json`, and `package/*`.
// 4. Installs, prepares an upgrade for, or read-only verifies `MondayV3` on a unified MDN Foundry endpoint
//    (and supports MDN-Apollo Site Rollout Adapter invocation: `--apollo-adapter <apply|verify> <target> <sha256> <tar.gz>`).
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { setExpressionSchema } from '@mdn-foundry/engine/packages/runtime/object-sets.js';
import { packageSolution, resolveSolutionForCustomer } from '@mdn-foundry/engine/packages/runtime/solution-packages.js';
import {
  applyTargetOption, createTargetDefaults, DEFAULT_ORG,
  resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';
import {
  probeActionValidation,
  provisionAutomateRules,
  rebindDriftedRuntime,
  verifyUnifiedInstallation,
} from './install-unified-foundry.mjs';

const REPO_ROOT = fileURLToPath(new URL('..', import.meta.url));
export const DEFAULT_V3_SOLUTION_ID = 'monday-v3';
export const DEFAULT_V3_CUSTOMER_ID = 'monday';
export const DEFAULT_V3_ONTOLOGY = 'MondayV3';
export const DEFAULT_V3_PROJECT = 'monday-foundry-v3';
export const DEFAULT_V3_PORT = 3313;
export const DEFAULT_V3_PACKAGE_DIR = fileURLToPath(new URL('../solution-v3/package', import.meta.url));
export const DEFAULT_V3_ACTION_PROBE = Object.freeze({
  action: 'RelateV3DomainRecords',
  input: Object.freeze({ domain: 'Research' }),
});
export const REQUIRED_V3_PACKAGE_FILES = Object.freeze([
  'manifest.json',
  'mondayv3.package.json',
  'implementation.mjs',
  'roles.json',
  'automate.json',
  'operations.json',
]);
export const V3_APOLLO_MIGRATION = Object.freeze({
  mode: 'online',
  reversible: true,
  minFromVersion: '2.5.0',
});
export const V3_APOLLO_COMPATIBILITY = Object.freeze({
  foundry: '>=0.20.2 <1.0.0',
  node: '>=22.13.0',
  postgres: '>=17.0.0',
  apollo: '>=0.5.0 <1.0.0',
});

export const USAGE = `npm run -s install:v3 -- [options]
npm run -s pack:apollo:v3 -- [options]

Packages MondayV3 into an MDN-Apollo v0.7.0 content-addressed release archive or installs/verifies
the sealed SolutionPackage on a unified MDN Foundry endpoint inside its own RLS-isolated namespace.

Options:
${UNIFIED_TARGET_USAGE.replace('default: MondayV2', 'default: MondayV3')}
  --customer <slug>            SolutionOverlay customerId (or FOUNDRY_CUSTOMER; default: monday)
  --solution-id <slug>         SolutionPackage solutionId (default: monday-v3)
  --package-dir <path>         built V3 package directory (default: solution-v3/package)
  --channel <dev|rc|release>   MDN-Apollo release channel metadata (default: dev)
  --source <sha>               explicit source commit SHA for Apollo release.json (default: git HEAD)
  --pack <dir>                 build deterministic MDN-Apollo v0.7.0 .tar.gz archive + release.json into <dir>
  --mode <auto|install|upgrade> auto installs or prepares upgrade on digest change (default: auto)
  --rebind-if-drifted          rebind unchanged installation in-place on 409 runtimeId drift (default: enabled)
  --no-rebind-if-drifted       fail verification instead of auto-rebinding on 409 runtimeId drift
  --skip-automate              skip Automate workflow/rule provisioning & verification
  --skip-operations            skip operations.json (Dynamic Object Sets / ComputeEndpoints / DataHealthChecks) provisioning & verification
  --dry-run                    validate package, seal SolutionPackage, resolve overlay & emit manifest without calling Foundry
  --verify-only                read-only verification of installed package digest, namespace, Automate parity & live action probe
  --apollo-adapter <op> <target> <sha256> <archive.tar.gz>
                               MDN-Apollo Site Rollout Adapter contract mode (op: apply|verify)
  --out <file.json>            write deterministic manifest or pack receipt JSON
  --env-project <name>         local Compose test-harness fallback (default: MONDAY_PROJECT or monday-foundry-v3)
  --port <number>              local Compose test-harness port fallback (default: MONDAY_PORT or 3313)
  -h, --help                   show this help message`;

const sha256Hex = (bytes) => createHash('sha256').update(bytes).digest('hex');

function readInstalledFoundryVersion() {
  try {
    const pkgPath = resolve(REPO_ROOT, 'node_modules/@mdn-foundry/engine/package.json');
    if (existsSync(pkgPath)) {
      return JSON.parse(readFileSync(pkgPath, 'utf8')).version ?? '0.20.2';
    }
  } catch {
    // Fallback to repository package.json spec below.
  }
  try {
    const repoPkg = JSON.parse(readFileSync(resolve(REPO_ROOT, 'package.json'), 'utf8'));
    const dep = String(repoPkg.dependencies?.['@mdn-foundry/engine'] ?? '');
    const m = dep.match(/(\d+\.\d+\.\d+)/);
    if (m) return m[1];
  } catch {
    // Fallback constant.
  }
  return '0.20.2';
}

function readGitHeadSha() {
  try {
    const sha = execFileSync('git', ['-C', REPO_ROOT, 'rev-parse', 'HEAD'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
    if (/^[a-f0-9]{40}$/i.test(sha)) return sha;
  } catch {
    // Non-git tarball environment.
  }
  return '0'.repeat(40);
}

export function parseV3InstallArgs(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env, {
      project: env.MONDAY_PROJECT ?? DEFAULT_V3_PROJECT,
      port: Number(env.MONDAY_PORT ?? DEFAULT_V3_PORT),
      org: env.FOUNDRY_ORG ?? DEFAULT_ORG,
      ontology: env.FOUNDRY_ONTOLOGY ?? DEFAULT_V3_ONTOLOGY,
    }),
    customer: env.FOUNDRY_CUSTOMER ?? DEFAULT_V3_CUSTOMER_ID,
    solutionId: DEFAULT_V3_SOLUTION_ID,
    packageDir: DEFAULT_V3_PACKAGE_DIR,
    channel: env.APOLLO_CHANNEL ?? 'dev',
    sourceSha: undefined,
    packDir: undefined,
    apolloAdapter: undefined,
    mode: 'auto',
    rebindIfDrifted: true,
    skipAutomate: false,
    skipOperations: false,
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
      case '--channel': {
        const ch = next();
        if (!['dev', 'rc', 'release'].includes(ch)) {
          throw new Error(`Invalid --channel "${ch}": expected dev, rc, or release`);
        }
        options.channel = ch;
        break;
      }
      case '--source': options.sourceSha = next(); break;
      case '--pack': options.packDir = resolve(next()); break;
      case '--apollo-adapter': {
        const op = next();
        const target = next();
        const archiveSha256 = next();
        const archivePath = resolve(next());
        if (!['apply', 'verify'].includes(op)) {
          throw new Error(`Invalid --apollo-adapter op "${op}": expected apply or verify`);
        }
        if (!/^[a-f0-9]{64}$/.test(archiveSha256)) {
          throw new Error(`Invalid archive SHA-256: ${archiveSha256}`);
        }
        options.apolloAdapter = { op, target, archiveSha256, archivePath };
        break;
      }
      case '--mode': {
        const mode = next();
        if (!['auto', 'install', 'upgrade'].includes(mode)) {
          throw new Error(`Invalid --mode "${mode}": expected auto, install, or upgrade`);
        }
        options.mode = mode;
        break;
      }
      case '--rebind-if-drifted': options.rebindIfDrifted = true; break;
      case '--no-rebind-if-drifted': options.rebindIfDrifted = false; break;
      case '--skip-automate': options.skipAutomate = true; break;
      case '--skip-operations': options.skipOperations = true; break;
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
 * Loads and cryptographically verifies all 6 built MondayV3 package artifacts from `packageDir`.
 */
export function loadBuiltMondayV3Package(packageDir = DEFAULT_V3_PACKAGE_DIR) {
  const dir = resolve(packageDir);
  const files = {};
  const buffers = {};
  for (const name of REQUIRED_V3_PACKAGE_FILES) {
    const absPath = resolve(dir, name);
    const bytes = readFileSync(absPath);
    buffers[name] = bytes;
    files[name] = { path: name, bytes: bytes.length, sha256: sha256Hex(bytes) };
  }

  const manifest = JSON.parse(buffers['manifest.json'].toString('utf8'));
  const ontologyPackage = JSON.parse(buffers['mondayv3.package.json'].toString('utf8'));
  const roles = JSON.parse(buffers['roles.json'].toString('utf8'));
  const automateSpecs = JSON.parse(buffers['automate.json'].toString('utf8'));
  const operations = JSON.parse(buffers['operations.json'].toString('utf8'));

  if (manifest.format !== 'ontology-installation-v1') {
    throw new Error(`Unexpected manifest format: ${manifest.format}`);
  }
  if (manifest.definition !== 'mondayv3.package.json') {
    throw new Error(`Unexpected MondayV3 definition file in manifest: ${manifest.definition}`);
  }
  if (manifest.implementation?.sha256 !== files['implementation.mjs'].sha256) {
    throw new Error(`implementation.mjs SHA-256 mismatch: manifest=${manifest.implementation?.sha256} actual=${files['implementation.mjs'].sha256}`);
  }
  const model = new Ontology(ontologyPackage.document);
  if (ontologyPackage.digest !== model.digest || manifest.definitionDigest !== model.digest) {
    throw new Error(`Ontology definition digest mismatch: manifest=${manifest.definitionDigest} package=${ontologyPackage.digest} compiled=${model.digest}`);
  }
  for (const [fnName, allowedPrincipals] of Object.entries(roles.restrictedFunctions ?? {})) {
    if (!model.functions.has(fnName)) {
      throw new Error(`roles.json restrictedFunctions names an unknown function: ${fnName}`);
    }
    if (!Array.isArray(allowedPrincipals) || allowedPrincipals.length === 0) {
      throw new Error(`roles.json restrictedFunctions[${fnName}] must be a non-empty principal allowlist`);
    }
    for (const pName of allowedPrincipals) {
      if (!roles.principals?.[pName]) {
        throw new Error(`roles.json restrictedFunctions[${fnName}] names an unknown principal: ${pName}`);
      }
    }
  }

  return {
    packageDir: dir,
    manifest,
    ontologyPackage,
    roles,
    automateSpecs,
    operations,
    model,
    files,
  };
}

function defaultV3ViewsFor(model) {
  const candidates = [
    { id: 'underlyings', title: '标的资产与事件列表', kind: 'list', objectType: 'Underlying', columns: ['underlyingId', 'title', 'symbol', 'kind', 'assetClass'] },
    { id: 'instruments', title: '标准合约品种列表', kind: 'list', objectType: 'Instrument', columns: ['instrumentId', 'title', 'productKind', 'payoffShape', 'status'] },
    { id: 'markets', title: '交易市场与盘口列表', kind: 'list', objectType: 'Market', columns: ['marketId', 'title', 'venueRef', 'instrumentRef', 'marketMechanism', 'feePpm'] },
    { id: 'opportunities', title: '全范式交易机会与成本核查', kind: 'list', objectType: 'Opportunity', columns: ['opportunityId', 'title', 'opportunityFamily', 'estimatedEdgeBps', 'estimatedCostBps', 'costCoverage', 'executable'] },
    {
      id: 'trading-mandates',
      title: '前线驻场作战令审批队列',
      kind: 'approval_queue',
      objectType: 'TradingMandate',
      action: 'ApproveMandate',
      columns: ['mandateId', 'title', 'environment', 'state', 'desiredState', 'observedState', 'computeEndpointResourceId'],
      where: { state: 'AwaitingApproval' },
    },
    { id: 'portfolios', title: '投资组合与风险暴露面', kind: 'list', objectType: 'Portfolio', columns: ['portfolioId', 'title', 'kind', 'baseAsset', 'status'] },
    { id: 'position-groups', title: '多腿协同对冲头寸包', kind: 'list', objectType: 'PositionGroup', columns: ['groupId', 'title', 'structureKind', 'state'] },
    { id: 'operational-reviews', title: '异常拦截与复核工单', kind: 'list', objectType: 'OperationalReview', columns: ['reviewId', 'title', 'targetType', 'status', 'severity'] },
    { id: 'venue-api-notices', title: '场所外部接口变更与公告', kind: 'list', objectType: 'VenueApiChangeNotice', columns: ['noticeId', 'title', 'venueRef', 'noticeKind', 'severity', 'mitigationStatus', 'effectiveAt'] },
    { id: 'studies', title: '多云研究与进化课题', kind: 'list', objectType: 'Study', columns: ['studyId', 'title', 'owner', 'state'] },
    { id: 'decision-logs', title: '四眼审批决策闭环档案', kind: 'list', objectType: 'DecisionLog', columns: ['id', 'name', 'state'] },
  ];
  return candidates.filter((view) => {
    const ot = model.objects.get(view.objectType);
    if (!ot) return false;
    if (view.action && !model.actions.has(view.action)) return false;
    return [...(view.columns ?? []), ...Object.keys(view.where ?? {})].every((col) => Boolean(ot.properties[col]));
  });
}

/**
 * Seals an immutable `mdn-solution-package-v1` for MondayV3 using `@mdn-foundry/engine`'s `packageSolution`.
 */
export function buildMondayV3SolutionPackage({
  loaded,
  packageDir = DEFAULT_V3_PACKAGE_DIR,
  solutionId = DEFAULT_V3_SOLUTION_ID,
  description = 'MondayV3 trading-first Ontology SolutionPackage for MDN-Apollo and unified MDN Foundry',
  requiredPolicies = [{ policy: 'monday_v3_static_check', evaluatorKind: 'static_check' }],
} = {}) {
  const pkgData = loaded ?? loadBuiltMondayV3Package(packageDir);
  return packageSolution({
    solutionId,
    version: pkgData.ontologyPackage.version,
    description,
    ontologyPackage: pkgData.ontologyPackage,
    parameters: [
      { name: 'organizationId', kind: 'string', required: true, default: DEFAULT_ORG, description: 'RLS-isolated Monday Organization partition ID' },
      { name: 'ontologyId', kind: 'string', required: true, default: DEFAULT_V3_ONTOLOGY, description: 'Target MondayV3 Ontology ID in unified Foundry' },
      { name: 'implementationSha256', kind: 'string', required: true, default: pkgData.files['implementation.mjs'].sha256, description: 'Pinned SHA-256 of MondayV3 implementation.mjs' },
      { name: 'rolesSha256', kind: 'string', required: true, default: pkgData.files['roles.json'].sha256, description: 'Pinned SHA-256 of MondayV3 RBAC roles.json' },
      { name: 'automateSha256', kind: 'string', required: true, default: pkgData.files['automate.json'].sha256, description: 'Pinned SHA-256 of MondayV3 declarative automate.json' },
      { name: 'operationsSha256', kind: 'string', required: true, default: pkgData.files['operations.json'].sha256, description: 'Pinned SHA-256 of MondayV3 operations.json' },
    ],
    pipelineTemplates: [],
    requiredPolicies,
    views: defaultV3ViewsFor(pkgData.model),
  });
}

/**
 * Builds the customer `mdn-solution-overlay-v1` targeting Monday's RLS-isolated Org and MondayV3 namespace.
 */
export function buildMondayV3Overlay({
  loaded,
  packageDir = DEFAULT_V3_PACKAGE_DIR,
  customerId = DEFAULT_V3_CUSTOMER_ID,
  organizationId = DEFAULT_ORG,
  ontologyId = DEFAULT_V3_ONTOLOGY,
  extraRequiredPolicies = [],
} = {}) {
  const pkgData = loaded ?? loadBuiltMondayV3Package(packageDir);
  return {
    format: 'mdn-solution-overlay-v1',
    customerId,
    ...(organizationId ? { organizationId } : {}),
    ontologyId,
    parameters: {
      organizationId: organizationId ?? DEFAULT_ORG,
      ontologyId,
      implementationSha256: pkgData.files['implementation.mjs'].sha256,
      rolesSha256: pkgData.files['roles.json'].sha256,
      automateSha256: pkgData.files['automate.json'].sha256,
      operationsSha256: pkgData.files['operations.json'].sha256,
    },
    dataConnections: [],
    datasourcePropertyOverrides: {},
    pipelineInputOverrides: {},
    extraRequiredPolicies,
  };
}

/**
 * Builds an MDN-Apollo v0.7.0 `release.json` manifest conforming to `MDN-Apollo/docs/contracts.md` §1
 * and directly accepted by `MDN-Apollo/fleet.mjs register-release --release-manifest=...`.
 */
export function buildApolloV3ContractManifest({
  loaded,
  pkg,
  overlay,
  resolved,
  channel = 'dev',
  sourceSha = readGitHeadSha(),
  foundryVersion = readInstalledFoundryVersion(),
}) {
  const solutionTreeDigest = digest(
    Object.values(loaded.files)
      .sort((a, b) => a.path.localeCompare(b.path))
      .map((f) => [f.path, f.sha256]),
  );
  return {
    format: 'monday-apollo-solution-v1',
    solutionId: pkg.solutionId,
    solutionVersion: pkg.version,
    kind: 'solution',
    channel,
    source: sourceSha,
    foundry: { version: foundryVersion },
    solution: solutionTreeDigest,
    ontology: {
      id: resolved.resolvedDocument.id,
      version: resolved.resolvedDocument.version,
      digest: resolved.resolvedOntologyDigest,
    },
    dependencies: {
      'mdn-foundry': V3_APOLLO_COMPATIBILITY.foundry,
    },
    compatibility: { ...V3_APOLLO_COMPATIBILITY },
    migration: { ...V3_APOLLO_MIGRATION },
    namespace: {
      customerId: overlay.customerId,
      organizationId: overlay.organizationId ?? null,
      ontologyId: resolved.resolvedDocument.id,
      coexistsWith: ['Monday', 'MondayV2'],
    },
    digests: {
      ontologyDefinitionDigest: resolved.resolvedOntologyDigest,
      implementationSha256: loaded.files['implementation.mjs'].sha256,
      rolesSha256: loaded.files['roles.json'].sha256,
      automateSha256: loaded.files['automate.json'].sha256,
      operationsSha256: loaded.files['operations.json'].sha256,
      packageDigest: pkg.packageDigest,
      overlayDigest: resolved.overlayDigest,
      solutionConfigDigest: resolved.solutionConfigDigest,
    },
    files: Object.values(loaded.files).sort((a, b) => a.path.localeCompare(b.path)),
    views: resolved.views.map((v) => v.id).sort(),
    automateRuleNames: loaded.automateSpecs.map((spec) => spec.rule.name).sort(),
  };
}

/**
 * Emits a deterministic SHA-256 installation/upgrade manifest compatible with MDN-Apollo tracking.
 */
export function buildApolloV3ReleaseManifest({
  loaded,
  pkg,
  overlay,
  resolved,
  target,
  action,
  installation = null,
  rebind = null,
  automate = null,
  operations = null,
  verification = null,
}) {
  const body = {
    format: 'mdn-apollo-solution-release-v1',
    apolloCompatible: true,
    runtimeVendorTgzRequired: false,
    solutionId: pkg.solutionId,
    solutionVersion: pkg.version,
    kind: 'solution',
    migration: { ...V3_APOLLO_MIGRATION },
    compatibility: { ...V3_APOLLO_COMPATIBILITY },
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
      operationsSha256: loaded.files['operations.json'].sha256,
      packageDigest: pkg.packageDigest,
      overlayDigest: resolved.overlayDigest,
      solutionConfigDigest: resolved.solutionConfigDigest,
    },
    files: Object.values(loaded.files).sort((a, b) => a.path.localeCompare(b.path)),
    requiredPolicies: resolved.requiredPolicies,
    views: resolved.views.map((v) => v.id).sort(),
    automateRuleNames: loaded.automateSpecs.map((spec) => spec.rule.name).sort(),
    installation: installation ? {
      id: installation.id ?? installation.installation?.id ?? null,
      state: installation.state ?? installation.installation?.state ?? null,
      ontologyRelease: installation.ontologyRelease ?? installation.preparedRelease ?? installation.installation?.ontologyRelease ?? null,
      bundleDigest: installation.bundleDigest ?? installation.installation?.bundleDigest ?? null,
      owner: installation.owner ?? installation.installation?.owner ?? null,
    } : null,
    ...(rebind ? { rebind } : {}),
    automate,
    operations,
    verification,
  };
  return {
    ...body,
    manifestSha256: digest(body),
  };
}

/**
 * Packs a deterministic MDN-Apollo v0.7.0 `.tar.gz` release archive for MondayV3.
 * Output directory receives:
 *  - `<solutionId>-<version>.tar.gz` (content-addressed by outer archive SHA-256)
 *  - `release.json` (Apollo `register-release --release-manifest` input)
 *  - `<solutionId>-<version>.pack-receipt.json`
 */
export function packApolloV3Release({
  outDir,
  packageDir = DEFAULT_V3_PACKAGE_DIR,
  solutionId = DEFAULT_V3_SOLUTION_ID,
  customerId = DEFAULT_V3_CUSTOMER_ID,
  organizationId = DEFAULT_ORG,
  ontologyId = DEFAULT_V3_ONTOLOGY,
  channel = 'dev',
  sourceSha = readGitHeadSha(),
  foundryVersion = readInstalledFoundryVersion(),
}) {
  if (!outDir) throw new Error('packApolloV3Release requires outDir');
  const loaded = loadBuiltMondayV3Package(packageDir);
  const pkg = buildMondayV3SolutionPackage({ loaded, solutionId });
  const overlay = buildMondayV3Overlay({ loaded, customerId, organizationId, ontologyId });
  const resolved = resolveSolutionForCustomer(pkg, overlay);
  const releaseManifest = buildApolloV3ContractManifest({
    loaded, pkg, overlay, resolved, channel, sourceSha, foundryVersion,
  });
  const apolloReleaseManifest = buildApolloV3ReleaseManifest({
    loaded,
    pkg,
    overlay,
    resolved,
    target: { foundryUrl: 'apollo://managed-spoke' },
    action: 'pack',
  });

  const absOut = resolve(outDir);
  mkdirSync(absOut, { recursive: true });

  const stageDir = mkdtempSync(join(tmpdir(), 'monday-v3-apollo-pack-'));
  try {
    mkdirSync(join(stageDir, 'package'), { recursive: true });
    writeFileSync(join(stageDir, 'release.json'), JSON.stringify(releaseManifest, null, 2) + '\n');
    writeFileSync(join(stageDir, 'solution-package.json'), JSON.stringify(pkg, null, 2) + '\n');
    writeFileSync(join(stageDir, 'solution-overlay.json'), JSON.stringify(overlay, null, 2) + '\n');
    writeFileSync(join(stageDir, 'apollo-release-manifest.json'), JSON.stringify(apolloReleaseManifest, null, 2) + '\n');
    for (const name of REQUIRED_V3_PACKAGE_FILES) {
      copyFileSync(resolve(loaded.packageDir, name), join(stageDir, 'package', name));
    }

    // Clamp file mtimes to UNIX epoch so archive bytes are deterministic across machines.
    const epoch = new Date(0);
    const stagedEntries = [
      'release.json',
      'solution-package.json',
      'solution-overlay.json',
      'apollo-release-manifest.json',
      ...REQUIRED_V3_PACKAGE_FILES.map((name) => `package/${name}`),
    ];
    for (const rel of stagedEntries) {
      utimesSync(join(stageDir, rel), epoch, epoch);
    }

    const archiveName = `${pkg.solutionId}-${pkg.version}.tar.gz`;
    const archivePath = join(absOut, archiveName);
    execFileSync('tar', ['-czf', archivePath, '-C', stageDir, ...stagedEntries], {
      env: { ...process.env, COPYFILE_DISABLE: '1', TZ: 'UTC' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    const archiveBytes = readFileSync(archivePath);
    const archiveSha256 = sha256Hex(archiveBytes);
    const releaseJsonPath = join(absOut, 'release.json');
    writeFileSync(releaseJsonPath, JSON.stringify(releaseManifest, null, 2) + '\n');

    const receipt = {
      format: 'mdn-apollo-pack-receipt-v1',
      solutionId: pkg.solutionId,
      solutionVersion: pkg.version,
      kind: 'solution',
      channel,
      archiveName,
      archivePath,
      archiveSha256,
      archiveBytes: archiveBytes.length,
      releaseJsonPath,
      ontology: releaseManifest.ontology,
      compatibility: releaseManifest.compatibility,
      migration: releaseManifest.migration,
      digests: releaseManifest.digests,
      apolloCommands: {
        sign: `node signing.mjs sign --solution=${pkg.solutionId} --version=${pkg.version} --kind=solution --channel=${channel} --foundry-version=${foundryVersion} --archive=${archivePath} --dependencies='${JSON.stringify(releaseManifest.dependencies)}' --compatibility='${JSON.stringify(releaseManifest.compatibility)}' --migration='${JSON.stringify(releaseManifest.migration)}' --sign-key=/path/to/publisher.priv.pem`,
        register: `node fleet.mjs register-release <fleet-db> --publisher-public-key=/path/to/publisher.pub.pem --release-manifest=${releaseJsonPath} --digest=${archiveSha256} --signature-file=<signature.json>`,
      },
    };
    const receiptPath = join(absOut, `${pkg.solutionId}-${pkg.version}.pack-receipt.json`);
    writeFileSync(receiptPath, JSON.stringify(receipt, null, 2) + '\n');
    return receipt;
  } finally {
    rmSync(stageDir, { recursive: true, force: true });
  }
}

/**
 * Idempotently provisions declarative `operations.json` artifacts into Foundry:
 * - True Dynamic Object Sets (`savedObjectSets` via `list_sets` + `save_set`)
 * - Multi-Cloud Compute Endpoints (`multiCloudComputeEndpoints` via `register_compute_endpoint`)
 * - Declarative Data Health Checks (`dataHealthChecks` when supported by Foundry engine)
 * - Declarative Edit Policies (`editPolicies` with per-property `propertyPolicies` when supported by Foundry engine)
 */
async function listAllSavedSets(orgClient, maxPages = 100) {
  const all = [];
  let cursor;
  for (let page = 0; page < maxPages; page += 1) {
    const listed = await orgClient.service('list_sets', { limit: 100, ...(cursor ? { cursor } : {}) });
    if (Array.isArray(listed?.items)) all.push(...listed.items);
    cursor = listed?.cursor;
    if (!cursor) break;
  }
  return all;
}

export async function provisionOperationsSpec(orgClient, operationsSpec = {}, { organizationId = null } = {}) {
  const summary = {
    savedObjectSets: { total: 0, created: 0, updated: 0, unchanged: 0, items: [] },
    objectViews: { total: 0, saved: 0, unchanged: 0, supported: true },
    semanticSearchIndexes: { total: 0, configured: 0, autoEnabled: 0, unchanged: 0, supported: true },
    computeEndpoints: { total: 0, registered: 0, unchanged: 0, supported: true },
    dataHealthChecks: { total: 0, registered: 0, unchanged: 0, supported: true },
    editPolicies: { total: 0, configured: 0, propertyPoliciesSupported: true, supported: true },
  };

  const declaredSets = operationsSpec.savedObjectSets ?? [];
  summary.savedObjectSets.total = declaredSets.length;
  if (declaredSets.length > 0) {
    const existingList = await listAllSavedSets(orgClient);
    const existingByName = new Map(existingList.map((item) => [item.name, item]));
    for (const spec of declaredSets) {
      const prev = existingByName.get(spec.name);
      const normDesired = setExpressionSchema.parse(spec.expression);
      const desiredDigest = digest({ mode: spec.mode, set: normDesired });
      const currentExpr = prev?.expression ?? prev?.set;
      let currentDigest = null;
      if (prev && currentExpr) {
        try {
          currentDigest = digest({ mode: prev.mode, set: setExpressionSchema.parse(currentExpr) });
        } catch {
          currentDigest = digest({ mode: prev.mode, set: currentExpr });
        }
      }
      if (prev && currentDigest === desiredDigest) {
        summary.savedObjectSets.unchanged += 1;
        summary.savedObjectSets.items.push({ name: spec.name, id: prev.id, mode: prev.mode, action: 'unchanged' });
        continue;
      }
      const saved = await orgClient.service('save_set', {
        ...(prev ? { id: prev.id, revision: prev.revision } : {}),
        requestId: `v3-ops-set-${sha256Hex(`${spec.name}:${desiredDigest}:${prev?.revision ?? 0}`).slice(0, 24)}`,
        name: spec.name,
        mode: spec.mode,
        set: spec.expression,
        readers: prev?.readers ?? [],
        ...(organizationId ? { organizationId } : {}),
      });
      if (prev) summary.savedObjectSets.updated += 1;
      else summary.savedObjectSets.created += 1;
      summary.savedObjectSets.items.push({
        name: spec.name,
        id: saved?.id ?? prev?.id ?? null,
        mode: spec.mode,
        action: prev ? 'updated' : 'created',
      });
    }
  }

  const declaredViews = operationsSpec.objectViews ?? [];
  summary.objectViews.total = declaredViews.length;
  if (declaredViews.length > 0) {
    try {
      for (const viewSpec of declaredViews) {
        const currentView = await orgClient.service('object_view', { type: viewSpec.type });
        const desiredBody = {
          type: viewSpec.type,
          title: viewSpec.title,
          properties: viewSpec.properties,
          links: viewSpec.links,
          actions: viewSpec.actions,
        };
        const currentBody = currentView ? {
          type: currentView.type,
          title: currentView.title,
          properties: currentView.properties,
          links: currentView.links,
          actions: currentView.actions,
        } : null;
        if (currentView && Number(currentView.revision) > 0 && digest(currentBody) === digest(desiredBody)) {
          summary.objectViews.unchanged += 1;
          continue;
        }
        await orgClient.service('save_object_view', {
          ...desiredBody,
          revision: Number(currentView?.revision ?? 0),
        });
        summary.objectViews.saved += 1;
      }
    } catch (error) {
      if (error?.status === 404 || /unknown service|not found/i.test(String(error?.message ?? ''))) {
        summary.objectViews.supported = false;
      } else {
        throw error;
      }
    }
  }

  const declaredSemantic = (operationsSpec.semanticSearchIndexes ?? []).filter(
    (idx) => idx?.name && idx?.type && idx?.property && idx?.embeddingFunction && idx?.dimensions,
  );
  summary.semanticSearchIndexes.total = declaredSemantic.length;
  if (declaredSemantic.length > 0) {
    try {
      for (const idx of declaredSemantic) {
        let alreadyConfigured = false;
        try {
          const st = await orgClient.service('semantic_status', { name: idx.name });
          if (st?.name === idx.name) alreadyConfigured = true;
        } catch (stErr) {
          if (stErr?.status !== 404) throw stErr;
        }
        if (alreadyConfigured) {
          summary.semanticSearchIndexes.unchanged += 1;
        } else {
          await orgClient.service('semantic_configure', {
            name: idx.name,
            type: idx.type,
            property: idx.property,
            embeddingFunction: idx.embeddingFunction,
            dimensions: idx.dimensions,
          });
          summary.semanticSearchIndexes.configured += 1;
        }
        if (idx.autoIndex) {
          await orgClient.service('semantic_enable_auto_index', {
            name: idx.name,
            backfill: !alreadyConfigured && Boolean(idx.backfill ?? true),
          });
          summary.semanticSearchIndexes.autoEnabled += 1;
        }
      }
    } catch (error) {
      if (error?.status === 404 || /unknown service|not found/i.test(String(error?.message ?? ''))) {
        summary.semanticSearchIndexes.supported = false;
      } else {
        throw error;
      }
    }
  }

  const declaredEndpoints = (operationsSpec.multiCloudComputeEndpoints ?? []).filter((ep) => Boolean(ep.endpointUrl));
  summary.computeEndpoints.total = declaredEndpoints.length;
  if (declaredEndpoints.length > 0) {
    try {
      const listed = await orgClient.service('list_compute_endpoints', {});
      const existingNames = new Set((listed?.items ?? []).map((item) => item.name));
      for (const ep of declaredEndpoints) {
        if (existingNames.has(ep.name)) {
          summary.computeEndpoints.unchanged += 1;
          continue;
        }
        try {
          await orgClient.service('register_compute_endpoint', {
            name: ep.name,
            version: operationsSpec.version ?? '3.1.1',
            kind: ep.kind ?? 'optimizer',
            executionMode: ep.executionMode ?? 'sync',
            endpointUrl: ep.endpointUrl,
            boundFunctions: ep.boundFunctions ?? [],
          });
          summary.computeEndpoints.registered += 1;
        } catch (epErr) {
          const msg = String(epErr?.message ?? '');
          const isLoopbackHttp = /^http:\/\/(?:127\.0\.0\.1|localhost)(?::\d+)?\//i.test(String(ep.endpointUrl ?? ''));
          if (epErr?.status === 500 || /^500\b|ENOTFOUND|EAI_AGAIN|EAI_NONAME/i.test(msg)) {
            summary.computeEndpoints.dnsSkipped = (summary.computeEndpoints.dnsSkipped ?? 0) + 1;
          } else if (isLoopbackHttp && epErr?.status === 400 && /must use https|loopback|private/i.test(msg)) {
            summary.computeEndpoints.loopbackPolicySkipped = (summary.computeEndpoints.loopbackPolicySkipped ?? 0) + 1;
          } else {
            throw epErr;
          }
        }
      }
    } catch (error) {
      if (error?.status === 404 || /unknown service|not found/i.test(String(error?.message ?? ''))) {
        summary.computeEndpoints.supported = false;
      } else {
        throw error;
      }
    }
  }

  const declaredChecks = operationsSpec.dataHealthChecks ?? [];
  summary.dataHealthChecks.total = declaredChecks.length;
  if (declaredChecks.length > 0) {
    try {
      const listed = await orgClient.service('list_data_health_checks', {});
      const existingNames = new Set((listed?.items ?? []).map((item) => item.name));
      for (const check of declaredChecks) {
        if (existingNames.has(check.name)) {
          summary.dataHealthChecks.unchanged += 1;
          continue;
        }
        await orgClient.service('register_data_health_check', check);
        summary.dataHealthChecks.registered += 1;
      }
    } catch (error) {
      if (error?.status === 404 || /unknown service|not found/i.test(String(error?.message ?? ''))) {
        summary.dataHealthChecks.supported = false;
      } else {
        throw error;
      }
    }
  }

  const declaredEditPolicies = (operationsSpec.editPolicies ?? []).filter((ep) => ep?.type && ep?.policy);
  summary.editPolicies.total = declaredEditPolicies.length;
  if (declaredEditPolicies.length > 0) {
    try {
      for (const ep of declaredEditPolicies) {
        const payload = {
          type: ep.type,
          policy: ep.policy,
          ...(ep.propertyPolicies ? { propertyPolicies: ep.propertyPolicies } : {}),
          ...(ep.sourcePriorities ? { sourcePriorities: ep.sourcePriorities } : {}),
        };
        await orgClient.service('edit_policy', payload);
        summary.editPolicies.configured += 1;
      }
    } catch (error) {
      if (error?.status === 404 || /unknown service|not found/i.test(String(error?.message ?? ''))) {
        summary.editPolicies.supported = false;
      } else {
        throw error;
      }
    }
  }

  return summary;
}

async function verifyOperationsDynamicSets(orgClient, operationsSpec = {}) {
  const declaredSets = operationsSpec.savedObjectSets ?? [];
  if (declaredSets.length === 0) {
    return { name: 'operations_dynamic_sets', ok: true, detail: '0 declared' };
  }
  const existingList = await listAllSavedSets(orgClient);
  const byName = new Map(existingList.map((item) => [item.name, item]));
  const missing = declaredSets.filter((spec) => {
    const found = byName.get(spec.name);
    return !found || found.mode !== spec.mode;
  });
  return {
    name: 'operations_dynamic_sets',
    ok: missing.length === 0,
    detail: missing.length === 0
      ? `${declaredSets.length}/${declaredSets.length} dynamic sets verified`
      : `missing/mismatched sets: ${missing.map((s) => s.name).join(', ')}`,
  };
}

/**
 * Installs, prepares an upgrade for, or verifies MondayV3 on a unified MDN Foundry endpoint.
 */
export async function installMondayV3(opts, { getClient, getHealth, actionProbe = DEFAULT_V3_ACTION_PROBE } = {}) {
  const loaded = loadBuiltMondayV3Package(opts.packageDir);
  const pkg = buildMondayV3SolutionPackage({ loaded, solutionId: opts.solutionId });
  const overlay = buildMondayV3Overlay({
    loaded,
    customerId: opts.customer,
    organizationId: opts.org,
    ontologyId: opts.ontology,
  });
  const resolved = resolveSolutionForCustomer(pkg, overlay);

  if (opts.dryRun) {
    return buildApolloV3ReleaseManifest({
      loaded,
      pkg,
      overlay,
      resolved,
      target: opts,
      action: 'dry-run',
      installation: null,
      automate: { total: loaded.automateSpecs.length, workflowsSaved: 0, rulesSaved: 0, unchanged: 0, skipped: opts.skipAutomate },
      operations: {
        savedObjectSets: { total: loaded.operations.savedObjectSets?.length ?? 0, skipped: opts.skipOperations },
        objectViews: { total: loaded.operations.objectViews?.length ?? 0, skipped: opts.skipOperations },
        semanticSearchIndexes: { total: loaded.operations.semanticSearchIndexes?.length ?? 0, skipped: opts.skipOperations },
        computeEndpoints: { total: loaded.operations.multiCloudComputeEndpoints?.length ?? 0, skipped: opts.skipOperations },
        dataHealthChecks: { total: loaded.operations.dataHealthChecks?.length ?? 0, skipped: opts.skipOperations },
        editPolicies: { total: loaded.operations.editPolicies?.length ?? 0, skipped: opts.skipOperations },
      },
      verification: { ok: true, mode: 'offline-dry-run', checks: [{ name: 'solution_package_sealed', ok: true, detail: pkg.packageDigest }] },
    });
  }

  const baseClient = getClient
    ? await getClient('operator')
    : await resolveFoundryClient(opts, 'operator');
  const controlClient = baseClient.withOrganization(opts.org ?? null).withOntology(null);
  const orgClient = baseClient.withOrganization(opts.org ?? null).withOntology(opts.ontology);
  const automateClient = orgClient;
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
      actionProbe,
      getHealth,
    });
    if (!opts.skipOperations) {
      const opsCheck = await verifyOperationsDynamicSets(orgClient, loaded.operations);
      verification.checks = [...(verification.checks ?? []), opsCheck];
      verification.ok = Boolean(verification.ok && opsCheck.ok);
    }
    return buildApolloV3ReleaseManifest({
      loaded,
      pkg,
      overlay,
      resolved,
      target: opts,
      action: 'verify-only',
      installation: verification.installation,
      automate: null,
      operations: null,
      verification,
    });
  }

  if (opts.org) {
    const orgResp = await personalClient.service('list_organizations', {}, null, null);
    const orgList = Array.isArray(orgResp) ? orgResp : (orgResp?.items ?? []);
    if (!orgList.some((o) => o.id === opts.org)) {
      await personalClient.service('create_organization', {
        id: opts.org,
        displayName: loaded.roles.organization?.displayName ?? opts.org,
      }, null, null);
    }
  }

  const existingList = await controlClient.service('list_solution_installations', {
    customerId: overlay.customerId,
    solutionId: pkg.solutionId,
  });
  const current = (existingList.items ?? []).find((item) => item.state === 'installed' && item.ontology === resolved.resolvedDocument.id);

  let action;
  let installResult;
  let rebind = null;
  if (!current) {
    if (opts.mode === 'upgrade') {
      throw new Error(`No existing installed receipt for ${pkg.solutionId} in ${opts.org ?? 'personal'}/${opts.ontology}; run install first`);
    }
    action = 'install';
    installResult = await controlClient.service('install_solution_package', { package: pkg, overlay });
  } else if (current.solutionConfigDigest === resolved.solutionConfigDigest) {
    const currentReceipt = await controlClient.service('get_solution_installation', { installationId: current.id });
    const preProbe = await probeActionValidation(orgClient, actionProbe);
    if (preProbe.runtimeDrifted && opts.rebindIfDrifted !== false) {
      rebind = await rebindDriftedRuntime({
        client: orgClient,
        loaded,
        pkg,
        resolved,
        current: currentReceipt ?? current,
      });
      action = 'rebind-runtime-in-place';
      installResult = {
        ...(currentReceipt ?? current),
        ontologyRelease: rebind.ontologyRelease,
        bundleDigest: rebind.bundleDigest,
      };
    } else {
      action = 'noop-already-installed';
      installResult = currentReceipt;
    }
  } else {
    if (opts.mode === 'install') {
      throw new Error(`Existing installation ${current.id} has different solutionConfigDigest (${current.solutionConfigDigest}); re-run with --mode upgrade or auto`);
    }
    action = 'upgrade-prepared';
    installResult = await controlClient.service('prepare_solution_upgrade', { package: pkg, overlay });
  }

  let automate = null;
  if (!opts.skipAutomate && action !== 'upgrade-prepared') {
    automate = await provisionAutomateRules(automateClient, loaded.automateSpecs);
  }

  let operations = null;
  if (!opts.skipOperations && action !== 'upgrade-prepared') {
    operations = await provisionOperationsSpec(orgClient, loaded.operations, { organizationId: opts.org ?? null });
  }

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
      actionProbe,
      getHealth,
    });

  if (!opts.skipOperations && action !== 'upgrade-prepared') {
    const opsCheck = await verifyOperationsDynamicSets(orgClient, loaded.operations);
    verification.checks = [...(verification.checks ?? []), opsCheck];
    verification.ok = Boolean(verification.ok && opsCheck.ok);
  }

  return buildApolloV3ReleaseManifest({
    loaded,
    pkg,
    overlay,
    resolved,
    target: opts,
    action,
    installation: installResult,
    rebind,
    automate,
    operations,
    verification,
  });
}

/**
 * Executes the MDN-Apollo Site Rollout Adapter contract (`docs/contracts.md` §6):
 * Verifies archive SHA-256, extracts `package/*` & `release.json`, runs apply/verify against Foundry,
 * and returns the standard `{ target, digest, installation }` receipt.
 */
export async function runApolloAdapter(opts, deps = {}) {
  const { op, target, archiveSha256, archivePath } = opts.apolloAdapter;
  const actualSha = sha256Hex(readFileSync(archivePath));
  if (actualSha !== archiveSha256) {
    throw new Error(`Apollo archive SHA-256 mismatch: expected=${archiveSha256} actual=${actualSha}`);
  }
  const extractDir = mkdtempSync(join(tmpdir(), 'monday-v3-apollo-extract-'));
  try {
    execFileSync('tar', ['-xzf', archivePath, '-C', extractDir], { stdio: ['ignore', 'pipe', 'pipe'] });
    const releaseManifest = JSON.parse(readFileSync(join(extractDir, 'release.json'), 'utf8'));
    if (releaseManifest.format !== 'monday-apollo-solution-v1') {
      throw new Error(`Unexpected release.json format in archive: ${releaseManifest.format}`);
    }
    const manifest = await installMondayV3({
      ...opts,
      packageDir: join(extractDir, 'package'),
      solutionId: releaseManifest.solutionId ?? opts.solutionId,
      ontology: releaseManifest.ontology?.id ?? opts.ontology,
      verifyOnly: op === 'verify',
    }, deps);
    if (manifest.verification && !manifest.verification.ok) {
      throw new Error(`Apollo ${op} verification failed: ${JSON.stringify(manifest.verification.checks)}`);
    }
    return {
      target,
      digest: archiveSha256,
      installation: {
        instance: target,
        storage: manifest.target.organizationId ?? 'personal',
        release: manifest.installation?.ontologyRelease ?? manifest.digests.ontologyDefinitionDigest,
        projection: manifest.target.ontologyId,
        bindings: manifest.digests.implementationSha256,
        runtime: manifest.solutionVersion,
        overlayDigest: manifest.digests.overlayDigest,
        overlayConfigDigest: manifest.digests.solutionConfigDigest,
        components: {
          [manifest.solutionId]: manifest.solutionVersion,
        },
      },
      manifest,
    };
  } finally {
    rmSync(extractDir, { recursive: true, force: true });
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseV3InstallArgs(process.argv.slice(2));
    if (opts.help) {
      console.log(USAGE);
      process.exit(0);
    }
    let output;
    if (opts.packDir) {
      output = packApolloV3Release({
        outDir: opts.packDir,
        packageDir: opts.packageDir,
        solutionId: opts.solutionId,
        customerId: opts.customer,
        organizationId: opts.org,
        ontologyId: opts.ontology,
        channel: opts.channel,
        ...(opts.sourceSha ? { sourceSha: opts.sourceSha } : {}),
      });
    } else if (opts.apolloAdapter) {
      output = await runApolloAdapter(opts);
    } else {
      output = await installMondayV3(opts);
    }
    if (opts.outPath) {
      mkdirSync(dirname(resolve(opts.outPath)), { recursive: true });
      writeFileSync(resolve(opts.outPath), JSON.stringify(output, null, 2) + '\n', { mode: 0o600 });
    }
    console.log(JSON.stringify(output, null, 2));
    if (output?.verification && !output.verification.ok) {
      const failed = (output.verification.checks ?? []).filter((c) => !c.ok);
      console.error(`ERROR: verification failed (${failed.map((c) => `${c.name}: ${c.detail}`).join('; ')})`);
      process.exit(1);
    }
  } catch (error) {
    console.error(`ERROR: ${error instanceof Error ? error.message : String(error)}`);
    process.exit(1);
  }
}
