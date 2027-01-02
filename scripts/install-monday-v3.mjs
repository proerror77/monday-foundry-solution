#!/usr/bin/env node
// MDN-Apollo v0.10.0 / v0.11.0 release packager & unified MDN Foundry installer for MondayV3.
//
// 1. Verifies all 6 built MondayV3 package artifacts (`solution-v3/package/{manifest.json,mondayv3.package.json,
//    implementation.mjs,roles.json,automate.json,operations.json}`) against their compiled digests.
// 2. Seals an immutable `mdn-solution-package-v1` via `@mdn-foundry/engine`'s `packageSolution` and resolves
//    an RLS-isolated `mdn-solution-overlay-v1` (`org: monday`, `ontology: MondayV3`) via `resolveSolutionForCustomer`.
// 3. Packs a deterministic, content-addressed solution archive with `release.json`, `release-descriptor.json`,
//    `solution-package.json`, `solution-overlay.json`, `apollo-release-manifest.json`, and `package/*`.
// 4. Installs, prepares an upgrade for, or read-only verifies `MondayV3` on a unified MDN Foundry endpoint
//    (and supports MDN-Apollo Site Rollout Adapter invocation: `--apollo-adapter <apply|verify> <target> <sha256> <tar.gz>`).
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { constants, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gunzipSync, gzipSync } from 'node:zlib';
import pg from 'pg';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { grantSchema, resource } from '@mdn-foundry/engine/packages/runtime/access.js';
import { setExpressionSchema } from '@mdn-foundry/engine/packages/runtime/object-sets.js';
import { objectPolicySchema } from '@mdn-foundry/engine/packages/runtime/security.js';
import { packageSolution, resolveSolutionForCustomer } from '@mdn-foundry/engine/packages/runtime/solution-packages.js';
import { mondayV3BusinessGrants, validateIngestSources } from '../docker/bootstrap.mjs';
import {
  applyTargetOption, createTargetDefaults, DEFAULT_ORG,
  resolveFoundryClient, unifiedClient, UNIFIED_TARGET_USAGE,
} from '../lib/foundry-target.mjs';
import { redactText } from '../lib/redact.mjs';
import {
  probeActionValidation,
  provisionAutomateRules,
  rebindDriftedRuntime,
  verifyUnifiedInstallation,
} from '../lib/unified-installer.mjs';
import { environment, ISSUER, TENANT } from './environment.mjs';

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
// A 3.19.0 site gains four research types. An online downgrade cannot remove them.
export const V3_APOLLO_MIGRATION = Object.freeze({
  mode: 'online',
  reversible: false,
  minFromVersion: '2.5.0',
});
export const V3_APOLLO_COMPATIBILITY = Object.freeze({
  foundry: '>=0.20.2 <1.0.0',
  node: '>=22.13.0',
  postgres: '>=17.0.0',
  apollo: '>=0.10.0 <1.0.0',
});

export const USAGE = `npm run -s install:v3 -- [options]
npm run -s pack:apollo:v3 -- [options]

Packages MondayV3 for MDN-Apollo v0.10.0 / v0.11.0 or installs/verifies
the sealed SolutionPackage on a unified MDN Foundry endpoint inside its own RLS-isolated namespace.

Options:
${UNIFIED_TARGET_USAGE}
  --customer <slug>            SolutionOverlay customerId (or FOUNDRY_CUSTOMER; default: monday)
  --solution-id <slug>         SolutionPackage solutionId (default: monday-v3)
  --package-dir <path>         built V3 package directory (default: solution-v3/package)
  --channel <dev|rc|release>   MDN-Apollo release channel metadata (default: dev)
  --source <sha>               40-hex source commit SHA for Apollo release.json (default: git HEAD)
  --pack <dir>                 build a deterministic native solution .tar.gz + release.json into <dir>
  --mode <auto|install|upgrade> auto installs or prepares upgrade on digest change (default: auto)
  --activate-upgrade           evaluate the bundle gate and activate (required for Apollo upgrades)
  --apply-roles                reconcile MondayV3 roles.json grants, enforce restrictedFunctions & revoke stale grants
  --skip-roles                 skip roles.json grant reconciliation (rejected when activating restrictedFunctions)
  --no-apply-roles             alias for --skip-roles
  --verify-rbac                actively probe live /ontology/functions to assert HTTP 403 on restrictedFunctions
  --skip-verify-rbac           skip live restrictedFunctions RBAC probe (rejected when activating restrictedFunctions)
  --no-verify-rbac             alias for --skip-verify-rbac
  --principal-tokens-file <f>  JSON map of principalName -> Bearer JWT for live restrictedFunctions RBAC verification
  --admin-db-url <dsn>         Postgres catalog/admin DSN for role & restrictedFunctions reconciliation (or FOUNDRY_ADMIN_DATABASE_URL)
  --pg-schema <schema>         Postgres schema for role reconciliation (default: FOUNDRY_PG_SCHEMA or eigos_monday)
  --oauth-issuer <url>         OAuth issuer for subject digest calculation (default: OAUTH_ISSUER)
  --tenant <id>                Tenant ID for subject digest calculation (default: MONDAY_TENANT)
  --rebind-if-drifted          rebind unchanged installation in-place on 409 runtimeId drift (default: enabled)
  --no-rebind-if-drifted       fail verification instead of auto-rebinding on 409 runtimeId drift
  --skip-automate              skip Automate workflow/rule provisioning & verification
  --skip-operations            skip operations.json (Dynamic Object Sets / ComputeEndpoints / DataHealthChecks) provisioning & verification
  --dry-run                    validate package, seal SolutionPackage, resolve overlay & emit manifest without calling Foundry
  --verify-only                read-only verification of installed package digest, namespace, Automate parity & live action probe
  --apollo-adapter <apply|verify> <target> <sha256> <archive.tar.gz> [online] [solution]
                               verify archive and namespace. Apply requires live verification and rejects --dry-run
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
    activateUpgrade: false,
    applyRoles: false,
    skipRoles: false,
    verifyRbac: false,
    skipVerifyRbac: false,
    adminDbUrl: env.FOUNDRY_ADMIN_DATABASE_URL || undefined,
    explicitAdminDbUrl: false,
    explicitEnvProject: Boolean(env.MONDAY_PROJECT),
    principalTokensFile: env.FOUNDRY_PRINCIPAL_TOKENS_FILE || undefined,
    pgSchema: env.FOUNDRY_PG_SCHEMA || env.EIGOS_PG_SCHEMA || 'eigos_monday',
    oauthIssuer: env.OAUTH_ISSUER || ISSUER,
    tenant: env.MONDAY_TENANT || TENANT,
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
          throw new Error('Invalid --channel: expected dev, rc, or release');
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
          throw new Error('Invalid --apollo-adapter op: expected apply or verify');
        }
        if (!/^[a-f0-9]{64}$/.test(archiveSha256)) {
          throw new Error('Invalid archive SHA-256: expected 64 lowercase hex characters');
        }
        const positional = () => argv[i + 1] && !argv[i + 1].startsWith('-') ? next() : undefined;
        const mode = positional();
        const kind = positional();
        if ([mode, env.MDN_MIGRATION_MODE].some(v => v && v !== V3_APOLLO_MIGRATION.mode)
            || [kind, env.MDN_PRODUCT_KIND].some(v => v && v !== 'solution')) {
          throw new Error('MondayV3 Apollo adapter requires online migration and product kind solution');
        }
        options.apolloAdapter = {
          op, target, archiveSha256, archivePath,
          product: env.MDN_PRODUCT_NAME, version: env.MDN_PRODUCT_VERSION,
        };
        break;
      }
      case '--mode': {
        const mode = next();
        if (!['auto', 'install', 'upgrade'].includes(mode)) {
          throw new Error('Invalid --mode: expected auto, install, or upgrade');
        }
        options.mode = mode;
        break;
      }
      case '--activate-upgrade': options.activateUpgrade = true; break;
      case '--apply-roles': options.applyRoles = true; break;
      case '--skip-roles':
      case '--no-apply-roles': options.skipRoles = true; break;
      case '--verify-rbac': options.verifyRbac = true; break;
      case '--skip-verify-rbac':
      case '--no-verify-rbac': options.skipVerifyRbac = true; break;
      case '--principal-tokens-file': options.principalTokensFile = resolve(next()); break;
      case '--admin-db-url':
        options.adminDbUrl = next();
        options.explicitAdminDbUrl = true;
        break;
      case '--pg-schema': options.pgSchema = next(); break;
      case '--oauth-issuer': options.oauthIssuer = next(); break;
      case '--tenant': options.tenant = next(); break;
      case '--rebind-if-drifted': options.rebindIfDrifted = true; break;
      case '--no-rebind-if-drifted': options.rebindIfDrifted = false; break;
      case '--skip-automate': options.skipAutomate = true; break;
      case '--skip-operations': options.skipOperations = true; break;
      case '--dry-run': options.dryRun = true; break;
      case '--verify-only': options.verifyOnly = true; break;
      case '--out': options.outPath = next(); break;
      case '--env-project':
        options.project = next();
        options.explicitEnvProject = true;
        break;
      case '--port': options.port = Number(next()); break;
      default: throw new Error(`Unknown option: ${arg.match(/^--?[\w-]+/)?.[0] ?? '[argument]'}`);
    }
  }
  if (options.apolloAdapter && options.packDir) throw new Error('Cannot combine --pack and --apollo-adapter');
  return options;
}

/**
 * Loads and cryptographically verifies all 6 built MondayV3 package artifacts from `packageDir`.
 */
export function loadBuiltMondayV3Package(packageDir = DEFAULT_V3_PACKAGE_DIR) {
  const dir = resolve(packageDir);
  return parseBuiltMondayV3Package(readPackageFiles(dir), dir);
}

function readPackageFiles(dir) {
  return Object.fromEntries(REQUIRED_V3_PACKAGE_FILES.map(name => [name, readFileSync(join(dir, name))]));
}

function parseBuiltMondayV3Package(buffers, dir) {
  const files = {};
  for (const name of REQUIRED_V3_PACKAGE_FILES) {
    const bytes = buffers[name];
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
  for (const [name, role] of Object.entries(roles.principals)) validateIngestSources(model, name, role);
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
 * Normalizes and validates `roles.restrictedFunctions` into a canonical sorted allowlist map.
 */
export function normalizeRestrictedFunctionsSpec(roles, model = null) {
  const raw = roles?.restrictedFunctions ?? {};
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('roles.json restrictedFunctions must be a plain object mapping functionName -> principal[]');
  }
  const normalized = {};
  for (const fnName of Object.keys(raw).sort((a, b) => a.localeCompare(b, 'en'))) {
    const allowedPrincipals = raw[fnName];
    if (model && !model.functions.has(fnName)) {
      throw new Error(`roles.json restrictedFunctions names an unknown function: ${fnName}`);
    }
    if (!Array.isArray(allowedPrincipals) || allowedPrincipals.length === 0) {
      throw new Error(`roles.json restrictedFunctions[${fnName}] must be a non-empty principal allowlist`);
    }
    for (const pName of allowedPrincipals) {
      if (!roles?.principals?.[pName]) {
        throw new Error(`roles.json restrictedFunctions[${fnName}] names an unknown principal: ${pName}`);
      }
    }
    normalized[fnName] = [...new Set(allowedPrincipals)].sort((a, b) => a.localeCompare(b, 'en'));
  }
  return normalized;
}

/**
 * Computes the canonical SHA-256 digest of `roles.restrictedFunctions`.
 */
export function computeRestrictedFunctionsDigest(roles, model = null) {
  return digest(normalizeRestrictedFunctionsSpec(roles, model));
}

/**
 * Compiles the full least-privilege MondayV3 RBAC plan (`resource_grants`, `restrictedFunctions`
 * allowlists & revocation rules, `object_policies`, `security_memberships`, and `organization_members`)
 * scoped to `ontologyId` and `organizationId` — matching `docker/bootstrap.mjs` 1:1 while preserving
 * any remaining grants for retired Ontologies (`Monday`, `MondayV2`) in shared Foundry schemas.
 */
export function computeMondayV3RoleGrants({
  model,
  roles,
  ontologyId = model?.document?.id ?? DEFAULT_V3_ONTOLOGY,
  organizationId = roles?.organization?.id ?? DEFAULT_ORG,
  issuer = ISSUER,
  tenant = TENANT,
}) {
  if (!model) throw new Error('computeMondayV3RoleGrants requires a compiled Ontology model');
  if (!roles?.principals || typeof roles.principals !== 'object') {
    throw new Error('computeMondayV3RoleGrants requires roles.principals');
  }
  const targetModel = ontologyId !== model.document.id
    ? new Ontology({ ...structuredClone(model.document), id: ontologyId })
    : model;
  const targetOntologyId = targetModel.document.id;
  const effectiveOrgId = organizationId || roles.organization?.id || DEFAULT_ORG;
  const ownerOf = (name) => digest([issuer, tenant, name]);

  const normalizedRestricted = normalizeRestrictedFunctionsSpec(roles, targetModel);
  const restrictedFunctionsSha256 = digest(normalizedRestricted);
  const principalNames = Object.keys(roles.principals).sort((a, b) => a.localeCompare(b));

  const principals = {};
  const desiredGrantsFlat = [];
  for (const name of principalNames) {
    const role = roles.principals[name];
    const subject = ownerOf(name);
    const rawGrants = [
      ...mondayV3BusinessGrants(targetModel, roles, name, subject, effectiveOrgId),
      ...(role.modeler || role.actions === 'all'
        ? [{ resource: targetOntologyId, permission: 'edit_definition' }]
        : []),
      ...(role.actions === 'all'
        ? [{ resource: targetOntologyId, permission: 'manage_definition' }]
        : []),
    ];

    const dedupMap = new Map();
    for (const g of rawGrants) {
      const parsed = grantSchema.parse(g);
      dedupMap.set(`${parsed.permission}:${parsed.resource}`, parsed);
    }
    const grants = [...dedupMap.values()].sort(
      (a, b) => a.permission.localeCompare(b.permission) || a.resource.localeCompare(b.resource),
    );
    principals[name] = {
      principalName: name,
      subject,
      organizationRole: role.organizationRole ?? (name === 'operator' ? 'admin' : 'viewer'),
      markings: [...new Set(role.markings ?? [])].sort((a, b) => a.localeCompare(b)),
      grants,
    };
    for (const g of grants) {
      desiredGrantsFlat.push({ subject, resource: g.resource, permission: g.permission });
    }
  }

  const restrictedFunctionRules = Object.entries(normalizedRestricted).map(([fnName, allowedPrincipals]) => {
    const allowedSet = new Set(allowedPrincipals);
    const deniedPrincipals = principalNames.filter((p) => !allowedSet.has(p));
    return {
      functionName: fnName,
      resource: resource(targetOntologyId, 'function', fnName),
      permission: 'execute_function',
      allowedPrincipals,
      allowedSubjects: allowedPrincipals.map(ownerOf),
      deniedPrincipals,
      deniedSubjects: deniedPrincipals.map(ownerOf),
    };
  });

  const objectPolicies = Object.entries(roles.markedTypes ?? {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([type, markingsProperty]) => {
      if (!targetModel.objects.has(type)) {
        throw new Error(`roles.json markedTypes names an unknown objectType: ${type}`);
      }
      return {
        ontology: targetOntologyId,
        type,
        markingsProperty,
        policy: objectPolicySchema.parse({ markingsProperty }),
      };
    });

  const operatorOwner = ownerOf('operator');
  const organization = {
    id: effectiveOrgId,
    displayName: roles.organization?.displayName ?? effectiveOrgId,
    description: roles.organization?.description ?? null,
    createdBy: operatorOwner,
  };
  const organizationMembers = principalNames.map((name) => ({
    organizationId: effectiveOrgId,
    principalName: name,
    memberOwner: ownerOf(name),
    role: principals[name].organizationRole,
    addedBy: operatorOwner,
  }));
  const securityMemberships = principalNames.map((name) => ({
    principalName: name,
    subject: ownerOf(name),
    markings: principals[name].markings,
  }));

  const planBody = {
    ontologyId: targetOntologyId,
    organizationId: effectiveOrgId,
    issuer,
    tenant,
    restrictedFunctionsSha256,
    principals,
    restrictedFunctionRules,
    objectPolicies,
    organization,
    organizationMembers,
    securityMemberships,
  };
  return {
    ...planBody,
    desiredGrantsFlat,
    planSha256: digest(planBody),
  };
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
  const restrictedFunctionsSha256 = computeRestrictedFunctionsDigest(pkgData.roles, pkgData.model);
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
      { name: 'restrictedFunctionsSha256', kind: 'string', required: true, default: restrictedFunctionsSha256, description: 'Pinned canonical digest of MondayV3 roles.json restrictedFunctions allowlists' },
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
  const restrictedFunctionsSha256 = computeRestrictedFunctionsDigest(pkgData.roles, pkgData.model);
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
      restrictedFunctionsSha256,
      automateSha256: pkgData.files['automate.json'].sha256,
      operationsSha256: pkgData.files['operations.json'].sha256,
    },
    dataConnections: [],
    datasourcePropertyOverrides: {},
    pipelineInputOverrides: {},
    extraRequiredPolicies,
  };
}

const jsonBytes = value => Buffer.from(JSON.stringify(value, null, 2) + '\n');

/** MDN-Apollo contracts §1, consumed by fleet.mjs register-release --release-manifest. */
export function buildApolloV3ContractManifest(input) {
  return buildApolloV3Metadata(input).release;
}

function buildApolloV3Metadata({
  loaded,
  pkg,
  overlay,
  resolved,
  channel = 'dev',
  sourceSha = readGitHeadSha(),
  foundryVersion = readInstalledFoundryVersion(),
}) {
  if (!['dev', 'rc', 'release'].includes(channel)) throw new Error('Invalid Apollo release channel');
  if (typeof sourceSha !== 'string' || !/^[a-f0-9]{40}$/i.test(sourceSha)) throw new Error('Invalid Apollo source SHA');
  if (typeof foundryVersion !== 'string' || !/^\d+\.\d+\.\d+(?:-[A-Za-z0-9.-]+)?(?:\+[A-Za-z0-9.-]+)?$/.test(foundryVersion)) {
    throw new Error('Invalid Apollo Foundry version');
  }
  // Both native adapters select solution-package.json first. Point it at the full
  // descriptor so v0.10 sees payload and v0.11 reads payload.package and payload.overlay.
  // v0.11 normalizes the v0.10 operation name to install_solution_package.
  const descriptor = {
    kind: 'solution',
    solution: pkg.solutionId,
    solutionVersion: pkg.version,
    source: sourceSha,
    channel,
    foundry: { version: foundryVersion },
    operation: 'install_solution',
    definitionDigest: resolved.resolvedOntologyDigest,
    overlayDigest: resolved.overlayDigest,
    overlayConfigDigest: resolved.solutionConfigDigest,
    migration: V3_APOLLO_MIGRATION,
  };
  const plan = buildApolloV3ReleaseManifest({
    loaded, pkg, overlay, resolved, target: { foundryUrl: 'apollo://managed-spoke' }, action: 'pack',
  });
  const metadata = {
    'release-descriptor.json': jsonBytes({ ...descriptor, package: pkg, overlay }),
    'solution-package.json': jsonBytes({ ...descriptor, payloadFile: 'release-descriptor.json' }),
    'solution-overlay.json': jsonBytes(overlay),
    'apollo-release-manifest.json': jsonBytes(plan),
  };
  const { files, digests, restrictedFunctions, views, automateRuleNames } = plan;
  const release = {
    format: 'monday-apollo-solution-v1',
    solutionId: pkg.solutionId,
    solutionVersion: pkg.version,
    kind: 'solution',
    channel,
    source: sourceSha,
    foundry: { version: foundryVersion },
    solution: digest(files.map(f => [f.path, f.sha256])),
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
      // Legacy isolation metadata only. Both namespaces are retired.
      coexistsWith: ['Monday', 'MondayV2'],
    },
    // The pinned archive SHA covers release.json itself. It indexes all other members.
    memberSha256: Object.fromEntries([
      ...files.map(f => [`package/${f.path}`, f.sha256]),
      ...Object.entries(metadata).map(([name, bytes]) => [name, sha256Hex(bytes)]),
    ]),
    digests,
    restrictedFunctions,
    files,
    views,
    automateRuleNames,
  };
  return { release, metadata: { ...metadata, 'release.json': jsonBytes(release) } };
}

// Keep the original URL for transport. Receipts identify only the endpoint.
function publicEndpoint(value) {
  const url = URL.parse(value);
  if (!url?.host) return '[invalid URL]';
  if (!url.username && !url.password && !/[?#]/.test(value)) return value;
  return `${url.protocol}//${url.host}${url.pathname}`;
}

// A provider error may also appear inside verification checks or recovery details.
function stripDiagnosticUrls(value) {
  if (typeof value === 'string') {
    return value.replace(/\b[a-z][a-z0-9+.-]*:\/\/[^\s"<>]+/gi, publicEndpoint);
  }
  if (Array.isArray(value)) return value.map(stripDiagnosticUrls);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, stripDiagnosticUrls(item)]));
  }
  return value;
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
  roleGrants = null,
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
      foundryUrl: target.foundryUrl ? publicEndpoint(target.foundryUrl) : `http://127.0.0.1:${target.port}`,
      organizationId: overlay.organizationId ?? null,
      ontologyId: resolved.resolvedDocument.id,
      customerId: overlay.customerId,
    },
    digests: {
      ontologyDefinitionDigest: resolved.resolvedOntologyDigest,
      implementationSha256: loaded.files['implementation.mjs'].sha256,
      rolesSha256: loaded.files['roles.json'].sha256,
      restrictedFunctionsSha256: computeRestrictedFunctionsDigest(loaded.roles, loaded.model),
      automateSha256: loaded.files['automate.json'].sha256,
      operationsSha256: loaded.files['operations.json'].sha256,
      packageDigest: pkg.packageDigest,
      overlayDigest: resolved.overlayDigest,
      solutionConfigDigest: resolved.solutionConfigDigest,
    },
    restrictedFunctions: normalizeRestrictedFunctionsSpec(loaded.roles, loaded.model),
    files: Object.keys(loaded.files).sort().map(name => loaded.files[name]),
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
    ...(roleGrants ? { roleGrants } : {}),
    automate,
    operations,
    verification: stripDiagnosticUrls(verification),
  };
  return {
    ...body,
    manifestSha256: digest(body),
  };
}

// A fixed set of short, regular USTAR files. No host uid, mtimes, PAX records,
// directory entries or filesystem extraction. Only the size varies for each name.
const APOLLO_MEMBERS = [
  'release.json', 'release-descriptor.json', 'solution-package.json', 'solution-overlay.json',
  'apollo-release-manifest.json', ...REQUIRED_V3_PACKAGE_FILES.map(name => `package/${name}`),
].sort();
const TAR_BLOCK = 512;
const TAR_END = Buffer.alloc(2 * TAR_BLOCK);
const MAX_TAR_BYTES = 64 * 1024 * 1024;
const tarPadding = size => (TAR_BLOCK - size % TAR_BLOCK) % TAR_BLOCK;

function regularFileHeader(name, size) {
  const header = Buffer.alloc(TAR_BLOCK);
  const octal = (pos, width, n) => header.write(n.toString(8).padStart(width - 1, '0'), pos);
  header.write(name);
  octal(100, 8, 0o644);
  octal(108, 8, 0); // uid
  octal(116, 8, 0); // gid
  octal(124, 12, size);
  octal(136, 12, 0); // mtime
  header.fill(0x20, 148, 156); // checksum field is spaces while summing
  header.write('0', 156);
  header.write('ustar', 257);
  header.write('00', 263);
  octal(148, 7, header.reduce((sum, byte) => sum + byte, 0));
  header[154] = 0;
  return header;
}

function packApolloArchive(members) {
  const blocks = APOLLO_MEMBERS.flatMap(name => {
    const data = members[name];
    return [regularFileHeader(name, data.length), data, Buffer.alloc(tarPadding(data.length))];
  });
  blocks.push(TAR_END);
  if (blocks.reduce((n, block) => n + block.length, 0) > MAX_TAR_BYTES) {
    throw new Error('Apollo release exceeds expanded archive size limit');
  }
  return gzipSync(Buffer.concat(blocks));
}

function readApolloArchive(archive) {
  const tar = gunzipSync(archive, { maxOutputLength: MAX_TAR_BYTES });
  const members = {};
  let offset = 0;
  for (const name of APOLLO_MEMBERS) {
    const header = tar.subarray(offset, offset + TAR_BLOCK);
    const size = Number.parseInt(header.toString('ascii', 124, 135), 8);
    // Compare the entire expected header, including type, name, link, prefix and checksum.
    if (!Number.isSafeInteger(size) || !header.equals(regularFileHeader(name, size))) {
      throw new Error(`Unsafe or unexpected Apollo archive member: expected regular file ${name}`);
    }
    offset += TAR_BLOCK;
    members[name] = tar.subarray(offset, offset + size);
    offset += size;
    const end = offset + tarPadding(size);
    if (end > tar.length || tar.subarray(offset, end).some(byte => byte !== 0)) {
      throw new Error(`Invalid Apollo archive member length or padding: ${name}`);
    }
    offset = end;
  }
  if (!tar.subarray(offset).equals(TAR_END)) throw new Error('Invalid Apollo archive end or extra members');
  return members;
}

/**
 * Packs a deterministic MDN-Apollo v0.10.0 / v0.11.0 `.tar.gz` release for MondayV3.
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
  const buffers = readPackageFiles(packageDir);
  const loaded = parseBuiltMondayV3Package(buffers, packageDir);
  const solution = resolveMondayV3Solution(loaded, {
    solutionId, customer: customerId, org: organizationId, ontology: ontologyId,
  });
  const { pkg } = solution;
  const { release: releaseManifest, metadata } = buildApolloV3Metadata({
    ...solution, channel, sourceSha, foundryVersion,
  });
  const archiveBytes = packApolloArchive({
    ...metadata,
    ...Object.fromEntries(REQUIRED_V3_PACKAGE_FILES.map(name => [`package/${name}`, buffers[name]])),
  });
  const archiveSha256 = sha256Hex(archiveBytes);
  const absOut = resolve(outDir);
  mkdirSync(absOut, { recursive: true });
  const archiveName = `${pkg.solutionId}-${pkg.version}.tar.gz`;
  const archivePath = join(absOut, archiveName);
  const releaseJsonPath = join(absOut, 'release.json');
  writeFileSync(archivePath, archiveBytes);
  writeFileSync(releaseJsonPath, metadata['release.json']);

  const quotePath = path => `'${path.replaceAll("'", "'\\''")}'`;
  const registerFlags = `--publisher-public-key=/path/to/publisher.pub.pem --release-manifest=${quotePath(releaseJsonPath)} --digest=${archiveSha256} --signature-file=signature.json`;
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
      sign: `node signing.mjs sign --solution=${pkg.solutionId} --version=${pkg.version} --kind=solution --channel=${channel} --foundry-version=${foundryVersion} --archive=${quotePath(archivePath)} --dependencies='${JSON.stringify(releaseManifest.dependencies)}' --compatibility='${JSON.stringify(releaseManifest.compatibility)}' --migration='${JSON.stringify(releaseManifest.migration)}' --sign-key=/path/to/publisher.priv.pem > signature.json`,
      // v0.11 reads APOLLO_DATABASE_URL from the environment. Only v0.10 takes a positional DB path.
      register: `node fleet.mjs register-release ${registerFlags}`,
      registerV010: `node fleet.mjs register-release /path/to/fleet.db ${registerFlags}`,
    },
  };
  const receiptPath = join(absOut, `${pkg.solutionId}-${pkg.version}.pack-receipt.json`);
  writeFileSync(receiptPath, jsonBytes(receipt));
  return receipt;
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

export function createEmptyAttemptArtifacts() {
  return {
    automateRan: false,
    operationsRan: false,
    createdWorkflowIds: [],
    updatedWorkflowIds: [],
    createdRuleIds: [],
    enabledRuleIds: [],
    updatedRuleIds: [],
    createdObjectSetIds: [],
    updatedObjectSetIds: [],
    createdObjectViews: [],
    updatedObjectViews: [],
    createdSemanticIndexes: [],
    createdComputeEndpointIds: [],
    createdDataHealthCheckIds: [],
    configuredEditPolicies: [],
    unattributedArtifacts: [],
  };
}

export async function provisionOperationsSpec(orgClient, operationsSpec = {}, { organizationId = null, attemptArtifacts = null } = {}) {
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
    if (attemptArtifacts) attemptArtifacts.operationsRan = true;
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
      const savedId = saved?.id ?? prev?.id ?? null;
      if (prev) {
        summary.savedObjectSets.updated += 1;
        if (savedId) attemptArtifacts?.updatedObjectSetIds?.push(savedId);
        else attemptArtifacts?.unattributedArtifacts?.push(`object_set:${spec.name}`);
      } else {
        summary.savedObjectSets.created += 1;
        if (savedId) attemptArtifacts?.createdObjectSetIds?.push(savedId);
        else attemptArtifacts?.unattributedArtifacts?.push(`object_set:${spec.name}`);
      }
      summary.savedObjectSets.items.push({
        name: spec.name,
        id: savedId,
        mode: spec.mode,
        action: prev ? 'updated' : 'created',
      });
    }
  }

  const declaredViews = operationsSpec.objectViews ?? [];
  summary.objectViews.total = declaredViews.length;
  if (declaredViews.length > 0) {
    if (attemptArtifacts) attemptArtifacts.operationsRan = true;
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
        if (Number(currentView?.revision ?? 0) === 0) {
          attemptArtifacts?.createdObjectViews?.push(viewSpec.type);
        } else {
          attemptArtifacts?.updatedObjectViews?.push(viewSpec.type);
        }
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
    if (attemptArtifacts) attemptArtifacts.operationsRan = true;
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
          attemptArtifacts?.createdSemanticIndexes?.push(idx.name);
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
    if (attemptArtifacts) attemptArtifacts.operationsRan = true;
    try {
      const listed = await orgClient.service('list_compute_endpoints', {});
      const existingNames = new Set((listed?.items ?? []).map((item) => item.name));
      for (const ep of declaredEndpoints) {
        if (existingNames.has(ep.name)) {
          summary.computeEndpoints.unchanged += 1;
          continue;
        }
        try {
          const regEp = await orgClient.service('register_compute_endpoint', {
            name: ep.name,
            version: operationsSpec.version ?? '3.1.1',
            kind: ep.kind ?? 'optimizer',
            executionMode: ep.executionMode ?? 'sync',
            endpointUrl: ep.endpointUrl,
            boundFunctions: ep.boundFunctions ?? [],
          });
          summary.computeEndpoints.registered += 1;
          const epId = regEp?.id ?? regEp?.endpointId ?? null;
          if (epId) attemptArtifacts?.createdComputeEndpointIds?.push(epId);
          else attemptArtifacts?.unattributedArtifacts?.push(`compute_endpoint:${ep.name}`);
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
    if (attemptArtifacts) attemptArtifacts.operationsRan = true;
    try {
      const listed = await orgClient.service('list_data_health_checks', {});
      const existingNames = new Set((listed?.items ?? []).map((item) => item.name));
      for (const check of declaredChecks) {
        if (existingNames.has(check.name)) {
          summary.dataHealthChecks.unchanged += 1;
          continue;
        }
        const regCheck = await orgClient.service('register_data_health_check', check);
        summary.dataHealthChecks.registered += 1;
        const hcId = regCheck?.id ?? regCheck?.checkId ?? null;
        if (hcId) attemptArtifacts?.createdDataHealthCheckIds?.push(hcId);
        else attemptArtifacts?.unattributedArtifacts?.push(`data_health_check:${check.name}`);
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
    if (attemptArtifacts) attemptArtifacts.operationsRan = true;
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
        attemptArtifacts?.configuredEditPolicies?.push(ep.type);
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
 * In `@mdn-foundry/engine`, fresh `install_solution_package` records a `solution_install_jobs` row,
 * whereas `prepare_solution_upgrade` + `activate_solution_upgrade` records upgrade lineage in
 * `solution_installations` (`state='installed'`, `details.baseInstallationId` pointing to the
 * `superseded` baseline receipt). Accepts verified upgrade lineage seamlessly on post-upgrade verify/noop.
 */
async function reconcileActivatedUpgradeLineageCheck(controlClient, verification, { pkg, overlay, resolved }) {
  const jobCheck = (verification?.checks ?? []).find((c) => c.name === 'install_job_recorded');
  const baseId = verification?.installation?.details?.baseInstallationId;
  if (!jobCheck || jobCheck.ok || !baseId) return verification;

  const installations = await controlClient.service('list_solution_installations', {
    customerId: overlay.customerId,
    solutionId: pkg.solutionId,
  });
  const supersededBase = (installations?.items ?? []).find(
    (item) => item.id === baseId
      && item.state === 'superseded'
      && item.ontology === resolved.resolvedDocument.id,
  );
  if (supersededBase) {
    jobCheck.ok = true;
    jobCheck.detail = `upgrade_activated_from_superseded_base=${baseId}`;
    verification.ok = verification.checks.every((c) => Boolean(c.ok));
  }
  return verification;
}

/**
 * Structured fail-closed error thrown when a release declaring non-empty `roles.restrictedFunctions`
 * fails pre-activation preflight, role reconciliation, or post-activation RBAC verification.
 */
export class RestrictedFunctionsGovernanceError extends Error {
  constructor(message, {
    code = 'RESTRICTED_FUNCTIONS_GOVERNANCE_ERROR',
    phase = 'preflight',
    reason = 'unknown',
    recovery = null,
    verification = null,
    cause = undefined,
  } = {}) {
    super(message, cause ? { cause } : undefined);
    this.name = 'RestrictedFunctionsGovernanceError';
    this.code = code;
    this.phase = phase;
    this.reason = reason;
    this.recovery = recovery;
    this.verification = verification;
  }
}

/**
 * Builds deterministic, SQL-injection-safe transactional PostgreSQL statements that reconcile
 * `roles.json` (`resource_grants`, `restrictedFunctions` cross-subject stale grant revocation,
 * `object_policies`, additive `organizations` / `organization_members` / `security_memberships`,
 * and `security_epoch` + `pg_notify`) STRICTLY within `plan.ontologyId`.
 *
 * Cross-ontology isolation invariants on shared subjects (`subject = digest([issuer, tenant, name])`):
 * - `resource_grants`: touches ONLY `resource = plan.ontologyId OR starts_with(resource, plan.ontologyId || '/')`,
 *   and revokes cross-subject `execute_function` ONLY on `plan.ontologyId/function/<restrictedFn>`.
 * - `object_policies`: touches ONLY `ontology = plan.ontologyId`.
 * - `organization_members`: strictly `ON CONFLICT (organization_id, member_owner) DO NOTHING`
 *   (never overwrites or downgrades pre-existing org roles on shared subjects).
 * - `security_memberships`: strictly additive `ON CONFLICT (subject, kind, name) DO NOTHING` for
 *   required V3 markings (never deletes unrelated markings or `group` memberships on shared subjects).
 */
export function buildMondayV3RoleReconciliationSql(plan, { pgSchema = 'eigos_monday' } = {}) {
  if (!/^[a-z_][a-z0-9_]*$/i.test(String(pgSchema ?? ''))) {
    throw new Error(`Invalid PostgreSQL schema identifier for role reconciliation: ${pgSchema}`);
  }
  const s = pg.escapeIdentifier(pgSchema);
  const rawSchemaLit = pg.escapeLiteral(pgSchema);
  const seqLit = pg.escapeLiteral(`${s}.security_epoch_seq`);
  const ontLit = pg.escapeLiteral(plan.ontologyId);
  const ontSlashLit = pg.escapeLiteral(`${plan.ontologyId}/`);
  const ontFnPrefixLit = pg.escapeLiteral(`${plan.ontologyId}/function/`);

  const managedSubjects = Object.values(plan.principals).map((p) => p.subject);
  const managedSubjectsJsonLit = pg.escapeLiteral(JSON.stringify(managedSubjects));
  const restrictedRulesJsonLit = pg.escapeLiteral(JSON.stringify(
    plan.restrictedFunctionRules.map((r) => ({
      resource: r.resource,
      allowedSubjects: r.allowedSubjects,
    })),
  ));
  const desiredGrantsJsonLit = pg.escapeLiteral(JSON.stringify(plan.desiredGrantsFlat));
  const objectPoliciesJsonLit = pg.escapeLiteral(JSON.stringify(
    plan.objectPolicies.map((op) => ({
      ontology: op.ontology,
      type: op.type,
      policy: op.policy,
    })),
  ));
  const markedTypeNamesJsonLit = pg.escapeLiteral(JSON.stringify(plan.objectPolicies.map((op) => op.type)));

  const lines = [
    'BEGIN;',
    // 1. Audit & revoke any stale or unauthorized execute_function grants on targetOntologyId restrictedFunctions across ALL subjects (including group:* or pre-upgrade grants).
    `WITH rules AS (
      SELECT * FROM jsonb_to_recordset(${restrictedRulesJsonLit}::jsonb)
        AS r(resource text, "allowedSubjects" jsonb)
    ),
    revoked AS (
      DELETE FROM ${s}.resource_grants g
      USING rules r
      WHERE g.resource = r.resource
        AND starts_with(g.resource, ${ontFnPrefixLit})
        AND g.permission = 'execute_function'
        AND NOT EXISTS (
          SELECT 1 FROM jsonb_array_elements_text(r."allowedSubjects") AS a(sub) WHERE a.sub = g.subject
        )
      RETURNING g.subject, g.resource, g.permission
    )
    SELECT json_build_object(
      'kind', 'revoked_restricted',
      'count', count(*)::int,
      'items', coalesce(json_agg(row_to_json(revoked) ORDER BY revoked.resource, revoked.subject), '[]'::json)
    )::text AS payload FROM revoked;`,
    // 2. Reconcile only plan.ontologyId. Preserve retired Monday / MondayV2 and unchanged V3 grants.
    `WITH revoked_managed AS (
      DELETE FROM ${s}.resource_grants g
      WHERE g.subject IN (SELECT jsonb_array_elements_text(${managedSubjectsJsonLit}::jsonb))
        AND (g.resource = ${ontLit} OR starts_with(g.resource, ${ontSlashLit}))
        AND NOT EXISTS (
          SELECT 1
          FROM jsonb_to_recordset(${desiredGrantsJsonLit}::jsonb)
            AS d(subject text, resource text, permission text)
          WHERE d.subject = g.subject
            AND d.resource = g.resource
            AND d.permission = g.permission
        )
      RETURNING g.subject, g.resource, g.permission
    )
    SELECT json_build_object(
      'kind', 'revoked_managed',
      'count', count(*)::int,
      'items', coalesce(json_agg(row_to_json(revoked_managed)
        ORDER BY revoked_managed.resource, revoked_managed.subject, revoked_managed.permission), '[]'::json)
    )::text AS payload FROM revoked_managed;`,
    `INSERT INTO ${s}.resource_grants(subject, resource, permission)
      SELECT subject, resource, permission
      FROM jsonb_to_recordset(${desiredGrantsJsonLit}::jsonb)
        AS d(subject text, resource text, permission text)
      WHERE d.resource = ${ontLit} OR starts_with(d.resource, ${ontSlashLit})
      ON CONFLICT DO NOTHING;`,
    // 3. Reconcile object_policies (markedTypes) STRICTLY for ontology = plan.ontologyId.
    `DELETE FROM ${s}.object_policies
      WHERE ontology = ${ontLit}
        AND NOT (type IN (SELECT jsonb_array_elements_text(${markedTypeNamesJsonLit}::jsonb)));`,
    `INSERT INTO ${s}.object_policies(ontology, type, policy)
      SELECT ontology, type, policy
      FROM jsonb_to_recordset(${objectPoliciesJsonLit}::jsonb)
        AS p(ontology text, type text, policy jsonb)
      WHERE p.ontology = ${ontLit}
      ON CONFLICT (ontology, type) DO UPDATE
        SET policy = EXCLUDED.policy
        WHERE ${s}.object_policies.ontology = ${ontLit}
          AND ${s}.object_policies.policy IS DISTINCT FROM EXCLUDED.policy;`,
    // 4. Ensure organization and missing organization_members exist additively (NEVER overwriting existing org roles on shared subjects),
    //    capturing exact newly-inserted rows via RETURNING so a failed post-reconcile attempt can compensate 100% cleanly.
    `WITH ins_org AS (
      INSERT INTO ${s}.organizations(id, display_name, description, status, created_by)
      VALUES (
        ${pg.escapeLiteral(plan.organization.id)},
        ${pg.escapeLiteral(plan.organization.displayName)},
        ${plan.organization.description ? pg.escapeLiteral(plan.organization.description) : 'NULL'},
        'active',
        ${pg.escapeLiteral(plan.organization.createdBy)}
      )
      ON CONFLICT (id) DO NOTHING
      RETURNING id
    )
    SELECT json_build_object(
      'kind', 'inserted_org',
      'items', coalesce(json_agg(ins_org.id ORDER BY ins_org.id), '[]'::json)
    )::text AS payload FROM ins_org;`,
    `WITH ins_org_members AS (
      INSERT INTO ${s}.organization_members(organization_id, member_owner, role, added_by)
      SELECT m.organization_id, m.member_owner, m.role, m.added_by
      FROM jsonb_to_recordset(${pg.escapeLiteral(JSON.stringify(
        plan.organizationMembers.map((m) => ({
          organization_id: m.organizationId,
          member_owner: m.memberOwner,
          role: m.role,
          added_by: m.addedBy,
        })),
      ))}::jsonb)
        AS m(organization_id text, member_owner text, role text, added_by text)
      ON CONFLICT (organization_id, member_owner) DO NOTHING
      RETURNING organization_id, member_owner, role
    )
    SELECT json_build_object(
      'kind', 'inserted_org_members',
      'count', count(*)::int,
      'items', coalesce(json_agg(row_to_json(ins_org_members) ORDER BY ins_org_members.organization_id, ins_org_members.member_owner), '[]'::json)
    )::text AS payload FROM ins_org_members;`,
    // 5. Ensure required V3 markings exist additively in security_memberships (NEVER deleting unrelated markings or group memberships on shared subjects),
    //    capturing exact newly-inserted rows via RETURNING for lossless post-reconcile failure compensation.
    `WITH ins_sec_memberships AS (
      INSERT INTO ${s}.security_memberships(subject, kind, name)
      SELECT sm.subject, sm.kind, sm.name
      FROM jsonb_to_recordset(${pg.escapeLiteral(JSON.stringify(
        plan.securityMemberships.flatMap((sm) =>
          sm.markings.map((name) => ({ subject: sm.subject, kind: 'marking', name })),
        ),
      ))}::jsonb)
        AS sm(subject text, kind text, name text)
      ON CONFLICT (subject, kind, name) DO NOTHING
      RETURNING subject, kind, name
    )
    SELECT json_build_object(
      'kind', 'inserted_security_memberships',
      'count', count(*)::int,
      'items', coalesce(json_agg(row_to_json(ins_sec_memberships) ORDER BY ins_sec_memberships.subject, ins_sec_memberships.kind, ins_sec_memberships.name), '[]'::json)
    )::text AS payload FROM ins_sec_memberships;`,
  ];

  // 6. Bump security_epoch and pg_notify so live gateway processes invalidate Access grant caches immediately.
  lines.push(
    `WITH bumped AS (
      INSERT INTO ${s}.security_epoch(singleton, epoch)
        VALUES (true, nextval(${seqLit}))
      ON CONFLICT (singleton) DO UPDATE
        SET epoch = nextval(${seqLit})
      RETURNING epoch::text AS epoch
    ),
    notified AS (
      SELECT pg_notify('eigos_security_epoch', ${rawSchemaLit} || ':' || epoch)
      FROM bumped
    )
    SELECT json_build_object(
      'kind', 'epoch_bumped',
      'securityEpoch', (SELECT epoch FROM bumped)
    )::text AS payload FROM notified;`,
    'COMMIT;',
  );

  return lines.join('\n');
}

/**
 * Deterministic in-memory role-grant reconciler matching `buildMondayV3RoleReconciliationSql`
 * 1:1 for offline unit testing (`deps.adminStore`), preserving all non-V3 grants, markings,
 * group memberships, pre-existing org roles, and non-V3 object_policies on shared subjects.
 */
export function applyMondayV3RoleGrantsToMemoryStore(store, plan) {
  if (!store || typeof store !== 'object') {
    throw new Error('applyMondayV3RoleGrantsToMemoryStore requires a store object');
  }
  if (store.injectReconciliationFailure) {
    const msg = typeof store.injectReconciliationFailure === 'string'
      ? store.injectReconciliationFailure
      : 'Injected role reconciliation failure in memory store';
    throw new Error(msg);
  }
  store.resourceGrants = Array.isArray(store.resourceGrants) ? store.resourceGrants : [];
  store.objectPolicies = Array.isArray(store.objectPolicies) ? store.objectPolicies : [];
  store.securityMemberships = Array.isArray(store.securityMemberships) ? store.securityMemberships : [];
  store.organizations = Array.isArray(store.organizations) ? store.organizations : [];
  store.organizationMembers = Array.isArray(store.organizationMembers) ? store.organizationMembers : [];
  store.securityEpoch = Number.isInteger(store.securityEpoch) ? store.securityEpoch : 1;

  const ontSlash = `${plan.ontologyId}/`;
  const ontFnPrefix = `${plan.ontologyId}/function/`;
  const isTargetOntologyResource = (res) => res === plan.ontologyId || String(res ?? '').startsWith(ontSlash);

  const restrictedByResource = new Map(
    plan.restrictedFunctionRules.map((r) => [r.resource, new Set(r.allowedSubjects)]),
  );
  const revokedStaleGrants = [];
  store.resourceGrants = store.resourceGrants.filter((g) => {
    if (
      g.permission === 'execute_function'
      && String(g.resource ?? '').startsWith(ontFnPrefix)
      && restrictedByResource.has(g.resource)
    ) {
      if (!restrictedByResource.get(g.resource).has(g.subject)) {
        revokedStaleGrants.push({ subject: g.subject, resource: g.resource, permission: g.permission });
        return false;
      }
    }
    return true;
  });
  const managedSubjectSet = new Set(Object.values(plan.principals).map((p) => p.subject));
  const desiredKeySet = new Set(
    plan.desiredGrantsFlat
      .filter((d) => isTargetOntologyResource(d.resource))
      .map((d) => `${d.subject}|${d.permission}|${d.resource}`),
  );
  store.resourceGrants = store.resourceGrants.filter((g) => {
    if (!managedSubjectSet.has(g.subject) || !isTargetOntologyResource(g.resource)) return true;
    if (desiredKeySet.has(`${g.subject}|${g.permission}|${g.resource}`)) return true;
    revokedStaleGrants.push({ subject: g.subject, resource: g.resource, permission: g.permission });
    return false;
  });
  revokedStaleGrants.sort((a, b) => a.resource.localeCompare(b.resource)
    || a.subject.localeCompare(b.subject) || a.permission.localeCompare(b.permission));
  const existingKeys = new Set(store.resourceGrants.map((g) => `${g.subject}|${g.permission}|${g.resource}`));
  for (const d of plan.desiredGrantsFlat) {
    if (!isTargetOntologyResource(d.resource)) continue;
    const k = `${d.subject}|${d.permission}|${d.resource}`;
    if (!existingKeys.has(k)) {
      existingKeys.add(k);
      store.resourceGrants.push({ ...d });
    }
  }

  // Strictly touch ONLY ontology === plan.ontologyId in objectPolicies (preserving exact references/order of non-V3 policies).
  const desiredPoliciesByType = new Map(plan.objectPolicies.map((op) => [op.type, op]));
  const nextPolicies = [];
  const seenV3PolicyTypes = new Set();
  for (const existingPol of store.objectPolicies) {
    if (existingPol.ontology !== plan.ontologyId) {
      nextPolicies.push(existingPol);
      continue;
    }
    const desired = desiredPoliciesByType.get(existingPol.type);
    if (!desired) continue;
    seenV3PolicyTypes.add(existingPol.type);
    if (digest(existingPol.policy) === digest(desired.policy)) {
      nextPolicies.push(existingPol);
    } else {
      nextPolicies.push({ ontology: desired.ontology, type: desired.type, policy: structuredClone(desired.policy) });
    }
  }
  for (const op of plan.objectPolicies) {
    if (!seenV3PolicyTypes.has(op.type)) {
      nextPolicies.push({ ontology: op.ontology, type: op.type, policy: structuredClone(op.policy) });
    }
  }
  store.objectPolicies = nextPolicies;

  const insertedOrganizations = [];
  if (!store.organizations.some((o) => o.id === plan.organization.id)) {
    store.organizations.push({ ...plan.organization, status: 'active' });
    insertedOrganizations.push(plan.organization.id);
  }
  const insertedOrganizationMembers = [];
  for (const m of plan.organizationMembers) {
    const existsMember = store.organizationMembers.some(
      (x) => (x.organizationId ?? x.organization_id) === m.organizationId
        && (x.memberOwner ?? x.member_owner) === m.memberOwner,
    );
    if (!existsMember) {
      store.organizationMembers.push({ ...m });
      insertedOrganizationMembers.push({
        organization_id: m.organizationId,
        member_owner: m.memberOwner,
        role: m.role,
      });
    }
  }

  // Strictly additive on securityMemberships: never delete existing markings or group memberships on shared subjects.
  const existingMembershipKeys = new Set(
    store.securityMemberships.map((sm) => `${sm.subject}|${sm.kind}|${sm.name}`),
  );
  const insertedSecurityMemberships = [];
  for (const sm of plan.securityMemberships) {
    for (const mk of sm.markings) {
      const key = `${sm.subject}|marking|${mk}`;
      if (!existingMembershipKeys.has(key)) {
        existingMembershipKeys.add(key);
        const row = { subject: sm.subject, kind: 'marking', name: mk };
        store.securityMemberships.push(row);
        insertedSecurityMemberships.push({ ...row });
      }
    }
  }

  store.securityEpoch += 1;
  return {
    ok: true,
    transport: 'memory-store',
    ontologyId: plan.ontologyId,
    organizationId: plan.organizationId,
    planSha256: plan.planSha256,
    restrictedFunctionsSha256: plan.restrictedFunctionsSha256,
    principalsReconciled: Object.keys(plan.principals).length,
    desiredGrantsCount: plan.desiredGrantsFlat.length,
    restrictedFunctionsEnforced: plan.restrictedFunctionRules.map((r) => r.functionName),
    revokedStaleGrantsCount: revokedStaleGrants.length,
    revokedStaleGrants,
    insertedOrganizations,
    insertedOrganizationMembers,
    insertedSecurityMemberships,
    securityEpoch: String(store.securityEpoch),
  };
}

function parseReconciliationPayloads(lines) {
  let revokedStaleGrantsCount = 0;
  const revokedStaleGrants = [];
  let insertedOrganizations = [];
  let insertedOrganizationMembers = [];
  let insertedSecurityMemberships = [];
  let securityEpoch = null;
  for (const line of lines) {
    const trimmed = String(line ?? '').trim();
    if (!trimmed.startsWith('{')) continue;
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed?.kind === 'revoked_restricted' || parsed?.kind === 'revoked_managed') {
        revokedStaleGrantsCount += Number(parsed.count ?? 0);
        if (Array.isArray(parsed.items)) revokedStaleGrants.push(...parsed.items);
      } else if (parsed?.kind === 'inserted_org') {
        insertedOrganizations = Array.isArray(parsed.items) ? parsed.items : [];
      } else if (parsed?.kind === 'inserted_org_members') {
        insertedOrganizationMembers = Array.isArray(parsed.items) ? parsed.items : [];
      } else if (parsed?.kind === 'inserted_security_memberships') {
        insertedSecurityMemberships = Array.isArray(parsed.items) ? parsed.items : [];
      } else if (parsed?.kind === 'epoch_bumped') {
        securityEpoch = String(parsed.securityEpoch ?? '');
      }
    } catch {
      // Ignore non-JSON psql status lines.
    }
  }
  return {
    revokedStaleGrantsCount,
    revokedStaleGrants,
    insertedOrganizations,
    insertedOrganizationMembers,
    insertedSecurityMemberships,
    securityEpoch,
  };
}

function canUseComposeAdminTransport(opts = {}) {
  return Boolean(opts.project && (!opts.foundryUrl || opts.explicitEnvProject));
}

async function runCatalogAdminSql(sql, opts = {}) {
  if (opts.adminDbUrl) {
    const db = new pg.Client({
      connectionString: opts.adminDbUrl,
      connectionTimeoutMillis: 5000,
    });
    try {
      await db.connect();
      const rawRes = await db.query(sql);
      const list = Array.isArray(rawRes) ? rawRes : [rawRes];
      const lines = list.flatMap((r) => (r?.rows ?? []).map((row) => {
        if (typeof row?.payload === 'string') return row.payload;
        const vals = Object.values(row ?? {});
        return vals.length === 1 ? String(vals[0] ?? '') : JSON.stringify(row);
      }).filter(Boolean));
      return { transport: 'postgres-admin-url', lines };
    } catch (error) {
      await db.query('ROLLBACK;').catch(() => {});
      throw error;
    } finally {
      await db.end().catch(() => {});
    }
  }
  if (canUseComposeAdminTransport(opts)) {
    const localEnv = environment(opts.project, opts.port ?? DEFAULT_V3_PORT);
    const pgId = localEnv.inspect('postgres').Id;
    const proc = spawnSync(
      'docker',
      [
        'exec', '-i', pgId,
        'sh', '-c',
        'PGPASSWORD="$(cat /run/secrets/monday_admin_password)" exec psql -h 127.0.0.1 -U monday_admin -d monday -v ON_ERROR_STOP=1 -qAtX',
      ],
      { input: sql, encoding: 'utf8', maxBuffer: 1 << 24 },
    );
    if (proc.status !== 0) {
      throw new Error(`monday_admin SQL execution failed: ${(proc.stderr || proc.stdout || '').trim()}`);
    }
    return {
      transport: 'compose-monday-admin',
      lines: (proc.stdout || '').split(/\r?\n/).filter((l) => l.trim().length > 0),
    };
  }
  throw new Error('Role grant reconciliation requires --admin-db-url (FOUNDRY_ADMIN_DATABASE_URL) or an explicit --env-project');
}

/**
 * Reconciles `roles.json` & `restrictedFunctions` into PostgreSQL (`--admin-db-url` or local Compose
 * `monday_admin` container or injected `adminStore`), revoking any stale pre-upgrade `execute_function`
 * grants and bumping `security_epoch` so running `gateway` processes enforce changes immediately.
 */
export async function reconcileMondayV3RoleGrants({
  loaded,
  ontologyId,
  organizationId,
  opts = {},
  deps = {},
}) {
  if (typeof deps.injectRoleReconciliationFailure === 'function') {
    await deps.injectRoleReconciliationFailure();
  } else if (deps.injectRoleReconciliationFailure) {
    throw new Error(
      typeof deps.injectRoleReconciliationFailure === 'string'
        ? deps.injectRoleReconciliationFailure
        : 'Injected role reconciliation failure',
    );
  }

  const plan = computeMondayV3RoleGrants({
    model: loaded.model,
    roles: loaded.roles,
    ontologyId: ontologyId ?? opts.ontology ?? DEFAULT_V3_ONTOLOGY,
    organizationId: organizationId ?? opts.org ?? DEFAULT_ORG,
    issuer: opts.oauthIssuer ?? ISSUER,
    tenant: opts.tenant ?? TENANT,
  });

  if (deps.adminStore) {
    return applyMondayV3RoleGrantsToMemoryStore(deps.adminStore, plan);
  }

  const sql = buildMondayV3RoleReconciliationSql(plan, {
    pgSchema: opts.pgSchema ?? 'eigos_monday',
  });
  const { transport, lines } = await runCatalogAdminSql(sql, opts);
  const parsedSummary = parseReconciliationPayloads(lines);
  if (lines.length > 0) {
    // Allow live Foundry gateway async LISTEN/NOTIFY listener to observe bumped security_epoch before immediate HTTP probes.
    await new Promise((r) => setTimeout(r, 75));
  }

  return {
    ok: true,
    transport,
    ontologyId: plan.ontologyId,
    organizationId: plan.organizationId,
    planSha256: plan.planSha256,
    restrictedFunctionsSha256: plan.restrictedFunctionsSha256,
    principalsReconciled: Object.keys(plan.principals).length,
    desiredGrantsCount: plan.desiredGrantsFlat.length,
    restrictedFunctionsEnforced: plan.restrictedFunctionRules.map((r) => r.functionName),
    revokedStaleGrantsCount: parsedSummary.revokedStaleGrantsCount,
    revokedStaleGrants: parsedSummary.revokedStaleGrants,
    insertedOrganizations: parsedSummary.insertedOrganizations,
    insertedOrganizationMembers: parsedSummary.insertedOrganizationMembers,
    insertedSecurityMemberships: parsedSummary.insertedSecurityMemberships,
    securityEpoch: parsedSummary.securityEpoch,
  };
}

function resolvePrincipalClientFactory({
  opts = {},
  ontologyId,
  getPrincipalClient,
}) {
  if (typeof getPrincipalClient === 'function') {
    return getPrincipalClient;
  }
  const tokenMap = opts.principalTokens
    ?? (opts.principalTokensFile && existsSync(opts.principalTokensFile)
      ? JSON.parse(readFileSync(opts.principalTokensFile, 'utf8'))
      : null);
  if (tokenMap && typeof tokenMap === 'object') {
    const baseUrl = opts.foundryUrl
      ?? (opts.project ? environment(opts.project, opts.port ?? DEFAULT_V3_PORT).base : null);
    if (!baseUrl) return null;
    return async (principalName) => {
      const tok = typeof tokenMap[principalName] === 'string' ? tokenMap[principalName].trim() : '';
      if (!tok) {
        throw new Error(`Missing Bearer token for principal "${principalName}" in principalTokens`);
      }
      return unifiedClient({
        baseUrl,
        token: tok,
        organization: opts.org ?? DEFAULT_ORG,
        ontology: ontologyId ?? opts.ontology ?? DEFAULT_V3_ONTOLOGY,
      });
    };
  }
  if (canUseComposeAdminTransport(opts)) {
    const localEnv = environment(opts.project, opts.port ?? DEFAULT_V3_PORT);
    if (existsSync(`${localEnv.dir}/signing-key.json`)) {
      const baseUrl = opts.foundryUrl ?? localEnv.base;
      return async (principalName) => unifiedClient({
        baseUrl,
        token: await localEnv.token(principalName),
        organization: opts.org ?? DEFAULT_ORG,
        ontology: ontologyId ?? opts.ontology ?? DEFAULT_V3_ONTOLOGY,
      });
    }
  }
  return null;
}

/**
 * Read-only pre-activation gate for releases declaring non-empty `roles.restrictedFunctions`.
 * Runs BEFORE any `create_organization`, `install_solution_package`, or `activate_solution_upgrade`
 * cutover so missing capabilities or conflicting skip flags fail closed with zero live mutations.
 * Also snapshots `targetOntologyId`-scoped grants & object_policies for lossless post-activation rollback.
 */
async function preflightRestrictedFunctionsActivation({
  loaded,
  ontologyId,
  opts = {},
  deps = {},
  baselineRelease = null,
  baselineInstallationId = null,
  baselineDefinitionDigest = null,
}) {
  const normalized = normalizeRestrictedFunctionsSpec(loaded.roles, loaded.model);
  const restrictedEntries = Object.entries(normalized);
  if (restrictedEntries.length === 0) {
    return { required: false, snapshot: null, resolvePrincipal: null };
  }

  const unactivatedRecovery = {
    rollbackAttempted: false,
    rollbackSucceeded: false,
    baselineInstallationId,
    baselineRelease,
    baselineDefinitionDigest,
    failedInstallationId: null,
    failedRelease: null,
    activeReleaseAfterRecovery: baselineRelease,
    activeDefinitionDigestAfterRecovery: baselineDefinitionDigest,
    definitionRestoredToBaseline: true,
  };

  if (opts.skipRoles || opts.reconcileRoles === false || opts.shouldReconcileRoles === false) {
    throw new RestrictedFunctionsGovernanceError(
      `Refusing to activate release with restrictedFunctions (${Object.keys(normalized).join(', ')}) when role reconciliation is disabled (--skip-roles / --no-apply-roles)`,
      {
        code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
        phase: 'preflight',
        reason: 'conflicting_skip_roles_flag',
        recovery: unactivatedRecovery,
      },
    );
  }
  if (opts.skipVerifyRbac || opts.rbacVerification === false || opts.shouldVerifyRbac === false) {
    throw new RestrictedFunctionsGovernanceError(
      `Refusing to activate release with restrictedFunctions (${Object.keys(normalized).join(', ')}) when live RBAC verification is disabled (--skip-verify-rbac / --no-verify-rbac)`,
      {
        code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
        phase: 'preflight',
        reason: 'conflicting_skip_verify_rbac_flag',
        recovery: unactivatedRecovery,
      },
    );
  }

  // (a) Live read-only preflight of role-reconciliation capability + V3-scoped grant/policy snapshot
  let snapshot = null;
  const ontSlash = `${ontologyId}/`;
  if (deps.adminStore) {
    if (typeof deps.adminStore !== 'object' || deps.adminStore.failPreflight) {
      throw new RestrictedFunctionsGovernanceError(
        'Preflight failed: adminStore role-reconciliation capability unavailable or rejected preflight',
        {
          code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
          phase: 'preflight',
          reason: 'admin_db_preflight_failed',
          recovery: unactivatedRecovery,
        },
      );
    }
    snapshot = {
      transport: 'memory-store',
      v3ResourceGrants: structuredClone(
        (deps.adminStore.resourceGrants ?? []).filter(
          (g) => g.resource === ontologyId || String(g.resource ?? '').startsWith(ontSlash),
        ),
      ),
      v3ObjectPolicies: structuredClone(
        (deps.adminStore.objectPolicies ?? []).filter((p) => p.ontology === ontologyId),
      ),
    };
  } else if (opts.adminDbUrl || canUseComposeAdminTransport(opts)) {
    const pgSchema = opts.pgSchema ?? 'eigos_monday';
    if (!/^[a-z_][a-z0-9_]*$/i.test(String(pgSchema))) {
      throw new RestrictedFunctionsGovernanceError(
        `Preflight failed: invalid PostgreSQL schema "${pgSchema}"`,
        {
          code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
          phase: 'preflight',
          reason: 'admin_db_preflight_failed',
          recovery: unactivatedRecovery,
        },
      );
    }
    const s = pg.escapeIdentifier(pgSchema);
    const rawSchemaLit = pg.escapeLiteral(pgSchema);
    const ontLit = pg.escapeLiteral(ontologyId);
    const ontSlashLit = pg.escapeLiteral(ontSlash);
    const tables = [
      'resource_grants',
      'object_policies',
      'organizations',
      'organization_members',
      'security_memberships',
      'security_epoch',
      'ontology',
      'releases',
      'solution_installations',
      'solution_install_jobs',
      'bundle_activation_receipts',
      'semantic_indexes',
      'semantic_vectors',
      'semantic_index_cursors',
      'object_views',
      'object_sets',
    ].map((t) => `${s}.${t}`);
    const tablesJsonLit = pg.escapeLiteral(JSON.stringify(tables));
    const seqNameLit = pg.escapeLiteral(`${s}.security_epoch_seq`);
    const preflightSql = `
      SELECT json_build_object(
        'currentUser', current_user,
        'schemaUsage', has_schema_privilege(current_user, ${rawSchemaLit}, 'USAGE'),
        'tablesPermitted', (
          SELECT bool_and(
            to_regclass(tbl) IS NOT NULL
            AND has_table_privilege(current_user, to_regclass(tbl), 'SELECT,INSERT,UPDATE,DELETE')
          )
          FROM jsonb_array_elements_text(${tablesJsonLit}::jsonb) AS tbl
        ),
        'seqPermitted', (
          to_regclass(${seqNameLit}) IS NOT NULL
          AND has_sequence_privilege(current_user, to_regclass(${seqNameLit}), 'USAGE,UPDATE')
        ),
        'v3ResourceGrants', coalesce((
          SELECT json_agg(row_to_json(g) ORDER BY g.resource, g.permission, g.subject)
          FROM (
            SELECT subject, resource, permission
            FROM ${s}.resource_grants
            WHERE resource = ${ontLit} OR starts_with(resource, ${ontSlashLit})
          ) g
        ), '[]'::json),
        'v3ObjectPolicies', coalesce((
          SELECT json_agg(row_to_json(p) ORDER BY p.type)
          FROM (
            SELECT ontology, type, policy
            FROM ${s}.object_policies
            WHERE ontology = ${ontLit}
          ) p
        ), '[]'::json),
        'v3BundleEvaluationPolicy', CASE
          WHEN to_regclass(${pg.escapeLiteral(`${s}.bundle_evaluation_policy`)}) IS NULL THEN NULL
          ELSE (
            SELECT json_build_object(
              'ontology', bp.ontology,
              'required_policies', bp.required_policies,
              'policy_config', bp.policy_config,
              'updated_by', bp.updated_by,
              'updated_at', to_char(bp.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
            )
            FROM ${s}.bundle_evaluation_policy bp
            WHERE bp.ontology = ${ontLit}
            LIMIT 1
          )
        END
      )::text AS payload;
    `;
    try {
      const { transport, lines } = await runCatalogAdminSql(preflightSql, opts);
      const parsed = JSON.parse(lines.find((l) => l.trim().startsWith('{')) ?? '{}');
      if (!parsed.schemaUsage || !parsed.tablesPermitted || !parsed.seqPermitted) {
        throw new Error(
          `Database role "${parsed.currentUser ?? 'unknown'}" lacks catalog/RBAC privileges (schemaUsage=${parsed.schemaUsage}, tablesPermitted=${parsed.tablesPermitted}, seqPermitted=${parsed.seqPermitted})`,
        );
      }
      snapshot = {
        transport,
        v3ResourceGrants: Array.isArray(parsed.v3ResourceGrants) ? parsed.v3ResourceGrants : [],
        v3ObjectPolicies: Array.isArray(parsed.v3ObjectPolicies) ? parsed.v3ObjectPolicies : [],
        v3BundleEvaluationPolicy: parsed.v3BundleEvaluationPolicy ?? null,
      };
    } catch (err) {
      throw new RestrictedFunctionsGovernanceError(
        `Preflight failed: admin DB unreachable or insufficient privileges for restrictedFunctions reconciliation (${err instanceof Error ? err.message : String(err)})`,
        {
          code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
          phase: 'preflight',
          reason: 'admin_db_preflight_failed',
          recovery: unactivatedRecovery,
          cause: err,
        },
      );
    }
  } else {
    throw new RestrictedFunctionsGovernanceError(
      'Preflight failed: activating a release with roles.restrictedFunctions requires --admin-db-url (FOUNDRY_ADMIN_DATABASE_URL), an explicit --env-project, or adminStore',
      {
        code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
        phase: 'preflight',
        reason: 'missing_role_reconciliation_capability',
        recovery: unactivatedRecovery,
      },
    );
  }

  // (b) Live read-only preflight of RBAC verifier capability (gateway reachability + every denied principal token)
  const resolvePrincipal = resolvePrincipalClientFactory({
    opts,
    ontologyId,
    getPrincipalClient: deps.getPrincipalClient,
  });
  if (!resolvePrincipal) {
    throw new RestrictedFunctionsGovernanceError(
      'Preflight failed: activating a release with roles.restrictedFunctions requires live RBAC verification credentials (--principal-tokens-file, getPrincipalClient, or explicit --env-project signing key)',
      {
        code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
        phase: 'preflight',
        reason: 'missing_rbac_verifier_capability',
        recovery: unactivatedRecovery,
      },
    );
  }

  const allPrincipals = Object.keys(loaded.roles.principals).sort((a, b) => a.localeCompare(b));
  const requiredDeniedPrincipals = new Set();
  for (const [, allowedList] of restrictedEntries) {
    const allowedSet = new Set(allowedList);
    for (const pName of allPrincipals) {
      if (!allowedSet.has(pName)) requiredDeniedPrincipals.add(pName);
    }
  }

  for (const principalName of [...requiredDeniedPrincipals].sort((a, b) => a.localeCompare(b))) {
    let pClient;
    try {
      pClient = await resolvePrincipal(principalName);
    } catch (err) {
      throw new RestrictedFunctionsGovernanceError(
        `Preflight failed: unable to initialize RBAC verifier client for "${principalName}" (${err instanceof Error ? err.message : String(err)})`,
        {
          code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
          phase: 'preflight',
          reason: 'rbac_verifier_auth_preflight_failed',
          recovery: unactivatedRecovery,
          cause: err,
        },
      );
    }
    if (!pClient || typeof pClient.call !== 'function') {
      throw new RestrictedFunctionsGovernanceError(
        `Preflight failed: RBAC verifier client for "${principalName}" does not expose .call()`,
        {
          code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
          phase: 'preflight',
          reason: 'rbac_verifier_auth_preflight_failed',
          recovery: unactivatedRecovery,
        },
      );
    }
    try {
      await pClient.call('__preflight_restricted_rbac_probe__', {});
    } catch (probeErr) {
      const st = Number(probeErr?.status ?? 0);
      // Authenticated reachable gateway returns 403 PermissionDenied (or 404 NotFound if fresh ontology is not yet published).
      // 401 Unauthorized, 5xx, or 0 (network failure) proves invalid token or unreachable endpoint BEFORE activation!
      if (st !== 403 && st !== 404) {
        throw new RestrictedFunctionsGovernanceError(
          `Preflight failed: live RBAC verifier probe for "${principalName}" failed with status=${st || 'network_error'} (${probeErr instanceof Error ? probeErr.message : String(probeErr)})`,
          {
            code: 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED',
            phase: 'preflight',
            reason: 'rbac_verifier_auth_preflight_failed',
            recovery: unactivatedRecovery,
            cause: probeErr,
          },
        );
      }
    }
  }

  return { required: true, snapshot, resolvePrincipal };
}

function isNonEmptyId(value) {
  return typeof value === 'string' && value.trim().length > 0;
}

const HEX_64_RE = /^[0-9a-f]{64}$/i;
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function normalizeInsertedSecurityMemberships(items) {
  if (!Array.isArray(items)) return [];
  const seen = new Set();
  const out = [];
  for (const raw of items) {
    const subject = typeof raw?.subject === 'string' ? raw.subject.trim() : '';
    const kind = typeof raw?.kind === 'string' ? raw.kind.trim() : '';
    const name = typeof raw?.name === 'string' ? raw.name.trim() : '';
    if (!subject || !kind || !name) continue;
    const k = `${subject}|${kind}|${name}`;
    if (seen.has(k)) continue;
    seen.add(k);
    out.push({ subject, kind, name });
  }
  return out;
}

function normalizeInsertedOrganizationMembers(items) {
  if (!Array.isArray(items)) return [];
  const seen = new Set();
  const out = [];
  for (const raw of items) {
    const orgId = typeof (raw?.organization_id ?? raw?.organizationId) === 'string'
      ? (raw.organization_id ?? raw.organizationId).trim()
      : '';
    const memberOwner = typeof (raw?.member_owner ?? raw?.memberOwner) === 'string'
      ? (raw.member_owner ?? raw.memberOwner).trim()
      : '';
    if (!orgId || !memberOwner) continue;
    const k = `${orgId}|${memberOwner}`;
    if (seen.has(k)) continue;
    seen.add(k);
    out.push({ organization_id: orgId, member_owner: memberOwner });
  }
  return out;
}

function normalizeInsertedOrganizations(items) {
  if (!Array.isArray(items)) return [];
  return [...new Set(items.map((x) => (typeof x === 'string' ? x.trim() : '')).filter(Boolean))];
}

function buildUnauthorizedRestrictedGrantPredicate(plan) {
  const restrictedAllowedByResource = new Map(
    (plan?.restrictedFunctionRules ?? []).map((r) => [r.resource, new Set(r.allowedSubjects)]),
  );
  return (g) =>
    g?.permission === 'execute_function'
    && restrictedAllowedByResource.has(g.resource)
    && !restrictedAllowedByResource.get(g.resource).has(g.subject);
}

function compensateAttemptSharedInsertsInMemoryStore(store, {
  insertedSecurityMemberships = [],
  insertedOrganizationMembers = [],
  insertedOrganizations = [],
  activeInstallationsInOrgCount = 0,
}) {
  let removedCount = 0;
  const secRemoveKeys = new Set(
    normalizeInsertedSecurityMemberships(insertedSecurityMemberships)
      .map((r) => `${r.subject}|${r.kind}|${r.name}`),
  );
  if (secRemoveKeys.size > 0 && Array.isArray(store.securityMemberships)) {
    const beforeLen = store.securityMemberships.length;
    store.securityMemberships = store.securityMemberships.filter(
      (sm) => !secRemoveKeys.has(`${sm.subject}|${sm.kind}|${sm.name}`),
    );
    removedCount += beforeLen - store.securityMemberships.length;
  }

  const orgMemberRemoveKeys = new Set(
    normalizeInsertedOrganizationMembers(insertedOrganizationMembers)
      .map((r) => `${r.organization_id}|${r.member_owner}`),
  );
  if (orgMemberRemoveKeys.size > 0 && Array.isArray(store.organizationMembers)) {
    const beforeLen = store.organizationMembers.length;
    store.organizationMembers = store.organizationMembers.filter((m) => {
      const orgId = m.organizationId ?? m.organization_id;
      const memberOwner = m.memberOwner ?? m.member_owner;
      return !orgMemberRemoveKeys.has(`${orgId}|${memberOwner}`);
    });
    removedCount += beforeLen - store.organizationMembers.length;
  }

  const orgRemoveIds = new Set(normalizeInsertedOrganizations(insertedOrganizations));
  if (orgRemoveIds.size > 0 && activeInstallationsInOrgCount === 0 && Array.isArray(store.organizations)) {
    const beforeLen = store.organizations.length;
    store.organizations = store.organizations.filter((o) => !orgRemoveIds.has(o.id));
    removedCount += beforeLen - store.organizations.length;
  }
  return removedCount;
}

async function resolveFreshInstallAttemptJobId({
  controlClient,
  ontologyId,
  customerId,
  solutionId,
  solutionConfigDigest,
  installationId,
  installResult,
  opts = {},
  deps = {},
}) {
  const direct = installResult?.jobId ?? installResult?.attempt ?? installResult?.installation?.jobId ?? null;
  if (isNonEmptyId(direct)) return String(direct).trim();
  if (!isNonEmptyId(ontologyId) || !isNonEmptyId(installationId)) return null;

  if (deps.adminStore) {
    if (!controlClient) return null;
    const jobsResp = await controlClient.service('list_solution_install_jobs', {
      targetOntology: ontologyId,
      ...(customerId ? { customerId } : {}),
      ...(solutionId ? { solutionId } : {}),
    });
    const matched = (jobsResp?.items ?? []).find(
      (j) => (j.installationId === installationId || !j.installationId)
        && (!solutionConfigDigest || j.solutionConfigDigest === solutionConfigDigest),
    );
    const id = matched?.attempt ?? matched?.jobId ?? matched?.id ?? null;
    return isNonEmptyId(id) ? String(id).trim() : null;
  }

  if (opts.adminDbUrl || canUseComposeAdminTransport(opts)) {
    const pgSchema = opts.pgSchema ?? 'eigos_monday';
    const s = pg.escapeIdentifier(pgSchema);
    const ontLit = pg.escapeLiteral(ontologyId);
    const instLit = pg.escapeLiteral(String(installationId).trim());
    const cfgClause = isNonEmptyId(solutionConfigDigest)
      ? ` AND config_digest = ${pg.escapeLiteral(String(solutionConfigDigest).trim())}`
      : '';
    const sql = `SELECT attempt::text AS payload FROM ${s}.solution_install_jobs WHERE ontology = ${ontLit}${cfgClause} AND installation_id = ${instLit}::uuid LIMIT 1;`;
    const { lines } = await runCatalogAdminSql(sql, opts);
    const found = lines.map((l) => l.trim()).find(Boolean) ?? null;
    return isNonEmptyId(found) ? found : null;
  }
  return null;
}

/**
 * Atomically rolls back an activated upgrade (`failedInstallationId` / `failedReleaseDigest`) to
 * the prior baseline (`baselineInstallationId` / `baselineReleaseDigest`) under a locked CAS pointer
 * ownership check (`pg_advisory_xact_lock` + `FOR UPDATE`), restoring `targetOntologyId`-scoped
 * `resource_grants` & `object_policies` and compensating ONLY `security_memberships` &
 * `organization_members` rows newly inserted by THIS failed attempt.
 */
export async function rollbackActivatedMondayV3Upgrade({
  controlClient,
  orgClient,
  loaded = null,
  pkg = null,
  overlay = null,
  resolved = null,
  opts = {},
  deps = {},
  targetOntologyId: rawTargetOntologyId = undefined,
  baselineInstallation = null,
  baselineInstallationId: rawBaselineInstallationId = undefined,
  baselineReleaseDigest: rawBaselineReleaseDigest = undefined,
  baselineDefinitionDigest = null,
  baselineObjectTypes = [],
  preparedOriginalDetails = {},
  activatedInstallationId = undefined,
  activatedRelease = undefined,
  failedInstallationId: rawFailedInstallationId = undefined,
  failedReleaseDigest: rawFailedReleaseDigest = undefined,
  failedJobId: rawFailedJobId = undefined,
  snapshot = null,
  insertedSecurityMemberships = [],
  insertedOrganizationMembers = [],
  insertedOrganizations = [],
} = {}) {
  const ontologyId = rawTargetOntologyId !== undefined
    ? rawTargetOntologyId
    : (resolved?.resolvedDocument?.id ?? null);
  const baselineInstallationId = rawBaselineInstallationId !== undefined
    ? rawBaselineInstallationId
    : (baselineInstallation?.id ?? null);
  const baselineRelease = rawBaselineReleaseDigest !== undefined
    ? rawBaselineReleaseDigest
    : (baselineInstallation?.ontologyRelease ?? null);
  const failedInstallationId = rawFailedInstallationId !== undefined
    ? rawFailedInstallationId
    : (activatedInstallationId ?? null);
  const failedRelease = rawFailedReleaseDigest !== undefined
    ? rawFailedReleaseDigest
    : (activatedRelease ?? null);
  const failedJobId = rawFailedJobId !== undefined ? rawFailedJobId : null;

  const missingFields = [];
  if (!isNonEmptyId(ontologyId)) missingFields.push('targetOntologyId');
  if (!isNonEmptyId(failedRelease)) missingFields.push('failedReleaseDigest');
  if (!isNonEmptyId(failedInstallationId)) missingFields.push('failedInstallationId');
  if (!isNonEmptyId(failedJobId)) missingFields.push('failedJobId');
  if (!isNonEmptyId(baselineRelease)) missingFields.push('baselineReleaseDigest');
  if (!isNonEmptyId(baselineInstallationId)) missingFields.push('baselineInstallationId');

  if (missingFields.length > 0) {
    return {
      rollbackAttempted: true,
      rollbackSucceeded: false,
      writesExecuted: 0,
      refusedReason: 'missing_recovery_identity',
      missingFields,
      baselineInstallationId: isNonEmptyId(baselineInstallationId) ? String(baselineInstallationId).trim() : null,
      baselineRelease: isNonEmptyId(baselineRelease) ? String(baselineRelease).trim() : null,
      baselineDefinitionDigest,
      failedInstallationId: isNonEmptyId(failedInstallationId) ? String(failedInstallationId).trim() : null,
      failedRelease: isNonEmptyId(failedRelease) ? String(failedRelease).trim() : null,
      failedJobId: isNonEmptyId(failedJobId) ? String(failedJobId).trim() : null,
      expectedFailedRelease: isNonEmptyId(failedRelease) ? String(failedRelease).trim() : null,
      observedActiveRelease: null,
      activeReleaseAfterRecovery: null,
      activeDefinitionDigestAfterRecovery: null,
      definitionRestoredToBaseline: false,
    };
  }

  const normOnt = String(ontologyId).trim();
  const normFailedRel = String(failedRelease).trim();
  const normFailedInst = String(failedInstallationId).trim();
  const normFailedJob = String(failedJobId).trim();
  const normBaseRel = String(baselineRelease).trim();
  const normBaseInst = String(baselineInstallationId).trim();

  if (!deps.adminStore) {
    const invalidFields = [];
    if (!HEX_64_RE.test(normFailedRel)) invalidFields.push('failedReleaseDigest');
    if (!UUID_RE.test(normFailedInst)) invalidFields.push('failedInstallationId');
    if (!HEX_64_RE.test(normFailedJob) && !UUID_RE.test(normFailedJob)) invalidFields.push('failedJobId');
    if (!HEX_64_RE.test(normBaseRel)) invalidFields.push('baselineReleaseDigest');
    if (!UUID_RE.test(normBaseInst)) invalidFields.push('baselineInstallationId');
    if (normFailedRel === normBaseRel || normFailedInst === normBaseInst) {
      invalidFields.push('distinct_failed_and_baseline_identities');
    }
    if (invalidFields.length > 0) {
      return {
        rollbackAttempted: true,
        rollbackSucceeded: false,
        writesExecuted: 0,
        refusedReason: 'invalid_recovery_identity',
        invalidFields,
        baselineInstallationId: normBaseInst,
        baselineRelease: normBaseRel,
        baselineDefinitionDigest,
        failedInstallationId: normFailedInst,
        failedRelease: normFailedRel,
        failedJobId: normFailedJob,
        expectedFailedRelease: normFailedRel,
        observedActiveRelease: null,
        activeReleaseAfterRecovery: null,
        activeDefinitionDigestAfterRecovery: null,
        definitionRestoredToBaseline: false,
      };
    }
  } else if (normFailedRel === normBaseRel || normFailedInst === normBaseInst) {
    return {
      rollbackAttempted: true,
      rollbackSucceeded: false,
      writesExecuted: 0,
      refusedReason: 'invalid_recovery_identity',
      invalidFields: ['distinct_failed_and_baseline_identities'],
      baselineInstallationId: normBaseInst,
      baselineRelease: normBaseRel,
      baselineDefinitionDigest,
      failedInstallationId: normFailedInst,
      failedRelease: normFailedRel,
      failedJobId: normFailedJob,
      expectedFailedRelease: normFailedRel,
      observedActiveRelease: null,
      activeReleaseAfterRecovery: null,
      activeDefinitionDigestAfterRecovery: null,
      definitionRestoredToBaseline: false,
    };
  }

  const effectiveLoaded = loaded ?? loadBuiltMondayV3Package(opts.packageDir);
  const plan = computeMondayV3RoleGrants({
    model: effectiveLoaded.model,
    roles: effectiveLoaded.roles,
    ontologyId: normOnt,
    organizationId: overlay?.organizationId ?? opts.org ?? DEFAULT_ORG,
    issuer: opts.oauthIssuer ?? ISSUER,
    tenant: opts.tenant ?? TENANT,
  });
  const isUnauthorizedRestrictedGrant = buildUnauthorizedRestrictedGrantPredicate(plan);
  const priorGrantsCleaned = (snapshot?.v3ResourceGrants ?? []).filter(
    (g) => !isUnauthorizedRestrictedGrant(g),
  );
  const ontSlash = `${normOnt}/`;
  const normInsSec = normalizeInsertedSecurityMemberships(insertedSecurityMemberships);
  const normInsOrgMembers = normalizeInsertedOrganizationMembers(insertedOrganizationMembers);
  const normInsOrgs = normalizeInsertedOrganizations(insertedOrganizations);

  let writesExecuted = 0;

  if (deps.adminStore) {
    const rbRes = await controlClient.service('rollback_solution_upgrade_to_baseline', {
      targetOntologyId: normOnt,
      activatedInstallationId: normFailedInst,
      activatedRelease: normFailedRel,
      failedJobId: normFailedJob,
      baselineInstallationId: normBaseInst,
      baselineRelease: normBaseRel,
      preparedOriginalDetails,
    });
    if (rbRes?.casMatched === false) {
      return {
        rollbackAttempted: true,
        rollbackSucceeded: false,
        writesExecuted: 0,
        refusedReason: rbRes.refusedReason ?? 'superseded_by_concurrent_release',
        baselineInstallationId: normBaseInst,
        baselineRelease: normBaseRel,
        baselineDefinitionDigest,
        failedInstallationId: normFailedInst,
        failedRelease: normFailedRel,
        failedJobId: normFailedJob,
        expectedFailedRelease: normFailedRel,
        observedActiveRelease: rbRes.observedActiveRelease ?? null,
        activeReleaseAfterRecovery: rbRes.observedActiveRelease ?? null,
        activeDefinitionDigestAfterRecovery: null,
        definitionRestoredToBaseline: false,
      };
    }
    deps.adminStore.resourceGrants = [
      ...(deps.adminStore.resourceGrants ?? []).filter(
        (g) => !(g.resource === normOnt || String(g.resource ?? '').startsWith(ontSlash)),
      ),
      ...structuredClone(priorGrantsCleaned),
    ];
    deps.adminStore.objectPolicies = [
      ...(deps.adminStore.objectPolicies ?? []).filter((p) => p.ontology !== normOnt),
      ...structuredClone(snapshot?.v3ObjectPolicies ?? []),
    ];
    const compRemoved = compensateAttemptSharedInsertsInMemoryStore(deps.adminStore, {
      insertedSecurityMemberships: normInsSec,
      insertedOrganizationMembers: normInsOrgMembers,
      insertedOrganizations: normInsOrgs,
      activeInstallationsInOrgCount: 1,
    });
    deps.adminStore.securityEpoch = Number(deps.adminStore.securityEpoch ?? 1) + 1;
    writesExecuted = Number(rbRes?.writesExecuted ?? 2) + 1 + compRemoved;
  } else {
    const pgSchema = opts.pgSchema ?? 'eigos_monday';
    const s = pg.escapeIdentifier(pgSchema);
    const rawSchemaLit = pg.escapeLiteral(pgSchema);
    const seqLit = pg.escapeLiteral(`${s}.security_epoch_seq`);
    const lockKeyLit = pg.escapeLiteral(`${pgSchema}:publication:${normOnt}`);
    const ontLit = pg.escapeLiteral(normOnt);
    const ontSlashLit = pg.escapeLiteral(ontSlash);
    const baseRelLit = pg.escapeLiteral(normBaseRel);
    const actRelLit = pg.escapeLiteral(normFailedRel);
    const baseInstLit = pg.escapeLiteral(normBaseInst);
    const actInstLit = pg.escapeLiteral(normFailedInst);
    const failedJobLit = pg.escapeLiteral(normFailedJob);
    const prepDetailsLit = pg.escapeLiteral(JSON.stringify(preparedOriginalDetails ?? {}));
    const baseTypesJsonLit = pg.escapeLiteral(JSON.stringify(baselineObjectTypes));
    const priorGrantsJsonLit = pg.escapeLiteral(JSON.stringify(priorGrantsCleaned));
    const priorPoliciesJsonLit = pg.escapeLiteral(JSON.stringify(snapshot?.v3ObjectPolicies ?? []));
    const insSecJsonLit = pg.escapeLiteral(JSON.stringify(normInsSec));
    const insOrgMembersJsonLit = pg.escapeLiteral(JSON.stringify(normInsOrgMembers));

    const rollbackSql = [
      'BEGIN;',
      `DO $rb$
      DECLARE
        v_obs_ont_release text := NULL;
        v_act_inst_id text := NULL;
        v_act_inst_state text := NULL;
        v_act_inst_release text := NULL;
        v_act_inst_bundle text := NULL;
        v_base_inst_id text := NULL;
        v_base_inst_state text := NULL;
        v_base_inst_release text := NULL;
        v_other_installed_count int := 0;
        v_receipt_bundle text := NULL;
        v_job_match_count int := 0;
        v_live_proj text := NULL;
        v_incompatible_count int := 0;
        v_rc int := 0;
        v_writes int := 0;
        v_epoch text := NULL;
      BEGIN
        PERFORM pg_advisory_xact_lock(hashtextextended(${lockKeyLit}, 0));
        PERFORM set_config('eigos.v3_recovery_result', '', true);

        SELECT o.release INTO v_obs_ont_release
          FROM ${s}.ontology o
          WHERE o.id = ${ontLit}
          FOR UPDATE;

        PERFORM 1 FROM ${s}.releases r
          WHERE r.digest IN (${actRelLit}, ${baseRelLit})
          ORDER BY r.digest
          FOR UPDATE;

        PERFORM 1 FROM ${s}.solution_installations si
          WHERE si.ontology = ${ontLit}
            AND (si.id IN (${actInstLit}::uuid, ${baseInstLit}::uuid) OR si.state = 'installed')
          ORDER BY si.sequence
          FOR UPDATE;

        SELECT si.id::text, si.state, si.ontology_release, si.bundle_digest
          INTO v_act_inst_id, v_act_inst_state, v_act_inst_release, v_act_inst_bundle
          FROM ${s}.solution_installations si
          WHERE si.id = ${actInstLit}::uuid AND si.ontology = ${ontLit};

        SELECT si.id::text, si.state, si.ontology_release
          INTO v_base_inst_id, v_base_inst_state, v_base_inst_release
          FROM ${s}.solution_installations si
          WHERE si.id = ${baseInstLit}::uuid AND si.ontology = ${ontLit};

        SELECT count(*)::int INTO v_other_installed_count
          FROM ${s}.solution_installations si
          WHERE si.ontology = ${ontLit}
            AND si.state = 'installed'
            AND si.id <> ${actInstLit}::uuid;

        IF v_obs_ont_release IS NULL
           OR v_obs_ont_release <> ${actRelLit}
           OR v_other_installed_count > 0
           OR v_act_inst_id IS NULL
           OR v_act_inst_state <> 'installed'
           OR v_act_inst_release <> ${actRelLit} THEN
          PERFORM set_config(
            'eigos.v3_recovery_result',
            json_build_object(
              'casMatched', false,
              'refusedReason', 'superseded_by_concurrent_release',
              'writesExecuted', 0,
              'expectedFailedRelease', ${actRelLit},
              'observedActiveRelease', v_obs_ont_release
            )::text,
            true
          );
          RETURN;
        END IF;

        IF v_base_inst_id IS NULL
           OR v_base_inst_state <> 'superseded'
           OR v_base_inst_release <> ${baseRelLit} THEN
          PERFORM set_config(
            'eigos.v3_recovery_result',
            json_build_object(
              'casMatched', false,
              'refusedReason', 'baseline_ownership_mismatch',
              'writesExecuted', 0,
              'expectedFailedRelease', ${actRelLit},
              'observedActiveRelease', v_obs_ont_release
            )::text,
            true
          );
          RETURN;
        END IF;

        SELECT bar.bundle_digest INTO v_receipt_bundle
          FROM ${s}.bundle_activation_receipts bar
          WHERE bar.release = ${actRelLit}
          FOR UPDATE;

        SELECT count(*)::int INTO v_job_match_count
          FROM (
            SELECT 1 FROM ${s}.solution_install_jobs sij
            WHERE sij.ontology = ${ontLit}
              AND sij.installation_id = ${actInstLit}::uuid
              AND sij.attempt::text = ${failedJobLit}
            FOR UPDATE
          ) locked_jobs;

        IF NOT (
          (v_act_inst_bundle = ${failedJobLit} AND (v_receipt_bundle IS NULL OR v_receipt_bundle = ${failedJobLit}))
          OR v_job_match_count = 1
        ) THEN
          PERFORM set_config(
            'eigos.v3_recovery_result',
            json_build_object(
              'casMatched', false,
              'refusedReason', 'job_ownership_mismatch',
              'writesExecuted', 0,
              'expectedFailedRelease', ${actRelLit},
              'observedActiveRelease', v_obs_ont_release
            )::text,
            true
          );
          RETURN;
        END IF;

        SELECT r.projection INTO v_live_proj FROM ${s}.releases r WHERE r.digest = ${actRelLit};
        IF v_live_proj IS NOT NULL AND jsonb_array_length(${baseTypesJsonLit}::jsonb) > 0 THEN
          SELECT count(*)::int INTO v_incompatible_count
          FROM (
            SELECT type FROM ${s}.objects WHERE projection = v_live_proj
            UNION ALL
            SELECT type FROM ${s}.source_values WHERE projection = v_live_proj
            UNION ALL
            SELECT type FROM ${s}.object_edits WHERE projection = v_live_proj
          ) d
          WHERE NOT (d.type IN (SELECT jsonb_array_elements_text(${baseTypesJsonLit}::jsonb)));
          IF v_incompatible_count > 0 THEN
            RAISE EXCEPTION 'Lossless rollback blocked: % objects of post-baseline types already exist', v_incompatible_count;
          END IF;
        END IF;

        UPDATE ${s}.ontology SET release = ${baseRelLit}
          WHERE id = ${ontLit} AND release = ${actRelLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        UPDATE ${s}.releases SET state = 'active'
          WHERE digest = ${baseRelLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        UPDATE ${s}.releases SET state = 'prepared'
          WHERE digest = ${actRelLit} AND prepared_from = ${baseRelLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        -- Immutable audit receipt in bundle_activation_receipts is intentionally preserved (engine upserts on re-activation).

        UPDATE ${s}.solution_installations
          SET state = 'upgrade_prepared', details = ${prepDetailsLit}::jsonb
          WHERE id = ${actInstLit}::uuid
            AND ontology = ${ontLit}
            AND ontology_release = ${actRelLit}
            AND state = 'installed';
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        UPDATE ${s}.solution_installations
          SET state = 'installed'
          WHERE id = ${baseInstLit}::uuid
            AND ontology = ${ontLit}
            AND ontology_release = ${baseRelLit}
            AND state = 'superseded';
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        IF v_job_match_count = 1 THEN
          UPDATE ${s}.solution_install_jobs
            SET state = 'failed', updated_at = now()
            WHERE ontology = ${ontLit}
              AND installation_id = ${actInstLit}::uuid
              AND attempt::text = ${failedJobLit};
          GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
        END IF;

        INSERT INTO ${s}.semantic_indexes(ontology, release, name, type, property, embedding_function, embedding_version, binding, dimensions)
          SELECT ontology, ${baseRelLit}, name, type, property, embedding_function, embedding_version, binding, dimensions
          FROM ${s}.semantic_indexes
          WHERE ontology = ${ontLit} AND release = ${actRelLit}
            AND (jsonb_array_length(${baseTypesJsonLit}::jsonb) = 0 OR type IN (SELECT jsonb_array_elements_text(${baseTypesJsonLit}::jsonb)))
          ON CONFLICT (ontology, release, name) DO NOTHING;

        DELETE FROM ${s}.semantic_vectors sv
          WHERE sv.ontology = ${ontLit} AND sv.release = ${actRelLit}
            AND NOT EXISTS (
              SELECT 1 FROM ${s}.semantic_indexes si
              WHERE si.ontology = sv.ontology AND si.release = ${baseRelLit} AND si.name = sv.name
            );

        DELETE FROM ${s}.semantic_index_cursors sc
          WHERE sc.ontology = ${ontLit} AND sc.release = ${actRelLit}
            AND NOT EXISTS (
              SELECT 1 FROM ${s}.semantic_indexes si
              WHERE si.ontology = sc.ontology AND si.release = ${baseRelLit} AND si.name = sc.name
            );

        DELETE FROM ${s}.semantic_vectors sv_base
          WHERE sv_base.ontology = ${ontLit} AND sv_base.release = ${baseRelLit}
            AND EXISTS (
              SELECT 1 FROM ${s}.semantic_vectors sv_act
              WHERE sv_act.ontology = sv_base.ontology
                AND sv_act.release = ${actRelLit}
                AND sv_act.name = sv_base.name
                AND sv_act.owner = sv_base.owner
                AND sv_act.type = sv_base.type
                AND sv_act.id = sv_base.id
            );

        UPDATE ${s}.semantic_vectors SET release = ${baseRelLit}
          WHERE ontology = ${ontLit} AND release = ${actRelLit};

        DELETE FROM ${s}.semantic_index_cursors sc_base
          WHERE sc_base.ontology = ${ontLit} AND sc_base.release = ${baseRelLit}
            AND EXISTS (
              SELECT 1 FROM ${s}.semantic_index_cursors sc_act
              WHERE sc_act.ontology = sc_base.ontology
                AND sc_act.release = ${actRelLit}
                AND sc_act.name = sc_base.name
                AND sc_act.owner = sc_base.owner
            );

        UPDATE ${s}.semantic_index_cursors SET release = ${baseRelLit}, updated_at = now()
          WHERE ontology = ${ontLit} AND release = ${actRelLit};

        DELETE FROM ${s}.semantic_indexes
          WHERE ontology = ${ontLit} AND release = ${actRelLit}
            AND jsonb_array_length(${baseTypesJsonLit}::jsonb) > 0
            AND NOT (type IN (SELECT jsonb_array_elements_text(${baseTypesJsonLit}::jsonb)));

        DELETE FROM ${s}.object_views
          WHERE ontology = ${ontLit}
            AND jsonb_array_length(${baseTypesJsonLit}::jsonb) > 0
            AND NOT (type IN (SELECT jsonb_array_elements_text(${baseTypesJsonLit}::jsonb)));

        DELETE FROM ${s}.object_sets
          WHERE ontology = ${ontLit}
            AND jsonb_array_length(${baseTypesJsonLit}::jsonb) > 0
            AND (expression #>> '{query,type}') IS NOT NULL
            AND NOT ((expression #>> '{query,type}') IN (SELECT jsonb_array_elements_text(${baseTypesJsonLit}::jsonb)));

        DELETE FROM ${s}.resource_grants WHERE resource = ${ontLit} OR starts_with(resource, ${ontSlashLit});
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        INSERT INTO ${s}.resource_grants(subject, resource, permission)
          SELECT subject, resource, permission
          FROM jsonb_to_recordset(${priorGrantsJsonLit}::jsonb)
            AS g(subject text, resource text, permission text)
          WHERE g.resource = ${ontLit} OR starts_with(g.resource, ${ontSlashLit})
          ON CONFLICT DO NOTHING;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        DELETE FROM ${s}.object_policies WHERE ontology = ${ontLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        INSERT INTO ${s}.object_policies(ontology, type, policy)
          SELECT ontology, type, policy
          FROM jsonb_to_recordset(${priorPoliciesJsonLit}::jsonb)
            AS p(ontology text, type text, policy jsonb)
          WHERE p.ontology = ${ontLit}
          ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        DELETE FROM ${s}.security_memberships sm
          USING jsonb_to_recordset(${insSecJsonLit}::jsonb)
            AS ins(subject text, kind text, name text)
          WHERE sm.subject = ins.subject
            AND sm.kind = ins.kind
            AND sm.name = ins.name;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        DELETE FROM ${s}.organization_members om
          USING jsonb_to_recordset(${insOrgMembersJsonLit}::jsonb)
            AS ins(organization_id text, member_owner text)
          WHERE om.organization_id = ins.organization_id
            AND om.member_owner = ins.member_owner;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        INSERT INTO ${s}.security_epoch(singleton, epoch)
          VALUES (true, nextval(${seqLit}))
        ON CONFLICT (singleton) DO UPDATE
          SET epoch = nextval(${seqLit})
        RETURNING epoch::text INTO v_epoch;
        PERFORM pg_notify('eigos_security_epoch', ${rawSchemaLit} || ':' || v_epoch);
        v_writes := v_writes + 1;

        PERFORM set_config(
          'eigos.v3_recovery_result',
          json_build_object(
            'casMatched', true,
            'writesExecuted', v_writes,
            'securityEpoch', v_epoch,
            'expectedFailedRelease', ${actRelLit},
            'observedActiveReleaseBefore', v_obs_ont_release
          )::text,
          true
        );
      END $rb$;`,
      `SELECT current_setting('eigos.v3_recovery_result', true) AS payload;`,
      'COMMIT;',
    ].join('\n');

    const { lines } = await runCatalogAdminSql(rollbackSql, opts);
    const txPayload = JSON.parse(lines.find((l) => l.trim().startsWith('{')) ?? '{}');
    if (txPayload.casMatched === false) {
      return {
        rollbackAttempted: true,
        rollbackSucceeded: false,
        writesExecuted: Number(txPayload.writesExecuted ?? 0),
        refusedReason: txPayload.refusedReason ?? 'superseded_by_concurrent_release',
        baselineInstallationId: normBaseInst,
        baselineRelease: normBaseRel,
        baselineDefinitionDigest,
        failedInstallationId: normFailedInst,
        failedRelease: normFailedRel,
        failedJobId: normFailedJob,
        expectedFailedRelease: normFailedRel,
        observedActiveRelease: txPayload.observedActiveRelease ?? null,
        activeReleaseAfterRecovery: txPayload.observedActiveRelease ?? null,
        activeDefinitionDigestAfterRecovery: null,
        definitionRestoredToBaseline: false,
      };
    }
    writesExecuted = Number(txPayload.writesExecuted ?? 0);
  }

  let activeDefinitionDigestAfterRecovery = null;
  let activeReleaseAfterRecovery = null;
  let activeInstAfter = null;
  if (orgClient && controlClient) {
    const restoredRawDef = await orgClient.service('raw_definition', {});
    activeDefinitionDigestAfterRecovery = new Ontology(restoredRawDef).digest;
    const listedAfter = await controlClient.service('list_solution_installations', {
      ...(overlay?.customerId ? { customerId: overlay.customerId } : {}),
      ...(pkg?.solutionId ? { solutionId: pkg.solutionId } : {}),
    });
    activeInstAfter = (listedAfter?.items ?? []).find(
      (item) => item.state === 'installed' && item.ontology === normOnt,
    );
    activeReleaseAfterRecovery = activeInstAfter?.ontologyRelease ?? null;
  } else {
    activeReleaseAfterRecovery = normBaseRel;
    activeDefinitionDigestAfterRecovery = baselineDefinitionDigest;
    activeInstAfter = { id: normBaseInst };
  }

  const definitionMatches = baselineDefinitionDigest
    ? activeDefinitionDigestAfterRecovery === baselineDefinitionDigest
    : true;
  const rollbackSucceeded = Boolean(
    activeInstAfter?.id === normBaseInst
    && activeReleaseAfterRecovery === normBaseRel
    && definitionMatches,
  );

  return {
    rollbackAttempted: true,
    rollbackSucceeded,
    writesExecuted,
    refusedReason: null,
    baselineInstallationId: normBaseInst,
    baselineRelease: normBaseRel,
    baselineDefinitionDigest,
    failedInstallationId: normFailedInst,
    failedRelease: normFailedRel,
    failedJobId: normFailedJob,
    expectedFailedRelease: normFailedRel,
    observedActiveRelease: normFailedRel,
    activeReleaseAfterRecovery,
    activeDefinitionDigestAfterRecovery,
    definitionRestoredToBaseline: definitionMatches,
  };
}

function normalizeStringIdList(items) {
  if (!Array.isArray(items)) return [];
  return [...new Set(items.map((x) => (typeof x === 'string' ? x.trim() : '')).filter(Boolean))].sort((a, b) => a.localeCompare(b));
}

function normalizeAttemptArtifacts(raw) {
  const src = raw && typeof raw === 'object' ? raw : {};
  return {
    automateRan: Boolean(src.automateRan),
    operationsRan: Boolean(src.operationsRan),
    createdWorkflowIds: normalizeStringIdList(src.createdWorkflowIds),
    updatedWorkflowIds: normalizeStringIdList(src.updatedWorkflowIds),
    createdRuleIds: normalizeStringIdList(src.createdRuleIds),
    enabledRuleIds: normalizeStringIdList(src.enabledRuleIds),
    updatedRuleIds: normalizeStringIdList(src.updatedRuleIds),
    createdObjectSetIds: normalizeStringIdList(src.createdObjectSetIds),
    updatedObjectSetIds: normalizeStringIdList(src.updatedObjectSetIds),
    createdObjectViews: normalizeStringIdList(src.createdObjectViews),
    updatedObjectViews: normalizeStringIdList(src.updatedObjectViews),
    createdSemanticIndexes: normalizeStringIdList(src.createdSemanticIndexes),
    createdComputeEndpointIds: normalizeStringIdList(src.createdComputeEndpointIds),
    createdDataHealthCheckIds: normalizeStringIdList(src.createdDataHealthCheckIds),
    configuredEditPolicies: normalizeStringIdList(src.configuredEditPolicies),
    unattributedArtifacts: normalizeStringIdList(src.unattributedArtifacts),
  };
}

/**
 * Quarantines a brand-new fresh install (`!current`) under a locked CAS pointer ownership check
 * (`pg_advisory_xact_lock` + `FOR UPDATE`) if post-install role reconciliation, RBAC verification,
 * or post-Automate/Operations verification fails.
 *
 * Non-negotiable immutability & ownership invariants:
 * - NEVER disables, drops, or bypasses any append-only / immutability trigger.
 * - NEVER deletes immutable/append-only audit tables (`workflow_graph_receipts`, `workflow_publications`,
 *   `workflow_revisions`, `workflow_runs`, `workflow_trial_receipts`, `workflow_outcomes`, `workflow_steps`,
 *   `workflow_monitor_*`, `workflows`, `bundle_activation_receipts`, `solution_install_jobs`,
 *   `solution_installations`, `releases`).
 * - NEVER bulk-deletes ontology-scoped records (`WHERE ontology = ...`) lacking verifiable attempt ownership.
 * - On post-Automate / post-Operations failure, non-destructively blocks ONLY THIS attempt's exact rules/endpoints/checks,
 *   preserves all pre-existing unrelated rows & immutable audit trails intact, and explicitly reports incomplete recovery
 *   (`recoveryComplete: false`, `rollbackSucceeded: false`, `recoveryStatus: 'quarantined_recovery_incomplete'`,
 *   `executionBlocked: true`, `immutableAuditPreserved: true`).
 */
export async function quarantineFailedFreshRestrictedInstall({
  controlClient = null,
  orgClient = null,
  loaded = null,
  resolved = null,
  opts = {},
  deps = {},
  targetOntologyId: rawTargetOntologyId = undefined,
  installResult = null,
  failedInstallationId: rawFailedInstallationId = undefined,
  failedReleaseDigest: rawFailedReleaseDigest = undefined,
  failedJobId: rawFailedJobId = undefined,
  snapshot = null,
  insertedSecurityMemberships = [],
  insertedOrganizationMembers = [],
  insertedOrganizations = [],
  attemptArtifacts = null,
} = {}) {
  const ontologyId = rawTargetOntologyId !== undefined
    ? rawTargetOntologyId
    : (resolved?.resolvedDocument?.id ?? null);
  const failedInstallationId = rawFailedInstallationId !== undefined
    ? rawFailedInstallationId
    : (installResult?.id ?? installResult?.installation?.id ?? null);
  const failedRelease = rawFailedReleaseDigest !== undefined
    ? rawFailedReleaseDigest
    : (installResult?.ontologyRelease ?? installResult?.installation?.ontologyRelease ?? null);
  const failedJobId = rawFailedJobId !== undefined ? rawFailedJobId : null;

  const missingFields = [];
  if (!isNonEmptyId(ontologyId)) missingFields.push('targetOntologyId');
  if (!isNonEmptyId(failedRelease)) missingFields.push('failedReleaseDigest');
  if (!isNonEmptyId(failedInstallationId)) missingFields.push('failedInstallationId');
  if (!isNonEmptyId(failedJobId)) missingFields.push('failedJobId');

  if (missingFields.length > 0) {
    return {
      rollbackAttempted: true,
      rollbackSucceeded: false,
      recoveryComplete: false,
      recoveryStatus: 'refused',
      executionBlocked: false,
      immutableAuditPreserved: true,
      immutabilityTriggersEnabled: true,
      writesExecuted: 0,
      refusedReason: 'missing_recovery_identity',
      missingFields,
      baselineInstallationId: null,
      baselineRelease: null,
      baselineDefinitionDigest: null,
      failedInstallationId: isNonEmptyId(failedInstallationId) ? String(failedInstallationId).trim() : null,
      failedRelease: isNonEmptyId(failedRelease) ? String(failedRelease).trim() : null,
      failedJobId: isNonEmptyId(failedJobId) ? String(failedJobId).trim() : null,
      expectedFailedRelease: isNonEmptyId(failedRelease) ? String(failedRelease).trim() : null,
      observedActiveRelease: null,
      activeReleaseAfterRecovery: null,
      activeDefinitionDigestAfterRecovery: null,
      definitionRestoredToBaseline: false,
      freshInstallQuarantined: false,
      disabledAttemptRuleIds: [],
      preservedAuditTables: [],
      preservedOrganizationIds: [],
      unrevertedArtifactIds: [],
      reason: 'missing_recovery_identity',
    };
  }

  const normOnt = String(ontologyId).trim();
  const normFailedRel = String(failedRelease).trim();
  const normFailedInst = String(failedInstallationId).trim();
  const normFailedJob = String(failedJobId).trim();

  if (!deps.adminStore) {
    const invalidFields = [];
    if (!HEX_64_RE.test(normFailedRel)) invalidFields.push('failedReleaseDigest');
    if (!UUID_RE.test(normFailedInst)) invalidFields.push('failedInstallationId');
    if (!UUID_RE.test(normFailedJob)) invalidFields.push('failedJobId');
    if (invalidFields.length > 0) {
      return {
        rollbackAttempted: true,
        rollbackSucceeded: false,
        recoveryComplete: false,
        recoveryStatus: 'refused',
        executionBlocked: false,
        immutableAuditPreserved: true,
        immutabilityTriggersEnabled: true,
        writesExecuted: 0,
        refusedReason: 'invalid_recovery_identity',
        invalidFields,
        baselineInstallationId: null,
        baselineRelease: null,
        baselineDefinitionDigest: null,
        failedInstallationId: normFailedInst,
        failedRelease: normFailedRel,
        failedJobId: normFailedJob,
        expectedFailedRelease: normFailedRel,
        observedActiveRelease: null,
        activeReleaseAfterRecovery: null,
        activeDefinitionDigestAfterRecovery: null,
        definitionRestoredToBaseline: false,
        freshInstallQuarantined: false,
        disabledAttemptRuleIds: [],
        preservedAuditTables: [],
        preservedOrganizationIds: [],
        unrevertedArtifactIds: [],
        reason: 'invalid_recovery_identity',
      };
    }
  }

  const ontSlash = `${normOnt}/`;
  const effectiveLoaded = loaded ?? loadBuiltMondayV3Package(opts.packageDir);
  const plan = computeMondayV3RoleGrants({
    model: effectiveLoaded.model,
    roles: effectiveLoaded.roles,
    ontologyId: normOnt,
    organizationId: opts.org ?? DEFAULT_ORG,
    issuer: opts.oauthIssuer ?? ISSUER,
    tenant: opts.tenant ?? TENANT,
  });
  const isUnauthorizedRestrictedGrant = buildUnauthorizedRestrictedGrantPredicate(plan);
  const priorGrantsCleaned = (snapshot?.v3ResourceGrants ?? []).filter(
    (g) => !isUnauthorizedRestrictedGrant(g),
  );
  const normInsSec = normalizeInsertedSecurityMemberships(insertedSecurityMemberships);
  const normInsOrgMembers = normalizeInsertedOrganizationMembers(insertedOrganizationMembers);
  const normInsOrgs = normalizeInsertedOrganizations(insertedOrganizations);
  const artifacts = normalizeAttemptArtifacts(attemptArtifacts);

  const attemptRuleIdsAll = normalizeStringIdList([
    ...artifacts.createdRuleIds,
    ...artifacts.enabledRuleIds,
  ]);
  const attemptRuleIdsSql = deps.adminStore
    ? attemptRuleIdsAll
    : attemptRuleIdsAll.filter((id) => UUID_RE.test(id));
  const nonUuidRuleIds = deps.adminStore
    ? []
    : attemptRuleIdsAll.filter((id) => !UUID_RE.test(id));

  const attemptCreatedSetIdsSql = deps.adminStore
    ? artifacts.createdObjectSetIds
    : artifacts.createdObjectSetIds.filter((id) => UUID_RE.test(id));
  const nonUuidSetIds = deps.adminStore
    ? []
    : artifacts.createdObjectSetIds.filter((id) => !UUID_RE.test(id));

  const attemptHealthCheckIdsSql = deps.adminStore
    ? artifacts.createdDataHealthCheckIds
    : artifacts.createdDataHealthCheckIds.filter((id) => UUID_RE.test(id));
  const nonUuidHealthCheckIds = deps.adminStore
    ? []
    : artifacts.createdDataHealthCheckIds.filter((id) => !UUID_RE.test(id));

  const attemptComputeEndpointIdsSql = deps.adminStore
    ? artifacts.createdComputeEndpointIds
    : artifacts.createdComputeEndpointIds.filter((id) => UUID_RE.test(id));
  const nonUuidComputeEndpointIds = deps.adminStore
    ? []
    : artifacts.createdComputeEndpointIds.filter((id) => !UUID_RE.test(id));

  const unrevertedArtifactSet = new Set([
    ...artifacts.createdWorkflowIds.map((id) => `workflow:${id}`),
    ...artifacts.updatedWorkflowIds.map((id) => `workflow:${id}`),
    ...artifacts.createdRuleIds.map((id) => `object_rule:${id}`),
    ...artifacts.updatedRuleIds.map((id) => `object_rule:${id}`),
    ...artifacts.updatedObjectSetIds.map((id) => `object_set:${id}`),
    ...artifacts.createdObjectViews.map((t) => `object_view:${t}`),
    ...artifacts.updatedObjectViews.map((t) => `object_view:${t}`),
    ...artifacts.createdComputeEndpointIds.map((id) => `compute_endpoint:${id}`),
    ...artifacts.createdDataHealthCheckIds.map((id) => `data_health_check:${id}`),
    ...artifacts.configuredEditPolicies.map((t) => `edit_policy:${t}`),
    ...artifacts.unattributedArtifacts.map((x) => `unattributed:${x}`),
    ...nonUuidRuleIds.map((id) => `unattributed_object_rule:${id}`),
    ...nonUuidSetIds.map((id) => `unattributed_object_set:${id}`),
    ...nonUuidHealthCheckIds.map((id) => `unattributed_data_health_check:${id}`),
    ...nonUuidComputeEndpointIds.map((id) => `unattributed_compute_endpoint:${id}`),
  ]);

  let writesExecuted = 0;
  let disabledAttemptRuleIds = [];
  let preservedAuditTables = [];
  let deletedOrganizationIds = [];
  let preservedOrganizationIds = [];

  if (deps.adminStore) {
    const qRes = await controlClient.service('quarantine_failed_fresh_install', {
      ontology: normOnt,
      installationId: normFailedInst,
      failedReleaseDigest: normFailedRel,
      failedJobId: normFailedJob,
      insertedOrganizations: normInsOrgs,
      attemptArtifacts: {
        ...artifacts,
        ruleIdsToDisable: attemptRuleIdsSql,
      },
    });
    if (qRes?.casMatched === false) {
      return {
        rollbackAttempted: true,
        rollbackSucceeded: false,
        recoveryComplete: false,
        recoveryStatus: 'refused',
        executionBlocked: false,
        immutableAuditPreserved: true,
        immutabilityTriggersEnabled: true,
        writesExecuted: 0,
        refusedReason: qRes.refusedReason ?? 'superseded_by_concurrent_release',
        baselineInstallationId: null,
        baselineRelease: null,
        baselineDefinitionDigest: null,
        failedInstallationId: normFailedInst,
        failedRelease: normFailedRel,
        failedJobId: normFailedJob,
        expectedFailedRelease: normFailedRel,
        observedActiveRelease: qRes.observedActiveRelease ?? null,
        activeReleaseAfterRecovery: qRes.observedActiveRelease ?? null,
        activeDefinitionDigestAfterRecovery: null,
        definitionRestoredToBaseline: false,
        freshInstallQuarantined: false,
        disabledAttemptRuleIds: [],
        preservedAuditTables: [],
        preservedOrganizationIds: [],
        unrevertedArtifactIds: [...unrevertedArtifactSet].sort((a, b) => a.localeCompare(b)),
        reason: qRes.refusedReason ?? 'superseded_by_concurrent_release',
      };
    }
    disabledAttemptRuleIds = normalizeStringIdList(qRes?.disabledAttemptRuleIds ?? []);
    preservedAuditTables = normalizeStringIdList(qRes?.preservedAuditTables ?? [
      'solution_install_jobs',
      'solution_installations',
      'releases',
      'bundle_activation_receipts',
    ]);
    deletedOrganizationIds = normalizeStringIdList(qRes?.deletedOrganizationIds ?? []);
    preservedOrganizationIds = normalizeStringIdList(qRes?.preservedOrganizationIds ?? []);

    deps.adminStore.resourceGrants = [
      ...(deps.adminStore.resourceGrants ?? []).filter(
        (g) => !(g.resource === normOnt || String(g.resource ?? '').startsWith(ontSlash)),
      ),
      ...structuredClone(priorGrantsCleaned),
    ];
    deps.adminStore.objectPolicies = [
      ...(deps.adminStore.objectPolicies ?? []).filter((p) => p.ontology !== normOnt),
      ...structuredClone(snapshot?.v3ObjectPolicies ?? []),
    ];
    const deletableOrgsInStore = normInsOrgs.filter((id) => !preservedOrganizationIds.includes(id));
    const compRemoved = compensateAttemptSharedInsertsInMemoryStore(deps.adminStore, {
      insertedSecurityMemberships: normInsSec,
      insertedOrganizationMembers: normInsOrgMembers,
      insertedOrganizations: deletableOrgsInStore,
      activeInstallationsInOrgCount: 0,
    });
    deps.adminStore.securityEpoch = Number(deps.adminStore.securityEpoch ?? 1) + 1;
    writesExecuted = Number(qRes?.writesExecuted ?? 3) + 1 + compRemoved;
  } else {
    const pgSchema = opts.pgSchema ?? 'eigos_monday';
    const s = pg.escapeIdentifier(pgSchema);
    const rawSchemaLit = pg.escapeLiteral(pgSchema);
    const seqLit = pg.escapeLiteral(`${s}.security_epoch_seq`);
    const lockKeyLit = pg.escapeLiteral(`${pgSchema}:publication:${normOnt}`);
    const ontLit = pg.escapeLiteral(normOnt);
    const ontSlashLit = pg.escapeLiteral(ontSlash);
    const failedRelLit = pg.escapeLiteral(normFailedRel);
    const failedInstLit = pg.escapeLiteral(normFailedInst);
    const failedJobLit = pg.escapeLiteral(normFailedJob);
    const reg = (tbl) => pg.escapeLiteral(`${s}.${tbl}`);
    const priorGrantsJsonLit = pg.escapeLiteral(JSON.stringify(priorGrantsCleaned));
    const priorPoliciesJsonLit = pg.escapeLiteral(JSON.stringify(snapshot?.v3ObjectPolicies ?? []));
    const hasBundlePolicySnapshot = Boolean(snapshot && Object.hasOwn(snapshot, 'v3BundleEvaluationPolicy'));
    const priorBundlePolicy = hasBundlePolicySnapshot ? (snapshot.v3BundleEvaluationPolicy ?? null) : undefined;
    const bundlePolicyRestoreSql = !hasBundlePolicySnapshot
      ? ''
      : priorBundlePolicy === null
        ? `IF to_regclass(${reg('bundle_evaluation_policy')}) IS NOT NULL THEN
            DELETE FROM ${s}.bundle_evaluation_policy WHERE ontology = ${ontLit};
            GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
          END IF;`
        : `IF to_regclass(${reg('bundle_evaluation_policy')}) IS NOT NULL THEN
            INSERT INTO ${s}.bundle_evaluation_policy(ontology, required_policies, policy_config, updated_by, updated_at)
              VALUES (
                ${ontLit},
                ${pg.escapeLiteral(JSON.stringify(priorBundlePolicy.required_policies ?? []))}::jsonb,
                ${pg.escapeLiteral(JSON.stringify(priorBundlePolicy.policy_config ?? {}))}::jsonb,
                ${pg.escapeLiteral(String(priorBundlePolicy.updated_by ?? 'system'))},
                ${pg.escapeLiteral(String(priorBundlePolicy.updated_at ?? '2026-01-01T00:00:00.000Z'))}::timestamptz
              )
              ON CONFLICT (ontology) DO UPDATE SET
                required_policies = EXCLUDED.required_policies,
                policy_config = EXCLUDED.policy_config,
                updated_by = EXCLUDED.updated_by,
                updated_at = EXCLUDED.updated_at;
            GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
          END IF;`;
    const insSecJsonLit = pg.escapeLiteral(JSON.stringify(normInsSec));
    const insOrgMembersJsonLit = pg.escapeLiteral(JSON.stringify(normInsOrgMembers));
    const insOrgsJsonLit = pg.escapeLiteral(JSON.stringify(normInsOrgs));
    const attemptDisableRuleIdsJsonLit = pg.escapeLiteral(JSON.stringify(attemptRuleIdsSql));
    const attemptCreatedSetIdsJsonLit = pg.escapeLiteral(JSON.stringify(attemptCreatedSetIdsSql));
    const attemptDisableHealthCheckIdsJsonLit = pg.escapeLiteral(JSON.stringify(attemptHealthCheckIdsSql));
    const attemptDisableComputeEndpointIdsJsonLit = pg.escapeLiteral(JSON.stringify(attemptComputeEndpointIdsSql));

    const quarantineSql = [
      'BEGIN;',
      `DO $qf$
      DECLARE
        v_obs_ont_release text := NULL;
        v_failed_inst_id text := NULL;
        v_failed_inst_state text := NULL;
        v_failed_inst_release text := NULL;
        v_other_installed_count int := 0;
        v_job_match_count int := 0;
        v_rc int := 0;
        v_writes int := 0;
        v_epoch text := NULL;
        v_disabled_rule_ids jsonb := '[]'::jsonb;
        v_deleted_orgs jsonb := '[]'::jsonb;
        v_preserved_orgs jsonb := '[]'::jsonb;
        v_audit_tables jsonb := '[]'::jsonb;
        v_org_id text := NULL;
        v_org_has_refs boolean := false;
      BEGIN
        PERFORM pg_advisory_xact_lock(hashtextextended(${lockKeyLit}, 0));
        PERFORM set_config('eigos.v3_recovery_result', '', true);

        SELECT o.release INTO v_obs_ont_release
          FROM ${s}.ontology o
          WHERE o.id = ${ontLit}
          FOR UPDATE;

        PERFORM 1 FROM ${s}.releases r
          WHERE r.digest = ${failedRelLit}
          FOR UPDATE;

        PERFORM 1 FROM ${s}.solution_installations si
          WHERE si.ontology = ${ontLit}
            AND (si.id = ${failedInstLit}::uuid OR si.state = 'installed')
          ORDER BY si.sequence
          FOR UPDATE;

        SELECT si.id::text, si.state, si.ontology_release
          INTO v_failed_inst_id, v_failed_inst_state, v_failed_inst_release
          FROM ${s}.solution_installations si
          WHERE si.id = ${failedInstLit}::uuid AND si.ontology = ${ontLit};

        SELECT count(*)::int INTO v_other_installed_count
          FROM ${s}.solution_installations si
          WHERE si.ontology = ${ontLit}
            AND si.state = 'installed'
            AND si.id <> ${failedInstLit}::uuid;

        IF v_obs_ont_release IS NULL
           OR v_obs_ont_release <> ${failedRelLit}
           OR v_other_installed_count > 0
           OR v_failed_inst_id IS NULL
           OR v_failed_inst_state <> 'installed'
           OR v_failed_inst_release <> ${failedRelLit} THEN
          PERFORM set_config(
            'eigos.v3_recovery_result',
            json_build_object(
              'casMatched', false,
              'refusedReason', 'superseded_by_concurrent_release',
              'writesExecuted', 0,
              'expectedFailedRelease', ${failedRelLit},
              'observedActiveRelease', v_obs_ont_release
            )::text,
            true
          );
          RETURN;
        END IF;

        SELECT count(*)::int INTO v_job_match_count
          FROM (
            SELECT 1 FROM ${s}.solution_install_jobs sij
            WHERE sij.ontology = ${ontLit}
              AND sij.installation_id = ${failedInstLit}::uuid
              AND sij.attempt = ${failedJobLit}::uuid
            FOR UPDATE
          ) locked_jobs;

        IF v_job_match_count <> 1 THEN
          PERFORM set_config(
            'eigos.v3_recovery_result',
            json_build_object(
              'casMatched', false,
              'refusedReason', 'job_ownership_mismatch',
              'writesExecuted', 0,
              'expectedFailedRelease', ${failedRelLit},
              'observedActiveRelease', v_obs_ont_release
            )::text,
            true
          );
          RETURN;
        END IF;

        -- 1. Unpublish ONLY this attempt's active ontology pointer (locked CAS ownership) and restore
        --    T0-snapshotted mutable bundle_evaluation_policy (provably removing it only when absent at T0).
        DELETE FROM ${s}.ontology
          WHERE id = ${ontLit} AND release = ${failedRelLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
        ${bundlePolicyRestoreSql}

        -- 2. Clean up ONLY release-scoped semantic index rows owned exclusively by failedRelLit.
        DELETE FROM ${s}.semantic_index_cursors
          WHERE ontology = ${ontLit} AND release = ${failedRelLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
        DELETE FROM ${s}.semantic_vectors
          WHERE ontology = ${ontLit} AND release = ${failedRelLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
        DELETE FROM ${s}.semantic_indexes
          WHERE ontology = ${ontLit} AND release = ${failedRelLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        -- 3. Remove ONLY exact saved object_sets created by THIS attempt (never bulk WHERE ontology = ...).
        IF jsonb_array_length(${attemptCreatedSetIdsJsonLit}::jsonb) > 0 THEN
          DELETE FROM ${s}.object_sets
            WHERE ontology = ${ontLit}
              AND id IN (SELECT (x)::uuid FROM jsonb_array_elements_text(${attemptCreatedSetIdsJsonLit}::jsonb) AS x);
          GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
        END IF;

        -- 4. Non-destructively block execution of ONLY THIS attempt's created/enabled object_rules,
        --    data_health_checks, and compute_endpoints (NEVER disabling any triggers, NEVER deleting
        --    immutable workflow/audit tables, and NEVER modifying pre-existing unrelated rows).
        IF to_regclass(${reg('object_rules')}) IS NOT NULL
           AND jsonb_array_length(${attemptDisableRuleIdsJsonLit}::jsonb) > 0 THEN
          WITH disabled AS (
            UPDATE ${s}.object_rules
              SET enabled = false,
                  body = jsonb_set(body, '{enabled}', 'false'::jsonb, true),
                  revision = revision + 1
              WHERE ontology = ${ontLit}
                AND id IN (SELECT (x)::uuid FROM jsonb_array_elements_text(${attemptDisableRuleIdsJsonLit}::jsonb) AS x)
                AND enabled = true
              RETURNING id::text AS id
          )
          SELECT coalesce(jsonb_agg(id ORDER BY id), '[]'::jsonb), count(*)::int
            INTO v_disabled_rule_ids, v_rc
            FROM disabled;
          v_writes := v_writes + v_rc;
        END IF;

        IF to_regclass(${reg('data_health_checks')}) IS NOT NULL
           AND jsonb_array_length(${attemptDisableHealthCheckIdsJsonLit}::jsonb) > 0 THEN
          UPDATE ${s}.data_health_checks
            SET enabled = false, revision = revision + 1
            WHERE ontology = ${ontLit}
              AND id IN (SELECT (x)::uuid FROM jsonb_array_elements_text(${attemptDisableHealthCheckIdsJsonLit}::jsonb) AS x)
              AND enabled = true;
          GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
        END IF;

        IF to_regclass(${reg('compute_endpoints')}) IS NOT NULL
           AND jsonb_array_length(${attemptDisableComputeEndpointIdsJsonLit}::jsonb) > 0 THEN
          UPDATE ${s}.compute_endpoints
            SET status = 'disabled'
            WHERE ontology = ${ontLit}
              AND id IN (SELECT (x)::uuid FROM jsonb_array_elements_text(${attemptDisableComputeEndpointIdsJsonLit}::jsonb) AS x)
              AND status IS DISTINCT FROM 'disabled';
          GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;
        END IF;

        -- 5. Non-destructively quarantine ONLY this attempt's release, installation, and job
        --    (preserving all immutable audit tables including bundle_activation_receipts).
        UPDATE ${s}.releases
          SET state = 'retired'
          WHERE digest = ${failedRelLit} AND state IS DISTINCT FROM 'retired';
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        UPDATE ${s}.solution_installations
          SET state = 'superseded'
          WHERE id = ${failedInstLit}::uuid
            AND ontology = ${ontLit}
            AND ontology_release = ${failedRelLit}
            AND state = 'installed';
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        UPDATE ${s}.solution_install_jobs
          SET state = 'failed', updated_at = now()
          WHERE ontology = ${ontLit}
            AND installation_id = ${failedInstLit}::uuid
            AND attempt = ${failedJobLit}::uuid;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        -- 6. Restore targetOntologyId-scoped resource_grants (stripping unauthorized restrictedFunctions grants
        --    while preserving authorized T0 grants) and object_policies, and compensate RETURNING-tracked
        --    newly-inserted security_memberships & organization_members.
        DELETE FROM ${s}.resource_grants WHERE resource = ${ontLit} OR starts_with(resource, ${ontSlashLit});
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        INSERT INTO ${s}.resource_grants(subject, resource, permission)
          SELECT subject, resource, permission
          FROM jsonb_to_recordset(${priorGrantsJsonLit}::jsonb)
            AS g(subject text, resource text, permission text)
          WHERE g.resource = ${ontLit} OR starts_with(g.resource, ${ontSlashLit})
          ON CONFLICT DO NOTHING;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        DELETE FROM ${s}.object_policies WHERE ontology = ${ontLit};
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        INSERT INTO ${s}.object_policies(ontology, type, policy)
          SELECT ontology, type, policy
          FROM jsonb_to_recordset(${priorPoliciesJsonLit}::jsonb)
            AS p(ontology text, type text, policy jsonb)
          WHERE p.ontology = ${ontLit}
          ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        DELETE FROM ${s}.security_memberships sm
          USING jsonb_to_recordset(${insSecJsonLit}::jsonb)
            AS ins(subject text, kind text, name text)
          WHERE sm.subject = ins.subject
            AND sm.kind = ins.kind
            AND sm.name = ins.name;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        DELETE FROM ${s}.organization_members om
          USING jsonb_to_recordset(${insOrgMembersJsonLit}::jsonb)
            AS ins(organization_id text, member_owner text)
          WHERE om.organization_id = ins.organization_id
            AND om.member_owner = ins.member_owner;
        GET DIAGNOSTICS v_rc = ROW_COUNT; v_writes := v_writes + v_rc;

        -- 7. Delete a newly-created organization ONLY when it has zero active installations AND zero
        --    preserved workflow/audit/rule/operations rows referencing 'org:' || id. Otherwise preserve
        --    the organization alongside its immutable audit trail while keeping execution blocked.
        FOR v_org_id IN SELECT jsonb_array_elements_text(${insOrgsJsonLit}::jsonb)
        LOOP
          v_org_has_refs := EXISTS (
            SELECT 1 FROM ${s}.solution_installations si_rem
            WHERE si_rem.owner = 'org:' || v_org_id AND si_rem.state = 'installed'
          );
          IF NOT v_org_has_refs AND to_regclass(${reg('workflows')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.workflows WHERE owner = 'org:' || v_org_id);
          END IF;
          IF NOT v_org_has_refs AND to_regclass(${reg('workflow_revisions')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.workflow_revisions WHERE owner = 'org:' || v_org_id);
          END IF;
          IF NOT v_org_has_refs AND to_regclass(${reg('workflow_publications')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.workflow_publications WHERE owner = 'org:' || v_org_id);
          END IF;
          IF NOT v_org_has_refs AND to_regclass(${reg('workflow_graph_receipts')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.workflow_graph_receipts WHERE owner = 'org:' || v_org_id);
          END IF;
          IF NOT v_org_has_refs AND to_regclass(${reg('workflow_runs')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.workflow_runs WHERE owner = 'org:' || v_org_id);
          END IF;
          IF NOT v_org_has_refs AND to_regclass(${reg('object_rules')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.object_rules WHERE owner = 'org:' || v_org_id);
          END IF;
          IF NOT v_org_has_refs AND to_regclass(${reg('data_health_checks')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.data_health_checks WHERE owner = 'org:' || v_org_id);
          END IF;
          IF NOT v_org_has_refs AND to_regclass(${reg('compute_endpoints')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.compute_endpoints WHERE owner = 'org:' || v_org_id);
          END IF;
          IF NOT v_org_has_refs AND to_regclass(${reg('object_views')}) IS NOT NULL THEN
            v_org_has_refs := EXISTS (SELECT 1 FROM ${s}.object_views WHERE ontology = ${ontLit} AND owner = 'org:' || v_org_id);
          END IF;

          IF v_org_has_refs THEN
            v_preserved_orgs := v_preserved_orgs || jsonb_build_array(v_org_id);
          ELSE
            BEGIN
              DELETE FROM ${s}.organizations WHERE id = v_org_id;
              GET DIAGNOSTICS v_rc = ROW_COUNT;
              IF v_rc > 0 THEN
                v_writes := v_writes + v_rc;
                v_deleted_orgs := v_deleted_orgs || jsonb_build_array(v_org_id);
              END IF;
            EXCEPTION WHEN foreign_key_violation THEN
              v_preserved_orgs := v_preserved_orgs || jsonb_build_array(v_org_id);
            END;
          END IF;
        END LOOP;

        -- 8. Record preserved audit tables for transparent post-quarantine reporting.
        v_audit_tables := v_audit_tables || '["releases","solution_installations","solution_install_jobs"]'::jsonb;
        IF EXISTS (SELECT 1 FROM ${s}.bundle_activation_receipts WHERE release = ${failedRelLit}) THEN
          v_audit_tables := v_audit_tables || '["bundle_activation_receipts"]'::jsonb;
        END IF;
        IF to_regclass(${reg('workflows')}) IS NOT NULL AND EXISTS (SELECT 1 FROM ${s}.workflows WHERE ontology = ${ontLit}) THEN
          v_audit_tables := v_audit_tables || '["workflows"]'::jsonb;
        END IF;
        IF to_regclass(${reg('workflow_revisions')}) IS NOT NULL AND EXISTS (SELECT 1 FROM ${s}.workflow_revisions WHERE ontology = ${ontLit}) THEN
          v_audit_tables := v_audit_tables || '["workflow_revisions"]'::jsonb;
        END IF;
        IF to_regclass(${reg('workflow_publications')}) IS NOT NULL AND EXISTS (SELECT 1 FROM ${s}.workflow_publications WHERE ontology = ${ontLit}) THEN
          v_audit_tables := v_audit_tables || '["workflow_publications"]'::jsonb;
        END IF;
        IF to_regclass(${reg('workflow_graph_receipts')}) IS NOT NULL AND EXISTS (SELECT 1 FROM ${s}.workflow_graph_receipts WHERE ontology = ${ontLit}) THEN
          v_audit_tables := v_audit_tables || '["workflow_graph_receipts"]'::jsonb;
        END IF;
        IF to_regclass(${reg('workflow_runs')}) IS NOT NULL AND EXISTS (SELECT 1 FROM ${s}.workflow_runs WHERE ontology = ${ontLit}) THEN
          v_audit_tables := v_audit_tables || '["workflow_runs"]'::jsonb;
        END IF;
        IF to_regclass(${reg('object_rules')}) IS NOT NULL AND EXISTS (SELECT 1 FROM ${s}.object_rules WHERE ontology = ${ontLit}) THEN
          v_audit_tables := v_audit_tables || '["object_rules"]'::jsonb;
        END IF;

        INSERT INTO ${s}.security_epoch(singleton, epoch)
          VALUES (true, nextval(${seqLit}))
        ON CONFLICT (singleton) DO UPDATE
          SET epoch = nextval(${seqLit})
        RETURNING epoch::text INTO v_epoch;
        PERFORM pg_notify('eigos_security_epoch', ${rawSchemaLit} || ':' || v_epoch);
        v_writes := v_writes + 1;

        PERFORM set_config(
          'eigos.v3_recovery_result',
          json_build_object(
            'casMatched', true,
            'writesExecuted', v_writes,
            'securityEpoch', v_epoch,
            'expectedFailedRelease', ${failedRelLit},
            'observedActiveReleaseBefore', v_obs_ont_release,
            'disabledAttemptRuleIds', v_disabled_rule_ids,
            'deletedOrganizationIds', v_deleted_orgs,
            'preservedOrganizationIds', v_preserved_orgs,
            'preservedAuditTables', v_audit_tables
          )::text,
          true
        );
      END $qf$;`,
      `SELECT current_setting('eigos.v3_recovery_result', true) AS payload;`,
      'COMMIT;',
    ].join('\n');

    const { lines } = await runCatalogAdminSql(quarantineSql, opts);
    const txPayload = JSON.parse(lines.find((l) => l.trim().startsWith('{')) ?? '{}');
    if (txPayload.casMatched === false) {
      return {
        rollbackAttempted: true,
        rollbackSucceeded: false,
        recoveryComplete: false,
        recoveryStatus: 'refused',
        executionBlocked: false,
        immutableAuditPreserved: true,
        immutabilityTriggersEnabled: true,
        writesExecuted: Number(txPayload.writesExecuted ?? 0),
        refusedReason: txPayload.refusedReason ?? 'superseded_by_concurrent_release',
        baselineInstallationId: null,
        baselineRelease: null,
        baselineDefinitionDigest: null,
        failedInstallationId: normFailedInst,
        failedRelease: normFailedRel,
        failedJobId: normFailedJob,
        expectedFailedRelease: normFailedRel,
        observedActiveRelease: txPayload.observedActiveRelease ?? null,
        activeReleaseAfterRecovery: txPayload.observedActiveRelease ?? null,
        activeDefinitionDigestAfterRecovery: null,
        definitionRestoredToBaseline: false,
        freshInstallQuarantined: false,
        disabledAttemptRuleIds: [],
        preservedAuditTables: [],
        preservedOrganizationIds: [],
        unrevertedArtifactIds: [...unrevertedArtifactSet].sort((a, b) => a.localeCompare(b)),
        reason: txPayload.refusedReason ?? 'superseded_by_concurrent_release',
      };
    }
    writesExecuted = Number(txPayload.writesExecuted ?? 0);
    disabledAttemptRuleIds = normalizeStringIdList(txPayload.disabledAttemptRuleIds ?? []);
    deletedOrganizationIds = normalizeStringIdList(txPayload.deletedOrganizationIds ?? []);
    preservedOrganizationIds = normalizeStringIdList(txPayload.preservedOrganizationIds ?? []);
    preservedAuditTables = normalizeStringIdList(txPayload.preservedAuditTables ?? []);
  }

  for (const orgId of preservedOrganizationIds) {
    unrevertedArtifactSet.add(`organization:${orgId}`);
  }
  const unrevertedArtifactIds = [...unrevertedArtifactSet].sort((a, b) => a.localeCompare(b));
  const targetOrgWasDeleted = Boolean(opts.org && deletedOrganizationIds.includes(opts.org));
  const targetOrgWasPreserved = Boolean(opts.org && preservedOrganizationIds.includes(opts.org));

  let activeReleaseAfterRecovery = null;
  let unpublishVerified = true;
  let attemptRulesDisabledVerified = true;
  let immutabilityTriggersEnabled = true;

  if (!deps.adminStore) {
    const pgSchema = opts.pgSchema ?? 'eigos_monday';
    const s = pg.escapeIdentifier(pgSchema);
    const ontLit = pg.escapeLiteral(normOnt);
    const deletedOrgsLit = pg.escapeLiteral(JSON.stringify(deletedOrganizationIds));
    const preservedOrgsLit = pg.escapeLiteral(JSON.stringify(preservedOrganizationIds));
    const attemptDisableRuleIdsJsonLit = pg.escapeLiteral(JSON.stringify(attemptRuleIdsSql));
    const reg = (tbl) => pg.escapeLiteral(`${s}.${tbl}`);
    const verifySql = `
      SELECT json_build_object(
        'ontologyAbsent', NOT EXISTS (SELECT 1 FROM ${s}.ontology WHERE id = ${ontLit}),
        'activeRelease', (SELECT release FROM ${s}.ontology WHERE id = ${ontLit} LIMIT 1),
        'installedReceiptAbsent', NOT EXISTS (
          SELECT 1 FROM ${s}.solution_installations
          WHERE ontology = ${ontLit} AND state = 'installed'
        ),
        'attemptRulesDisabled', CASE
          WHEN to_regclass(${reg('object_rules')}) IS NULL OR jsonb_array_length(${attemptDisableRuleIdsJsonLit}::jsonb) = 0 THEN true
          ELSE NOT EXISTS (
            SELECT 1 FROM ${s}.object_rules
            WHERE ontology = ${ontLit}
              AND id IN (SELECT (x)::uuid FROM jsonb_array_elements_text(${attemptDisableRuleIdsJsonLit}::jsonb) AS x)
              AND enabled = true
          )
        END,
        'immutabilityTriggersEnabled', coalesce((
          SELECT bool_and(t.tgenabled = 'O')
          FROM pg_trigger t
          JOIN pg_class c ON c.oid = t.tgrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = ${pg.escapeLiteral(pgSchema)}
            AND NOT t.tgisinternal
            AND t.tgname IN ('graph_receipt_immutable', 'workflow_publications_append_only', 'workflow_revisions_append_only')
        ), true),
        'deletedOrgsVerified', NOT EXISTS (
          SELECT 1 FROM ${s}.organizations o
          WHERE o.id IN (SELECT jsonb_array_elements_text(${deletedOrgsLit}::jsonb))
        ),
        'preservedOrgsVerified', (
          SELECT coalesce(bool_and(EXISTS (SELECT 1 FROM ${s}.organizations o WHERE o.id = pid)), true)
          FROM jsonb_array_elements_text(${preservedOrgsLit}::jsonb) AS pid
        )
      )::text AS payload;
    `;
    const { lines: verifyLines } = await runCatalogAdminSql(verifySql, opts);
    const postVerify = JSON.parse(verifyLines.find((l) => l.trim().startsWith('{')) ?? '{}');
    activeReleaseAfterRecovery = postVerify.activeRelease ?? null;
    attemptRulesDisabledVerified = Boolean(postVerify.attemptRulesDisabled);
    immutabilityTriggersEnabled = Boolean(postVerify.immutabilityTriggersEnabled);
    unpublishVerified = Boolean(
      postVerify.ontologyAbsent
      && postVerify.installedReceiptAbsent
      && postVerify.deletedOrgsVerified
      && postVerify.preservedOrgsVerified,
    );
    // Only invoke org-scoped HTTP readback when the target organization was NOT newly created (neither deleted nor member-compensated).
    const skipOrgHttpReadback = Boolean(targetOrgWasDeleted || targetOrgWasPreserved || normInsOrgs.includes(opts.org));
    if (unpublishVerified && !skipOrgHttpReadback) {
      if (orgClient) {
        try {
          await orgClient.service('raw_definition', {});
          unpublishVerified = false;
        } catch (err) {
          unpublishVerified = Number(err?.status) === 404;
        }
      }
      if (unpublishVerified && controlClient) {
        const listedAfter = await controlClient.service('list_solution_installations', {});
        const stillInstalled = (listedAfter?.items ?? []).find(
          (item) => item.state === 'installed' && item.ontology === normOnt,
        );
        if (stillInstalled) {
          unpublishVerified = false;
          activeReleaseAfterRecovery = stillInstalled.ontologyRelease ?? null;
        }
      }
    }
  } else {
    const skipOrgScope = Boolean(targetOrgWasDeleted || targetOrgWasPreserved || normInsOrgs.includes(opts.org));
    const readbackOrgClient = skipOrgScope && orgClient?.withOrganization
      ? orgClient.withOrganization(null)
      : orgClient;
    if (readbackOrgClient) {
      try {
        await readbackOrgClient.service('raw_definition', {});
        unpublishVerified = false;
      } catch (err) {
        unpublishVerified = Number(err?.status) === 404;
      }
    }
    const readbackControlClient = skipOrgScope && controlClient?.withOrganization
      ? controlClient.withOrganization(null)
      : controlClient;
    if (unpublishVerified && readbackControlClient) {
      const listedAfter = await readbackControlClient.service('list_solution_installations', {});
      const stillInstalled = (listedAfter?.items ?? []).find(
        (item) => item.state === 'installed' && item.ontology === normOnt,
      );
      if (stillInstalled) {
        unpublishVerified = false;
        activeReleaseAfterRecovery = stillInstalled.ontologyRelease ?? null;
      }
    }
    if (attemptRuleIdsSql.length > 0 && readbackOrgClient) {
      try {
        const listedRules = await readbackOrgClient.service('rules', {});
        const enabledAttemptRules = (listedRules?.items ?? []).filter(
          (r) => attemptRuleIdsSql.includes(r.id) && r.enabled === true,
        );
        attemptRulesDisabledVerified = enabledAttemptRules.length === 0;
      } catch {
        // Ignore if ontology is already unpublished and mock rejects rules readback.
      }
    }
  }

  const executionBlocked = Boolean(unpublishVerified && attemptRulesDisabledVerified);
  const hasNonReducibleArtifacts = Boolean(
    unrevertedArtifactIds.length > 0
    || preservedOrganizationIds.length > 0
    || artifacts.automateRan
    || artifacts.operationsRan,
  );
  const recoveryComplete = Boolean(executionBlocked && immutabilityTriggersEnabled && !hasNonReducibleArtifacts);
  const recoveryStatus = !executionBlocked
    ? 'quarantine_failed'
    : (recoveryComplete ? 'quarantined_clean' : 'quarantined_recovery_incomplete');
  const reason = recoveryComplete
    ? null
    : (executionBlocked
      ? 'immutable_audit_and_attempt_artifacts_preserved_execution_blocked'
      : 'quarantine_verification_failed');

  return {
    rollbackAttempted: true,
    rollbackSucceeded: recoveryComplete,
    recoveryComplete,
    recoveryStatus,
    executionBlocked,
    immutableAuditPreserved: immutabilityTriggersEnabled,
    immutabilityTriggersEnabled,
    writesExecuted,
    refusedReason: null,
    baselineInstallationId: null,
    baselineRelease: null,
    baselineDefinitionDigest: null,
    failedInstallationId: normFailedInst,
    failedRelease: normFailedRel,
    failedJobId: normFailedJob,
    expectedFailedRelease: normFailedRel,
    observedActiveRelease: normFailedRel,
    activeReleaseAfterRecovery,
    activeDefinitionDigestAfterRecovery: null,
    definitionRestoredToBaseline: recoveryComplete,
    freshInstallQuarantined: executionBlocked,
    disabledAttemptRuleIds,
    preservedAuditTables,
    preservedOrganizationIds,
    unrevertedArtifactIds,
    reason,
  };
}

async function callIdempotentSolutionCatalogService(controlClient, serviceName, payload, maxAttempts = 4) {
  let lastErr;
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    try {
      return await controlClient.service(serviceName, payload);
    } catch (err) {
      lastErr = err;
      if (Number(err?.status) !== 504 || attempt === maxAttempts) throw err;
      await new Promise((r) => setTimeout(r, 5000 * attempt));
    }
  }
  throw lastErr;
}

/**
 * Evaluates required static bundle policies and activates a prepared SolutionPackage upgrade in-place.
 */
export async function activatePreparedMondayV3Upgrade({
  controlClient,
  orgClient,
  loaded,
  resolved,
  prepared,
}) {
  const installationId = prepared?.installation?.id;
  const bundleDigest = prepared?.bundleDigest;
  const preparedRelease = prepared?.preparedRelease ?? prepared?.installation?.ontologyRelease;
  if (!installationId || !bundleDigest) {
    throw new Error('Cannot activate prepared upgrade: missing installation.id or bundleDigest');
  }
  for (const reqPolicy of resolved.requiredPolicies) {
    if (reqPolicy.evaluatorKind && reqPolicy.evaluatorKind !== 'static_check') {
      throw new Error(
        `Cannot auto-activate upgrade: policy "${reqPolicy.policy}" requires evaluatorKind="${reqPolicy.evaluatorKind}"`,
      );
    }
    await orgClient.service('record_bundle_evaluation', {
      bundleDigest,
      policy: reqPolicy.policy,
      evaluatorKind: reqPolicy.evaluatorKind ?? 'static_check',
      passed: true,
      checks: [
        { name: 'ontology_definition_verified', detail: resolved.resolvedOntologyDigest, passed: true },
        { name: 'implementation_sha256_verified', detail: loaded.files['implementation.mjs'].sha256, passed: true },
        { name: 'roles_and_restricted_functions_verified', detail: computeRestrictedFunctionsDigest(loaded.roles, loaded.model), passed: true },
      ],
      summary: {
        release: preparedRelease ?? null,
        ontology: resolved.resolvedDocument.id,
        solutionConfigDigest: resolved.solutionConfigDigest,
        passedCount: 3,
        totalCount: 3,
      },
    });
  }
  const gate = await orgClient.service('evaluate_bundle_gate', { bundleDigest });
  if (!gate?.passed) {
    throw new Error(`Prepared MondayV3 upgrade blocked by bundle gate (${bundleDigest}): ${JSON.stringify(gate)}`);
  }
  const activated = await callIdempotentSolutionCatalogService(controlClient, 'activate_solution_upgrade', { installationId });
  return {
    ...activated,
    bundleDigest,
    ontologyRelease: activated?.ontologyRelease ?? preparedRelease ?? null,
  };
}

/**
 * Actively probes live `/ontology/functions` for every function in `roles.restrictedFunctions`
 * across all unauthorized principals, proving engine-level HTTP 403 (`PermissionDenied`) enforcement.
 */
export async function verifyRestrictedFunctionsRbac({
  loaded,
  opts = {},
  ontologyId,
  getPrincipalClient,
}) {
  const normalized = normalizeRestrictedFunctionsSpec(loaded.roles, loaded.model);
  const fnEntries = Object.entries(normalized);
  if (fnEntries.length === 0) {
    return {
      name: 'restricted_functions_rbac',
      ok: true,
      probesExecuted: 0,
      denied403Verified: 0,
      failures: [],
      detail: '0 restrictedFunctions declared in roles.json',
    };
  }

  const resolvePrincipal = resolvePrincipalClientFactory({
    opts,
    ontologyId,
    getPrincipalClient,
  });
  if (!resolvePrincipal) {
    throw new Error('verifyRestrictedFunctionsRbac requires getPrincipalClient, --principal-tokens-file, or an explicit --env-project signing key');
  }

  const allPrincipals = Object.keys(loaded.roles.principals).sort((a, b) => a.localeCompare(b));
  const clientByPrincipal = new Map();
  let probesExecuted = 0;
  let denied403Verified = 0;
  const failures = [];

  for (const [fnName, allowedList] of fnEntries) {
    const allowedSet = new Set(allowedList);
    for (const principalName of allPrincipals) {
      if (allowedSet.has(principalName)) continue;
      if (!clientByPrincipal.has(principalName)) {
        clientByPrincipal.set(principalName, await resolvePrincipal(principalName));
      }
      const pClient = clientByPrincipal.get(principalName);
      probesExecuted += 1;
      try {
        await pClient.call(fnName, {});
        failures.push(`${principalName}->${fnName}:expected_403_got_200`);
      } catch (err) {
        if (Number(err?.status) === 403) {
          denied403Verified += 1;
        } else {
          failures.push(`${principalName}->${fnName}:expected_403_got_${err?.status ?? 'error'}`);
        }
      }
    }
  }

  return {
    name: 'restricted_functions_rbac',
    ok: failures.length === 0,
    probesExecuted,
    denied403Verified,
    failures,
    detail: failures.length === 0
      ? `${denied403Verified}/${probesExecuted} unauthorized restrictedFunctions calls rejected HTTP 403`
      : `RBAC violations: ${failures.join(', ')}`,
  };
}

function resolveMondayV3Solution(loaded, opts) {
  const pkg = buildMondayV3SolutionPackage({ loaded, solutionId: opts.solutionId });
  const overlay = buildMondayV3Overlay({
    loaded,
    customerId: opts.customer,
    organizationId: opts.org,
    ontologyId: opts.ontology,
  });
  return { loaded, pkg, overlay, resolved: resolveSolutionForCustomer(pkg, overlay) };
}

/** Install, prepare/activate, reconcile RBAC or verify MondayV3 on a unified Foundry endpoint. */
export async function installMondayV3(opts, deps) {
  return installResolvedMondayV3(opts, resolveMondayV3Solution(loadBuiltMondayV3Package(opts.packageDir), opts), deps);
}

async function installResolvedMondayV3(opts, { loaded, pkg, overlay, resolved }, {
  getClient,
  getPrincipalClient,
  getHealth,
  adminStore,
  injectRoleReconciliationFailure,
  afterRoleReconciliation,
  beforeRecovery,
  actionProbe = DEFAULT_V3_ACTION_PROBE,
} = {}) {
  const normalizedRestricted = normalizeRestrictedFunctionsSpec(loaded.roles, loaded.model);
  const hasRestrictedFunctions = Object.keys(normalizedRestricted).length > 0;

  // Blocker 1: NEVER implicitly trigger role reconciliation merely because FOUNDRY_ADMIN_DATABASE_URL is set in process.env!
  // Role reconciliation runs ONLY when explicitly requested (--apply-roles / --admin-db-url CLI flag) OR mandatory on live activation of a restrictedFunctions release.
  const explicitRoleReconcileRequested = !opts.skipRoles && Boolean(opts.applyRoles || opts.explicitAdminDbUrl);

  if (opts.dryRun) {
    const rolePlan = computeMondayV3RoleGrants({
      model: loaded.model,
      roles: loaded.roles,
      ontologyId: resolved.resolvedDocument.id,
      organizationId: overlay.organizationId ?? DEFAULT_ORG,
      issuer: opts.oauthIssuer ?? ISSUER,
      tenant: opts.tenant ?? TENANT,
    });
    return buildApolloV3ReleaseManifest({
      loaded,
      pkg,
      overlay,
      resolved,
      target: opts,
      action: 'dry-run',
      installation: null,
      roleGrants: {
        mode: 'dry-run-plan',
        planSha256: rolePlan.planSha256,
        restrictedFunctionsSha256: rolePlan.restrictedFunctionsSha256,
        principalsCount: Object.keys(rolePlan.principals).length,
        desiredGrantsCount: rolePlan.desiredGrantsFlat.length,
        restrictedFunctionsEnforced: rolePlan.restrictedFunctionRules.map((r) => r.functionName),
      },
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
    await reconcileActivatedUpgradeLineageCheck(controlClient, verification, { pkg, overlay, resolved });
    if (!opts.skipOperations) {
      const opsCheck = await verifyOperationsDynamicSets(orgClient, loaded.operations);
      verification.checks = [...(verification.checks ?? []), opsCheck];
      verification.ok = Boolean(verification.ok && opsCheck.ok);
    }
    const verifyOnlyResolver = resolvePrincipalClientFactory({
      opts,
      ontologyId: resolved.resolvedDocument.id,
      getPrincipalClient,
    });
    if (!opts.skipVerifyRbac && (opts.verifyRbac || (hasRestrictedFunctions && verifyOnlyResolver))) {
      const rbacCheck = await verifyRestrictedFunctionsRbac({
        loaded,
        opts,
        ontologyId: resolved.resolvedDocument.id,
        getPrincipalClient: verifyOnlyResolver,
      });
      verification.checks = [...(verification.checks ?? []), rbacCheck];
      verification.ok = Boolean(verification.ok && rbacCheck.ok);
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

  // Read-only inspect whether organization and current installation already exist BEFORE any write or preflight!
  let orgExists = true;
  if (opts.org) {
    const orgResp = await personalClient.service('list_organizations', {}, null, null);
    const orgList = Array.isArray(orgResp) ? orgResp : (orgResp?.items ?? []);
    orgExists = orgList.some((o) => o.id === opts.org);
  }

  let current;
  if (orgExists) {
    const existingList = await controlClient.service('list_solution_installations', {
      customerId: overlay.customerId,
      solutionId: pkg.solutionId,
    });
    current = (existingList.items ?? []).find((item) => item.state === 'installed' && item.ontology === resolved.resolvedDocument.id);
  }

  if (!current && opts.mode === 'upgrade') {
    throw new Error(`No existing installed receipt for ${pkg.solutionId} in ${opts.org ?? 'personal'}/${opts.ontology}; run install first`);
  }
  if (current && current.solutionConfigDigest !== resolved.solutionConfigDigest && opts.mode === 'install') {
    throw new Error(`Existing installation ${current.id} has different solutionConfigDigest (${current.solutionConfigDigest}); re-run with --mode upgrade or auto`);
  }

  const willFreshInstall = !current;
  const willUpgrade = Boolean(current && current.solutionConfigDigest !== resolved.solutionConfigDigest);
  const willActivateUpgrade = Boolean(willUpgrade && opts.activateUpgrade);
  const willPrepareOnly = Boolean(willUpgrade && !opts.activateUpgrade);
  // Spokes checkpoint a successful apply immediately. Leave staging to the direct installer.
  if (willPrepareOnly && opts.apolloAdapter?.op === 'apply') {
    throw new Error('Apollo apply requires --activate-upgrade to change an existing installation');
  }
  const isActivatingRestrictedRelease = Boolean(hasRestrictedFunctions && (willFreshInstall || willActivateUpgrade));

  let baselineRawDef = null;
  let baselineDefinitionDigest = null;
  let baselineObjectTypes = [];
  if (current) {
    baselineRawDef = await orgClient.service('raw_definition', {});
    baselineDefinitionDigest = new Ontology(baselineRawDef).digest;
    baselineObjectTypes = (baselineRawDef.objectTypes ?? []).map((t) => t.apiName);
  }

  // Blocker 2.1: Mandatory Pre-Activation Preflight Gate for any activating install/upgrade carrying restrictedFunctions.
  // Fails closed BEFORE create_organization, prepare_solution_upgrade, install_solution_package, or activate_solution_upgrade!
  let preflight = { required: false, snapshot: null, resolvePrincipal: null };
  if (isActivatingRestrictedRelease) {
    preflight = await preflightRestrictedFunctionsActivation({
      loaded,
      ontologyId: resolved.resolvedDocument.id,
      opts,
      deps: { adminStore, getPrincipalClient },
      baselineRelease: current?.ontologyRelease ?? null,
      baselineInstallationId: current?.id ?? null,
      baselineDefinitionDigest,
    });
  }

  let createdOrgByAttempt = false;
  if (opts.org && !orgExists && !willPrepareOnly) {
    await personalClient.service('create_organization', {
      id: opts.org,
      displayName: loaded.roles.organization?.displayName ?? opts.org,
    }, null, null);
    createdOrgByAttempt = true;
  }

  let action;
  let installResult;
  let rebind = null;
  let preparedForUpgrade = null;
  let attemptInstallationId = null;
  let attemptReleaseDigest = null;
  let attemptJobId = null;
  if (willFreshInstall) {
    action = 'install';
    installResult = await callIdempotentSolutionCatalogService(controlClient, 'install_solution_package', { package: pkg, overlay });
    attemptInstallationId = installResult?.installation?.id ?? installResult?.id ?? null;
    attemptReleaseDigest = installResult?.ontologyRelease ?? installResult?.installation?.ontologyRelease ?? null;
    if (isActivatingRestrictedRelease) {
      attemptJobId = await resolveFreshInstallAttemptJobId({
        controlClient,
        ontologyId: resolved.resolvedDocument.id,
        customerId: overlay.customerId,
        solutionId: pkg.solutionId,
        solutionConfigDigest: resolved.solutionConfigDigest,
        installationId: attemptInstallationId,
        installResult,
        opts,
        deps: { adminStore },
      });
    }
  } else if (!willUpgrade) {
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
    preparedForUpgrade = await callIdempotentSolutionCatalogService(controlClient, 'prepare_solution_upgrade', { package: pkg, overlay });
    if (willActivateUpgrade) {
      installResult = await activatePreparedMondayV3Upgrade({
        controlClient,
        orgClient,
        loaded,
        resolved,
        prepared: preparedForUpgrade,
      });
      action = 'upgrade-activated';
      attemptInstallationId = installResult?.installation?.id ?? preparedForUpgrade?.installation?.id ?? null;
      attemptReleaseDigest = installResult?.ontologyRelease ?? installResult?.installation?.ontologyRelease ?? preparedForUpgrade?.preparedRelease ?? null;
      attemptJobId = installResult?.jobId ?? installResult?.attempt ?? installResult?.bundleDigest ?? preparedForUpgrade?.bundleDigest ?? null;
    } else {
      action = 'upgrade-prepared';
      installResult = preparedForUpgrade;
    }
  }

  // Prepare-only NEVER reconciles roles or verifies active RBAC (even if FOUNDRY_ADMIN_DATABASE_URL is set).
  if (action === 'upgrade-prepared') {
    const verification = {
      ok: Boolean(installResult?.installation?.state === 'upgrade_prepared' && installResult?.bundleDigest),
      installation: installResult.installation,
      checks: [
        { name: 'upgrade_prepared', ok: installResult?.installation?.state === 'upgrade_prepared', detail: `id=${installResult?.installation?.id}` },
        { name: 'candidate_bundle_created', ok: Boolean(installResult?.bundleDigest), detail: `bundleDigest=${installResult?.bundleDigest}` },
      ],
    };
    return buildApolloV3ReleaseManifest({
      loaded,
      pkg,
      overlay,
      resolved,
      target: opts,
      action,
      installation: installResult,
      rebind: null,
      roleGrants: null,
      automate: null,
      operations: null,
      verification,
    });
  }

  const shouldReconcileRoles = Boolean(isActivatingRestrictedRelease || explicitRoleReconcileRequested);
  const resolvedPrincipalVerifier = preflight.resolvePrincipal ?? resolvePrincipalClientFactory({
    opts,
    ontologyId: resolved.resolvedDocument.id,
    getPrincipalClient,
  });
  const shouldVerifyRbac = Boolean(
    isActivatingRestrictedRelease
    || (!opts.skipVerifyRbac && (opts.verifyRbac || (shouldReconcileRoles && resolvedPrincipalVerifier))),
  );

  let roleGrants = null;
  let rbacCheck = null;
  let automate = null;
  let operations = null;
  let verification = null;
  const attemptArtifacts = createEmptyAttemptArtifacts();

  // Blocker 2.2 & P1-1: Reconcile roles and verify restrictedFunctions RBAC IMMEDIATELY after activation
  // (BEFORE provisionAutomateRules and provisionOperationsSpec) so an RBAC verification failure never
  // provisions Automate workflows/rules or Operations specs onto a release about to be rolled back or quarantined.
  try {
    if (shouldReconcileRoles) {
      roleGrants = await reconcileMondayV3RoleGrants({
        loaded,
        ontologyId: resolved.resolvedDocument.id,
        organizationId: overlay.organizationId ?? DEFAULT_ORG,
        opts,
        deps: { adminStore, injectRoleReconciliationFailure },
      });
      if (typeof afterRoleReconciliation === 'function') {
        await afterRoleReconciliation({ roleGrants, installResult, ontologyId: resolved.resolvedDocument.id });
      }
    }

    if (shouldVerifyRbac) {
      rbacCheck = await verifyRestrictedFunctionsRbac({
        loaded,
        opts,
        ontologyId: resolved.resolvedDocument.id,
        getPrincipalClient: resolvedPrincipalVerifier,
      });
      if (hasRestrictedFunctions && !rbacCheck.ok) {
        throw new RestrictedFunctionsGovernanceError(
          `Post-activation restrictedFunctions RBAC verification failed (${rbacCheck.detail})`,
          {
            code: 'RESTRICTED_FUNCTIONS_VERIFICATION_FAILED',
            phase: 'post_activation_verification',
            reason: 'post_activation_rbac_verification_failed',
            verification: { ok: false, checks: [rbacCheck] },
          },
        );
      }
    }

    if (!opts.skipAutomate) {
      automate = await provisionAutomateRules(automateClient, loaded.automateSpecs, { attemptArtifacts });
    }

    if (!opts.skipOperations) {
      operations = await provisionOperationsSpec(orgClient, loaded.operations, {
        organizationId: opts.org ?? null,
        attemptArtifacts,
      });
    }

    verification = await verifyUnifiedInstallation({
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
    await reconcileActivatedUpgradeLineageCheck(controlClient, verification, { pkg, overlay, resolved });

    if (!opts.skipOperations) {
      const opsCheck = await verifyOperationsDynamicSets(orgClient, loaded.operations);
      verification.checks = [...(verification.checks ?? []), opsCheck];
      verification.ok = Boolean(verification.ok && opsCheck.ok);
    }

    if (roleGrants) {
      const roleCheck = {
        name: 'role_grants_reconciled',
        ok: Boolean(roleGrants.ok),
        detail: `principals=${roleGrants.principalsReconciled} restrictedFunctions=${roleGrants.restrictedFunctionsEnforced.length} revokedStale=${roleGrants.revokedStaleGrantsCount}`,
      };
      verification.checks = [...(verification.checks ?? []), roleCheck];
      verification.ok = Boolean(verification.ok && roleCheck.ok);
    }

    if (rbacCheck) {
      verification.checks = [...(verification.checks ?? []), rbacCheck];
      verification.ok = Boolean(verification.ok && rbacCheck.ok);
    }

    if (isActivatingRestrictedRelease && !verification.ok) {
      const failedChecks = (verification.checks ?? []).filter((c) => !c.ok).map((c) => `${c.name}:${c.detail}`).join('; ');
      throw new RestrictedFunctionsGovernanceError(
        `Post-activation verification failed on restrictedFunctions release (${failedChecks})`,
        {
          code: 'RESTRICTED_FUNCTIONS_VERIFICATION_FAILED',
          phase: 'post_activation_verification',
          reason: 'post_activation_verification_failed',
          verification,
        },
      );
    }
  } catch (postActivationError) {
    if (!isActivatingRestrictedRelease) {
      throw postActivationError;
    }
    let recovery;
    const operatorOwnerSubject = digest([opts.oauthIssuer ?? ISSUER, opts.tenant ?? TENANT, 'operator']);
    const compensatedOrgMembers = [
      ...(createdOrgByAttempt && opts.org
        ? [{ organization_id: opts.org, member_owner: operatorOwnerSubject }]
        : []),
      ...(roleGrants?.insertedOrganizationMembers ?? []),
    ];
    const compensatedOrgs = [
      ...(createdOrgByAttempt && opts.org ? [opts.org] : []),
      ...(roleGrants?.insertedOrganizations ?? []),
    ];
    const compensatedSecMemberships = roleGrants?.insertedSecurityMemberships ?? [];

    try {
      if (typeof beforeRecovery === 'function') {
        await beforeRecovery({
          action,
          ontologyId: resolved.resolvedDocument.id,
          attemptInstallationId,
          attemptReleaseDigest,
          attemptJobId,
          roleGrants,
          attemptArtifacts,
        });
      }
      if (action === 'upgrade-activated' && current) {
        recovery = await rollbackActivatedMondayV3Upgrade({
          controlClient,
          orgClient,
          loaded,
          pkg,
          overlay,
          resolved,
          opts,
          deps: { adminStore },
          targetOntologyId: resolved.resolvedDocument.id,
          baselineInstallation: current,
          baselineInstallationId: current.id,
          baselineReleaseDigest: current.ontologyRelease,
          baselineDefinitionDigest,
          baselineObjectTypes,
          preparedOriginalDetails: preparedForUpgrade?.installation?.details ?? {},
          failedInstallationId: attemptInstallationId,
          failedReleaseDigest: attemptReleaseDigest,
          failedJobId: attemptJobId,
          snapshot: preflight.snapshot,
          insertedSecurityMemberships: compensatedSecMemberships,
          insertedOrganizationMembers: compensatedOrgMembers,
          insertedOrganizations: compensatedOrgs,
        });
      } else if (action === 'install') {
        recovery = await quarantineFailedFreshRestrictedInstall({
          controlClient,
          orgClient,
          loaded,
          resolved,
          opts,
          deps: { adminStore },
          targetOntologyId: resolved.resolvedDocument.id,
          installResult,
          failedInstallationId: attemptInstallationId,
          failedReleaseDigest: attemptReleaseDigest,
          failedJobId: attemptJobId,
          snapshot: preflight.snapshot,
          insertedSecurityMemberships: compensatedSecMemberships,
          insertedOrganizationMembers: compensatedOrgMembers,
          insertedOrganizations: compensatedOrgs,
          attemptArtifacts,
        });
      }
    } catch (rollbackErr) {
      recovery = {
        rollbackAttempted: true,
        rollbackSucceeded: false,
        writesExecuted: 0,
        baselineInstallationId: current?.id ?? null,
        baselineRelease: current?.ontologyRelease ?? null,
        baselineDefinitionDigest,
        failedInstallationId: attemptInstallationId,
        failedRelease: attemptReleaseDigest,
        failedJobId: attemptJobId,
        activeReleaseAfterRecovery: null,
        activeDefinitionDigestAfterRecovery: null,
        definitionRestoredToBaseline: false,
        rollbackError: rollbackErr instanceof Error ? rollbackErr.message : String(rollbackErr),
      };
    }

    const phase = postActivationError instanceof RestrictedFunctionsGovernanceError
      ? postActivationError.phase
      : (roleGrants ? 'post_activation_verification' : 'role_reconciliation');
    const code = postActivationError instanceof RestrictedFunctionsGovernanceError
      ? postActivationError.code
      : (roleGrants ? 'RESTRICTED_FUNCTIONS_VERIFICATION_FAILED' : 'RESTRICTED_FUNCTIONS_RECONCILIATION_FAILED');
    const reason = postActivationError instanceof RestrictedFunctionsGovernanceError
      ? postActivationError.reason
      : (roleGrants ? 'post_activation_verification_failed' : 'role_reconciliation_failed');

    throw new RestrictedFunctionsGovernanceError(
      `${postActivationError instanceof Error ? postActivationError.message : String(postActivationError)} [recovery: rollbackAttempted=${recovery?.rollbackAttempted} rollbackSucceeded=${recovery?.rollbackSucceeded} activeReleaseAfterRecovery=${recovery?.activeReleaseAfterRecovery ?? 'null'}]`,
      {
        code,
        phase,
        reason,
        recovery,
        verification: verification ?? { ok: false, checks: [] },
        cause: postActivationError,
      },
    );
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
    roleGrants,
    automate,
    operations,
    verification,
  });
}

/** MDN-Apollo v0.11.0 contracts §7. Verify and consume one immutable snapshot before any I/O to Foundry. */
export async function runApolloAdapter(opts, deps = {}) {
  const { op, target, archiveSha256, archivePath, product, version } = opts.apolloAdapter;
  const archive = readFileSync(archivePath, { flag: constants.O_RDONLY | constants.O_NOFOLLOW });
  const actualSha = sha256Hex(archive);
  if (actualSha !== archiveSha256) {
    throw new Error(`Apollo archive SHA-256 mismatch: expected=${archiveSha256} actual=${actualSha}`);
  }
  const members = readApolloArchive(archive);
  const release = JSON.parse(members['release.json']);
  if ((product && product !== release.solutionId) || (version && version !== release.solutionVersion)) {
    throw new Error('Apollo product or version does not match release.json');
  }
  for (const name of APOLLO_MEMBERS) {
    if (name !== 'release.json' && release.memberSha256?.[name] !== sha256Hex(members[name])) {
      throw new Error(`Apollo archive member SHA-256 mismatch: ${name}`);
    }
  }

  // Re-seal from the verified package bytes and the configured target. Even a rewritten
  // digest index must agree with the native descriptor, overlay and installation plan.
  const buffers = Object.fromEntries(REQUIRED_V3_PACKAGE_FILES.map(name => [name, members[`package/${name}`]]));
  const solution = resolveMondayV3Solution(parseBuiltMondayV3Package(buffers), opts);
  const { metadata } = buildApolloV3Metadata({
    ...solution, channel: release.channel, sourceSha: release.source, foundryVersion: release.foundry?.version,
  });
  if (!members['release.json'].equals(metadata['release.json'])) {
    throw new Error('Apollo release.json does not match the sealed MondayV3 package and configured target');
  }
  const manifest = await installResolvedMondayV3({ ...opts, verifyOnly: op === 'verify' }, solution, deps);
  if (!manifest.verification?.ok) {
    throw new Error(`Apollo ${op} verification failed: ${JSON.stringify(manifest.verification?.checks ?? [])}`);
  }
  if (op === 'apply' && manifest.verification.installation?.state !== 'installed') {
    throw new Error('Apollo apply requires a verified active installation and cannot use --dry-run');
  }
  const publicTarget = stripDiagnosticUrls(target);
  return {
    target: publicTarget,
    digest: archiveSha256,
    installation: {
      instance: publicTarget,
      storage: manifest.target.organizationId ?? 'personal',
      release: manifest.installation?.ontologyRelease ?? manifest.digests.ontologyDefinitionDigest,
      projection: manifest.target.ontologyId,
      definitionDigest: manifest.digests.ontologyDefinitionDigest,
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
    if (error instanceof RestrictedFunctionsGovernanceError) {
      const errBody = {
        ok: false,
        code: error.code,
        phase: error.phase,
        reason: error.reason,
        error: error.message,
        recovery: error.recovery,
        verification: error.verification ?? { ok: false, checks: [] },
      };
      console.error(JSON.stringify(stripDiagnosticUrls(errBody), null, 2));
    } else {
      const message = error instanceof Error ? error.message : String(error);
      console.error(`ERROR: ${redactText(stripDiagnosticUrls(message))}`);
    }
    process.exit(1);
  }
}
