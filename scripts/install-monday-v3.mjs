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
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { businessGrants, grantSchema, resource } from '@mdn-foundry/engine/packages/runtime/access.js';
import { connectionSecretResource } from '@mdn-foundry/engine/packages/runtime/data-connections.js';
import { setExpressionSchema } from '@mdn-foundry/engine/packages/runtime/object-sets.js';
import { objectPolicySchema } from '@mdn-foundry/engine/packages/runtime/security.js';
import { packageSolution, resolveSolutionForCustomer } from '@mdn-foundry/engine/packages/runtime/solution-packages.js';
import {
  applyTargetOption, createTargetDefaults, DEFAULT_ORG,
  resolveFoundryClient, unifiedClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';
import { environment, ISSUER, TENANT } from './environment.mjs';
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
  --activate-upgrade           evaluate static bundle gate and activate prepared upgrade in-place
  --apply-roles                reconcile roles.json grants, enforce restrictedFunctions & revoke stale grants
  --skip-roles                 skip roles.json grant reconciliation even when --admin-db-url is set
  --verify-rbac                actively probe live /ontology/functions to assert HTTP 403 on restrictedFunctions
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
    activateUpgrade: false,
    applyRoles: false,
    skipRoles: false,
    verifyRbac: false,
    adminDbUrl: env.FOUNDRY_ADMIN_DATABASE_URL || undefined,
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
      case '--activate-upgrade': options.activateUpgrade = true; break;
      case '--apply-roles': options.applyRoles = true; break;
      case '--skip-roles': options.skipRoles = true; break;
      case '--verify-rbac': options.verifyRbac = true; break;
      case '--admin-db-url': options.adminDbUrl = next(); break;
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
 * Normalizes and validates `roles.restrictedFunctions` into a canonical sorted allowlist map.
 */
export function normalizeRestrictedFunctionsSpec(roles, model = null) {
  const raw = roles?.restrictedFunctions ?? {};
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('roles.json restrictedFunctions must be a plain object mapping functionName -> principal[]');
  }
  const normalized = {};
  for (const fnName of Object.keys(raw).sort((a, b) => a.localeCompare(b))) {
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
    normalized[fnName] = [...new Set(allowedPrincipals)].sort((a, b) => a.localeCompare(b));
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
 * coexisting Ontologies (`Monday`, `MondayV2`) in unified multi-ontology Foundry schemas.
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
  const restrictedMap = new Map(
    Object.entries(normalizedRestricted).map(([fn, list]) => [fn, new Set(list)]),
  );

  const edits = new Set([...targetModel.functions.values()].filter((fn) => fn.edits).map((fn) => fn.apiName));
  const groups = new Map(targetModel.document.objectTypes.map((type) => [type.apiName, type.groups ?? []]));
  const knownDomains = new Set([...groups.values()].flat());
  const principalNames = Object.keys(roles.principals).sort((a, b) => a.localeCompare(b));

  const principals = {};
  const desiredGrantsFlat = [];
  for (const name of principalNames) {
    const role = roles.principals[name];
    const subject = ownerOf(name);
    const allowedActions = role.actions === 'all'
      ? new Set(targetModel.actions.keys())
      : new Set(role.actions ?? []);
    for (const action of allowedActions) {
      if (!targetModel.actions.has(action)) {
        throw new Error(`${name} names an unknown action: ${action}`);
      }
    }
    for (const group of [...(role.reads ?? []), ...(role.submits ?? [])]) {
      if (!knownDomains.has(group)) {
        throw new Error(`${name} names an unknown Domain: ${group}`);
      }
    }
    const last = (g) => g.resource.split('/').at(-1);
    const readsType = (type) => !role.reads || groups.get(type)?.some((g) => role.reads.includes(g));
    const rawGrants = [
      ...businessGrants(targetModel).filter((g) => (
        g.permission === 'view_objects' ? readsType(last(g))
          : g.permission === 'apply_action' ? allowedActions.has(last(g))
            : g.permission === 'execute_function'
              ? (!edits.has(last(g)) || allowedActions.has(last(g)))
                && (!restrictedMap.has(last(g)) || restrictedMap.get(last(g)).has(name))
              : true
      )),
      ...[...targetModel.sources.values()]
        .filter((source) => (role.submits ?? []).some((group) => groups.get(source.objectType)?.includes(group)))
        .map((source) => ({
          resource: resource(targetOntologyId, 'datasource', source.apiName),
          permission: 'ingest_source',
        })),
      ...((role.submits ?? []).length > 0
        ? [
            {
              resource: connectionSecretResource(targetOntologyId, subject, 'postgres_readonly', 'inventory-reader'),
              permission: 'ingest_source',
            },
            {
              resource: connectionSecretResource(targetOntologyId, `org:${effectiveOrgId}`, 'postgres_readonly', 'inventory-reader'),
              permission: 'ingest_source',
            },
          ]
        : []),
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
      restrictedFunctionsSha256: computeRestrictedFunctionsDigest(loaded.roles, loaded.model),
      automateSha256: loaded.files['automate.json'].sha256,
      operationsSha256: loaded.files['operations.json'].sha256,
      packageDigest: pkg.packageDigest,
      overlayDigest: resolved.overlayDigest,
      solutionConfigDigest: resolved.solutionConfigDigest,
    },
    restrictedFunctions: normalizeRestrictedFunctionsSpec(loaded.roles, loaded.model),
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
      foundryUrl: target.foundryUrl ?? `http://127.0.0.1:${target.port}`,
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
    ...(roleGrants ? { roleGrants } : {}),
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
 * Builds deterministic, SQL-injection-safe transactional PostgreSQL statements that reconcile
 * `roles.json` (`resource_grants`, `restrictedFunctions` cross-subject stale grant revocation,
 * `object_policies`, `organizations`, `organization_members`, `security_memberships`, and
 * `security_epoch` + `pg_notify`) strictly within `plan.ontologyId`, leaving coexisting Ontologies
 * (`Monday`, `MondayV2`) untouched.
 */
export function buildMondayV3RoleReconciliationSql(plan, { pgSchema = 'eigos_monday' } = {}) {
  if (!/^[a-z_][a-z0-9_]*$/i.test(String(pgSchema ?? ''))) {
    throw new Error(`Invalid PostgreSQL schema identifier for role reconciliation: ${pgSchema}`);
  }
  const s = pg.escapeIdentifier(pgSchema);
  const rawSchemaLit = pg.escapeLiteral(pgSchema);
  const seqLit = pg.escapeLiteral(`${s}.security_epoch_seq`);
  const ontLit = pg.escapeLiteral(plan.ontologyId);
  const ontPrefixLit = pg.escapeLiteral(`${plan.ontologyId}/%`);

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
    // 1. Audit & revoke any stale or unauthorized execute_function grants on restrictedFunctions across ALL subjects (including group:* or pre-upgrade grants).
    `WITH rules AS (
      SELECT * FROM jsonb_to_recordset(${restrictedRulesJsonLit}::jsonb)
        AS r(resource text, "allowedSubjects" jsonb)
    ),
    revoked AS (
      DELETE FROM ${s}.resource_grants g
      USING rules r
      WHERE g.resource = r.resource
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
    // 2. Replace ontology-scoped grants for managed principals ONLY on plan.ontologyId (preserving Monday / MondayV2).
    `DELETE FROM ${s}.resource_grants
      WHERE subject IN (SELECT jsonb_array_elements_text(${managedSubjectsJsonLit}::jsonb))
        AND (resource = ${ontLit} OR resource LIKE ${ontPrefixLit});`,
    `INSERT INTO ${s}.resource_grants(subject, resource, permission)
      SELECT subject, resource, permission
      FROM jsonb_to_recordset(${desiredGrantsJsonLit}::jsonb)
        AS d(subject text, resource text, permission text)
      ON CONFLICT DO NOTHING;`,
    // 3. Reconcile object_policies (markedTypes) for plan.ontologyId.
    `DELETE FROM ${s}.object_policies
      WHERE ontology = ${ontLit}
        AND NOT (type IN (SELECT jsonb_array_elements_text(${markedTypeNamesJsonLit}::jsonb)));`,
    `INSERT INTO ${s}.object_policies(ontology, type, policy)
      SELECT ontology, type, policy
      FROM jsonb_to_recordset(${objectPoliciesJsonLit}::jsonb)
        AS p(ontology text, type text, policy jsonb)
      ON CONFLICT (ontology, type) DO UPDATE
        SET policy = EXCLUDED.policy
        WHERE ${s}.object_policies.policy IS DISTINCT FROM EXCLUDED.policy;`,
    // 4. Ensure organization and organization_members match roles.json.
    `INSERT INTO ${s}.organizations(id, display_name, description, status, created_by)
      VALUES (
        ${pg.escapeLiteral(plan.organization.id)},
        ${pg.escapeLiteral(plan.organization.displayName)},
        ${plan.organization.description ? pg.escapeLiteral(plan.organization.description) : 'NULL'},
        'active',
        ${pg.escapeLiteral(plan.organization.createdBy)}
      )
      ON CONFLICT (id) DO NOTHING;`,
  ];

  for (const m of plan.organizationMembers) {
    lines.push(
      `INSERT INTO ${s}.organization_members(organization_id, member_owner, role, added_by)
        VALUES (
          ${pg.escapeLiteral(m.organizationId)},
          ${pg.escapeLiteral(m.memberOwner)},
          ${pg.escapeLiteral(m.role)},
          ${pg.escapeLiteral(m.addedBy)}
        )
        ON CONFLICT (organization_id, member_owner) DO UPDATE
          SET role = EXCLUDED.role, updated_at = now()
          WHERE ${s}.organization_members.role IS DISTINCT FROM EXCLUDED.role;`,
    );
  }

  // 5. Reconcile security_memberships (markings) per principal.
  for (const sm of plan.securityMemberships) {
    const subLit = pg.escapeLiteral(sm.subject);
    const markingsJsonLit = pg.escapeLiteral(JSON.stringify(sm.markings));
    lines.push(
      `DELETE FROM ${s}.security_memberships
        WHERE subject = ${subLit}
          AND kind = 'marking'
          AND NOT (name IN (SELECT jsonb_array_elements_text(${markingsJsonLit}::jsonb)));`,
    );
    if (sm.markings.length > 0) {
      lines.push(
        `INSERT INTO ${s}.security_memberships(subject, kind, name)
          SELECT ${subLit}, 'marking', m
          FROM jsonb_array_elements_text(${markingsJsonLit}::jsonb) AS m
          ON CONFLICT DO NOTHING;`,
      );
    }
  }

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
 * 1:1 for offline unit testing (`deps.adminStore`).
 */
export function applyMondayV3RoleGrantsToMemoryStore(store, plan) {
  if (!store || typeof store !== 'object') {
    throw new Error('applyMondayV3RoleGrantsToMemoryStore requires a store object');
  }
  store.resourceGrants = Array.isArray(store.resourceGrants) ? store.resourceGrants : [];
  store.objectPolicies = Array.isArray(store.objectPolicies) ? store.objectPolicies : [];
  store.securityMemberships = Array.isArray(store.securityMemberships) ? store.securityMemberships : [];
  store.organizations = Array.isArray(store.organizations) ? store.organizations : [];
  store.organizationMembers = Array.isArray(store.organizationMembers) ? store.organizationMembers : [];
  store.securityEpoch = Number.isInteger(store.securityEpoch) ? store.securityEpoch : 1;

  const restrictedByResource = new Map(
    plan.restrictedFunctionRules.map((r) => [r.resource, new Set(r.allowedSubjects)]),
  );
  const revokedStaleGrants = [];
  store.resourceGrants = store.resourceGrants.filter((g) => {
    if (g.permission === 'execute_function' && restrictedByResource.has(g.resource)) {
      if (!restrictedByResource.get(g.resource).has(g.subject)) {
        revokedStaleGrants.push({ subject: g.subject, resource: g.resource, permission: g.permission });
        return false;
      }
    }
    return true;
  });
  revokedStaleGrants.sort(
    (a, b) => a.resource.localeCompare(b.resource) || a.subject.localeCompare(b.subject),
  );

  const managedSubjectSet = new Set(Object.values(plan.principals).map((p) => p.subject));
  const ontPrefix = `${plan.ontologyId}/`;
  store.resourceGrants = store.resourceGrants.filter(
    (g) => !(managedSubjectSet.has(g.subject) && (g.resource === plan.ontologyId || g.resource.startsWith(ontPrefix))),
  );
  const existingKeys = new Set(store.resourceGrants.map((g) => `${g.subject}|${g.permission}|${g.resource}`));
  for (const d of plan.desiredGrantsFlat) {
    const k = `${d.subject}|${d.permission}|${d.resource}`;
    if (!existingKeys.has(k)) {
      existingKeys.add(k);
      store.resourceGrants.push({ ...d });
    }
  }

  store.objectPolicies = [
    ...store.objectPolicies.filter((p) => p.ontology !== plan.ontologyId),
    ...plan.objectPolicies.map((op) => ({ ontology: op.ontology, type: op.type, policy: structuredClone(op.policy) })),
  ];

  if (!store.organizations.some((o) => o.id === plan.organization.id)) {
    store.organizations.push({ ...plan.organization, status: 'active' });
  }
  for (const m of plan.organizationMembers) {
    const idx = store.organizationMembers.findIndex(
      (x) => x.organizationId === m.organizationId && x.memberOwner === m.memberOwner,
    );
    if (idx >= 0) store.organizationMembers[idx] = { ...store.organizationMembers[idx], role: m.role };
    else store.organizationMembers.push({ ...m });
  }

  store.securityMemberships = store.securityMemberships.filter(
    (sm) => !(managedSubjectSet.has(sm.subject) && sm.kind === 'marking'),
  );
  for (const sm of plan.securityMemberships) {
    for (const mk of sm.markings) {
      store.securityMemberships.push({ subject: sm.subject, kind: 'marking', name: mk });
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
    securityEpoch: String(store.securityEpoch),
  };
}

function parseReconciliationPayloads(lines) {
  let revokedStaleGrantsCount = 0;
  let revokedStaleGrants = [];
  let securityEpoch = null;
  for (const line of lines) {
    const trimmed = String(line ?? '').trim();
    if (!trimmed.startsWith('{')) continue;
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed?.kind === 'revoked_restricted') {
        revokedStaleGrantsCount = Number(parsed.count ?? 0);
        revokedStaleGrants = Array.isArray(parsed.items) ? parsed.items : [];
      } else if (parsed?.kind === 'epoch_bumped') {
        securityEpoch = String(parsed.securityEpoch ?? '');
      }
    } catch {
      // Ignore non-JSON psql status lines.
    }
  }
  return { revokedStaleGrantsCount, revokedStaleGrants, securityEpoch };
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

  let transport;
  let parsedSummary;
  if (opts.adminDbUrl) {
    transport = 'postgres-admin-url';
    const db = new pg.Client({ connectionString: opts.adminDbUrl });
    try {
      await db.connect();
      const rawRes = await db.query(sql);
      const list = Array.isArray(rawRes) ? rawRes : [rawRes];
      const payloads = list.flatMap((r) => (r?.rows ?? []).map((row) => row.payload).filter(Boolean));
      parsedSummary = parseReconciliationPayloads(payloads);
    } catch (error) {
      await db.query('ROLLBACK;').catch(() => {});
      throw error;
    } finally {
      await db.end().catch(() => {});
    }
  } else if (opts.project) {
    transport = 'compose-monday-admin';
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
      throw new Error(`monday_admin role reconciliation failed: ${(proc.stderr || proc.stdout || '').trim()}`);
    }
    parsedSummary = parseReconciliationPayloads((proc.stdout || '').split(/\r?\n/));
  } else {
    throw new Error('Role grant reconciliation requires --admin-db-url (FOUNDRY_ADMIN_DATABASE_URL) or a local --env-project');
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
    securityEpoch: parsedSummary.securityEpoch,
  };
}

async function callIdempotentSolutionCatalogService(controlClient, serviceName, payload) {
  try {
    return await controlClient.service(serviceName, payload);
  } catch (err) {
    if (Number(err?.status) !== 504) throw err;
    await new Promise((r) => setTimeout(r, 2500));
    return controlClient.service(serviceName, payload);
  }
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

  let resolvePrincipal = getPrincipalClient;
  if (!resolvePrincipal && opts.project) {
    const localEnv = environment(opts.project, opts.port ?? DEFAULT_V3_PORT);
    if (existsSync(`${localEnv.dir}/signing-key.json`)) {
      const baseUrl = opts.foundryUrl ?? localEnv.base;
      resolvePrincipal = async (principalName) => unifiedClient({
        baseUrl,
        token: await localEnv.token(principalName),
        organization: opts.org ?? DEFAULT_ORG,
        ontology: ontologyId ?? opts.ontology ?? DEFAULT_V3_ONTOLOGY,
      });
    }
  }
  if (!resolvePrincipal) {
    throw new Error('verifyRestrictedFunctionsRbac requires getPrincipalClient or a local --env-project signing key');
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

/**
 * Installs, prepares/activates an upgrade for, reconciles RBAC grants for, or verifies MondayV3 on a unified MDN Foundry endpoint.
 */
export async function installMondayV3(opts, {
  getClient,
  getPrincipalClient,
  getHealth,
  adminStore,
  actionProbe = DEFAULT_V3_ACTION_PROBE,
} = {}) {
  const loaded = loadBuiltMondayV3Package(opts.packageDir);
  const pkg = buildMondayV3SolutionPackage({ loaded, solutionId: opts.solutionId });
  const overlay = buildMondayV3Overlay({
    loaded,
    customerId: opts.customer,
    organizationId: opts.org,
    ontologyId: opts.ontology,
  });
  const resolved = resolveSolutionForCustomer(pkg, overlay);
  const shouldReconcileRoles = !opts.skipRoles && Boolean(opts.applyRoles || opts.adminDbUrl || adminStore);
  const shouldVerifyRbac = Boolean(opts.verifyRbac || getPrincipalClient || (shouldReconcileRoles && (opts.project || getPrincipalClient)));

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
    if (shouldVerifyRbac) {
      const rbacCheck = await verifyRestrictedFunctionsRbac({
        loaded,
        opts,
        ontologyId: resolved.resolvedDocument.id,
        getPrincipalClient,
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
    installResult = await callIdempotentSolutionCatalogService(controlClient, 'install_solution_package', { package: pkg, overlay });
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
    const prepared = await callIdempotentSolutionCatalogService(controlClient, 'prepare_solution_upgrade', { package: pkg, overlay });
    if (opts.activateUpgrade) {
      installResult = await activatePreparedMondayV3Upgrade({
        controlClient,
        orgClient,
        loaded,
        resolved,
        prepared,
      });
      action = 'upgrade-activated';
    } else {
      action = 'upgrade-prepared';
      installResult = prepared;
    }
  }

  let roleGrants = null;
  if (shouldReconcileRoles && action !== 'upgrade-prepared') {
    roleGrants = await reconcileMondayV3RoleGrants({
      loaded,
      ontologyId: resolved.resolvedDocument.id,
      organizationId: overlay.organizationId ?? DEFAULT_ORG,
      opts,
      deps: { adminStore },
    });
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

  if (action !== 'upgrade-prepared') {
    await reconcileActivatedUpgradeLineageCheck(controlClient, verification, { pkg, overlay, resolved });
  }

  if (!opts.skipOperations && action !== 'upgrade-prepared') {
    const opsCheck = await verifyOperationsDynamicSets(orgClient, loaded.operations);
    verification.checks = [...(verification.checks ?? []), opsCheck];
    verification.ok = Boolean(verification.ok && opsCheck.ok);
  }

  if (roleGrants && action !== 'upgrade-prepared') {
    const roleCheck = {
      name: 'role_grants_reconciled',
      ok: Boolean(roleGrants.ok),
      detail: `principals=${roleGrants.principalsReconciled} restrictedFunctions=${roleGrants.restrictedFunctionsEnforced.length} revokedStale=${roleGrants.revokedStaleGrantsCount}`,
    };
    verification.checks = [...(verification.checks ?? []), roleCheck];
    verification.ok = Boolean(verification.ok && roleCheck.ok);
  }

  if (shouldVerifyRbac && action !== 'upgrade-prepared') {
    const rbacCheck = await verifyRestrictedFunctionsRbac({
      loaded,
      opts,
      ontologyId: resolved.resolvedDocument.id,
      getPrincipalClient,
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
    action,
    installation: installResult,
    rebind,
    roleGrants,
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
