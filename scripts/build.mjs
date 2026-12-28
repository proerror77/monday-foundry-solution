#!/usr/bin/env node
// Builds the installations the engine loads: the definition, its digest, and the exact handler bytes. V1 goes to
// `solution/`; V2, its own release, goes to `solution-v2/package/` with its policies. `--check` fails when either is stale.
import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../src/ontology.mjs';
import { AUTOMATE_RULES } from '../solution-v2/automate/rules.mjs';
import { document as v2 } from '../solution-v2/ontology/index.mjs';
import { V3_AUTOMATE_RULES } from '../solution-v3/automate/rules.mjs';
import { buildV3OperationsSpec } from '../solution-v3/integrations/operations-config.mjs';
import { EMBED_TEXT_LOCAL_DEFINITION } from '../solution-v3/ontology/functions.mjs';
import { V3_DOMAIN_RELATIONS, document as v3 } from '../solution-v3/ontology/index.mjs';
import { V3_MACHINERY_TRANSITIONS } from '../solution-v3/ontology/machinery.mjs';
import { V3_SOURCE_TYPES } from '../solution-v3/resources/sources.mjs';
import {
  canonicalJsonBoundary,
  sha256HexBoundary,
} from '../solution-v3/handlers/protected-window-boundary.mjs';
import {
  CANONICAL_P4_PROTOCOL_DIGEST,
  CANONICAL_P4_PROTOCOL_SPEC,
} from '../solution-v3/handlers/researcher-improvement-validator.mjs';
import { verifyVendor } from './verify-vendor.mjs';

const OUT = {
  v1: new URL('../solution/', import.meta.url),
  v2: new URL('../solution-v2/package/', import.meta.url),
  v3: new URL('../solution-v3/package/', import.meta.url),
};

export function artifacts(definition = document) {
  verifyVendor();
  const model = new Ontology(definition);
  const implementation = readFileSync(new URL('../src/implementation.mjs', import.meta.url));
  const json = value => JSON.stringify(value, null, 2) + '\n';
  return {
    'implementation.mjs': implementation,
    'monday.package.json': Buffer.from(json({ format: 'eigos-ontology-package-v1', ontology: model.document.id, version: model.document.version, digest: model.digest, document: model.document })),
    'manifest.json': Buffer.from(json({
      format: 'ontology-installation-v1', definition: 'monday.package.json', definitionDigest: model.digest,
      implementation: { file: 'implementation.mjs', sha256: createHash('sha256').update(implementation).digest('hex') },
    })),
  };
}

/** V2: the definition, its digest, the exact handler bytes, and who may see or feed which Domain. */
export function artifactsV2(definition = v2) {
  verifyVendor();
  const model = new Ontology(definition);
  const implementation = readFileSync(new URL('../solution-v2/implementation.mjs', import.meta.url));
  const json = value => JSON.stringify(value, null, 2) + '\n';
  return {
    'implementation.mjs': implementation,
    'mondayv2.package.json': Buffer.from(json({ format: 'eigos-ontology-package-v1', ontology: model.document.id, version: model.document.version, digest: model.digest, document: model.document })),
    'manifest.json': Buffer.from(json({
      format: 'ontology-installation-v1', definition: 'mondayv2.package.json', definitionDigest: model.digest,
      implementation: { file: 'implementation.mjs', sha256: createHash('sha256').update(implementation).digest('hex') },
    })),
    'roles.json': readFileSync(new URL('../solution-v2/policies/roles.json', import.meta.url)),
    'automate.json': Buffer.from(json(AUTOMATE_RULES)),
  };
}

/** Deterministically bundles modular `solution-v3/handlers/*.mjs` into one zero-import exact-bytes artifact. */
export function bundleV3Implementation() {
  const fileProtocol = JSON.parse(
    readFileSync(new URL('../research-pipeline/v3-rsi/p4-equal-budget-protocol.v1.json', import.meta.url), 'utf8'),
  );
  const fileCanon = canonicalJsonBoundary(fileProtocol);
  const validatorCanon = canonicalJsonBoundary(CANONICAL_P4_PROTOCOL_SPEC);
  const fileDigest = sha256HexBoundary(fileCanon);
  if (fileCanon !== validatorCanon || fileDigest !== CANONICAL_P4_PROTOCOL_DIGEST) {
    throw new Error(
      `P4 protocol drift detected between research-pipeline/v3-rsi/p4-equal-budget-protocol.v1.json (${fileDigest}) and researcher-improvement-validator.mjs (${CANONICAL_P4_PROTOCOL_DIGEST})`,
    );
  }
  const stripModuleBoilerplate = (src) => src
    .replace(/^import\s+[\s\S]*?;\s*$/gm, '')
    .replace(/^export\s+(const|function)\s+/gm, '$1 ')
    .trim();

  const factorAstSrc = stripModuleBoilerplate(readFileSync(new URL('../solution-v3/handlers/factor-ast-validator.mjs', import.meta.url), 'utf8'));
  const boundarySrc = stripModuleBoilerplate(readFileSync(new URL('../solution-v3/handlers/protected-window-boundary.mjs', import.meta.url), 'utf8'));
  const factorAssetsSrc = stripModuleBoilerplate(readFileSync(new URL('../solution-v3/handlers/factor-assets-validator.mjs', import.meta.url), 'utf8'));
  const researcherImprovSrc = stripModuleBoilerplate(readFileSync(new URL('../solution-v3/handlers/researcher-improvement-validator.mjs', import.meta.url), 'utf8'));
  const guardsSrc = stripModuleBoilerplate(readFileSync(new URL('../solution-v3/handlers/guards.mjs', import.meta.url), 'utf8'));
  const queriesSrc = stripModuleBoilerplate(readFileSync(new URL('../solution-v3/handlers/queries.mjs', import.meta.url), 'utf8'));
  const editsSrc = stripModuleBoilerplate(readFileSync(new URL('../solution-v3/handlers/edits.mjs', import.meta.url), 'utf8'));

  const guardsFixed = guardsSrc
    .replace(/\basync function tryRead\b/g, 'async function tryReadGuard')
    .replace(/\btryRead\(/g, 'tryReadGuard(')
    .replace(/\basync function queryAll\b/g, 'async function queryAllGuard')
    .replace(/\bqueryAll\(/g, 'queryAllGuard(');
  const queriesFixed = queriesSrc
    .replace(/\basync function tryRead\b/g, 'async function tryReadQuery')
    .replace(/\btryRead\(/g, 'tryReadQuery(')
    .replace(/\basync function queryAll\b/g, 'async function queryAllQuery')
    .replace(/\bqueryAll\(/g, 'queryAllQuery(');
  const editsFixed = editsSrc
    .replace(/^const SOURCE_MIRROR_KEY_RE\b.*$/gm, '')
    .replace(/\basync function tryRead\b/g, 'async function tryReadEdit')
    .replace(/\btryRead\(/g, 'tryReadEdit(')
    .replace(/\basync function queryAll\b/g, 'async function queryAllEdit')
    .replace(/\bqueryAll\(/g, 'queryAllEdit(');

  return Buffer.from([
    '// GENERATED BY scripts/build.mjs from modular solution-v3/handlers/*.mjs — DO NOT EDIT DIRECTLY.',
    '// Loaded by @mdn-foundry/engine from its exact bytes; imports nothing and performs zero external I/O.',
    `const V3_SOURCE_TYPES = ${JSON.stringify(V3_SOURCE_TYPES, null, 2)};`,
    `const V3_DOMAIN_RELATIONS = ${JSON.stringify(V3_DOMAIN_RELATIONS, null, 2)};`,
    `const V3_MACHINERY_TRANSITIONS = ${JSON.stringify(V3_MACHINERY_TRANSITIONS, null, 2)};`,
    `const EMBED_TEXT_LOCAL_DEFINITION = ${JSON.stringify(EMBED_TEXT_LOCAL_DEFINITION, null, 2)};`,
    '',
    '// --- factor-ast-validator.mjs ---',
    factorAstSrc,
    '',
    '// --- protected-window-boundary.mjs ---',
    boundarySrc,
    '',
    '// --- factor-assets-validator.mjs ---',
    factorAssetsSrc,
    '',
    '// --- researcher-improvement-validator.mjs ---',
    researcherImprovSrc,
    '',
    '// --- guards.mjs ---',
    guardsFixed,
    '',
    '// --- queries.mjs ---',
    queriesFixed,
    '',
    '// --- edits.mjs ---',
    editsFixed,
    '',
    'const guards = createGuards({ machineryTransitions: V3_MACHINERY_TRANSITIONS });',
    'const edits = createEdits({ domainRelations: V3_DOMAIN_RELATIONS });',
    'const readOnlySourceProjection = {',
    '  async assertCurrent() {},',
    '  async apply() { throw new Error("MondayV3 read-only sources are fed strictly through Foundry Data Connections and Pipelines"); },',
    '};',
    'export { guards, queries, edits };',
    'export function register() {',
    '  return {',
    '    handlers: new Map(Object.entries({ ...queries, ...guards, ...edits })),',
    '    functions: [',
    '      {',
    '        definition: EMBED_TEXT_LOCAL_DEFINITION,',
    '        implementationId: "monday-embed-text-local-64d-v1",',
    '        handler: queries.embedTextLocal,',
    '      },',
    '    ],',
    '    sources: new Map(V3_SOURCE_TYPES.map((type) => [`${type}Source`, readOnlySourceProjection])),',
    '  };',
    '}',
    '',
  ].join('\n'));
}

/** V3: clean-slate Ontology-Driven Trading Platform release (MondayV3 3.0.0). */
export function artifactsV3(definition = v3) {
  verifyVendor();
  const model = new Ontology(definition);
  const implementation = bundleV3Implementation();
  const json = value => JSON.stringify(value, null, 2) + '\n';
  return {
    'implementation.mjs': implementation,
    'mondayv3.package.json': Buffer.from(json({ format: 'eigos-ontology-package-v1', ontology: model.document.id, version: model.document.version, digest: model.digest, document: model.document })),
    'manifest.json': Buffer.from(json({
      format: 'ontology-installation-v1', definition: 'mondayv3.package.json', definitionDigest: model.digest,
      implementation: { file: 'implementation.mjs', sha256: createHash('sha256').update(implementation).digest('hex') },
    })),
    'roles.json': readFileSync(new URL('../solution-v3/policies/roles.json', import.meta.url)),
    'automate.json': Buffer.from(json(V3_AUTOMATE_RULES)),
    'operations.json': Buffer.from(json(buildV3OperationsSpec())),
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const stale = [];
  mkdirSync(OUT.v2, { recursive: true });
  mkdirSync(OUT.v3, { recursive: true });
  for (const [release, made] of [['v1', artifacts()], ['v2', artifactsV2()], ['v3', artifactsV3()]]) for (const [name, bytes] of Object.entries(made)) {
    const target = new URL(name, OUT[release]);
    let current; try { current = readFileSync(target); } catch { /* not built yet */ }
    if (current?.equals(bytes)) continue;
    if (process.argv.includes('--check')) stale.push(`${release}/${name}`); else writeFileSync(target, bytes);
  }
  if (stale.length) { console.error('Stale, run `npm run build`: ' + stale.join(', ')); process.exit(1); }
  for (const out of Object.values(OUT)) console.log(readFileSync(new URL('manifest.json', out), 'utf8').trim());
}
