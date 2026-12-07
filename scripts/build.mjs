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
import { verifyVendor } from './verify-vendor.mjs';

const OUT = { v1: new URL('../solution/', import.meta.url), v2: new URL('../solution-v2/package/', import.meta.url) };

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

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const stale = [];
  mkdirSync(OUT.v2, { recursive: true });
  for (const [release, made] of [['v1', artifacts()], ['v2', artifactsV2()]]) for (const [name, bytes] of Object.entries(made)) {
    const target = new URL(name, OUT[release]);
    let current; try { current = readFileSync(target); } catch { /* not built yet */ }
    if (current?.equals(bytes)) continue;
    if (process.argv.includes('--check')) stale.push(`${release}/${name}`); else writeFileSync(target, bytes);
  }
  if (stale.length) { console.error('Stale, run `npm run build`: ' + stale.join(', ')); process.exit(1); }
  for (const out of Object.values(OUT)) console.log(readFileSync(new URL('manifest.json', out), 'utf8').trim());
}
