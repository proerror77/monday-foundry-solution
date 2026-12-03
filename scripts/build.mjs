#!/usr/bin/env node
// Builds the installation the engine loads: the definition, its digest, and the exact handler bytes.
// `--check` fails when the committed artifacts are stale.
import { createHash } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../src/ontology.mjs';
import { verifyVendor } from './verify-vendor.mjs';

const out = new URL('../solution/', import.meta.url);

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

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const stale = [];
  for (const [name, bytes] of Object.entries(artifacts())) {
    const target = new URL(name, out);
    let current; try { current = readFileSync(target); } catch { /* not built yet */ }
    if (current?.equals(bytes)) continue;
    if (process.argv.includes('--check')) stale.push(name); else writeFileSync(target, bytes);
  }
  if (stale.length) { console.error('Stale, run `npm run build`: ' + stale.join(', ')); process.exit(1); }
  console.log(readFileSync(new URL('manifest.json', out), 'utf8').trim());
}
