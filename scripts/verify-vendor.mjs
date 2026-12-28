#!/usr/bin/env node
// Two different builds have shipped as MDN Foundry 0.14.0, so the version string is not an identity.
// The engine is admitted only by its source commit and its exact bytes.
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const PINNED = Object.freeze({
  version: '0.20.2',
  source: '759bfc87e46759552bf33609005d2ac6f6834959',
  file: 'mdn-foundry-engine-0.20.2.tgz',
  sha256: '369adfa2b41f3872f62af8b6f7a9525d73c157267af5d51138e6d2900e619bdf',
});

export function verifyVendor(root = new URL('../vendor/mdn-foundry/', import.meta.url)) {
  const manifest = JSON.parse(readFileSync(new URL('manifest.json', root), 'utf8'));
  const actual = createHash('sha256').update(readFileSync(new URL(PINNED.file, root))).digest('hex');
  const problems = [];
  if (manifest.version !== PINNED.version) problems.push(`manifest version ${manifest.version}`);
  if (manifest.source !== PINNED.source) problems.push(`manifest source ${manifest.source}`);
  if (manifest.artifacts?.[PINNED.file] !== PINNED.sha256) problems.push('manifest digest differs from the pin');
  if (actual !== PINNED.sha256) problems.push(`engine bytes are ${actual}`);
  if (problems.length) throw new Error('Vendored engine is not the admitted build: ' + problems.join('; '));
  return { ...PINNED };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) console.log(JSON.stringify(verifyVendor()));
