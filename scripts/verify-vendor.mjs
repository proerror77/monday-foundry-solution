#!/usr/bin/env node
// Two different builds have shipped as MDN Foundry 0.14.0, so the version string is not an identity.
// The engine is admitted only by its source commit and its exact bytes.
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const PINNED = Object.freeze({
  version: '0.16.1',
  source: '51b931c880814950912280e2d5c6b66c2a2cb702',
  file: 'mdn-foundry-engine-0.16.1.tgz',
  sha256: '03150e6fd81f3604888037cd04a1cd16dfd142e1eca1895fb3ed0250235d5e92',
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
