#!/usr/bin/env node
// Two different builds have shipped as MDN Foundry 0.14.0, so the version string is not an identity.
// The engine is admitted only by its source commit and its exact bytes.
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const PINNED = Object.freeze({
  version: '0.20.2',
  source: '9e5721c7a283d171d647f8ce68aae3d8894cc795',
  file: 'mdn-foundry-engine-0.20.2.tgz',
  sha256: '332f3d18896b7863d93b4a57240fbb4d8947d2ba1986eeea714b2bc42edb27e2',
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
