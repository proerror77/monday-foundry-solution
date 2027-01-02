// Contract 1 verifies the raw domain files emitted by monday-export-manifests.
import { createHash } from 'node:crypto';
import { lstatSync, readFileSync, realpathSync } from 'node:fs';
import { join, sep } from 'node:path';
import { z } from 'zod';
import { redactText } from './redact.mjs';
import { V3_SOURCES } from '../solution-v3/resources/sources.mjs';

const SHA256_RE = /^[a-f0-9]{64}$/;
const RFC3339 = z.iso.datetime({ offset: true });
const SAFE_MANIFEST_FILE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,120}\.json$/;

export const MANIFEST_INDEX_SCHEMA_VERSION = 'monday-foundry-seam/v3';
export const SEAM_V3_DOMAINS = Object.freeze(['Market', 'Opportunity', 'Research', 'Strategy', 'Risk', 'Trading', 'Operations']);

function resolveConfinedFile(dir, filename, label) {
  if (typeof filename !== 'string' || !SAFE_MANIFEST_FILE_RE.test(filename) || filename.includes('..') || filename.includes('/') || filename.includes('\\') || filename.includes('\0')) {
    throw new Error(`Invalid manifest filename for ${label}: ${redactText(filename)}`);
  }
  const realDir = realpathSync(dir);
  const prefix = realDir.endsWith(sep) ? realDir : `${realDir}${sep}`;
  const candidate = join(dir, filename);
  let st;
  try {
    st = lstatSync(candidate);
  } catch (error) {
    if (error?.code === 'ENOENT') return undefined;
    throw error;
  }
  if (st.isSymbolicLink()) throw new Error(`${label} must not be a symbolic link`);
  if (!st.isFile()) throw new Error(`${label} must be a regular file`);
  const realTarget = realpathSync(candidate);
  if (!realTarget.startsWith(prefix)) throw new Error(`${label} escapes manifest directory`);
  return realTarget;
}

function parseManifestJson(raw) {
  // JSON.parse keeps only the last occurrence. Track keys per object, decoding escapes
  // so "Market" and "\u004darket" compare equal. Leave syntax validation to JSON.parse.
  const stack = [];
  for (const [token, colon] of raw.matchAll(/"(?:\\.|[^"\\])*"(\s*:)?|[{}]/g)) {
    if (token === '{') stack.push(new Set());
    else if (token === '}') stack.pop();
    else if (colon) {
      const key = JSON.parse(token.slice(0, -colon.length));
      const keys = stack.at(-1);
      if (keys?.has(key)) throw new Error('Duplicate JSON object key');
      keys?.add(key);
    }
  }
  return JSON.parse(raw);
}

function manifestStats(parsed, domain) {
  if (typeof parsed?.scope !== 'string' || !parsed.scope.trim()) {
    throw new Error('Domain manifest requires a non-empty scope');
  }
  const recordMap = parsed?.records;
  if (!recordMap || typeof recordMap !== 'object' || Array.isArray(recordMap)) {
    throw new Error(`Domain manifest for ${domain} must contain a records map`);
  }
  let recordCount = 0;
  for (const [type, list] of Object.entries(recordMap)) {
    if (V3_SOURCES[type]?.domain !== domain) {
      throw new Error(`Invalid source type ${redactText(type)} in ${domain}`);
    }
    if (!Array.isArray(list)) throw new Error(`${domain}.${type} must be an array`);
    if (list.some(row => !row || typeof row !== 'object' || Array.isArray(row))) {
      throw new Error('Each domain manifest record must be an object');
    }
    recordCount += list.length;
  }
  if (typeof parsed.complete !== 'boolean'
    || (parsed.errors !== undefined && !Array.isArray(parsed.errors))
    || (parsed.stderr !== undefined && typeof parsed.stderr !== 'string')) {
    throw new Error(`Invalid completeness metadata for ${domain}`);
  }
  const complete = parsed.complete && !parsed.errors?.length && !parsed.stderr?.trim();
  return { recordCount, complete };
}

/**
 * Verifies `<dir>/manifest-index.json` when present (or fails closed when `requireIndex` is true).
 */
export function verifyManifestIndex(dir, { domains = SEAM_V3_DOMAINS, requireIndex = false } = {}) {
  const indexPath = resolveConfinedFile(dir, 'manifest-index.json', 'Manifest index');
  if (!indexPath) {
    if (requireIndex) {
      throw new Error(`Manifest index (manifest-index.json) is required (--require-index) but not found in ${redactText(dir)}`);
    }
    return { present: false, verified: false, schemaVersion: undefined, entries: {} };
  }

  let parsed;
  try {
    parsed = parseManifestJson(readFileSync(indexPath, 'utf8'));
  } catch (error) {
    throw new Error(`Failed to parse manifest-index.json: ${redactText(error instanceof Error ? error.message : String(error))}`);
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('manifest-index.json must be a JSON object');
  }
  if (parsed.schemaVersion !== MANIFEST_INDEX_SCHEMA_VERSION) {
    throw new Error(`Unsupported manifest-index.json schemaVersion "${redactText(parsed.schemaVersion)}"; expected "${MANIFEST_INDEX_SCHEMA_VERSION}"`);
  }

  if (typeof parsed.generatedAt !== 'string' || !RFC3339.safeParse(parsed.generatedAt.toUpperCase()).success) {
    throw new Error('manifest-index.json requires an RFC 3339 generatedAt timestamp');
  }

  const rawList = Array.isArray(parsed.domains)
    ? parsed.domains
    : (parsed.domains && typeof parsed.domains === 'object'
      ? Object.entries(parsed.domains).map(([domain, meta]) => ({ ...meta, domain }))
      : null);

  if (!rawList || rawList.length === 0) {
    throw new Error('manifest-index.json must declare at least one domain entry');
  }

  const verifiedEntries = {};
  for (const entry of rawList) {
    if (!entry || typeof entry !== 'object') throw new Error('manifest-index.json domain entry must be an object');
    const { domain, file, sha256, recordCount, complete } = entry;
    if (!SEAM_V3_DOMAINS.includes(domain)) {
      throw new Error(`manifest-index.json lists unknown Business Domain: ${redactText(domain)}`);
    }
    if (Object.hasOwn(verifiedEntries, domain)) {
      throw new Error(`manifest-index.json lists duplicate entry for Domain ${domain}`);
    }
    if (typeof sha256 !== 'string' || !SHA256_RE.test(sha256)) {
      throw new Error(`manifest-index.json entry for ${domain} must provide a valid 64-hex sha256 digest`);
    }
    if (!Number.isSafeInteger(recordCount) || recordCount < 0) {
      throw new Error(`manifest-index.json entry for ${domain} must provide a non-negative integer recordCount`);
    }
    if (typeof complete !== 'boolean') {
      throw new Error(`manifest-index.json entry for ${domain} must provide a boolean complete flag`);
    }
    const targetPath = resolveConfinedFile(dir, file, `Domain manifest for ${domain}`);
    if (!targetPath) {
      throw new Error(`manifest-index.json declared file "${redactText(file)}" for ${domain} does not exist`);
    }
    const bytes = readFileSync(targetPath);
    const actualSha = createHash('sha256').update(bytes).digest('hex');
    if (actualSha !== sha256) {
      throw new Error(`manifest-index.json SHA-256 digest mismatch for ${domain} (${redactText(file)}): expected ${sha256}, got ${actualSha}`);
    }
    let manifestJson;
    try {
      manifestJson = parseManifestJson(bytes.toString('utf8'));
    } catch (error) {
      throw new Error(`manifest-index.json listed file for ${domain} is invalid JSON: ${redactText(error instanceof Error ? error.message : String(error))}`);
    }
    const stats = manifestStats(manifestJson, domain);
    if (stats.recordCount !== recordCount) {
      throw new Error(`manifest-index.json recordCount mismatch for ${domain}: expected ${recordCount}, got ${stats.recordCount}`);
    }
    if (stats.complete !== complete) {
      throw new Error(`manifest-index.json complete flag mismatch for ${domain}: expected ${complete}, got ${stats.complete}`);
    }
    verifiedEntries[domain] = { domain, file, path: targetPath, sha256: actualSha, recordCount: stats.recordCount, complete: stats.complete };
  }

  if (requireIndex) {
    if (!Array.isArray(domains)) throw new Error('Required domains must be an array');
    for (const domain of domains) {
      if (!Object.hasOwn(verifiedEntries, domain)) {
        throw new Error(`manifest-index.json is missing required Domain "${domain}" (--require-index)`);
      }
    }
  }

  return {
    present: true,
    verified: true,
    schemaVersion: parsed.schemaVersion,
    generatedAt: parsed.generatedAt,
    entries: verifiedEntries,
  };
}
