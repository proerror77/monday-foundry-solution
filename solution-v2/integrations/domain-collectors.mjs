// Read-only collectors, normalizers, manifest-index verification (`monday-foundry-seam/v1`), and redaction guards
// for Business Domains: Research, Data, Strategy, Portfolio, Risk, Trading, and Infrastructure health observations.
//
// Strictly read-only: reads local manifest files or deterministic fixtures on the operator workstation,
// never mutates external repositories or databases, never stores secrets/credentials/PII/raw holdout rows.
import { createHash } from 'node:crypto';
import { lstatSync, readFileSync, realpathSync } from 'node:fs';
import { join, sep } from 'node:path';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import {
  assertPipelineWritableKey, DOMAIN_COLLECTORS, DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCES, DOMAIN_TYPES_BY_DOMAIN,
} from '../resources/domains.mjs';
import { assertNoSecrets, redactText, sanitizeValue } from './redact.mjs';

const model = new Ontology(document);
const SHA256_RE = /^[a-f0-9]{64}$/;
const SAFE_MANIFEST_FILE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,120}\.json$/;

export const MANIFEST_INDEX_SCHEMA_VERSION = 'monday-foundry-seam/v1';

export const sha256Text = value => createHash('sha256').update(typeof value === 'string' || Buffer.isBuffer(value) ? value : JSON.stringify(value)).digest('hex');

export { assertNoSecrets, sanitizeValue };
export const redactDomainText = redactText;

/** Resolves a regular file directly inside `dir`, rejecting symlinks, non-files, and directory escapes. */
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
  if (st.isSymbolicLink()) {
    throw new Error(`${label} must not be a symbolic link`);
  }
  if (!st.isFile()) {
    throw new Error(`${label} must be a regular file`);
  }
  const realTarget = realpathSync(candidate);
  if (!realTarget.startsWith(prefix)) {
    throw new Error(`${label} escapes manifest directory`);
  }
  return realTarget;
}

function manifestStats(parsed) {
  const recordMap = parsed?.records;
  let recordCount = 0;
  if (recordMap && typeof recordMap === 'object' && !Array.isArray(recordMap)) {
    for (const list of Object.values(recordMap)) {
      if (Array.isArray(list)) recordCount += list.length;
    }
  }
  const complete = parsed?.complete !== false
    && !(Array.isArray(parsed?.errors) && parsed.errors.length > 0)
    && !(typeof parsed?.stderr === 'string' && parsed.stderr.trim().length > 0);
  return { recordCount, complete };
}

/**
 * Verifies `<dir>/manifest-index.json` when present (or fails closed when `requireIndex` is true).
 * Checks:
 * - `schemaVersion === 'monday-foundry-seam/v1'`
 * - Symlink confinement on `manifest-index.json` and every listed domain manifest file
 * - Exact 64-hex SHA-256 digest of every listed domain file's raw bytes
 * - Matching `recordCount` and `complete` flags for every listed domain
 * - Fail-closed on unknown schema version, missing file, digest mismatch, or mismatched counts/flags
 */
export function verifyManifestIndex(dir, { domains, requireIndex = false } = {}) {
  const indexPath = resolveConfinedFile(dir, 'manifest-index.json', 'Manifest index');
  if (!indexPath) {
    if (requireIndex) {
      throw new Error(`Manifest index (manifest-index.json) is required (--require-index) but not found in ${redactText(dir)}`);
    }
    return { present: false, verified: false, schemaVersion: undefined, entries: {} };
  }

  let parsed;
  try {
    parsed = JSON.parse(readFileSync(indexPath, 'utf8'));
  } catch (error) {
    throw new Error(`Failed to parse manifest-index.json: ${redactText(error instanceof Error ? error.message : String(error))}`);
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('manifest-index.json must be a JSON object');
  }
  if (parsed.schemaVersion !== MANIFEST_INDEX_SCHEMA_VERSION) {
    throw new Error(`Unsupported manifest-index.json schemaVersion "${redactText(parsed.schemaVersion)}"; expected "${MANIFEST_INDEX_SCHEMA_VERSION}"`);
  }

  const rawList = Array.isArray(parsed.domains)
    ? parsed.domains
    : (parsed.domains && typeof parsed.domains === 'object'
      ? Object.entries(parsed.domains).map(([domain, meta]) => ({ domain, ...meta }))
      : Array.isArray(parsed.files) ? parsed.files : null);

  if (!rawList || rawList.length === 0) {
    throw new Error('manifest-index.json must declare at least one domain entry');
  }

  const verifiedEntries = {};
  for (const entry of rawList) {
    if (!entry || typeof entry !== 'object') throw new Error('manifest-index.json domain entry must be an object');
    const { domain, file, sha256, recordCount, complete } = entry;
    if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) {
      throw new Error(`manifest-index.json lists unknown Business Domain: ${redactText(domain)}`);
    }
    if (Object.hasOwn(verifiedEntries, domain)) {
      throw new Error(`manifest-index.json lists duplicate entry for Domain ${domain}`);
    }
    if (typeof sha256 !== 'string' || !SHA256_RE.test(sha256)) {
      throw new Error(`manifest-index.json entry for ${domain} must provide a valid 64-hex sha256 digest`);
    }
    if (typeof recordCount !== 'number' || !Number.isInteger(recordCount) || recordCount < 0) {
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
    const actualSha = sha256Text(bytes);
    if (actualSha !== sha256) {
      throw new Error(`manifest-index.json SHA-256 digest mismatch for ${domain} (${redactText(file)}): expected ${sha256}, got ${actualSha}`);
    }
    let manifestJson;
    try {
      manifestJson = JSON.parse(bytes.toString('utf8'));
    } catch (error) {
      throw new Error(`manifest-index.json listed file for ${domain} is invalid JSON: ${redactText(error instanceof Error ? error.message : String(error))}`);
    }
    const stats = manifestStats(manifestJson);
    if (stats.recordCount !== recordCount) {
      throw new Error(`manifest-index.json recordCount mismatch for ${domain}: expected ${recordCount}, got ${stats.recordCount}`);
    }
    if (stats.complete !== complete) {
      throw new Error(`manifest-index.json complete flag mismatch for ${domain}: expected ${complete}, got ${stats.complete}`);
    }
    verifiedEntries[domain] = { domain, file, path: targetPath, sha256: actualSha, recordCount: stats.recordCount, complete: stats.complete };
  }

  if (requireIndex && Array.isArray(domains)) {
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

/** Builds a valid `monday-foundry-seam/v1` manifest-index object for the given directory and domains. */
export function buildManifestIndex(dir, domains = DOMAIN_SOURCE_DOMAINS, { generatedAt = new Date().toISOString() } = {}) {
  const entries = {};
  for (const domain of domains) {
    if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) throw new Error(`Unknown Business Domain: ${redactText(domain)}`);
    const candidates = [`${domain.toLowerCase()}.json`, `${domain}.json`];
    for (const file of candidates) {
      const path = resolveConfinedFile(dir, file, `Domain manifest for ${domain}`);
      if (!path) continue;
      const bytes = readFileSync(path);
      const parsed = JSON.parse(bytes.toString('utf8'));
      const stats = manifestStats(parsed);
      entries[domain] = { file, sha256: sha256Text(bytes), recordCount: stats.recordCount, complete: stats.complete };
      break;
    }
  }
  return { schemaVersion: MANIFEST_INDEX_SCHEMA_VERSION, generatedAt, domains: entries };
}

/** Normalizes a single object record against its MondayV2 Ontology type definition, primary key, and single-writer rules. */
function normalizeRecord(kind, raw, domain) {
  if (!Object.hasOwn(DOMAIN_SOURCES, kind) || DOMAIN_SOURCES[kind].domain !== domain) {
    throw new Error(`${kind} does not belong to Business Domain ${domain}`);
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error(`${kind} entry must be an object`);
  }
  const typeDef = model.object(kind);
  const allowedProps = new Set(Object.keys(typeDef.properties));
  const sanitized = sanitizeValue(raw);
  const properties = {};
  for (const [prop, val] of Object.entries(sanitized)) {
    if (allowedProps.has(prop)) properties[prop] = val;
  }
  const key = properties[typeDef.primaryKey];
  if (typeof key !== 'string' || !key) {
    throw new Error(`${kind} record is missing primary key ${typeDef.primaryKey}`);
  }
  // Enforce single-writer namespace boundaries before accepting any row from read-only pipelines.
  assertPipelineWritableKey(kind, key, properties);
  // Validate strictly against the MondayV2 Ontology schema so malformed input never enters Postgres or Foundry.
  const parsed = model.objectValidators.get(kind).parse(properties);
  return { domain, kind, key, properties: parsed };
}

/** Deduplicates normalized rows by (kind, key); rejects conflicting records for the same key. */
function dedupeRows(rows) {
  const byId = new Map();
  for (const item of rows) {
    const id = `${item.kind}\0${item.key}`;
    const prev = byId.get(id);
    if (prev && sha256Text(prev.properties) !== sha256Text(item.properties)) {
      throw new Error(`Conflicting records for ${item.kind} ${item.key}`);
    }
    byId.set(id, item);
  }
  return [...byId.values()].sort((a, b) => a.kind.localeCompare(b.kind) || a.key.localeCompare(b.key));
}

/**
 * Collects and normalizes read-only authoritative records for one Business Domain from a structured manifest.
 *
 * Manifest shape:
 *   {
 *     scope?: string,
 *     complete?: boolean,          // explicit false marks a partial/degraded read (never flips missing items to unknown)
 *     errors?: string[],           // any collector error forces complete: false
 *     records: { [ObjectType]: Array<object> }
 *   }
 *
 * Single-writer namespace violations fail closed immediately. Any section that fails schema validation records an audit
 * entry with `status: 'error'` and forces `complete: false` without dropping valid records from other sections.
 */
export function collectDomain(domain, manifest, { at = new Date().toISOString() } = {}) {
  if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) {
    throw new Error(`Unknown Business Domain: ${domain}`);
  }
  const meta = DOMAIN_COLLECTORS[domain];
  const validTypes = DOMAIN_TYPES_BY_DOMAIN[domain];
  const inputs = [];
  const rows = [];
  let complete = manifest?.complete !== false;
  if (Array.isArray(manifest?.errors) && manifest.errors.length > 0) {
    complete = false;
    inputs.push({
      name: 'collector-errors',
      status: 'error',
      sha256: sha256Text(manifest.errors.map(e => redactDomainText(e))),
      recordCount: manifest.errors.length,
    });
  }

  if (typeof manifest?.stderr === 'string' && manifest.stderr.trim()) {
    complete = false;
    inputs.push({
      name: 'collector-stderr',
      status: 'error',
      sha256: sha256Text(redactText(manifest.stderr)),
      recordCount: 1,
    });
  }

  const recordMap = manifest?.records ?? {};
  if (!manifest || typeof recordMap !== 'object' || Array.isArray(recordMap)) {
    complete = false;
    inputs.push({ name: 'manifest', status: 'error', sha256: sha256Text(String(manifest)), recordCount: 0 });
  } else {
    for (const kind of Object.keys(recordMap)) {
      if (!validTypes.includes(kind)) {
        complete = false;
        inputs.push({ name: kind, status: 'rejected_type', sha256: sha256Text(kind), recordCount: 0 });
      }
    }
    for (const kind of validTypes) {
      if (!Object.hasOwn(recordMap, kind)) continue;
      const list = recordMap[kind];
      if (!Array.isArray(list)) {
        complete = false;
        inputs.push({ name: kind, status: 'parse_error', sha256: sha256Text(String(list)), recordCount: 0 });
        continue;
      }
      const sectionRows = [];
      let sectionOk = true;
      for (const entry of list) {
        try {
          sectionRows.push(normalizeRecord(kind, entry, domain));
        } catch (error) {
          if (/Single-writer violation/.test(String(error?.message ?? ''))) throw error;
          sectionOk = false;
          complete = false;
        }
      }
      if (sectionOk) {
        rows.push(...sectionRows);
        inputs.push({
          name: kind,
          status: 'ok',
          sha256: sha256Text(sectionRows),
          recordCount: sectionRows.length,
        });
      } else {
        // Yield no partial corrupt rows for a failing section, matching P2 "output that does not parse yields no fact".
        inputs.push({
          name: kind,
          status: 'validation_error',
          sha256: sha256Text(redactDomainText(JSON.stringify(list))),
          recordCount: 0,
        });
      }
    }
  }

  const deduped = dedupeRows(rows);
  const scope = redactText(manifest?.scope ?? `${meta.sourceName}:default`);
  assertNoSecrets(deduped, `${domain} normalized rows`);
  assertNoSecrets(inputs, `${domain} audit inputs`);
  assertNoSecrets(scope, `${domain} manifest scope`);

  return {
    domain,
    sourceName: meta.sourceName,
    collector: meta.collector,
    scope,
    at,
    complete,
    inputs,
    rows: deduped,
  };
}

/** Loads a read-only domain manifest from `<dir>/<domain-lower>.json` if present (rejects unknown domains and symlinks). */
export function loadDomainManifestFromDir(dir, domain, { index } = {}) {
  if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) {
    throw new Error(`Unknown Business Domain: ${redactText(domain)}`);
  }
  const indexedPath = index?.verified ? index.entries[domain]?.path : undefined;
  let path = indexedPath;
  if (!path) {
    const candidates = [`${domain.toLowerCase()}.json`, `${domain}.json`];
    for (const candidate of candidates) {
      const resolved = resolveConfinedFile(dir, candidate, `Domain manifest for ${domain}`);
      if (resolved) {
        path = resolved;
        break;
      }
    }
  }
  if (!path) {
    return { scope: `${domain.toLowerCase()}:missing`, complete: false, errors: [`Manifest not found for ${domain}`], records: {} };
  }
  try {
    return JSON.parse(readFileSync(path, 'utf8'));
  } catch (error) {
    return { scope: `${domain.toLowerCase()}:parse-error`, complete: false, errors: [redactText(error instanceof Error ? error.message : String(error))], records: {} };
  }
}

export const collectResearchDomain = (manifest, opts) => collectDomain('Research', manifest, opts);
export const collectDataDomain = (manifest, opts) => collectDomain('Data', manifest, opts);
export const collectStrategyDomain = (manifest, opts) => collectDomain('Strategy', manifest, opts);
export const collectPortfolioDomain = (manifest, opts) => collectDomain('Portfolio', manifest, opts);
export const collectRiskDomain = (manifest, opts) => collectDomain('Risk', manifest, opts);
export const collectTradingDomain = (manifest, opts) => collectDomain('Trading', manifest, opts);
export const collectInfrastructureDomain = (manifest, opts) => collectDomain('Infrastructure', manifest, opts);
