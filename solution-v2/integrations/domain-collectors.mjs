// Read-only collectors, normalizers, and redaction guards for the remaining 6 Business Domains:
// Research, Data, Strategy, Portfolio, Risk, Trading.
//
// Strictly read-only: reads local manifest files or deterministic fixtures on the operator workstation,
// never mutates external repositories or databases, never stores secrets/credentials/PII/raw holdout rows.
import { createHash } from 'node:crypto';
import { lstatSync, readFileSync, realpathSync } from 'node:fs';
import { join, sep } from 'node:path';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import { DOMAIN_COLLECTORS, DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCES, DOMAIN_TYPES_BY_DOMAIN } from '../resources/domains.mjs';
import { assertNoSecrets, redactText, sanitizeValue } from './redact.mjs';

const model = new Ontology(document);

export const sha256Text = value => createHash('sha256').update(typeof value === 'string' ? value : JSON.stringify(value)).digest('hex');

export { assertNoSecrets, sanitizeValue };
export const redactDomainText = redactText;

/** Normalizes a single object record against its MondayV2 Ontology type definition and primary key. */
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
 * Any section that fails schema validation records an audit entry with `status: 'error'` and forces `complete: false`
 * without dropping valid records from other sections (failing closed on unknown reconciliation).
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
        } catch {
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
export function loadDomainManifestFromDir(dir, domain) {
  if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) {
    throw new Error(`Unknown Business Domain: ${redactText(domain)}`);
  }
  const realDir = realpathSync(dir);
  const prefix = realDir.endsWith(sep) ? realDir : `${realDir}${sep}`;
  const candidates = [join(dir, `${domain.toLowerCase()}.json`), join(dir, `${domain}.json`)];
  let path;
  for (const candidate of candidates) {
    let st;
    try {
      st = lstatSync(candidate);
    } catch (error) {
      if (error?.code === 'ENOENT') continue;
      throw error;
    }
    if (st.isSymbolicLink()) {
      throw new Error(`Domain manifest for ${domain} must not be a symbolic link`);
    }
    if (!st.isFile()) {
      throw new Error(`Domain manifest for ${domain} must be a regular file`);
    }
    const realTarget = realpathSync(candidate);
    if (!realTarget.startsWith(prefix)) {
      throw new Error(`Domain manifest for ${domain} escapes manifest directory`);
    }
    path = realTarget;
    break;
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
