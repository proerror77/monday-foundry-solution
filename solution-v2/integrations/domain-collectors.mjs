// Read-only collectors, normalizers, and redaction guards for the remaining 6 Business Domains:
// Research, Data, Strategy, Portfolio, Risk, Trading.
//
// Strictly read-only: reads local manifest files or deterministic fixtures on the operator workstation,
// never mutates external repositories or databases, never stores secrets/credentials/PII/raw holdout rows.
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import { DOMAIN_COLLECTORS, DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCES, DOMAIN_TYPES_BY_DOMAIN } from '../resources/domains.mjs';

const model = new Ontology(document);

const FORBIDDEN_FIELD_RE = /^(api[_-]?key|api[_-]?secret|secret|password|passwd|token|access[_-]?token|refresh[_-]?token|private[_-]?key|passphrase|ssh[_-]?key|credentials?|auth[_-]?header|cookie|session[_-]?secret)$/i;

const SECRET_VALUE_PATTERNS = [
  /-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----/g,
  /\bBearer\s+[A-Za-z0-9._~+/=-]{8,}\b/gi,
  /\b(?:ya29|AIza|sk|ghp|gho|xoxb|xoxp|AKIA)[A-Za-z0-9._-]{8,}\b/g,
  /\b(?:postgres(?:ql)?|mysql|mongodb(?:\+srv)?|redis|https?):\/\/[^/\s:@]+:[^/\s@]+@/gi,
  /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/g,
  /\bssh-(?:rsa|ed25519)\s+[A-Za-z0-9+/=]{16,}/g,
];

const FORBIDDEN_SERIALIZED_CHECKS = [
  { name: 'private key block', re: /BEGIN [A-Z ]*PRIVATE KEY/ },
  { name: 'bearer token', re: /\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/i },
  { name: 'credentialed URI', re: /\b(?:postgres(?:ql)?|mysql|mongodb(?:\+srv)?|redis|https?):\/\/[^/\s:@]+:[^/\s@]+@/i },
  { name: 'provider token', re: /\b(?:ya29\.|AIza[A-Za-z0-9_-]{10,}|sk-[A-Za-z0-9]{12,}|ghp_[A-Za-z0-9]{12,}|AKIA[0-9A-Z]{16})/ },
  { name: 'SSH public key', re: /\bssh-(?:rsa|ed25519)\s+[A-Za-z0-9+/=]{16,}/ },
  { name: 'email address', re: /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/ },
];

export const sha256Text = value => createHash('sha256').update(typeof value === 'string' ? value : JSON.stringify(value)).digest('hex');

/** Redacts credentials, tokens, private keys, emails, and embedded URI passwords from free text. */
export function redactDomainText(text) {
  let out = String(text ?? '');
  for (const re of SECRET_VALUE_PATTERNS) {
    out = out.replace(re, '[REDACTED]');
  }
  return out;
}

/** Recursively strips forbidden secret/credential keys and redacts string values without mutating input. */
export function sanitizeValue(value) {
  if (typeof value === 'string') return redactDomainText(value);
  if (Array.isArray(value)) return value.map(item => sanitizeValue(item));
  if (value && typeof value === 'object') {
    const out = {};
    for (const [k, v] of Object.entries(value)) {
      if (FORBIDDEN_FIELD_RE.test(k)) continue;
      if (v === undefined || v === null || v === '') continue;
      const cleaned = sanitizeValue(v);
      if (Array.isArray(cleaned) && cleaned.length === 0 && k !== 'markings') continue;
      out[k] = cleaned;
    }
    return out;
  }
  return value;
}

/** Verifies that serialized rows or audit logs contain zero unredacted secret/PII patterns. */
export function assertNoSecrets(value, label = 'domain records') {
  const serialized = typeof value === 'string' ? value : JSON.stringify(value);
  for (const { name, re } of FORBIDDEN_SERIALIZED_CHECKS) {
    if (re.test(serialized)) {
      throw new Error(`Redaction violation in ${label}: detected ${name}`);
    }
  }
}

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
  assertNoSecrets(deduped, `${domain} normalized rows`);
  assertNoSecrets(inputs, `${domain} audit inputs`);

  return {
    domain,
    sourceName: meta.sourceName,
    collector: meta.collector,
    scope: redactDomainText(manifest?.scope ?? `${meta.sourceName}:default`),
    at,
    complete,
    inputs,
    rows: deduped,
  };
}

/** Loads a read-only domain manifest from `<dir>/<domain-lower>.json` if present. */
export function loadDomainManifestFromDir(dir, domain) {
  const lower = join(dir, `${domain.toLowerCase()}.json`);
  const exact = join(dir, `${domain}.json`);
  const path = existsSync(lower) ? lower : existsSync(exact) ? exact : undefined;
  if (!path) {
    return { scope: `${domain.toLowerCase()}:missing`, complete: false, errors: [`Manifest not found for ${domain}`], records: {} };
  }
  try {
    return JSON.parse(readFileSync(path, 'utf8'));
  } catch (error) {
    return { scope: `${domain.toLowerCase()}:parse-error`, complete: false, errors: [error instanceof Error ? error.message : String(error)], records: {} };
  }
}

export const collectResearchDomain = (manifest, opts) => collectDomain('Research', manifest, opts);
export const collectDataDomain = (manifest, opts) => collectDomain('Data', manifest, opts);
export const collectStrategyDomain = (manifest, opts) => collectDomain('Strategy', manifest, opts);
export const collectPortfolioDomain = (manifest, opts) => collectDomain('Portfolio', manifest, opts);
export const collectRiskDomain = (manifest, opts) => collectDomain('Risk', manifest, opts);
export const collectTradingDomain = (manifest, opts) => collectDomain('Trading', manifest, opts);
