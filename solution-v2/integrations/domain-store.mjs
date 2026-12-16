// Postgres `inventory` (`sources.*`) persistence and completeness-preserving missing-record reconciliation
// for the remaining 6 Business Domains (Research, Data, Strategy, Portfolio, Risk, Trading).
// Writes strictly as `inventory_writer`; Foundry reads strictly as `inventory_reader` (`SELECT`-only).
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import { assertPipelineWritableKey, DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCES, DOMAIN_UNKNOWN_PATCHES } from '../resources/domains.mjs';
import { assertNoSecrets } from './redact.mjs';
import { validateCandidates } from './validate-candidates.mjs';

const model = new Ontology(document);
const immutable = new Set(['MarketObservation', 'SearchRun', 'OpportunityCandidate', 'StrategyRunMetrics']);

/** Validates every domain row against MondayV2 Ontology schemas, owning Domain, and zero-secret policy. */
export function validateDomainRows(rows, domain) {
  if (!DOMAIN_SOURCE_DOMAINS.includes(domain)) {
    throw new Error(`Unknown Business Domain: ${domain}`);
  }
  const seen = new Set();
  for (const item of rows) {
    if (!item || typeof item !== 'object') throw new Error('Domain source row must be an object');
    const { kind, key, properties } = item;
    if (!Object.hasOwn(DOMAIN_SOURCES, kind)) throw new Error(`${kind} is not a registered Domain source type`);
    if (DOMAIN_SOURCES[kind].domain !== domain) {
      throw new Error(`${kind} belongs to ${DOMAIN_SOURCES[kind].domain}, not ${domain}`);
    }
    if (typeof key !== 'string' || !key) throw new Error(`${kind} row is missing its key`);
    const id = `${kind}\0${key}`;
    if (seen.has(id)) throw new Error(`Duplicate Domain source row: ${kind} ${key}`);
    seen.add(id);
    const primaryKey = model.object(kind).primaryKey;
    if (properties?.[primaryKey] !== key) throw new Error(`${kind} ${key} must carry ${primaryKey}=${key}`);
    assertPipelineWritableKey(kind, key, properties);
    model.objectValidators.get(kind).parse(properties);
  }
  if (domain === 'Trading') validateCandidates(rows);
  assertNoSecrets(rows, `${domain} rows`);
}

/**
 * Pure reconciliation of existing `sources.records` rows for one Business Domain against a sync run.
 * Missing standing records transition to their `unknownPatch` ONLY when `run.complete === true`.
 * Immutable historical records (with `{}` unknownPatch) and ALL records on `complete: false` runs stay untouched.
 */
export function reconcileDomainSyncRun(existingRows, run) {
  validateDomainRows(run.rows, run.domain);
  const seen = new Set(run.rows.map(r => `${r.kind}\0${r.key}`));
  const prior = new Map(existingRows.filter(r => immutable.has(r.kind)).map(r => [r.kind + ':' + r.key, r]));
  const replayed = [];
  const upserts = run.rows.filter(row => {
    const original = prior.get(row.kind + ':' + row.key);
    if (!original) return true;
    if (original.domain !== run.domain || !isDeepStrictEqual(original.properties, row.properties)) {
      throw new Error('Immutable market fact conflict: ' + row.kind);
    }
    replayed.push(original);
    return false;
  }).map(r => ({
    domain: run.domain,
    sourceName: run.sourceName,
    kind: r.kind,
    key: r.key,
    properties: r.properties,
    observedAt: run.at,
    missingSince: null,
  }));
  const unknowns = [];
  const unchanged = replayed;
  for (const row of existingRows) {
    if (row.domain !== run.domain) continue;
    if (seen.has(`${row.kind}\0${row.key}`)) continue;
    if (!run.complete) {
      unchanged.push(row);
      continue;
    }
    const patch = DOMAIN_UNKNOWN_PATCHES[row.kind] ?? {};
    if (Object.keys(patch).length === 0) {
      // Immutable record (snapshot, order/fill summary, observation, evidence, exposure): never flip or mark unknown.
      unchanged.push(row);
      continue;
    }
    const nextProperties = { ...row.properties, ...patch };
    const changed = row.missingSince == null || !isDeepStrictEqual(row.properties, nextProperties);
    if (changed) {
      model.objectValidators.get(row.kind).parse(nextProperties);
      unknowns.push({ ...row, properties: nextProperties, missingSince: row.missingSince ?? run.at });
    } else {
      unchanged.push(row);
    }
  }
  return { upserts, unknowns, unchanged };
}

/**
 * Builds an atomic SQL transaction writing `sources.sync_runs` and upserting `sources.records`.
 * ONLY when `run.complete === true`, missing standing records whose `unknownPatch` is non-empty transition to `unknown`.
 */
export function buildWriteDomainRunSql(run, runId = run.runId ?? randomUUID()) {
  validateDomainRows(run.rows, run.domain);
  const payload = {
    runId,
    domain: run.domain,
    sourceName: run.sourceName,
    scope: run.scope,
    collector: run.collector,
    observedAt: run.at,
    complete: Boolean(run.complete),
    inputs: run.inputs ?? [],
    rows: run.rows.map(({ kind, key, properties }) => ({ kind, key, properties })),
    patches: DOMAIN_UNKNOWN_PATCHES,
    immutable: [...immutable],
  };
  assertNoSecrets(payload, `${run.domain} sync payload`);
  const b64 = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64');
  const decode = `convert_from(decode('${b64}', 'base64'), 'UTF8')::jsonb`;

  const reconcileSql = payload.complete ? `
WITH payload AS (SELECT ${decode} AS doc),
seen AS (
  SELECT r.kind, r.key
  FROM payload, jsonb_to_recordset(payload.doc->'rows') AS r(kind text, key text, properties jsonb)
),
marked AS (
  UPDATE sources.records rec
  SET
    properties = rec.properties || COALESCE((SELECT doc->'patches'->rec.kind FROM payload), '{}'::jsonb),
    last_run_id = (SELECT doc->>'runId' FROM payload),
    missing_since = COALESCE(rec.missing_since, (SELECT (doc->>'observedAt')::timestamptz FROM payload)),
    updated_at = now()
  WHERE rec.domain = (SELECT doc->>'domain' FROM payload)
    AND COALESCE((SELECT doc->'patches'->rec.kind FROM payload), '{}'::jsonb) <> '{}'::jsonb
    AND NOT EXISTS (SELECT 1 FROM seen WHERE seen.kind = rec.kind AND seen.key = rec.key)
    AND (
      rec.missing_since IS NULL
      OR (rec.properties || COALESCE((SELECT doc->'patches'->rec.kind FROM payload), '{}'::jsonb)) IS DISTINCT FROM rec.properties
    )
  RETURNING rec.kind, rec.key
)
UPDATE sources.sync_runs
SET unknown_marked = (SELECT count(*)::integer FROM marked)
WHERE run_id = (SELECT doc->>'runId' FROM payload);
` : '';

  return `BEGIN;
WITH payload AS (SELECT ${decode} AS doc)
INSERT INTO sources.sync_runs (run_id, domain, source_name, scope, collector, observed_at, complete, inputs, row_count, unknown_marked)
SELECT
  doc->>'runId',
  doc->>'domain',
  doc->>'sourceName',
  doc->>'scope',
  doc->>'collector',
  (doc->>'observedAt')::timestamptz,
  (doc->>'complete')::boolean,
  doc->'inputs',
  jsonb_array_length(doc->'rows'),
  0
FROM payload;

DO $facts$
DECLARE manifest jsonb := ${decode};
BEGIN
WITH payload AS (SELECT manifest AS doc)
INSERT INTO sources.records (domain, source_name, kind, key, properties, last_run_id, observed_at, missing_since, updated_at)
SELECT
  payload.doc->>'domain',
  payload.doc->>'sourceName',
  r.kind,
  r.key,
  r.properties,
  payload.doc->>'runId',
  (payload.doc->>'observedAt')::timestamptz,
  NULL,
  now()
FROM payload, jsonb_to_recordset(payload.doc->'rows') AS r(kind text, key text, properties jsonb)
ON CONFLICT (kind, key) DO UPDATE SET
  domain = EXCLUDED.domain,
  source_name = EXCLUDED.source_name,
  properties = EXCLUDED.properties,
  last_run_id = EXCLUDED.last_run_id,
  observed_at = EXCLUDED.observed_at,
  missing_since = NULL,
  updated_at = now()
WHERE NOT ((manifest->'immutable') ? EXCLUDED.kind);

-- ON CONFLICT locks even skipped rows until COMMIT. Preserve the first receipt
-- on replay and abort the entire transaction on any conflicting projection.
IF EXISTS (
  SELECT 1
  FROM jsonb_to_recordset(manifest->'rows') AS r(kind text, key text, properties jsonb)
  JOIN sources.records stored USING (kind, key)
  WHERE (manifest->'immutable') ? r.kind
    AND (stored.properties IS DISTINCT FROM r.properties OR stored.domain IS DISTINCT FROM (manifest->>'domain'))
) THEN
  RAISE EXCEPTION 'Immutable market fact conflict';
END IF;
END $facts$;
${reconcileSql}
SELECT json_build_object(
  'runId', run_id,
  'domain', domain,
  'sourceName', source_name,
  'complete', complete,
  'rowCount', row_count,
  'unknownMarked', unknown_marked,
  'observedAt', to_char(observed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
)::text
FROM sources.sync_runs
WHERE run_id = (${decode})->>'runId';
COMMIT;
`;
}

/** Writes one Domain sync run into Postgres `inventory` (`sources.*`) via the provided SQL executor. */
export async function writeDomainSyncRun(execSql, run) {
  const sql = buildWriteDomainRunSql(run);
  const out = await execSql(sql);
  const line = out.trim().split('\n').filter(Boolean).at(-1);
  if (!line) throw new Error(`Domain inventory write for ${run.domain} returned no summary`);
  return JSON.parse(line);
}
