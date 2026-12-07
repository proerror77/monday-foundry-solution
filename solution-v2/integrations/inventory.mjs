// The Postgres `inventory` store: discovery run ledger, normalized catalogue rows, and safe missing-resource
// reconciliation. Writes run strictly as `inventory_writer`; Foundry reads strictly as `inventory_reader`.
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import { CATALOGUE, PROVIDERS } from '../resources/catalogue.mjs';
import { assertNoSecrets, redactText } from './redact.mjs';

const model = new Ontology(document);

/** Validates every catalogue row against the MondayV2 Ontology schema and provider key prefix. */
export function validateCatalogueRows(rows, provider) {
  if (!Object.hasOwn(PROVIDERS, provider)) throw new Error(`Unknown discovery provider: ${provider}`);
  const seen = new Set();
  for (const item of rows) {
    if (!item || typeof item !== 'object') throw new Error('Catalogue row must be an object');
    const { kind, key, properties } = item;
    if (!Object.hasOwn(CATALOGUE, kind)) throw new Error(`${kind} is not a catalogue type`);
    if (typeof key !== 'string' || !key) throw new Error(`${kind} row is missing its key`);
    if (kind === 'CloudProvider' ? key !== provider : !key.startsWith(`${provider}:`)) {
      throw new Error(`${kind} key ${key} does not belong to provider ${provider}`);
    }
    const id = `${kind}\0${key}`;
    if (seen.has(id)) throw new Error(`Duplicate catalogue row: ${kind} ${key}`);
    seen.add(id);
    const primaryKey = model.object(kind).primaryKey;
    if (properties?.[primaryKey] !== key) throw new Error(`${kind} ${key} must carry ${primaryKey}=${key}`);
    model.objectValidators.get(kind).parse(properties);
  }
  assertNoSecrets(rows, `${provider} catalogue rows`);
}

/**
 * Pure reconciliation of existing inventory rows for one provider against a discovery run.
 * Missing resources transition to `unknown` (via CATALOGUE defaults) ONLY when `run.complete === true`.
 * On partial or failed runs (`complete: false`), previously observed resources remain untouched.
 */
export function reconcileDiscoveryRun(existingRows, run) {
  validateCatalogueRows(run.rows, run.provider);
  const seen = new Set(run.rows.map(r => `${r.kind}\0${r.key}`));
  const upserts = run.rows.map(r => ({
    provider: run.provider, kind: r.kind, key: r.key, properties: r.properties,
    observedAt: run.at, missingSince: null,
  }));
  const unknowns = [];
  const unchanged = [];
  for (const row of existingRows) {
    if (row.provider !== run.provider) continue;
    if (seen.has(`${row.kind}\0${row.key}`)) continue;
    if (!run.complete) {
      unchanged.push(row);
      continue;
    }
    const patch = CATALOGUE[row.kind] ?? {};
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

/** Extracts the CLI version suffix from an adapter id (`provider:name/version`), or null when unknown. */
export function cliVersionOf(adapter) {
  const version = String(adapter ?? '').split('/').at(-1);
  return version && version !== 'unknown' ? version : null;
}

/**
 * Builds an atomic SQL transaction that records a discovery run, upserts observed rows, and—ONLY when
 * `complete` is true—transitions previously observed missing resources to their CATALOGUE unknown state.
 * The payload is base64-encoded JSONB so arbitrary text values can never break SQL quoting.
 */
export function buildWriteRunSql(run, runId = run.runId ?? randomUUID()) {
  validateCatalogueRows(run.rows, run.provider);
  const payload = {
    runId,
    provider: run.provider,
    scope: redactText(run.scope ?? ''),
    adapter: run.adapter,
    cliVersion: cliVersionOf(run.adapter),
    observedAt: run.at,
    complete: Boolean(run.complete),
    commands: (run.commands ?? []).map(c => (typeof c === 'object' && c ? { ...c, command: redactText(c.command ?? '') } : c)),
    rows: run.rows,
    patches: CATALOGUE,
  };
  assertNoSecrets(payload, `${run.provider} discovery payload`);
  const b64 = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64');
  const decode = `convert_from(decode('${b64}', 'base64'), 'UTF8')::jsonb`;

  const reconcileSql = payload.complete ? `
WITH payload AS (SELECT ${decode} AS doc),
seen AS (
  SELECT r.kind, r.key
  FROM payload, jsonb_to_recordset(payload.doc->'rows') AS r(kind text, key text, properties jsonb)
),
marked AS (
  UPDATE catalogue.resources res
  SET
    properties = res.properties || COALESCE((SELECT doc->'patches'->res.kind FROM payload), '{}'::jsonb),
    last_run_id = (SELECT doc->>'runId' FROM payload),
    missing_since = COALESCE(res.missing_since, (SELECT (doc->>'observedAt')::timestamptz FROM payload)),
    updated_at = now()
  WHERE res.provider = (SELECT doc->>'provider' FROM payload)
    AND NOT EXISTS (SELECT 1 FROM seen WHERE seen.kind = res.kind AND seen.key = res.key)
    AND (
      res.missing_since IS NULL
      OR (res.properties || COALESCE((SELECT doc->'patches'->res.kind FROM payload), '{}'::jsonb)) IS DISTINCT FROM res.properties
    )
  RETURNING res.kind, res.key
)
UPDATE catalogue.discovery_runs
SET unknown_marked = (SELECT count(*)::integer FROM marked)
WHERE run_id = (SELECT doc->>'runId' FROM payload);
` : '';

  return `BEGIN;
WITH payload AS (SELECT ${decode} AS doc)
INSERT INTO catalogue.discovery_runs (run_id, provider, scope, adapter, cli_version, observed_at, complete, commands, row_count, unknown_marked)
SELECT
  doc->>'runId',
  doc->>'provider',
  doc->>'scope',
  doc->>'adapter',
  doc->>'cliVersion',
  (doc->>'observedAt')::timestamptz,
  (doc->>'complete')::boolean,
  doc->'commands',
  jsonb_array_length(doc->'rows'),
  0
FROM payload;

WITH payload AS (SELECT ${decode} AS doc)
INSERT INTO catalogue.resources (provider, kind, key, properties, last_run_id, observed_at, missing_since, updated_at)
SELECT
  payload.doc->>'provider',
  r.kind,
  r.key,
  r.properties,
  payload.doc->>'runId',
  (payload.doc->>'observedAt')::timestamptz,
  NULL,
  now()
FROM payload, jsonb_to_recordset(payload.doc->'rows') AS r(kind text, key text, properties jsonb)
ON CONFLICT (kind, key) DO UPDATE SET
  provider = EXCLUDED.provider,
  properties = EXCLUDED.properties,
  last_run_id = EXCLUDED.last_run_id,
  observed_at = EXCLUDED.observed_at,
  missing_since = NULL,
  updated_at = now();
${reconcileSql}
SELECT json_build_object(
  'runId', run_id,
  'provider', provider,
  'complete', complete,
  'rowCount', row_count,
  'unknownMarked', unknown_marked,
  'observedAt', to_char(observed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
)::text
FROM catalogue.discovery_runs
WHERE run_id = (${decode})->>'runId';
COMMIT;
`;
}

/** Writes one discovery run to Postgres `inventory` through the provided SQL executor. */
export async function writeDiscoveryRun(execSql, run) {
  const sql = buildWriteRunSql(run);
  const out = await execSql(sql);
  const line = out.trim().split('\n').filter(Boolean).at(-1);
  if (!line) throw new Error('Inventory write returned no summary');
  return JSON.parse(line);
}

/**
 * Returns an SQL executor that connects to the environment's Postgres `inventory` database strictly as
 * `inventory_writer`, reading the role password inside the container from `/run/secrets/inventory_writer_password`
 * so the credential never enters host argv or environment listings.
 */
export function inventoryWriter(env) {
  return sql => new Promise((resolve, reject) => {
    const { Id } = env.postgres();
    const child = spawn('docker', [
      'exec', '-i', Id, 'sh', '-eu', '-c',
      'PGPASSWORD=$(cat /run/secrets/inventory_writer_password) exec psql -h 127.0.0.1 -U inventory_writer -d inventory -v ON_ERROR_STOP=1 -qAtX',
    ], { stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '', stderr = '';
    child.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk; });
    child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk; });
    child.on('error', reject);
    child.on('close', code => code === 0 ? resolve(stdout) : reject(new Error(`inventory_writer psql failed (exit ${code}): ${redactText(stderr.trim())}`)));
    child.stdin.end(sql);
  });
}
