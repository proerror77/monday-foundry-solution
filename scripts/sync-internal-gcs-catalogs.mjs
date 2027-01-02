#!/usr/bin/env node
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { applyTargetOption, createTargetDefaults, resolveFoundryClient, UNIFIED_TARGET_USAGE } from '../lib/foundry-target.mjs';
import { redactText } from '../lib/redact.mjs';
import { buildInternalGcsCatalog, INTERNAL_GCS_SOURCES } from '../research-pipeline/gcs-lake/internal-gcs-catalogs.mjs';
import { guards } from '../solution-v3/package/implementation.mjs';

const usage = `node scripts/sync-internal-gcs-catalogs.mjs [--dry-run | --apply]
  No arguments previews the catalog IDs. No GCS or Foundry access in dry-run.
  For one source supply --source <slug> --manifest-uri <gs://bucket/path/file.json>
  --manifest-file <local copy of exact index bytes> and/or --manifest-sha256 <hex>
  --known-at <UTC> --upstream-updated-at <UTC> --coverage-start <UTC> --coverage-end <UTC>
  --venues <comma-separated five venue slugs> for funding.
  UTC fields and venues can come from a CEX index. NBA file coverage comes from parts.
  For multiple sources use --manifest-file alone with a JSON array of pointers:
  [{sourceSlug, manifestUri, manifestSha256, coverageStartUtc, coverageEndUtc,
    upstreamUpdatedAt, knownAt, venues?}]. Each digest must identify its own GCS
  manifest. The pointer list itself is never hashed as evidence.
  --principal <name> --env-project <name> --port <number>  Local Compose options
${UNIFIED_TARGET_USAGE}`;

const fields = {
  '--source': 'sourceSlug', '--manifest-uri': 'manifestUri', '--manifest-sha256': 'manifestSha256',
  '--known-at': 'knownAt', '--upstream-updated-at': 'upstreamUpdatedAt',
  '--coverage-start': 'coverageStartUtc', '--coverage-end': 'coverageEndUtc', '--venues': 'venues',
};

export function parseCatalogArgs(argv, env = process.env) {
  const opts = { ...createTargetDefaults(env), principal: 'operator', pointer: {}, apply: false };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const next = () => {
      if (!argv[i + 1] || argv[i + 1].startsWith('-')) throw new Error('Missing value for ' + arg);
      return argv[++i];
    };
    if (applyTargetOption(arg, next, opts)) continue;
    if (Object.hasOwn(fields, arg)) opts.pointer[fields[arg]] = arg === '--venues' ? next().split(',') : next();
    else if (arg === '--manifest-file') opts.manifestFile = next();
    else if (arg === '--principal') opts.principal = next();
    else if (arg === '--env-project') opts.project = next();
    else if (arg === '--port') opts.port = Number(next());
    else if (arg === '--apply') opts.apply = true;
    else if (arg === '--dry-run') opts.dryRun = true;
    else if (arg === '--help' || arg === '-h') opts.help = true;
    else throw new Error('Unknown option ' + arg);
  }
  if (opts.apply && opts.dryRun) throw new Error('Choose --dry-run or --apply');
  opts.dryRun = !opts.apply;
  return opts;
}

function buildSources({ pointer, manifestFile }) {
  const bytes = manifestFile ? readFileSync(manifestFile) : undefined;
  if (Object.keys(pointer).length) return [buildInternalGcsCatalog(pointer, bytes)];
  if (!bytes) return [];
  const list = JSON.parse(bytes.toString('utf8'));
  if (!Array.isArray(list) || !list.length || new Set(list.map(p => p.sourceSlug)).size !== list.length) {
    throw new Error('Use --source for a single manifest or supply a nonempty array of distinct pointers');
  }
  return list.map(p => buildInternalGcsCatalog(p));
}

async function readCatalog(client, sourceId) {
  const page = await client.query({ type: 'HistoricalDataSource', where: { sourceId }, limit: 2 });
  if (!Array.isArray(page?.items) || page.cursor || page.items.length > 1
      || (page.items.length && page.items[0]?.properties?.sourceId !== sourceId)) {
    throw new Error('Ambiguous catalog read for ' + sourceId);
  }
  return page.items[0]?.properties;
}

function matches(current, payload) {
  // Updates preserve the original createdAt and any backfill receipts.
  return current && Object.entries(payload).every(([k, v]) => k === 'createdAt' || isDeepStrictEqual(current[k], v));
}

export async function syncInternalGcsCatalogs(opts, { getClient = resolveFoundryClient } = {}) {
  const dryRun = opts.apply !== true || opts.dryRun === true;
  const sources = buildSources(opts);
  if (!sources.length) {
    if (!dryRun) throw new Error('--apply requires manifest evidence');
    return { dryRun, requiresManifest: true, sources: INTERNAL_GCS_SOURCES };
  }
  for (const payload of sources) {
    if (!await guards.CanRegisterHistoricalDataSource(payload, { principal: { role: 'operator' } })) {
      throw new Error('Catalog metadata rejected for ' + payload.sourceId);
    }
  }
  if (dryRun) return { dryRun, sources };

  const client = await getClient(opts, opts.principal);
  const result = { dryRun, registered: [], unchanged: [] };
  for (const payload of sources) {
    const { sourceId } = payload;
    const current = await readCatalog(client, sourceId);
    if (current && current.status !== 'active') throw new Error('Refusing to reactivate ' + sourceId);
    if (matches(current, payload)) {
      result.unchanged.push(sourceId);
      continue;
    }
    await client.apply('RegisterHistoricalDataSource', payload);
    if (!matches(await readCatalog(client, sourceId), payload)) throw new Error('Readback failed for ' + sourceId);
    result.registered.push(sourceId);
  }
  return result;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseCatalogArgs(process.argv.slice(2));
    console.log(opts.help ? usage : JSON.stringify(await syncInternalGcsCatalogs(opts), null, 2));
  } catch (error) {
    console.error(redactText(error.message));
    process.exitCode = 1;
  }
}
