#!/usr/bin/env node
import { lstatSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { applyTargetOption, createTargetDefaults, resolveFoundryClient, UNIFIED_TARGET_USAGE } from '../lib/foundry-target.mjs';
import { redactText } from '../lib/redact.mjs';
import { buildInternalGcsCatalog, INTERNAL_GCS_SOURCES } from '../research-pipeline/gcs-lake/internal-gcs-catalogs.mjs';
import { guards } from '../solution-v3/package/implementation.mjs';

const usage = `node scripts/sync-internal-gcs-catalogs.mjs [--dry-run | --apply]
  No arguments previews the catalog IDs. No GCS or Foundry access in dry-run.
  For one source supply --source <slug> --manifest-uri <gs://bucket/path/file.json>
  --manifest-file <exact local bytes> and --manifest-sha256 <hex> (optional only
  with a matching <sha256>.json filename, which is required for NBA).
  CEX index fields are schema (monday.market_raw.v1 or monday.funding_lake.v1),
  coverageStartUtc, coverageEndUtc, upstreamUpdatedAt, knownAt, venues and parts.
  Each part requires uri, sha256, venues, first_ms and last_ms. Raw parts cover
  one venue per UTC hour. Daily funding parts cover five venues across the index.
  For NBA quote_archive/v1 supply --known-at <UTC> --upstream-updated-at <UTC>.
  Optional --coverage-start <UTC> --coverage-end <UTC> --venues <comma-separated>
  must agree with the manifest. For multiple sources use --manifest-file alone
  with a JSON array of {sourceSlug, manifestUri, manifestSha256, manifestFile,
  upstreamUpdatedAt?, knownAt?}. Each manifestFile names a sibling JSON file.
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
    else throw new Error('Unknown option ' + (arg.match(/^--?[a-zA-Z][a-zA-Z0-9-]*(?==|$)/)?.[0] ?? '(invalid)'));
  }
  if (opts.apply && opts.dryRun) throw new Error('Choose --dry-run or --apply');
  opts.dryRun = !opts.apply;
  return opts;
}

function readManifest(path) {
  try {
    if (!lstatSync(path).isFile()) throw new Error();
    return readFileSync(path);
  } catch { throw new Error('Cannot read --manifest-file as a regular file'); }
}

function buildSources({ pointer, manifestFile }) {
  const bytes = manifestFile ? readManifest(manifestFile) : undefined;
  if (Object.keys(pointer).length) return [buildInternalGcsCatalog(pointer, bytes)];
  if (!bytes) return [];
  let list;
  try { list = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes)); }
  catch { throw new Error('Invalid --manifest-file JSON'); }
  if (!Array.isArray(list) || !list.length || new Set(list.map(p => p?.sourceSlug)).size !== list.length) {
    throw new Error('Use --source for a single manifest or supply a nonempty array of distinct pointers');
  }
  return list.map(p => {
    if (typeof p?.manifestFile !== 'string' || !/^[a-zA-Z0-9_-][a-zA-Z0-9._-]*\.json$/.test(p.manifestFile)) {
      throw new Error('Each pointer requires a sibling manifest file in --manifest-file');
    }
    return buildInternalGcsCatalog(p, readManifest(join(dirname(manifestFile), p.manifestFile)));
  });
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

  let client;
  try { client = await getClient(opts, opts.principal); }
  catch { throw new Error('Cannot initialize Foundry client. Check --foundry-url and --token or --token-file'); }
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
