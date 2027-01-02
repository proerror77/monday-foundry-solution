// Authoritative MondayV3 Ontology vs. Research ETL Storage Boundary for Shadow/Paper Runners.
//
// Architectural Contract (Refined 3-Layer Split):
//   1. Real-Money Ledger (`MarginAccount`, `Balance`, `Position`, `PositionGroup`):
//      ONLY real-money (`LIVE_SMALL` / `LIVE`) exchange accounts & self-custody wallets may ever
//      enter Live MondayV3 Ontology. Simulated virtual accounts/balances (`SIMULATED_LEDGER_FORBIDDEN_SOURCES`)
//      are ALWAYS strictly blocked from Live MondayV3 Ontology under every sink mode and diverted to
//      append-only Research ETL (`evidence/local/shadow-etl/`).
//   2. Objective Market Graph + Bounded Control-Plane Liveness (`--sink=control-plane-v3`):
//      Objective market/event observations (`Underlying`, `Instrument`, `Market`, `MarketRegime`,
//      `Opportunity`, `OpportunityLeg`, opt-in quotes and `market-mid-price` TimeSeries) and bounded O(1) control-plane
//      state (`PlaybookProgram`, non-monetary shadow `Portfolio` grouping container with `navUsd` stripped,
//      `TradingMandate` with `marginAccountRefs: []`, and `:latest`-keyed `ExecutionReceipt` /
//      `ExecutionTelemetry` summaries) may sync to MondayV3 for watchdog/dashboard observability
//      WHILE all raw simulated ledger/fill/equity snapshots are simultaneously persisted to Research ETL.
//   3. Offline Default (`--sink=research-etl`):
//      Writes all shadow records locally to append-only Research ETL with zero Foundry network calls.
//      Raw unpartitioned `--sink=ontology-v3` dumps remain fail-closed rejected.
import { createHash, randomUUID } from 'node:crypto';
import { appendFileSync, mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

export const SHADOW_ETL_SCHEMA_VERSION = 'monday.shadow_etl_snapshot.v1';

/** Simulated virtual-money ledger sources strictly forbidden from Live MondayV3 Ontology under ALL modes. */
export const SIMULATED_LEDGER_FORBIDDEN_SOURCES = Object.freeze([
  'MarginAccountSource',
  'BalanceSource',
  'PositionSource',
  'PositionGroupSource',
]);

/** Simulated monetary TimeSeries syncs that must stay in Research ETL (never mixed with real equity curves). */
export const SIMULATED_MONETARY_TIMESERIES_SYNCS = Object.freeze([
  'portfolio-equity-usd',
  'mandate-net-bps',
]);

/** Control-plane sources eligible for Live MondayV3 ONLY after O(1) bounded-key & non-monetary sanitization. */
export const CONTROL_PLANE_BOUNDED_SOURCES = Object.freeze([
  'PlaybookProgramSource',
  'PortfolioSource',
  'TradingMandateSource',
  'ExecutionReceiptSource',
  'ExecutionTelemetrySource',
]);

/** Full legacy set rejected on raw unpartitioned `--sink=ontology-v3` pushes. */
export const SIMULATED_ONTOLOGY_FORBIDDEN_SOURCES = Object.freeze([
  ...SIMULATED_LEDGER_FORBIDDEN_SOURCES,
  ...CONTROL_PLANE_BOUNDED_SOURCES,
]);

export const ALLOWED_SHADOW_SINKS = Object.freeze([
  'research-etl',
  'control-plane-v3',
]);

const LEDGER_FORBIDDEN_SET = new Set(SIMULATED_LEDGER_FORBIDDEN_SOURCES);
const MONETARY_TS_FORBIDDEN_SET = new Set(SIMULATED_MONETARY_TIMESERIES_SYNCS);
const ALL_SHADOW_FORBIDDEN_SET = new Set(SIMULATED_ONTOLOGY_FORBIDDEN_SOURCES);
const HOURLY_BUCKET_SUFFIX_RE = /:\d{4}-\d{2}-\d{2}T\d{2}$/;
const DIGEST_BOUNDED_RECEIPT_TELEMETRY_RE = /^(src:(?:receipt|telemetry):.+):[a-f0-9]{12,64}$/i;

// Mirror the outgoing V3_DOMAIN_RELATIONS for these standalone runners without
// requiring the engine package. History and time-series refs are not bindings.
const RELATIONS = new Map([
  ['UnderlyingSource', { domain: 'Market', targets: { mutuallyExclusiveRefs: 'Underlying', impliesRefs: 'Underlying' } }],
  ['SettlementUnitSource', { domain: 'Market', targets: { underlyingRef: 'Underlying', custodyVenueRef: 'ExecutionVenue' } }],
  ['TransferCorridorSource', { domain: 'Market', targets: { fromUnitRef: 'SettlementUnit', toUnitRef: 'SettlementUnit' } }],
  ['InstrumentSource', { domain: 'Market', targets: {
    underlyingRef: 'Underlying', quoteUnderlyingRef: 'Underlying', componentInstrumentRefs: 'Instrument', parityPeerRefs: 'Instrument',
  } }],
  ['MarketSource', { domain: 'Market', targets: {
    venueRef: 'ExecutionVenue', instrumentRef: 'Instrument', baseUnitRef: 'SettlementUnit', quoteUnitRef: 'SettlementUnit',
  } }],
  ['MarketRegimeSource', { domain: 'Market', targets: { marketRef: 'Market' } }],
  ['OpportunitySource', { domain: 'Opportunity', targets: { mandateRef: 'TradingMandate', programRef: 'PlaybookProgram' } }],
  ['OpportunityLegSource', { domain: 'Opportunity', targets: { opportunityRef: 'Opportunity', marketRef: 'Market' } }],
  ['PlaybookProgramSource', { domain: 'Strategy', targets: {
    studyRef: 'Study', baselineProgramRef: 'PlaybookProgram', primaryEvaluationRef: 'EvaluationReport',
    targetUnderlyingRefs: 'Underlying', addressedDirectiveRefs: 'LearningDirective',
  } }],
  ['TradingMandateSource', { domain: 'Strategy', targets: {
    programRef: 'PlaybookProgram', portfolioRef: 'Portfolio', marginAccountRefs: 'MarginAccount', targetMarketRefs: 'Market',
    riskPolicyRef: 'RiskPolicy', lastReceiptRef: 'ExecutionReceipt', lastTelemetryRef: 'ExecutionTelemetry',
  } }],
]);

function sha256Json(value) {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}

export function normalizeBoundedLatestKey(rawKey) {
  if (typeof rawKey !== 'string' || !rawKey) return rawKey;
  if (HOURLY_BUCKET_SUFFIX_RE.test(rawKey)) {
    return rawKey.replace(HOURLY_BUCKET_SUFFIX_RE, ':latest');
  }
  if (DIGEST_BOUNDED_RECEIPT_TELEMETRY_RE.test(rawKey)) {
    return rawKey.replace(DIGEST_BOUNDED_RECEIPT_TELEMETRY_RE, '$1:latest');
  }
  return rawKey;
}

function collectCombinedBatches(built) {
  const ordered = Array.isArray(built?.orderedBatches) ? built.orderedBatches : [];
  const shadowExtra = Array.isArray(built?.shadowEtlBatches) && built.shadowEtlBatches !== built.orderedBatches
    ? built.shadowEtlBatches
    : [];
  const bySource = new Map();
  const seenKeysBySource = new Map();
  for (const [source, rows] of [...ordered, ...shadowExtra]) {
    if (!Array.isArray(rows) || rows.length === 0) continue;
    let list = bySource.get(source);
    let seen = seenKeysBySource.get(source);
    if (!list) {
      list = [];
      seen = new Set();
      bySource.set(source, list);
      seenKeysBySource.set(source, seen);
    }
    for (const row of rows) {
      const k = row?.key;
      if (typeof k === 'string' && k) {
        if (seen.has(k)) continue;
        seen.add(k);
      }
      list.push(row);
    }
  }
  return [...bySource.entries()];
}

export function partitionShadowBatchesByStorageBoundary(built) {
  const ordered = collectCombinedBatches(built);
  const etlBatches = [];
  const blockedOntologySources = [];
  const blockedLedgerSources = [];

  for (const [source, rows] of ordered) {
    if (!Array.isArray(rows) || rows.length === 0) continue;
    etlBatches.push([source, rows]);
    if (ALL_SHADOW_FORBIDDEN_SET.has(source)) {
      blockedOntologySources.push({ source, count: rows.length });
    }
    if (LEDGER_FORBIDDEN_SET.has(source)) {
      blockedLedgerSources.push({ source, count: rows.length });
    }
  }

  const rawPrimaryTs = Array.isArray(built?.timeSeriesPoints) ? built.timeSeriesPoints : [];
  const rawExtraTs = Array.isArray(built?.shadowTimeSeriesPoints) && built.shadowTimeSeriesPoints !== built.timeSeriesPoints
    ? built.shadowTimeSeriesPoints
    : [];
  const seenTs = new Set();
  const combinedTs = [];
  for (const pt of [...rawPrimaryTs, ...rawExtraTs]) {
    if (!pt) continue;
    const sig = `${pt.sync}|${pt.seriesId}|${pt.ts}|${pt.value}`;
    if (seenTs.has(sig)) continue;
    seenTs.add(sig);
    combinedTs.push(pt);
  }

  return {
    etlBatches,
    blockedOntologySources,
    blockedLedgerSources,
    timeSeriesPoints: combinedTs,
  };
}

// The original row, including its full quote, stays available for research ETL.
export function withoutMarketQuotes(row) {
  const { bidPrice, askPrice, midPrice, spreadBps, pricingSurface, ...properties } = row.properties;
  return { ...row, properties };
}

/**
 * Sanitize shadow projector batches for `--sink=control-plane-v3`:
 * - Strictly drops all simulated virtual-money ledger sources (`MarginAccountSource`, `BalanceSource`,
 *   `PositionSource`, `PositionGroupSource`) and simulated monetary TimeSeries.
 * - Strips virtual monetary balances (`navUsd`, `equitySeriesRef`, `drawdownPctSeries`, `riskProfile`)
 *   from non-live `PortfolioSource` rows so `TradingMandate.portfolioRef` remains referentially valid
 *   without polluting live net worth.
 * - Clears `marginAccountRefs: []` and strips `netBpsSeriesRef` on non-live `TradingMandateSource` rows.
 * - Collapses hourly `ExecutionReceiptSource` / `ExecutionTelemetrySource` keys into bounded O(1) `:latest`
 *   keys and updates `TradingMandate.lastReceiptRef` / `lastTelemetryRef` to match.
 */
export function buildSanitizedControlPlaneV3Batches(built, { pushFoundryMarketQuotes = false } = {}) {
  const combined = collectCombinedBatches(built);
  const controlPlaneBatches = [];
  const strippedLedgerSources = [];
  let boundedKeyRewrites = 0;

  for (const [source, rows] of combined) {
    if (LEDGER_FORBIDDEN_SET.has(source)) {
      strippedLedgerSources.push({ source, count: rows.length });
      continue;
    }

    if (source === 'MarketRegimeSource' && !pushFoundryMarketQuotes) {
      controlPlaneBatches.push([source, rows.map(withoutMarketQuotes)]);
      continue;
    }

    if (source === 'PortfolioSource') {
      const sanitized = rows.map((row) => {
        const props = { ...(row.properties || {}) };
        if (props.kind !== 'live') {
          delete props.navUsd;
          delete props.equitySeriesRef;
          delete props.drawdownPctSeries;
          delete props.riskProfile;
        }
        return { ...row, properties: props };
      });
      controlPlaneBatches.push([source, sanitized]);
      continue;
    }

    if (source === 'TradingMandateSource') {
      const sanitized = rows.map((row) => {
        const props = { ...(row.properties || {}) };
        if (props.environment !== 'live' && props.environment !== 'live_small') {
          props.marginAccountRefs = [];
          delete props.netBpsSeriesRef;
          if (typeof props.lastReceiptRef === 'string') {
            const nextReceipt = normalizeBoundedLatestKey(props.lastReceiptRef);
            if (nextReceipt !== props.lastReceiptRef) boundedKeyRewrites += 1;
            props.lastReceiptRef = nextReceipt;
          }
          if (typeof props.lastTelemetryRef === 'string') {
            const nextTel = normalizeBoundedLatestKey(props.lastTelemetryRef);
            if (nextTel !== props.lastTelemetryRef) boundedKeyRewrites += 1;
            props.lastTelemetryRef = nextTel;
          }
        }
        return { ...row, properties: props };
      });
      controlPlaneBatches.push([source, sanitized]);
      continue;
    }

    if (source === 'ExecutionReceiptSource' || source === 'ExecutionTelemetrySource') {
      const dedupByKey = new Map();
      for (const row of rows) {
        const nextKey = normalizeBoundedLatestKey(row.key);
        if (nextKey !== row.key) boundedKeyRewrites += 1;
        const props = { ...(row.properties || {}) };
        if (typeof props.receiptId === 'string') {
          props.receiptId = normalizeBoundedLatestKey(props.receiptId);
        }
        if (typeof props.telemetryId === 'string') {
          props.telemetryId = normalizeBoundedLatestKey(props.telemetryId);
        }
        dedupByKey.set(nextKey, { ...row, key: nextKey, properties: props });
      }
      controlPlaneBatches.push([source, [...dedupByKey.values()]]);
      continue;
    }

    controlPlaneBatches.push([source, rows]);
  }

  const rawTs = Array.isArray(built?.timeSeriesPoints) ? built.timeSeriesPoints : [];
  const marketTimeSeriesPoints = rawTs.filter(
    (pt) => pt && !MONETARY_TS_FORBIDDEN_SET.has(pt.sync) && !LEDGER_FORBIDDEN_SET.has(pt.datasource),
  );

  return {
    controlPlaneBatches,
    strippedLedgerSources,
    boundedKeyRewrites,
    marketTimeSeriesPoints,
  };
}

export function assertControlPlaneV3Sanitized(sanitized, { stream = 'unknown-shadow' } = {}) {
  for (const [source, rows] of sanitized?.controlPlaneBatches || []) {
    if (LEDGER_FORBIDDEN_SET.has(source)) {
      throw new Error(
        `Ontology storage boundary violation [${stream}]: forbidden simulated ledger source ${source}(${rows.length}) leaked into control-plane-v3 batch`,
      );
    }
    if (source === 'PortfolioSource') {
      for (const row of rows) {
        if (row?.properties?.kind !== 'live' && row?.properties?.navUsd !== undefined) {
          throw new Error(
            `Ontology storage boundary violation [${stream}]: non-live Portfolio ${row.key} must not write virtual navUsd into MondayV3`,
          );
        }
      }
    }
    if (source === 'TradingMandateSource') {
      for (const row of rows) {
        const env = row?.properties?.environment;
        const refs = row?.properties?.marginAccountRefs;
        if (env !== 'live' && env !== 'live_small' && Array.isArray(refs) && refs.length > 0) {
          throw new Error(
            `Ontology storage boundary violation [${stream}]: non-live TradingMandate ${row.key} must not link simulated MarginAccounts`,
          );
        }
      }
    }
  }
}

export function assertShadowOntologyWriteBlocked(built, { sink = 'research-etl', stream = 'unknown-shadow' } = {}) {
  if (sink === 'research-etl') {
    return { mode: 'research-etl', sanitized: null };
  }
  if (sink === 'control-plane-v3') {
    const sanitized = buildSanitizedControlPlaneV3Batches(built);
    assertControlPlaneV3Sanitized(sanitized, { stream });
    return { mode: 'control-plane-v3', sanitized };
  }
  const { blockedOntologySources } = partitionShadowBatchesByStorageBoundary(built);
  const names = blockedOntologySources.map((b) => `${b.source}(${b.count})`).join(', ') || 'shadow_batches';
  throw new Error(
    `Ontology storage boundary violation [${stream}]: refusing raw '${sink}' write of simulated shadow records [${names}] into live MondayV3 Ontology; use --sink=research-etl or --sink=control-plane-v3`,
  );
}

export function resolveShadowSinkMode(argv = process.argv.slice(2), env = process.env) {
  const sinkArg = argv.find((a) => a.startsWith('--sink='));
  const sink = (sinkArg ? sinkArg.slice('--sink='.length) : (env.SHADOW_SINK || 'research-etl')).trim();
  const outArg = argv.find((a) => a.startsWith('--etl-dir='));
  const etlDir = resolve(
    outArg ? outArg.slice('--etl-dir='.length) : (env.SHADOW_ETL_DIR || 'evidence/local/shadow-etl'),
  );
  return { sink, etlDir };
}

export function writeShadowResearchEtlSnapshot(built, { stream, etlDir, host = null } = {}) {
  if (!stream || typeof stream !== 'string') {
    throw new Error('writeShadowResearchEtlSnapshot requires a non-empty stream name');
  }
  const baseDir = resolve(etlDir || 'evidence/local/shadow-etl');
  const streamDir = join(baseDir, stream);
  mkdirSync(streamDir, { recursive: true });

  const { etlBatches, blockedOntologySources, blockedLedgerSources, timeSeriesPoints } =
    partitionShadowBatchesByStorageBoundary(built);

  const nowIso = built?.nowIso || new Date().toISOString();
  const recordBody = {
    schemaVersion: SHADOW_ETL_SCHEMA_VERSION,
    stream,
    host,
    recordedAt: nowIso,
    sourceUpdatedAt: built?.updatedAt ?? null,
    ontologyVersionTarget: built?.ontologyVersion ?? null,
    programId: built?.programId ?? null,
    receiptId: built?.receiptId ?? null,
    ontologyWriteBlocked: true,
    redirectedSources: blockedOntologySources,
    blockedLedgerSources,
    batches: Object.fromEntries(etlBatches),
    timeSeriesPoints,
  };
  const snapshotDigest = sha256Json(recordBody);
  const record = { ...recordBody, snapshotDigest };

  const snapshotPath = join(streamDir, `snapshot-${snapshotDigest.slice(0, 16)}.json`);
  const ledgerPath = join(streamDir, 'snapshots.jsonl');
  mkdirSync(dirname(snapshotPath), { recursive: true });
  writeFileSync(snapshotPath, `${JSON.stringify(record, null, 2)}\n`, 'utf8');
  appendFileSync(ledgerPath, `${JSON.stringify({ recordedAt: nowIso, snapshotDigest, receiptId: record.receiptId })}\n`, 'utf8');

  return {
    ok: true,
    sink: 'research-etl',
    ontologyWriteBlocked: true,
    stream,
    snapshotDigest,
    snapshotPath,
    ledgerPath,
    redirectedSourceCount: blockedOntologySources.length,
    blockedLedgerSourceCount: blockedLedgerSources.length,
    totalRows: etlBatches.reduce((acc, [, rows]) => acc + rows.length, 0),
    timeSeriesPointCount: timeSeriesPoints.length,
  };
}

export async function defaultFoundryPost(baseUrl, token, path, body, fetchImpl = fetch) {
  const res = await fetchImpl(`${baseUrl}${path}`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(30_000),
  });
  const payload = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(`POST ${path} failed (${res.status}): ${JSON.stringify(payload)}`);
    err.status = res.status;
    throw err;
  }
  return payload;
}

// Confirm each dependent deletion before submitting the next one. Independent
// upserts may queue together, but all must be indexed before reconciliation.
export async function submitIndexedBatches({
  batches, tombstones = [], batchPrefix, observedAt, stream, foundryUrl, token, org, ontology, fetchImpl,
}) {
  const scope = { _organization: org, ...(ontology ? { _ontology: ontology } : {}) };
  const submit = async (source, rows, deleted) => {
    const res = await defaultFoundryPost(foundryUrl, token, '/ontology/services/submit_stream_batch', {
      source, stream, mode: 'stream', observedAt, rows, deleted, ...scope,
      batchId: `${batchPrefix}-${source}${deleted.length ? '-delete' : ''}`,
    }, fetchImpl);
    const txId = res?.transactionId || res?.id;
    if (typeof txId !== 'string' || !txId.trim()) {
      throw new Error(`submit_stream_batch for ${source} returned no valid transactionId or id`);
    }
    return { source, count: rows.length, deletedCount: deleted.length, txId, state: res.state };
  };
  const confirm = async (item) => {
    let state;
    for (let attempt = 0; attempt < 80; attempt += 1) {
      const last = await defaultFoundryPost(foundryUrl, token, '/ontology/services/index_status', {
        id: item.txId, ...scope,
      }, fetchImpl);
      state = last?.state || last?.status;
      if (!state || state === 'applied' || state === 'failed' || state === 'canceled') break;
      await delay(300);
    }
    if (state !== 'applied') {
      throw new Error(`Batch ${item.source} (${item.txId}) ended in state=${state || 'unknown'}`);
    }
    item.finalState = state;
  };

  const retired = [];
  for (const [source, keys] of tombstones) {
    if (!keys.length) continue;
    const item = await submit(source, [], keys);
    await confirm(item);
    retired.push(item);
  }
  const upserts = [];
  for (const [source, rows] of batches) {
    if (rows.length) upserts.push(await submit(source, rows, []));
  }
  for (const item of upserts) await confirm(item);
  return [...retired, ...upserts];
}

function relationTargets(source, properties) {
  const targets = [];
  for (const [field, type] of Object.entries(RELATIONS.get(source).targets)) {
    const value = properties?.[field];
    if (!value) continue;
    const ids = field.endsWith('Refs') ? value : [value];
    if (!Array.isArray(ids)) throw new Error(`Invalid relation targets for ${source}.${field}`);
    for (const id of ids) targets.push({ type, id });
  }
  return targets;
}

// Selected-key reconciliation requires every referenced object to be readable.
// Resolve forward references across the entire sanitized push before any writes.
export async function preflightRelationTargets({ batches, foundryUrl, token, org, ontology, fetchImpl }) {
  const supplied = new Set();
  for (const [source, rows] of batches) {
    for (const { key } of rows) supplied.add(`${source}:${key}`);
  }
  const external = new Map();
  for (const [source, rows] of batches) {
    if (!RELATIONS.has(source)) continue;
    for (const { key, properties } of rows) {
      const targets = relationTargets(source, properties);
      if (targets.length > 256) throw new Error(`Too many relation targets for ${source}(${key})`);
      for (const target of targets) {
        const ref = `${target.type}Source:${target.id}`;
        if (!supplied.has(ref)) external.set(ref, target);
      }
    }
  }
  const check = async (object) => {
    const label = `${object.type}(${object.id})`;
    try {
      const result = await defaultFoundryPost(foundryUrl, token, '/ontology/services/read_object', {
        object, _organization: org, ...(ontology ? { _ontology: ontology } : {}),
      }, fetchImpl);
      if (result?.ref?.type !== object.type || result.ref.id !== object.id) return label;
    } catch (err) {
      if (err.status === 403 || err.status === 404) return `${label} (HTTP ${err.status})`;
      throw new Error(`Cannot verify Foundry prerequisite ${label}`, { cause: err });
    }
  };
  // A large universe can share many external markets across mandates.
  const objects = [...external.values()];
  const missing = [];
  for (let i = 0; i < objects.length; i += 8) {
    const results = await Promise.all(objects.slice(i, i + 8).map(check));
    missing.push(...results.filter(Boolean));
  }
  if (missing.length) {
    throw new Error(`Missing or inaccessible Foundry prerequisites: ${missing.join(', ')}`);
  }
}

// The handler allows 32 unique sources and 256 targets per action. A single
// shadow mandate can reference dozens of markets, so bound both dimensions.
function* relationKeyChunks(source, rows) {
  const seen = new Set();
  let keys = [];
  let targets = 0;
  for (const { key, properties } of rows) {
    if (typeof key !== 'string' || !key.trim() || seen.has(key)) continue;
    seen.add(key);
    const count = relationTargets(source, properties).length;
    if (keys.length && (keys.length === 32 || targets + count > 256)) {
      yield keys;
      keys = [];
      targets = 0;
    }
    keys.push(key);
    targets += count;
  }
  if (keys.length) yield keys;
}

export async function relateSubmittedBatches({ batches, foundryUrl, token, org, ontology, stream, fetchImpl }) {
  const relateSummary = {};
  for (const [source, rows] of batches) {
    const domain = RELATIONS.get(source)?.domain;
    if (!domain) continue;
    const type = source.slice(0, -'Source'.length);
    for (const objectIds of relationKeyChunks(source, rows)) {
      const out = await defaultFoundryPost(foundryUrl, token, '/ontology/actions', {
        action: 'RelateV3DomainRecords',
        input: { domain, objectTypes: [type], objectIds },
        requestId: `${stream}-relate-${type}-${randomUUID()}`,
        organization: org,
        ...(ontology ? { ontology } : {}),
      }, fetchImpl);
      relateSummary[domain] = out?.status || out?.outcome || 'ok';
    }
  }
  return relateSummary;
}

/**
 * Push sanitized O(1) control-plane & objective market-graph batches to Live MondayV3 while
 * guaranteeing all simulated virtual accounts/balances/fills/equity series stay strictly in
 * append-only Research ETL.
 */
export async function pushSanitizedControlPlaneToV3({
  foundryUrl,
  token,
  built,
  stream,
  etlDir,
  host = null,
  org = 'monday',
  ontology = 'MondayV3',
  fetchImpl = fetch,
  pushFoundryTimeSeries = false,
  pushFoundryMarketQuotes = false,
}) {
  const sanitized = buildSanitizedControlPlaneV3Batches(built, { pushFoundryMarketQuotes });
  assertControlPlaneV3Sanitized(sanitized, { stream });

  const etlReceipt = writeShadowResearchEtlSnapshot(built, { stream, etlDir, host });
  await preflightRelationTargets({
    batches: sanitized.controlPlaneBatches, foundryUrl, token, org, ontology, fetchImpl,
  });
  const nowIso = built?.nowIso || new Date().toISOString();
  const runTag = nowIso.replace(/[-:]/g, '').replace(/\.\d+Z$/, 'Z');
  const submitted = await submitIndexedBatches({
    batches: sanitized.controlPlaneBatches, batchPrefix: `${stream}-cp-${runTag}`, observedAt: nowIso,
    stream, foundryUrl, token, org, ontology, fetchImpl,
  });

  let timeSeriesIngested = 0;
  for (const pt of sanitized.marketTimeSeriesPoints) {
    if (pt.sync === 'market-mid-price' && !pushFoundryTimeSeries) continue;
    if (!Number.isFinite(pt.value)) continue;
    await defaultFoundryPost(foundryUrl, token, '/ontology/services/ingest_time_series', {
      sync: pt.sync,
      ...(pt.datasource ? { datasource: pt.datasource } : {}),
      seriesId: pt.seriesId,
      points: [{ ts: pt.ts, value: pt.value }],
      _organization: org,
      ...(ontology ? { _ontology: ontology } : {}),
    }, fetchImpl);
    timeSeriesIngested += 1;
  }

  const relateSummary = await relateSubmittedBatches({
    batches: sanitized.controlPlaneBatches, foundryUrl, token, org, ontology, stream, fetchImpl,
  });

  return {
    ok: true,
    sink: 'control-plane-v3',
    stream,
    strippedLedgerSources: sanitized.strippedLedgerSources,
    boundedKeyRewrites: sanitized.boundedKeyRewrites,
    submitted,
    timeSeriesIngested,
    relateSummary,
    etlReceipt,
  };
}
