import assert from 'node:assert/strict';
import test from 'node:test';
import {
  edits,
  guards,
  queries,
  validateProtectedWindowBoundaryRecord,
} from '../../solution-v3/handlers/index.mjs';
import {
  PMXT_TELONEX_AUDITED_INDEX_SHA256,
  PMXT_TELONEX_DATASET_FAMILY,
  PMXT_TELONEX_KNOWN_ISSUES,
  PMXT_TELONEX_LOCAL_MIRROR_LAYOUTS,
  PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS,
  PMXT_TELONEX_SOURCE_ID,
  PMXT_TELONEX_SOURCE_SLUG,
  assertPmxtTelonexDownloadAllowed,
  buildPmxtTelonexBoundaryProjection,
  buildPmxtTelonexSourcePayload,
} from './pmxt-telonex-l2-catalog.mjs';
import {
  SII_POLYMARKET_APPROX_TOTAL_ROWS,
  SII_POLYMARKET_AUDITED_INDEX_SHA256,
  SII_POLYMARKET_COVERAGE_END_UTC,
  SII_POLYMARKET_COVERAGE_START_UTC,
  SII_POLYMARKET_DATASET_FAMILY,
  SII_POLYMARKET_EXACT_TOTAL_ROWS,
  SII_POLYMARKET_KNOWN_ISSUES,
  SII_POLYMARKET_LAST_BLOCK,
  SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS,
  SII_POLYMARKET_RELEASE_DATE,
  SII_POLYMARKET_RELEASE_TAG,
  SII_POLYMARKET_SOURCE_ID,
  SII_POLYMARKET_SOURCE_SLUG,
  SII_POLYMARKET_TABLES,
  SII_POLYMARKET_TOTAL_SIZE_GB,
  assertSiiDownloadAllowed,
  buildSiiBackfillReceiptPayload,
  buildSiiPolymarketBoundaryProjection,
  buildSiiPolymarketSourcePayload,
} from './sii-polymarket-catalog.mjs';

function makeMockGraph(initialEntries = {}) {
  const store = new Map();
  const markedRowsRead = [];
  for (const [k, props] of Object.entries(initialEntries)) {
    const idx = k.indexOf(':');
    const type = k.slice(0, idx);
    const id = k.slice(idx + 1);
    store.set(k, {
      ref: { type, id },
      revision: 1,
      properties: structuredClone(props),
    });
  }

  const evalPred = (props, pred) => {
    if (!pred) return true;
    if (pred.op === 'all') return (pred.predicates ?? []).every((p) => evalPred(props, p));
    if (pred.op === 'not') return !evalPred(props, pred.predicate);
    if (pred.op === 'contains') {
      const arr = props?.[pred.property];
      return Array.isArray(arr) && arr.includes(pred.value);
    }
    return true;
  };

  const objects = {
    async read(ref) {
      const key = `${ref.type}:${ref.id}`;
      const doc = store.get(key);
      if (!doc) throw new Error(`NotFound: ${key}`);
      if ((doc.properties?.markings ?? []).length > 0) markedRowsRead.push(key);
      return structuredClone(doc);
    },
    async create(ref, props) {
      const key = `${ref.type}:${ref.id}`;
      if (store.has(key)) throw new Error(`AlreadyExists: ${key}`);
      store.set(key, { ref: structuredClone(ref), revision: 1, properties: structuredClone(props) });
    },
    async edit(ref, rev, props) {
      const key = `${ref.type}:${ref.id}`;
      const existing = store.get(key);
      if (!existing) throw new Error(`NotFound: ${key}`);
      if (existing.revision !== rev) throw new Error(`RevisionConflict: ${key}`);
      store.set(key, {
        ref: structuredClone(ref),
        revision: rev + 1,
        properties: { ...structuredClone(existing.properties), ...structuredClone(props) },
      });
    },
    async query({ type, where = {}, filter = null } = {}) {
      const items = [];
      for (const [key, doc] of store.entries()) {
        if (type && doc.ref.type !== type) continue;
        let matchesWhere = true;
        for (const [wk, wv] of Object.entries(where ?? {})) {
          if (doc.properties?.[wk] !== wv) {
            matchesWhere = false;
            break;
          }
        }
        if (!matchesWhere) continue;
        if (filter && !evalPred(doc.properties, filter)) continue;
        if ((doc.properties?.markings ?? []).length > 0) markedRowsRead.push(key);
        items.push(structuredClone(doc));
      }
      return { items, cursor: null };
    },
  };

  const makeEditCtx = (role = 'operator') => ({
    principal: { role, actorOwner: role, organizationRole: role === 'operator' ? 'admin' : 'member' },
    edit: (_ref, fn) => fn(objects),
  });

  return { store, objects, markedRowsRead, makeEditCtx };
}

test('SII Polymarket catalog metadata matches official release v2026-12-24.1 and encodes all required caveats', () => {
  const payload = buildSiiPolymarketSourcePayload();
  assert.equal(payload.sourceId, 'gov:hist-src:sii-polymarket-data');
  assert.equal(payload.sourceSlug, 'sii-polymarket-data');
  assert.equal(payload.datasetFamily, 'monday.polymarket_onchain.v1');
  assert.equal(payload.licenseSpdx, 'MIT');
  assert.equal(payload.coverageStartUtc, '2022-11-21T00:00:00.000Z');
  assert.equal(payload.coverageEndUtc, '2026-12-23T23:59:59.000Z');
  assert.match(payload.indexSha256, /^[a-f0-9]{64}$/);
  assert.equal(payload.indexSha256, SII_POLYMARKET_AUDITED_INDEX_SHA256);
  assert.deepEqual(payload.supportedVenues, ['polymarket']);
  assert.ok(payload.excludedVenues.includes('kalshi'));
  assert.ok(payload.excludedVenues.includes('bybit'));

  // Official table inventory verification (6 tables, 316 GB, ~7.52B rows, last block 99576580)
  assert.equal(SII_POLYMARKET_RELEASE_TAG, 'v2026-12-24.1');
  assert.equal(SII_POLYMARKET_RELEASE_DATE, '2026-12-24');
  assert.equal(SII_POLYMARKET_LAST_BLOCK, 99_576_580);
  assert.equal(SII_POLYMARKET_TOTAL_SIZE_GB, 316);
  assert.equal(SII_POLYMARKET_APPROX_TOTAL_ROWS, 7_520_000_000);
  assert.equal(SII_POLYMARKET_TABLES.length, 6);
  const sumRows = SII_POLYMARKET_TABLES.reduce((acc, t) => acc + t.rowCount, 0);
  assert.equal(sumRows, SII_POLYMARKET_EXACT_TOTAL_ROWS);
  assert.deepEqual(
    SII_POLYMARKET_TABLES.map((t) => t.fileName),
    ['trades.parquet', 'orderfilled.parquet', 'markets.parquet', 'quant.parquet', 'users.parquet', 'combos.parquet'],
  );

  // All 4 mandatory SII caveats encoded in knownIssuesJson
  const issues = JSON.parse(payload.knownIssuesJson);
  const issueIds = new Set(issues.map((i) => i.issueId));
  for (const requiredId of [
    'SII-NO-L2-QUOTES',
    'SII-COMBOS-INCREMENTAL-GAP',
    'SII-ZERO-ROUNDED-QUANT-DROP',
    'SII-POLYGON-SETTLEMENT-TIMESTAMPS',
  ]) {
    assert.ok(issueIds.has(requiredId), `Missing required SII caveat ${requiredId}`);
  }
  assert.equal(SII_POLYMARKET_KNOWN_ISSUES.length, issues.length);

  // Partitioning contract enforces forbidMixedProtectedBundle & no cross-market substitution & >= 24h purge
  const partSpec = JSON.parse(payload.partitioningSpecJson);
  assert.equal(partSpec.forbidMixedProtectedBundle, true);
  assert.equal(partSpec.crossMarketSubstitutionAllowed, false);
  assert.ok(partSpec.minPurgeGapSeconds >= 86_400);
});

test('PMXT & Telonex L2 catalog metadata matches MondayV3 contract and explicitly excludes upstream LGPL code', () => {
  const payload = buildPmxtTelonexSourcePayload();
  assert.equal(payload.sourceId, 'gov:hist-src:pmxt-telonex-l2');
  assert.equal(payload.sourceSlug, 'pmxt-telonex-l2');
  assert.equal(payload.datasetFamily, 'monday.polymarket_l2_book.v1');
  assert.equal(payload.licenseSpdx, 'MIT');
  assert.match(payload.indexSha256, /^[a-f0-9]{64}$/);
  assert.equal(payload.indexSha256, PMXT_TELONEX_AUDITED_INDEX_SHA256);
  assert.deepEqual(payload.supportedVenues, ['polymarket']);
  assert.ok(payload.excludedVenues.includes('kalshi'));

  const issues = JSON.parse(payload.knownIssuesJson);
  const issueIds = new Set(issues.map((i) => i.issueId));
  assert.ok(issueIds.has('PMXT-TELONEX-VENDOR-L2-BOUNDARY'));
  assert.ok(issueIds.has('UPSTREAM-LGPL-CODE-EXCLUDED'));
  assert.equal(PMXT_TELONEX_KNOWN_ISSUES.length, issues.length);

  assert.equal(PMXT_TELONEX_LOCAL_MIRROR_LAYOUTS.pmxt.upstreamCodeImported, false);
  assert.equal(PMXT_TELONEX_LOCAL_MIRROR_LAYOUTS.telonex.upstreamCodeImported, false);

  const series = JSON.parse(payload.supportedSeriesJson);
  const seriesPaths = new Set(series.map((s) => s.seriesPath));
  assert.ok(seriesPaths.has('pmxt/polymarket/l2-book-deltas'));
  assert.ok(seriesPaths.has('telonex/polymarket/l2-book-deltas'));
  assert.ok(seriesPaths.has('telonex/polymarket/clob-trade-ticks'));
});

test('Both SII and PMXT/Telonex payloads + boundary projections pass REAL MondayV3 guards, edits, idempotency, and QueryHistoricalDataSources', async () => {
  const siiPayload = buildSiiPolymarketSourcePayload();
  const siiBoundary = buildSiiPolymarketBoundaryProjection();
  const pmxtPayload = buildPmxtTelonexSourcePayload();
  const pmxtBoundary = buildPmxtTelonexBoundaryProjection();

  // Validate boundary projections independently
  assert.equal(validateProtectedWindowBoundaryRecord(siiBoundary.validationSplitProperties).ok, true);
  assert.equal(validateProtectedWindowBoundaryRecord(pmxtBoundary.validationSplitProperties).ok, true);
  assert.equal(siiBoundary.actionInput.datasetFamily, SII_POLYMARKET_DATASET_FAMILY);
  assert.equal(pmxtBoundary.actionInput.datasetFamily, PMXT_TELONEX_DATASET_FAMILY);

  // Seed graph with a real SEALED_HOLDOUT row to prove MAC zero-taint (0 marked rows read!)
  const graph = makeMockGraph({
    'ValidationSplit:src:split:pm-secret-holdout-01': {
      splitId: 'src:split:pm-secret-holdout-01',
      title: 'Secret Holdout',
      datasetFamily: SII_POLYMARKET_DATASET_FAMILY,
      role: 'sealed_holdout',
      frozen: true,
      rangeFrom: '2026-11-01T00:00:00.000Z',
      rangeTo: '2026-12-31T23:59:59.000Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
  });

  const evalCtx = { principal: { actorOwner: 'independent-evaluator' } };
  const opGuardCtx = { objects: graph.objects, principal: { role: 'operator', organizationRole: 'admin' } };

  // 1. Register both ProtectedWindowBoundary projections
  assert.equal(await guards.CanRegisterProtectedWindowBoundary(siiBoundary.actionInput, evalCtx), true);
  assert.equal(await guards.CanRegisterProtectedWindowBoundary(pmxtBoundary.actionInput, evalCtx), true);
  await edits.RegisterProtectedWindowBoundary(siiBoundary.actionInput, graph.makeEditCtx('independent-evaluator'));
  await edits.RegisterProtectedWindowBoundary(pmxtBoundary.actionInput, graph.makeEditCtx('independent-evaluator'));

  // 2. Register both HistoricalDataSource catalogs with operator steward & prove 0 marked rows read
  assert.equal(await guards.CanRegisterHistoricalDataSource(siiPayload, opGuardCtx), true);
  assert.equal(await guards.CanRegisterHistoricalDataSource(pmxtPayload, opGuardCtx), true);
  assert.deepEqual(graph.markedRowsRead, [], 'Guards must never scan marked SEALED_HOLDOUT rows');

  // Unauthorized principal (research-agent) must be rejected fail-closed
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(siiPayload, { objects: graph.objects, principal: { role: 'research-agent' } }),
    false,
  );

  await edits.RegisterHistoricalDataSource(siiPayload, graph.makeEditCtx('operator'));
  await edits.RegisterHistoricalDataSource(pmxtPayload, graph.makeEditCtx('operator'));
  assert.equal((await graph.objects.read({ type: 'HistoricalDataSource', id: SII_POLYMARKET_SOURCE_ID })).revision, 1);
  assert.equal((await graph.objects.read({ type: 'HistoricalDataSource', id: PMXT_TELONEX_SOURCE_ID })).revision, 1);

  // Idempotent re-run produces zero revision drift
  await edits.RegisterHistoricalDataSource(siiPayload, graph.makeEditCtx('operator'));
  await edits.RegisterHistoricalDataSource(pmxtPayload, graph.makeEditCtx('operator'));
  assert.equal((await graph.objects.read({ type: 'HistoricalDataSource', id: SII_POLYMARKET_SOURCE_ID })).revision, 1);
  assert.equal((await graph.objects.read({ type: 'HistoricalDataSource', id: PMXT_TELONEX_SOURCE_ID })).revision, 1);

  // 3. QueryHistoricalDataSources discovers both Polymarket sources & rejects Kalshi/Bybit without substitution
  const pmQuery = await queries.QueryHistoricalDataSources(
    { asOf: '2026-12-28T01:00:00.000Z', venue: 'polymarket' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(pmQuery.boundaryGate.ok, true);
  assert.equal(pmQuery.matchingCount, 2);
  assert.deepEqual(
    pmQuery.sources.map((s) => s.sourceSlug).sort(),
    [PMXT_TELONEX_SOURCE_SLUG, SII_POLYMARKET_SOURCE_SLUG].sort(),
  );

  const kalshiQuery = await queries.QueryHistoricalDataSources(
    { asOf: '2026-12-28T01:00:00.000Z', venue: 'kalshi' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(kalshiQuery.matchingCount, 0);
  assert.equal(kalshiQuery.unsupportedVenueRejections.length, 2);
  assert.ok(kalshiQuery.unsupportedVenueRejections.every((r) => r.crossMarketSubstitutionAllowed === false));

  // 4. Record metadata-only backfill receipt on safe 2026-07 slice & block 2026-08/2026-09 protected slices
  const safeReceipt = buildSiiBackfillReceiptPayload({
    seriesPath: 'sii-monthly/quant',
    partitionPeriod: '2026-07',
    symbol: 'POLYMARKET',
    partitionSha256: 'a'.repeat(64),
    stagedOutputSha256: 'b'.repeat(64),
    gapStartUtc: '2026-07-05T00:00:00.000Z',
    gapEndUtc: '2026-07-06T00:00:00.000Z',
    filledSlotCount: 1200,
    conflictCount: 2,
    preservedAuthoritativeCount: 2,
    quarantinedAnomalyCount: 1,
    conflictTimestamps: ['2026-07-05T04:00:00.000Z', '2026-07-05T08:00:00.000Z'],
    remainingGaps: [],
    recordedAt: '2026-12-28T00:30:00.000Z',
    boundaryProjections: [siiBoundary],
  });

  const researchGuardCtx = { objects: graph.objects, principal: { role: 'research-agent' } };
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt(safeReceipt, researchGuardCtx), true);
  await edits.RecordHistoricalBackfillReceipt(safeReceipt, graph.makeEditCtx('research-agent'));
  const storedAfterReceipt = await graph.objects.read({ type: 'HistoricalDataSource', id: SII_POLYMARKET_SOURCE_ID });
  assert.equal(storedAfterReceipt.properties.backfillReceiptCount, 1);

  // Idempotent replay does not duplicate receipt or bump revision
  const revAfterFirstReceipt = storedAfterReceipt.revision;
  await edits.RecordHistoricalBackfillReceipt(safeReceipt, graph.makeEditCtx('research-agent'));
  const storedAfterReplay = await graph.objects.read({ type: 'HistoricalDataSource', id: SII_POLYMARKET_SOURCE_ID });
  assert.equal(storedAfterReplay.revision, revAfterFirstReceipt);
  assert.equal(storedAfterReplay.properties.backfillReceiptCount, 1);

  // Protected 2026-08 partition (violates 24h purge before 2026-09-01) MUST fail in MondayV3 guard!
  const augReceiptNoPrecheck = buildSiiBackfillReceiptPayload({
    seriesPath: 'sii-monthly/quant',
    partitionPeriod: '2026-08',
    symbol: 'POLYMARKET',
    partitionSha256: 'c'.repeat(64),
    stagedOutputSha256: 'd'.repeat(64),
    gapStartUtc: '2026-08-10T00:00:00.000Z',
    gapEndUtc: '2026-08-11T00:00:00.000Z',
    recordedAt: '2026-12-28T00:30:00.000Z',
  });
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt(augReceiptNoPrecheck, researchGuardCtx),
    false,
    '2026-08 monthly partition touches 2026-09-01 within 24h purge margin and must fail closed',
  );

  // Direct overlap 2026-11 sealed holdout MUST fail in MondayV3 guard!
  const novReceiptNoPrecheck = buildSiiBackfillReceiptPayload({
    seriesPath: 'sii-monthly/quant',
    partitionPeriod: '2026-11',
    symbol: 'POLYMARKET',
    partitionSha256: 'e'.repeat(64),
    stagedOutputSha256: 'f'.repeat(64),
    gapStartUtc: '2026-11-10T00:00:00.000Z',
    gapEndUtc: '2026-11-11T00:00:00.000Z',
    recordedAt: '2026-12-28T00:30:00.000Z',
  });
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt(novReceiptNoPrecheck, researchGuardCtx),
    false,
    '2026-11 monthly partition overlaps sealed holdout and must fail closed',
  );

  assert.deepEqual(graph.markedRowsRead, [], 'Entire catalog + receipt workflow must read 0 marked rows');
});

test('Fail-closed pre-download ProtectedWindowBoundary gates block missing, expired, tampered, overlapping, and purge-violating windows', () => {
  const siiBoundary = buildSiiPolymarketBoundaryProjection();
  const pmxtBoundary = buildPmxtTelonexBoundaryProjection();

  // Safe pre-boundary slice passes
  assert.equal(
    assertSiiDownloadAllowed({
      rangeStartUtc: '2026-07-01T00:00:00.000Z',
      rangeEndUtc: '2026-08-01T00:00:00.000Z',
      boundaryProjections: [siiBoundary],
    }).ok,
    true,
  );
  assert.equal(
    assertPmxtTelonexDownloadAllowed({
      rangeStartUtc: '2026-07-01T00:00:00.000Z',
      rangeEndUtc: '2026-08-01T00:00:00.000Z',
      boundaryProjections: [pmxtBoundary],
    }).ok,
    true,
  );

  // Missing boundary -> fail closed
  const missingSii = assertSiiDownloadAllowed({
    rangeStartUtc: '2026-07-01T00:00:00.000Z',
    rangeEndUtc: '2026-08-01T00:00:00.000Z',
    boundaryProjections: [],
  });
  assert.equal(missingSii.ok, false);
  assert.equal(missingSii.errorCode, 'missing_boundary_projection');
  assert.equal(missingSii.httpRequestsAllowed, false);

  // Monolithic full coverage download overlaps protected 2026-09..2026-12 -> fail closed
  const monolithic = assertSiiDownloadAllowed({
    rangeStartUtc: SII_POLYMARKET_COVERAGE_START_UTC,
    rangeEndUtc: SII_POLYMARKET_COVERAGE_END_UTC,
    boundaryProjections: [siiBoundary],
  });
  assert.equal(monolithic.ok, false);
  assert.equal(monolithic.errorCode, 'protected_window_temporal_overlap');

  // 24h purge margin violation (Aug 31 12:00 UTC is < 86400s before Sep 1 00:00 UTC) -> fail closed
  const purgeViol = assertPmxtTelonexDownloadAllowed({
    rangeStartUtc: '2026-08-01T00:00:00.000Z',
    rangeEndUtc: '2026-08-31T12:00:00.000Z',
    boundaryProjections: [pmxtBoundary],
  });
  assert.equal(purgeViol.ok, false);
  assert.equal(purgeViol.errorCode, 'protected_window_purge_gap_violation');

  // Purge floor downgrade (< 86400s) -> fail closed
  const lowPurge = assertSiiDownloadAllowed({
    rangeStartUtc: '2026-07-01T00:00:00.000Z',
    rangeEndUtc: '2026-08-01T00:00:00.000Z',
    boundaryProjections: [siiBoundary],
    purgeGapSeconds: SII_POLYMARKET_MIN_PURGE_MARGIN_SECONDS - 1,
  });
  assert.equal(lowPurge.ok, false);
  assert.equal(lowPurge.errorCode, 'purge_margin_below_minimum_floor');

  // Expired boundary -> fail closed
  const expiredBoundary = buildPmxtTelonexBoundaryProjection({
    boundaryGeneratedAt: '2026-01-01T00:00:00.000Z',
    boundaryExpiresAt: '2026-01-02T00:00:00.000Z',
  });
  const expiredRes = assertPmxtTelonexDownloadAllowed({
    rangeStartUtc: '2026-07-01T00:00:00.000Z',
    rangeEndUtc: '2026-08-01T00:00:00.000Z',
    boundaryProjections: [expiredBoundary],
  });
  assert.equal(expiredRes.ok, false);
  assert.equal(expiredRes.errorCode, 'expired_boundary_projection');

  // Tampered boundary digest -> fail closed
  const tampered = structuredClone(siiBoundary);
  tampered.validationSplitProperties.boundaryIntegrityDigest = '0'.repeat(64);
  const tamperedRes = assertSiiDownloadAllowed({
    rangeStartUtc: '2026-07-01T00:00:00.000Z',
    rangeEndUtc: '2026-08-01T00:00:00.000Z',
    boundaryProjections: [tampered],
  });
  assert.equal(tamperedRes.ok, false);
  assert.equal(tamperedRes.errorCode, 'boundary_integrity_digest_mismatch');
});

test('buildSiiBackfillReceiptPayload enforces metadata-only zero-raw-rows, non-overwrite, venue allowlist, and boundary gate', () => {
  const siiBoundary = buildSiiPolymarketBoundaryProjection();
  const baseValid = {
    seriesPath: 'sii-monthly/quant',
    partitionPeriod: '2026-07',
    symbol: 'POLYMARKET',
    partitionSha256: '1'.repeat(64),
    stagedOutputSha256: '2'.repeat(64),
    gapStartUtc: '2026-07-01T00:00:00.000Z',
    gapEndUtc: '2026-07-02T00:00:00.000Z',
    recordedAt: '2026-12-28T00:30:00.000Z',
    boundaryProjections: [siiBoundary],
  };

  // Raw market rows are rejected immediately
  for (const forbiddenKey of ['rows', 'trades', 'ticks', 'rawPayload', 'parquetBase64']) {
    assert.throws(
      () => buildSiiBackfillReceiptPayload({ ...baseValid, [forbiddenKey]: [{ p: 0.5 }] }),
      /forbidden in Ontology backfill receipts/i,
    );
  }

  // Cross-market venue substitution rejected
  assert.throws(
    () => buildSiiBackfillReceiptPayload({ ...baseValid, venue: 'kalshi' }),
    /unsupported venue/i,
  );

  // Conflict overwrite rejected
  assert.throws(
    () => buildSiiBackfillReceiptPayload({ ...baseValid, conflictCount: 3, preservedAuthoritativeCount: 2 }),
    /preservedAuthoritativeCount must equal conflictCount/i,
  );

  // Purge floor downgrade rejected
  assert.throws(
    () => buildSiiBackfillReceiptPayload({ ...baseValid, purgeGapSeconds: PMXT_TELONEX_MIN_PURGE_MARGIN_SECONDS - 10 }),
    /purgeGapSeconds/i,
  );

  // Protected window partition blocked before receipt creation
  assert.throws(
    () => buildSiiBackfillReceiptPayload({
      ...baseValid,
      partitionPeriod: '2026-09',
      gapStartUtc: '2026-09-05T00:00:00.000Z',
      gapEndUtc: '2026-09-06T00:00:00.000Z',
    }),
    /ProtectedWindowBoundary/i,
  );
});
