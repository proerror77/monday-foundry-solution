// Unit tests for Batch-1 Multi-Venue External API Watcher (Polymarket, Binance, Bybit):
// - Verifies parsers for Polymarket Changelog/OpenAPI/AsyncAPI/GitHub Releases,
//   Binance BAPI (catalogs 51/161/157) + Spot GitHub CHANGELOG, and Bybit V5 MDX Changelog + Announcements API.
// - Validates EVERY emitted VenueApiSurface & VenueApiChangeNotice against the compiled MondayV3 Ontology schema.
// - Verifies OpenAPI/AsyncAPI digest drift detection, honest probe_failed handling on HTTP errors,
//   and triage-preserving idempotent Foundry Stream Proxy ingestion.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { parseWatchArgs } from '../../scripts/sync-venue-api-notices.mjs';
import {
  BATCH1_VENUE_API_SURFACES,
  collectVenueApiWatch,
  extractContractFingerprint,
  syncVenueApiWatchToFoundry,
} from '../integrations/venue-api-watch.mjs';
import { document } from '../ontology/index.mjs';

const model = new Ontology(document);
const NOW = '2026-12-18T11:00:00.000Z';

const SAMPLE_POLYMARKET_CHANGELOG = `# Predictions Changelog

**Dec 15, 2026**

Data API: market metadata on positions

* **\`/v2/positions\`**: every row carries a \`metadata\` object that names the market's position system.

**Dec 11, 2026**

CLOB price history endpoints removed

\`GET /prices-history\` and \`POST /batch-prices-history\` on the CLOB API now return \`410 Gone\`. Read price history from \`GET /v2/prices-history\`.

**Dec 9, 2026**

Docs: legacy fee fields marked deprecated

Documentation update only; API behavior is unchanged.

**Dec 9, 2026**

CLOB API updates: crypto taker delay, order book hash and approvals

### Dec 18: Crypto Taker Delay and Order Book Hash

**Maintenance window: December 18, 2026, 10:00-11:00 am ET (15:00-16:00 UTC).**

Switch to sequence numbers before the December 18 window. Skip hash verification when \`hash\` is empty.
`;

const SAMPLE_OPENAPI_V1 = {
  openapi: '3.1.0',
  info: { title: 'Polymarket Data API v2', version: '2.0.0' },
  paths: { '/v2/positions': { get: {} }, '/v2/trades': { get: {} }, '/v2/status': { get: {} } },
  components: { schemas: { Position: { required: ['id'], properties: { id: {}, size: {} } } } },
};

const SAMPLE_OPENAPI_V2 = {
  ...SAMPLE_OPENAPI_V1,
  info: { title: 'Polymarket Data API v2', version: '2.1.0' },
  paths: { ...SAMPLE_OPENAPI_V1.paths, '/v2/tokens': { get: {} } },
};

const SAMPLE_ASYNCAPI_V1 = {
  asyncapi: '3.0.0',
  info: { title: 'Polymarket PolyBolt WebSocket', version: '2.0.0' },
  channels: { market: { address: 'market', messages: { book: {}, priceChange: {} } } },
  operations: { subscribe: {} },
  components: { messages: { book: {}, priceChange: {} } },
};

const SAMPLE_POLYMARKET_RELEASES = [
  {
    tag_name: 'v0.10.0',
    name: 'v0.10.0 Protocol V2 & ExchangeV3',
    published_at: '2026-12-16T18:00:00Z',
    html_url: 'https://github.com/Polymarket/rs-clob-client-v2/releases/tag/v0.10.0',
    body: 'Breaking migration to Protocol V2 ExchangeV3 and NEX sequence numbers.',
  },
];

const SAMPLE_BINANCE_API_UPDATES = {
  code: '000000',
  data: {
    catalogs: [{
      catalogId: 51,
      catalogName: 'API Updates',
      articles: [
        {
          id: 278116,
          code: 'fbd5537d093949369e2aca778db0a7b2',
          title: 'Notice on Binance Spot API Update (2026-12-28)',
          releaseDate: 1797500000000,
        },
        {
          id: 252060,
          code: '7ae395540d4249f5af959e79c7cea64f',
          title: 'Binance Futures API Updates (2026-12-10)',
          releaseDate: 1796860800000,
        },
        {
          id: 100001,
          code: 'old202401',
          title: 'Binance Futures API Updates (2024-10-30)',
          releaseDate: 1729591223290,
        },
      ],
    }],
  },
};

const SAMPLE_BINANCE_DELISTING = {
  code: '000000',
  data: {
    catalogs: [{
      catalogId: 161,
      catalogName: 'Delisting',
      articles: [
        {
          id: 292831,
          code: 'a543ea55453b49dc814182362a390471',
          title: 'Binance Alpha Will Remove PUNDIAI (2026-12-18)',
          releaseDate: 1797586202232,
        },
        {
          id: 292495,
          code: '5509303d02154d9295146ce0a4a3177f',
          title: 'Binance Futures Will Delist Multiple USDⓈ-M Perpetual Contracts (2026-12-22)',
          releaseDate: 1797333291164,
        },
      ],
    }],
  },
};

const SAMPLE_BINANCE_MAINT = {
  code: '000000',
  data: {
    catalogs: [{
      catalogId: 157,
      catalogName: 'Maintenance Updates',
      articles: [
        {
          id: 292900,
          code: 'maint001',
          title: 'Binance Will Cease Support for Deposits and Withdrawals of Tokens on Selected Networks - 2026-12-25',
          releaseDate: 1797580000000,
        },
      ],
    }],
  },
};

const SAMPLE_BINANCE_SPOT_CHANGELOG = `# CHANGELOG for Binance's API

### 2026-12-03

- Documentation correction: \`aboveIcebergQty\` is \`DECIMAL\`. API behavior is unchanged.

### 2026-11-28

- FIX API: Removed top-level \`Symbol (55)\` from QuickFIX Order Entry schema.

### 2026-11-20

- Breaking: \`GET /api/v3/legacyOrder\` will be removed on 2026-12-30.
`;

const SAMPLE_BYBIT_V5_MDX = `---
title: V5
---

## 2026-12-18
### REST API

- [Create or Update Normal Loan Position](../v5/new-crypto-loan/loan-position) [NEW]
    - Add \`POST /v5/crypto-loan-common/loan-position\` for normal loan accounts.

## 2026-12-12
### REST API
### Websocket API

- [Place Order](../v5/order/create-order) [DEPRECATED]
    - Field \`legacyOrderLinkId\` in \`POST /v5/order/create\` will be offline on 2026-12-29.
`;

const SAMPLE_BYBIT_MAINT = {
  retCode: 0,
  result: {
    list: [
      {
        title: 'Bybit Unified Trading API Scheduled Upgrade',
        description: 'System upgrade for V5 WebSocket and REST trading at Dec 22, 2026, 2:00AM UTC.',
        dateTimestamp: 1797615174000,
        type: { key: 'maintenance_updates', title: 'Maintenance Updates' },
        tags: ['Upgrades'],
        url: 'https://announcements.bybit.com/en-US/article/bybit-uta-upgrade--art001/',
      },
    ],
  },
};

const SAMPLE_BYBIT_DELIST = {
  retCode: 0,
  result: {
    list: [
      {
        title: 'Delisting of AIOZUSDT Perpetual Contract',
        description: 'Bybit will be delisting the AIOZUSDT Perpetual Contract at Dec 19, 2026, 9:00AM UTC.',
        dateTimestamp: 1797497112000,
        type: { key: 'delistings', title: 'Delistings' },
        tags: ['Derivatives', 'Delistings'],
        url: 'https://announcements.bybit.com/en-US/article/delisting-of-aiozusdt--art002/',
      },
    ],
  },
};

function makeFixtureFetch({ openApiSpec = SAMPLE_OPENAPI_V1, failUrls = new Set() } = {}) {
  const routes = new Map([
    ['https://docs.polymarket.com/changelog/predictions.md', SAMPLE_POLYMARKET_CHANGELOG],
    ['https://data-api.polymarket.com/v2/openapi.json', JSON.stringify(openApiSpec)],
    ['https://ws-live-v2.polymarket.com/asyncapi.json', JSON.stringify(SAMPLE_ASYNCAPI_V1)],
    ['https://api.github.com/repos/Polymarket/rs-clob-client-v2/releases?per_page=10', JSON.stringify(SAMPLE_POLYMARKET_RELEASES)],
    ['https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=51&pageNo=1&pageSize=20', JSON.stringify(SAMPLE_BINANCE_API_UPDATES)],
    ['https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=161&pageNo=1&pageSize=20', JSON.stringify(SAMPLE_BINANCE_DELISTING)],
    ['https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=157&pageNo=1&pageSize=20', JSON.stringify(SAMPLE_BINANCE_MAINT)],
    ['https://raw.githubusercontent.com/binance/binance-spot-api-docs/master/CHANGELOG.md', SAMPLE_BINANCE_SPOT_CHANGELOG],
    ['https://raw.githubusercontent.com/bybit-exchange/docs/master/docs/changelog/v5.mdx', SAMPLE_BYBIT_V5_MDX],
    ['https://api.bybit.com/v5/announcements/index?locale=en-US&type=maintenance_updates&limit=20', JSON.stringify(SAMPLE_BYBIT_MAINT)],
    ['https://api.bybit.com/v5/announcements/index?locale=en-US&type=delistings&limit=20', JSON.stringify(SAMPLE_BYBIT_DELIST)],
  ]);
  return async (url) => {
    if (failUrls.has(url)) {
      return { status: 202, text: async () => '' };
    }
    const body = routes.get(url);
    if (body === undefined) return { status: 404, text: async () => 'not found' };
    return { status: 200, text: async () => body };
  };
}

test('Batch-1 venue API watcher covers Polymarket, Binance, and Bybit and emits 100% schema-valid MondayV3 objects', async () => {
  assert.equal(BATCH1_VENUE_API_SURFACES.length, 11);
  const report = await collectVenueApiWatch({
    fetchImpl: makeFixtureFetch(),
    nowIso: NOW,
  });

  assert.equal(report.schemaVersion, 'monday.venue_api_watch.v1');
  assert.equal(report.summary.surfaceCount, 11);
  assert.equal(report.summary.probeFailureCount, 0);
  assert.deepEqual(Object.keys(report.summary.byVenue).sort(), [
    'src:market:binance',
    'src:market:bybit',
    'src:market:polymarket',
  ]);

  // Every emitted surface & notice validates directly against compiled @mdn-foundry/engine MondayV3 validators!
  const validateSurface = model.objectValidators.get('VenueApiSurface');
  const validateNotice = model.objectValidators.get('VenueApiChangeNotice');
  for (const s of report.surfaces) {
    assert.doesNotThrow(() => validateSurface.parse(s), `Invalid VenueApiSurface ${s.surfaceId}`);
    assert.match(s.surfaceId, /^src:api-surface:/);
  }
  for (const n of report.notices) {
    assert.doesNotThrow(() => validateNotice.parse(n), `Invalid VenueApiChangeNotice ${n.noticeId}`);
    assert.match(n.noticeId, /^src:api-notice:/);
  }

  // Verify Polymarket classifications (410 Gone = breaking_live, Dec 18 hash = breaking_upcoming/live, SDK v0.10.0 = breaking_upcoming)
  const pmGone = report.notices.find((n) => n.title.includes('price history endpoints removed'));
  assert.equal(pmGone?.severity, 'breaking_live');
  assert.equal(pmGone?.noticeKind, 'api_breaking');

  const pmHash = report.notices.find((n) => n.title.includes('order book hash'));
  assert.ok(['breaking_upcoming', 'breaking_live'].includes(pmHash?.severity));
  assert.ok(pmHash?.affectedCrates.includes('hft-data-adapter-polymarket'));

  const pmSdk = report.notices.find((n) => n.noticeKind === 'sdk_release');
  assert.equal(pmSdk?.severity, 'breaking_upcoming');

  const pmDocOnly = report.notices.find((n) => n.title.includes('legacy fee fields marked deprecated'));
  assert.equal(pmDocOnly?.severity, 'info', 'Doc-only Polymarket notice must downgrade to info, not breaking');
  assert.equal(pmDocOnly?.impactScope, 'prediction_clob');

  // Verify Binance classifications & high-SNR filtering (Spot API Update = spot, Futures = perp_futures, Maintenance = funding_transfer; 2024 stale + Alpha + FIX filtered out!)
  const bnApiFuture = report.notices.find((n) => n.title.includes('2026-12-28'));
  assert.equal(bnApiFuture?.severity, 'breaking_upcoming');
  assert.equal(bnApiFuture?.impactScope, 'spot');
  assert.equal(bnApiFuture?.effectiveAt, '2026-12-28T00:00:00Z');
  assert.match(bnApiFuture?.sourceUrl ?? '', /^https:\/\/www\.binance\.com\/en\/support\/announcement\/detail\/fbd5537d/);

  const bnFutures = report.notices.find((n) => n.title.includes('2026-12-10'));
  assert.equal(bnFutures?.impactScope, 'perp_futures');

  const bnMaint = report.notices.find((n) => n.title.includes('Cease Support for Deposits'));
  assert.equal(bnMaint?.impactScope, 'funding_transfer');

  assert.equal(report.notices.some((n) => n.title.includes('2024-10-30')), false, 'Stale >45d 2024 notice must be filtered out before Ontology ingestion');
  assert.equal(report.notices.some((n) => n.title.includes('Binance Alpha')), false, 'Unrelated Binance Alpha product notice must be filtered out');
  assert.equal(report.notices.some((n) => n.externalNoticeId === 'bn-spot-cl:2026-11-28'), false, 'Unrelated Binance FIX API notice must be filtered out');
  assert.ok(report.summary.filteredOut.staleHistorical >= 1);
  assert.ok(report.summary.filteredOut.unrelatedProtocol >= 3);

  const bnDocOnly = report.notices.find((n) => n.externalNoticeId === 'bn-spot-cl:2026-12-03');
  assert.equal(bnDocOnly?.severity, 'info');
  const bnSpotBreak = report.notices.find((n) => n.externalNoticeId === 'bn-spot-cl:2026-11-20');
  assert.equal(bnSpotBreak?.severity, 'breaking_upcoming');
  assert.equal(bnSpotBreak?.impactScope, 'spot');

  // Verify Bybit classifications (crypto-loan filtered out; v5/order DEPRECATED = breaking_upcoming; UTA upgrade = breaking_upcoming)
  assert.equal(report.notices.some((n) => n.externalNoticeId === 'bybit-v5-cl:2026-12-18'), false, 'Unrelated Bybit crypto-loan notice must be filtered out');
  const bybitOrderDep = report.notices.find((n) => n.externalNoticeId === 'bybit-v5-cl:2026-12-12');
  assert.equal(bybitOrderDep?.severity, 'breaking_upcoming');
  assert.ok(bybitOrderDep?.affectedCrates.includes('hft-execution-adapter-bybit'));

  const bybitMaint = report.notices.find((n) => n.title.includes('Unified Trading API'));
  assert.equal(bybitMaint?.severity, 'breaking_upcoming');
  assert.equal(bybitMaint?.effectiveAt, '2026-12-22T02:00:00.000Z');
});

test('OpenAPI/AsyncAPI digest drift detection emits schema_drifted surface + schema_drift notice, and HTTP errors report probe_failed honestly', async () => {
  const first = await collectVenueApiWatch({
    venues: ['polymarket'],
    fetchImpl: makeFixtureFetch({ openApiSpec: SAMPLE_OPENAPI_V1 }),
    nowIso: NOW,
  });
  const openApiSurface1 = first.surfaces.find((s) => s.surfaceKey === 'data-api-v2-openapi');
  assert.equal(openApiSurface1?.driftStatus, 'current');
  assert.equal(first.notices.filter((n) => n.noticeKind === 'schema_drift').length, 0);

  // Second run with mutated OpenAPI spec -> schema_drifted + schema_drift notice naming added path!
  const second = await collectVenueApiWatch({
    venues: ['polymarket'],
    previousState: first.nextState,
    fetchImpl: makeFixtureFetch({ openApiSpec: SAMPLE_OPENAPI_V2 }),
    nowIso: '2026-12-18T11:15:00.000Z',
  });
  const openApiSurface2 = second.surfaces.find((s) => s.surfaceKey === 'data-api-v2-openapi');
  assert.equal(openApiSurface2?.driftStatus, 'schema_drifted');
  const driftNotice = second.notices.find((n) => n.noticeKind === 'schema_drift');
  assert.ok(driftNotice, 'Schema digest drift must emit a VenueApiChangeNotice');
  assert.equal(driftNotice.severity, 'breaking_upcoming');
  assert.match(driftNotice.summary, /\/v2\/tokens/);

  // WAF / non-200 response honestly reports probe_failed without crashing sibling surfaces
  const withError = await collectVenueApiWatch({
    venues: ['binance'],
    fetchImpl: makeFixtureFetch({
      failUrls: new Set(['https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&catalogId=51&pageNo=1&pageSize=20']),
    }),
    nowIso: NOW,
  });
  assert.equal(withError.summary.probeFailureCount, 1);
  assert.equal(withError.surfaces.find((s) => s.surfaceKey === 'announcements-api-updates')?.driftStatus, 'probe_failed');
  assert.equal(withError.surfaces.find((s) => s.surfaceKey === 'spot-api-changelog')?.driftStatus, 'breaking_pending');
});

test('syncVenueApiWatchToFoundry submits valid Stream Proxy batches, waits for applied index, relates Operations domain, prunes filtered noise, and preserves triaged notices', async () => {
  const report = await collectVenueApiWatch({
    venues: ['polymarket'],
    fetchImpl: makeFixtureFetch(),
    nowIso: NOW,
  });
  const existingNotice = report.notices[0];
  const staleUnactionedId = 'src:api-notice:polymarket:stale-noise-0001';
  const staleVerifiedId = 'src:api-notice:polymarket:stale-verified-0002';
  const calls = [];
  const mockClient = {
    async query({ type }) {
      if (type === 'ExecutionVenue') {
        return {
          items: [{
            ref: { type: 'ExecutionVenue', id: 'src:market:polymarket' },
            properties: { venueId: 'src:market:polymarket', venueCode: 'polymarket' },
          }],
        };
      }
      if (type === 'VenueApiChangeNotice') {
        return {
          items: [
            {
              ref: { type: 'VenueApiChangeNotice', id: existingNotice.noticeId },
              properties: {
                ...existingNotice,
                mitigationStatus: 'verified',
                remediationRef: 'proerror77/monday#1577',
              },
            },
            {
              ref: { type: 'VenueApiChangeNotice', id: staleUnactionedId },
              properties: { noticeId: staleUnactionedId, mitigationStatus: 'not_applicable' },
            },
            {
              ref: { type: 'VenueApiChangeNotice', id: staleVerifiedId },
              properties: { noticeId: staleVerifiedId, mitigationStatus: 'verified', remediationRef: 'proerror77/monday#1578' },
            },
          ],
        };
      }
      return { items: [] };
    },
    async service(name, input) {
      calls.push({ kind: 'service', name, input });
      if (name === 'submit_stream_batch') return { id: `tx-${calls.length}`, batchId: input.batchId, offset: calls.length };
      if (name === 'index_status') return { id: input.id, state: 'applied' };
      throw new Error(`Unexpected service ${name}`);
    },
    async apply(action, input) {
      calls.push({ kind: 'apply', action, input });
      return { type: 'OperationalReview', id: JSON.stringify({
        domain: 'Operations', linked: 2, unlinked: 1, missingTargetsCount: 1,
        missingTargetsSample: ['VenueApiSurfaceVenue'],
      }) };
    },
  };

  const syncRes = await syncVenueApiWatchToFoundry(mockClient, report, { pruneFilteredNotices: true });
  assert.equal(syncRes.surfacesSubmitted, report.surfaces.length);
  assert.equal(syncRes.noticesSkippedUnchanged, 1, 'Unchanged triaged notice must be skipped to preserve mitigationStatus');
  assert.equal(syncRes.noticesSubmitted, report.notices.length - 1);
  assert.equal(syncRes.noticesPruned, 1, 'Only filtered non-audit legacy noise should be pruned, never verified audit records');
  assert.equal(syncRes.relatedDomain, 'Operations');
  assert.deepEqual(syncRes.relationDiagnostics, {
    domain: 'Operations', linked: 2, unlinked: 1, missingTargetsCount: 1, missingTargetsSample: ['VenueApiSurfaceVenue'],
  });
  assert.equal(syncRes.resolvedVenueMap['src:market:polymarket'], 'src:market:polymarket');

  // Fail-closed when target ExecutionVenue is missing in live Foundry!
  const emptyVenueClient = {
    async query() { return { items: [] }; },
    async service() { throw new Error('must not submit batch when venue is missing'); },
    async apply() { throw new Error('must not relate when venue is missing'); },
  };
  await assert.rejects(
    syncVenueApiWatchToFoundry(emptyVenueClient, report),
    /target ExecutionVenue missing in live Foundry/i,
  );

  // Resolves custom live ExecutionVenue ID dynamically by venueCode!
  const remappedBatches = [];
  const customIdClient = {
    async query({ type }) {
      if (type === 'ExecutionVenue') {
        return {
          items: [{
            ref: { type: 'ExecutionVenue', id: 'src:custom:pm-live' },
            properties: { venueId: 'src:custom:pm-live', venueCode: 'POLYMARKET' },
          }],
        };
      }
      return { items: [] };
    },
    async service(name, input) {
      if (name === 'submit_stream_batch') {
        remappedBatches.push(input);
        return { id: `tx-${remappedBatches.length}`, batchId: input.batchId, offset: remappedBatches.length };
      }
      if (name === 'index_status') return { id: input.id, state: 'applied' };
      throw new Error(`Unexpected service ${name}`);
    },
    async apply() { return { type: 'OperationalReview', id: 'relate:Operations' }; },
  };
  const remapped = await syncVenueApiWatchToFoundry(customIdClient, report);
  assert.equal(remapped.relationDiagnostics, null);
  assert.equal(remapped.resolvedVenueMap['src:market:polymarket'], 'src:custom:pm-live');
  assert.ok(remappedBatches[0].rows.every((r) => r.properties.venueRef === 'src:custom:pm-live'));

  const noticeBatchCall = calls.find((c) => c.name === 'submit_stream_batch' && c.input.source === 'VenueApiChangeNoticeSource');
  assert.ok(noticeBatchCall);
  assert.equal(noticeBatchCall.input.rows.some((r) => r.key === existingNotice.noticeId), false);
  assert.deepEqual(noticeBatchCall.input.deleted, [staleUnactionedId]);
  assert.ok(calls.some((c) => (
    c.kind === 'apply'
    && c.action === 'RelateV3DomainRecords'
    && c.input.domain === 'Operations'
  )));

  const fp = extractContractFingerprint(SAMPLE_ASYNCAPI_V1, 'asyncapi_json');
  assert.equal(fp.specKind, 'asyncapi');
  assert.deepEqual(fp.operations, ['subscribe']);

  const parsed = parseWatchArgs(['--venues', 'polymarket,binance,bybit', '--max-entries', '5', '--lookback-days', '30', '--prune-filtered', '--dry-run']);
  assert.deepEqual(parsed.venues, ['polymarket', 'binance', 'bybit']);
  assert.equal(parsed.maxEntries, 5);
  assert.equal(parsed.lookbackDays, 30);
  assert.equal(parsed.pruneFiltered, true);
  assert.equal(parsed.apply, false);
});
