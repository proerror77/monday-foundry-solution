// MondayV3 3.1.0 runtime behavior tests against the ACTUAL built zero-import `package/implementation.mjs`,
// Brain -> Rust Compiler (`CompileMandateToRustBundle`), Multi-Paradigm Risk Aggregator (`AggregatePortfolioRiskSurface`),
// four-eyes Mandate governance, PositionGroup lifecycle, DecisionLoop, and Contract 4 seam projections.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { LimitExceededError } from '@mdn-foundry/engine/packages/core/errors.js';
import { matchesPredicate } from '@mdn-foundry/engine/packages/runtime/query-filter.js';
import { supportsStoredPredicate } from '@mdn-foundry/engine/packages/runtime/stored-query.js';
import { digest as engineDigest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology, validator } from '@mdn-foundry/engine/packages/ontology/model.js';
import { timeSeriesWindows } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import { projectAccountLedgerProjection, projectExecutionQualityRollup, sha256Canonical } from '../integrations/seam-v3.mjs';
import { buildProtectedWindowBoundaryPayload } from '../handlers/protected-window-boundary.mjs';
import { document } from '../ontology/index.mjs';
import { edits, guards, queries, register } from '../package/implementation.mjs';

function makeBoundaryEntry(datasetFamily, protectedWindows = [], opts = {}) {
  const defaultGeneratedAt = new Date(Math.min(Date.now(), Date.parse('2026-12-20T00:00:00.000Z')) - 60_000).toISOString();
  const defaultExpiresAt = new Date(Math.max(Date.now(), Date.parse('2026-12-31T23:59:59.000Z')) + 30 * 86_400_000).toISOString();
  const built = buildProtectedWindowBoundaryPayload({
    datasetFamily,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: defaultGeneratedAt,
    boundaryExpiresAt: defaultExpiresAt,
    protectedWindows,
    ...opts,
  });
  return [`ValidationSplit:${built.validationSplitProperties.splitId}`, built.validationSplitProperties];
}

// A new interval 12 hours after the split is safe at the generic 8h floor,
// but invalid for the 24h label isolation required by R28.
const lateFactorWindow = {
  windowId: 'src:split:new-protected-funding', role: 'sealed_holdout',
  rangeFrom: '2026-08-31T12:00:00.000Z', rangeTo: '2026-09-01T00:00:00.000Z', purgeGapSeconds: 28800,
};

const model = new Ontology(document);
const SHA_A = 'a'.repeat(64);
const SHA_B = 'b'.repeat(64);

function mockGraph(initialRecords = {}, initialLinks = {}) {
  const records = new Map(Object.entries(initialRecords).map(([k, v]) => [k, structuredClone(v)]));
  const links = new Map(Object.entries(initialLinks).map(([k, v]) => [k, structuredClone(v)]));
  const createdLinks = [];
  const removedLinks = [];
  const markedRowsRead = [];
  const sourceValuesByKey = new Map();
  const historyByKey = new Map();
  let nextHistorySeq = 1;

  const inferValidFromMs = (props) => {
    for (const candidate of [props?.knownAt, props?.observedAt, props?.createdAt]) {
      if (typeof candidate === 'string' && Number.isFinite(Date.parse(candidate))) {
        return Date.parse(candidate);
      }
    }
    return 0;
  };

  for (const [key, val] of records.entries()) {
    const rawProps = val?.properties ?? val;
    historyByKey.set(key, [{
      sequence: nextHistorySeq++,
      validFromMs: inferValidFromMs(rawProps),
      revision: val?.revision ?? 1,
      properties: structuredClone(rawProps),
    }]);
  }

  const resolveHistoryAt = (key, asOf) => {
    const rows = historyByKey.get(key) ?? [];
    if (!rows.length) return null;
    if (asOf?.validAt !== undefined) {
      const validAtMs = Date.parse(asOf.validAt);
      if (!Number.isFinite(validAtMs)) return null;
      let best = null;
      let bestStart = Number.NEGATIVE_INFINITY;
      for (const r of rows) {
        if (r.validFromMs > validAtMs) continue;
        if (!best || r.validFromMs > bestStart || (r.validFromMs === bestStart && r.sequence > best.sequence)) {
          best = r;
          bestStart = r.validFromMs;
        }
      }
      return best && best.properties !== null ? best : null;
    }
    const last = rows.at(-1);
    return last && last.properties !== null ? last : null;
  };

  const api = {
    async read(ref, asOf) {
      const key = `${ref.type}:${ref.id}`;
      if (asOf) {
        const resolved = resolveHistoryAt(key, asOf);
        if (!resolved) throw Object.assign(new Error(`Not found at asOf: ${key}`), { status: 404 });
        return { ref, revision: resolved.revision ?? 1, properties: structuredClone(resolved.properties) };
      }
      const hit = records.get(key);
      if (!hit) throw Object.assign(new Error(`Not found: ${ref.type}:${ref.id}`), { status: 404 });
      return { ref, revision: hit.revision ?? 1, properties: hit.properties ?? hit };
    },
    async follow(ref, nav) {
      return (links.get(`${ref.type}:${ref.id}:${nav}`) ?? []).map((item) => {
        const targetRef = item.ref ?? { type: item.type, id: item.id };
        const stored = records.get(`${targetRef.type}:${targetRef.id}`);
        return {
          ref: targetRef,
          properties: item.properties ?? stored?.properties ?? stored,
        };
      });
    },
    async query({ type, where = {}, filter, limit = 50, cursor, asOf }) {
      const evalFilter = (props, f) => {
        if (!f) return true;
        if (f.op === 'all') return (f.predicates ?? []).every((p) => evalFilter(props, p));
        if (f.op === 'any') return (f.predicates ?? []).some((p) => evalFilter(props, p));
        if (f.op === 'not') return !evalFilter(props, f.predicate);
        if (f.op === 'contains') {
          const v = props?.[f.property];
          return Array.isArray(v) ? v.includes(f.value) : (typeof v === 'string' ? v.includes(f.value) : false);
        }
        if (f.op === 'in') {
          return Array.isArray(f.values) && f.values.includes(props?.[f.property]);
        }
        return true;
      };
      const targetTypes = new Set(model.concreteTypes(type));
      const allItems = [];
      const candidateKeys = asOf ? [...historyByKey.keys()] : [...records.keys()];
      for (const key of candidateKeys) {
        const idx = key.indexOf(':');
        const objType = key.slice(0, idx);
        const objId = key.slice(idx + 1);
        if (!targetTypes.has(objType)) continue;
        let rawProps;
        let rev;
        if (asOf) {
          const resolved = resolveHistoryAt(key, asOf);
          if (!resolved) continue;
          rawProps = structuredClone(resolved.properties);
          rev = resolved.revision ?? 1;
        } else {
          const val = records.get(key);
          if (!val) continue;
          rawProps = val.properties ?? val;
          rev = val.revision ?? 1;
        }
        const viewProps = model.interfaces.has(type)
          ? Object.fromEntries(
              Object.entries(model.object(objType).interfaces[type]?.properties ?? {})
                .map(([alias, local]) => [alias, rawProps[local]]),
            )
          : rawProps;
        const ok = Object.entries(where).every(([k, expected]) => (
          Array.isArray(expected)
            ? JSON.stringify(viewProps[k]) === JSON.stringify(expected)
            : viewProps[k] === expected
        )) && evalFilter(viewProps, filter);
        if (ok) {
          if (Array.isArray(rawProps?.markings) && rawProps.markings.some((m) => m === 'SEALED_HOLDOUT' || m === 'FOLD_VALIDATION')) {
            markedRowsRead.push(`${objType}:${objId}`);
          }
          allItems.push({ ref: { type: objType, id: objId }, revision: rev, properties: viewProps });
        }
      }
      const start = cursor ? Number(cursor) : 0;
      const slice = allItems.slice(start, start + limit);
      const nextCursor = start + limit < allItems.length ? String(start + limit) : undefined;
      return { items: slice, ...(nextCursor ? { cursor: nextCursor } : {}) };
    },
    async create(ref, properties) {
      const key = `${ref.type}:${ref.id}`;
      const cloned = structuredClone(properties);
      records.set(key, { revision: 1, properties: cloned });
      const hist = historyByKey.get(key) ?? [];
      hist.push({
        sequence: nextHistorySeq++,
        validFromMs: Date.now(),
        revision: 1,
        properties: structuredClone(cloned),
      });
      historyByKey.set(key, hist);
    },
    async edit(ref, revision, patch) {
      const key = `${ref.type}:${ref.id}`;
      const cur = records.get(key);
      if (!cur) throw new Error(`Missing ${ref.type}:${ref.id}`);
      const nextProps = { ...(cur.properties ?? cur), ...patch };
      const nextRev = revision + 1;
      records.set(key, { revision: nextRev, properties: nextProps });
      const hist = historyByKey.get(key) ?? [];
      hist.push({
        sequence: nextHistorySeq++,
        validFromMs: Date.now(),
        revision: nextRev,
        properties: structuredClone(nextProps),
      });
      historyByKey.set(key, hist);
    },
    async ingestBatch(items, source = 'default', observedAt) {
      const obsIso = observedAt ?? new Date().toISOString();
      const obsMs = Date.parse(obsIso);
      for (const item of items) {
        const key = `${item.ref.type}:${item.ref.id}`;
        const srcMap = sourceValuesByKey.get(key) ?? new Map();
        const priorSrc = srcMap.get(source);
        if (priorSrc && priorSrc.observedMs === obsMs && engineDigest(priorSrc.properties) !== engineDigest(item.properties)) {
          throw Object.assign(new Error('One source timestamp contains conflicting object data'), { status: 409 });
        }
        if (!priorSrc || obsMs >= priorSrc.observedMs) {
          srcMap.set(source, {
            source,
            observedMs: obsMs,
            properties: item.properties === null ? null : structuredClone(item.properties),
          });
          sourceValuesByKey.set(key, srcMap);
        }
        const orderedSources = [...srcMap.values()].sort(
          (a, b) => (a.observedMs - b.observedMs) || a.source.localeCompare(b.source, 'en'),
        );
        let resolved = null;
        for (const row of orderedSources) {
          if (row.properties === null) continue;
          resolved ??= {};
          for (const [f, val] of Object.entries(row.properties)) {
            resolved[f] = structuredClone(val);
          }
        }
        const prev = records.get(key);
        const prevProps = prev ? (prev.properties ?? prev) : null;
        if (resolved === null) {
          records.delete(key);
        } else {
          const changed = !prev || engineDigest(prevProps) !== engineDigest(resolved);
          const nextRev = !prev ? 1 : (changed ? (prev.revision ?? 1) + 1 : (prev.revision ?? 1));
          records.set(key, { revision: nextRev, properties: structuredClone(resolved) });
          if (changed) {
            const hist = historyByKey.get(key) ?? [];
            const isBitemporal = Boolean(model.object(item.ref.type)?.bitemporal);
            hist.push({
              sequence: nextHistorySeq++,
              validFromMs: isBitemporal ? obsMs : Date.now(),
              revision: nextRev,
              properties: structuredClone(resolved),
            });
            historyByKey.set(key, hist);
          }
        }
      }
    },
    async link(edge) {
      createdLinks.push(edge);
      const nav = model.links.get(edge.type)?.from?.name;
      if (nav) {
        const key = `${edge.from.type}:${edge.from.id}:${nav}`;
        const list = links.get(key) ?? [];
        list.push({ ref: edge.to });
        links.set(key, list);
      }
    },
    async unlink(edge) {
      removedLinks.push(edge);
      const nav = model.links.get(edge.type)?.from?.name;
      if (nav) {
        const key = `${edge.from.type}:${edge.from.id}:${nav}`;
        const list = (links.get(key) ?? []).filter((item) => (item.ref?.id ?? item.id) !== edge.to.id);
        links.set(key, list);
      }
    },
  };

  return {
    objects: api,
    context: (owner = 'operator') => ({
      principal: { owner },
      objects: api,
      async edit(resultRef, fn) {
        assert.ok(resultRef && typeof resultRef.type === 'string' && typeof resultRef.id === 'string');
        // As in engine Actions, a locked write can replace the staged reference.
        return (await fn(api)) ?? resultRef;
      },
    }),
    records,
    links,
    createdLinks,
    removedLinks,
    markedRowsRead,
  };
}

test('Built zero-import bundle registers all 3.1.0 read-only analytics & compiler functions with scenarioEvaluation=true', () => {
  const { handlers } = register();
  for (const name of [
    'CompileMandateToRustBundle', 'AggregatePortfolioRiskSurface', 'InspectMandateReadiness',
    'InspectObservableFreshness', 'InspectEvidenceLineage', 'InspectProcessBottlenecks',
    'SimulateOpportunitySensitivity', 'MatchTradingDecision', 'EvaluateTradingDecisionOutcome', 'ValidateFundingArbTriage',
    'RecordOpportunityTriage', 'UpdateOpportunityCostAssumption', 'OpenOperationalReview', 'CanOpenOperationalReview',
  ]) {
    assert.equal(handlers.get(name)?.scenarioEvaluation, true, `${name} must support Foundry Scenario evaluation`);
  }
});

test('CompileMandateToRustBundle validates ExecutionArchetype vs VenueCapabilities and compiles Rust bundle', async () => {
  const g = mockGraph({
    'ExecutionVenue:src:venue:bybit': {
      venueId: 'src:venue:bybit',
      venueCode: 'BYBIT',
      exchangeModel: 'cex',
      timeRegime: 'continuous_clob',
      capabilities: {
        supportsPostOnly: true,
        supportsAtomicBatch: false,
        supportsFlashLoan: false,
        supportsCrossMargin: true,
      },
    },
    'ExecutionVenue:src:venue:pancake-v3': {
      venueId: 'src:venue:pancake-v3',
      venueCode: 'PANCAKE_V3_BSC',
      exchangeModel: 'dex',
      timeRegime: 'discrete_block',
      capabilities: {
        supportsPostOnly: false,
        supportsAtomicBatch: true,
        supportsFlashLoan: true,
        supportsCrossMargin: false,
        blockTimeMs: 750,
      },
    },
    'Market:src:mkt:bybit:btcusdt': {
      marketId: 'src:mkt:bybit:btcusdt',
      title: 'Bybit BTCUSDT Perp',
      venueRef: 'src:venue:bybit',
      venueSymbol: 'BTCUSDT',
      marketMechanism: 'order_book',
      timeRegime: 'continuous_clob',
      precisionSpec: { tickSize: '0.1', lotSize: '0.001', minNotionalUsd: 5 },
    },
    'Market:src:mkt:bsc:wbnb-usdt-500': {
      marketId: 'src:mkt:bsc:wbnb-usdt-500',
      title: 'PancakeSwap V3 WBNB/USDT 5bps',
      venueRef: 'src:venue:pancake-v3',
      venueSymbol: 'WBNB/USDT',
      marketMechanism: 'concentrated_liquidity_amm',
      timeRegime: 'discrete_block',
      poolId: '0x172fcd41e0913e95784454622d1c3724f546f849',
      feePpm: 500,
    },
    'PlaybookProgram:gov:prog:quoting': {
      programId: 'gov:prog:quoting',
      title: 'Passive Quoting Archetype',
      archetype: 'ContinuousQuoting',
      paradigm: 'hft_market_making',
      modelArtifactResourceId: 'res:model:409dbab5',
      executionRules: { orderStyle: 'passive_post_only', maxToxicMarkout1sBps: -2.5 },
      applicableRegimes: ['normal', 'mean_reverting'],
    },
    'PlaybookProgram:gov:prog:atomic': {
      programId: 'gov:prog:atomic',
      title: 'BSC Atomic CLMM Searcher',
      archetype: 'AtomicOnchain',
      paradigm: 'onchain_mev',
      executionRules: { orderStyle: 'atomic_flash_bundle', legFailurePolicy: 'atomic_revert' },
    },
    'RiskPolicy:gov:risk:shadow': {
      policyId: 'gov:risk:shadow',
      allowLiveExecution: false,
      maxOrderNotionalUsd: 500,
      maxSlippageBps: 5,
      maxAbsDeltaUsd: 5000,
      maxAbsGammaUsd: 250,
      maxInventorySkewRatio: 0.35,
      maxSingleLegUnhedgedMs: 250,
      minMarginBufferRatio: 1.5,
      allowCrossOracleBasis: false,
    },
    'Market:src:mkt:orphan': {
      marketId: 'src:mkt:orphan',
      title: 'Market With Missing Venue',
      venueRef: 'src:venue:missing',
      venueSymbol: 'ORPHAN',
      marketMechanism: 'order_book',
    },
    'EvaluationReport:gov:eval:quoting': {
      reportId: 'gov:eval:quoting',
      programRef: 'gov:prog:quoting',
      conclusion: 'meets_objectives',
      sealedEvaluationHash: SHA_A,
    },
    'TradingMandate:gov:mandate:valid': {
      mandateId: 'gov:mandate:valid',
      programRef: 'gov:prog:quoting',
      riskPolicyRef: 'gov:risk:shadow',
      computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
      environment: 'paper',
      targetMarketRefs: ['src:mkt:bybit:btcusdt'],
      configDigest: SHA_B,
    },
    'TradingMandate:gov:mandate:incompatible': {
      mandateId: 'gov:mandate:incompatible',
      programRef: 'gov:prog:atomic',
      riskPolicyRef: 'gov:risk:shadow',
      computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
      environment: 'shadow',
      targetMarketRefs: ['src:mkt:bybit:btcusdt'],
      configDigest: SHA_B,
    },
  });

  const validBundle = await queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:mandate:valid' } },
    { objects: g.objects },
  );
  assert.equal(validBundle.compatible, true);
  assert.equal(validBundle.rustExecutionArchetype, 'ContinuousQuoting');
  assert.equal(validBundle.sealedEvaluationHash, SHA_A);
  assert.equal(validBundle.hardRiskEnvelope.allowLiveExecution, false);
  assert.equal(validBundle.hardRiskEnvelope.maxAbsGammaUsd, 250);
  assert.equal(validBundle.hardRiskEnvelope.maxInventorySkewRatio, 0.35);
  assert.equal(validBundle.hardRiskEnvelope.allowCrossOracleBasis, false);
  assert.equal(validBundle.compiledMarkets[0].precision.tickSize, '0.1');

  // Incompatible binding (AtomicOnchain on CEX venue) is flagged automatically by Ontology compiler!
  const badBundle = await queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:mandate:incompatible' } },
    { objects: g.objects },
  );
  assert.equal(badBundle.compatible, false);
  assert.match(badBundle.compatibilityIssues[0], /atomic_onchain_requires_dex_or_chain/);

  // Missing ExecutionVenue fails closed (compatible: false, missing_venue issue)
  g.records.set('TradingMandate:gov:mandate:missing-venue', {
    revision: 1,
    properties: {
      mandateId: 'gov:mandate:missing-venue',
      programRef: 'gov:prog:atomic',
      riskPolicyRef: 'gov:risk:shadow',
      computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
      environment: 'shadow',
      targetMarketRefs: ['src:mkt:orphan'],
      configDigest: SHA_B,
    },
  });
  const missingVenueBundle = await queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:mandate:missing-venue' } },
    { objects: g.objects },
  );
  assert.equal(missingVenueBundle.compatible, false);
  assert.match(missingVenueBundle.compatibilityIssues[0], /^missing_venue:src:venue:missing:src:mkt:orphan$/);
});

test('Submission guards, four-eyes Mandate approval, PositionGroup risk aggregation, and Receipt lifecycle pass', async () => {
  const receiptAt = '2026-12-17T05:00:00.000Z';
  const g = mockGraph(
    {
      'Portfolio:src:port:main': { portfolioId: 'src:port:main', kind: 'paper' },
      'MarginAccount:src:acc:bybit': {
        accountId: 'src:acc:bybit',
        equityUsd: 10000,
        marginBufferRatio: 3.2,
        reconciliationStatus: 'reconciled',
      },
      'PositionGroup:gov:grp:eth-carry': {
        groupId: 'gov:grp:eth-carry',
        state: 'BalancedActive',
        riskProfile: {
          netDeltaUsd: 12.5,
          netThetaCarryDailyUsd: 8.4,
          leggingOrRevertRiskUsd: 45.0,
        },
      },
      'RiskPolicy:gov:risk:1': { policyId: 'gov:risk:1', allowLiveExecution: false },
      'PlaybookProgram:gov:prog:1': {
        programId: 'gov:prog:1',
        title: 'Shadow Test Program',
        archetype: 'ContinuousQuoting',
        paradigm: 'hft_microstructure',
        upstreamHealth: 'healthy',
      },
      'LearningDirective:gov:dir:active': {
        directiveId: 'gov:dir:active',
        status: 'active',
        markings: [],
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      },
      'LearningDirective:gov:dir:sealed': {
        directiveId: 'gov:dir:sealed',
        status: 'active',
        markings: ['SEALED_HOLDOUT'],
        dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      },
      'TradingMandate:gov:mandate:1': {
        mandateId: 'gov:mandate:1',
        programRef: 'gov:prog:1',
        portfolioRef: 'src:port:main',
        riskPolicyRef: 'gov:risk:1',
        marginAccountRefs: ['src:acc:bybit'],
        environment: 'shadow',
        requestedBy: 'strategy-deployment-agent',
        state: 'AwaitingApproval',
        desiredState: 'active',
        observedState: 'unknown',
      },
      'ExecutionReceipt:rcpt:host:1': {
        receiptId: 'rcpt:host:1',
        operationId: 'monday-executor:ActivateMandate',
        observedAt: receiptAt,
        payloadDigest: SHA_A,
      },
      'ExecutionReceipt:rcpt:host:2': {
        receiptId: 'rcpt:host:2',
        operationId: 'monday-executor:SuspendMandate',
        observedAt: '2026-12-17T06:00:00.000Z',
        payloadDigest: SHA_B,
      },
    },
    {
      'Portfolio:src:port:main:marginAccounts': [{ type: 'MarginAccount', id: 'src:acc:bybit' }],
      'Portfolio:src:port:main:positionGroups': [{ type: 'PositionGroup', id: 'gov:grp:eth-carry' }],
    },
  );

  // Portfolio multi-paradigm risk surface aggregation
  const riskSurface = await queries.AggregatePortfolioRiskSurface(
    { portfolio: { type: 'Portfolio', id: 'src:port:main' } },
    { objects: g.objects },
  );
  assert.equal(riskSurface.totalEquityUsd, 10000);
  assert.equal(riskSurface.worstMarginBufferRatio, 3.2);
  assert.equal(riskSurface.aggregatedRiskVector.netDeltaUsd, 12.5);
  assert.equal(riskSurface.aggregatedRiskVector.netThetaCarryDailyUsd, 8.4);

  // ProgramAddressesActiveDirectives enforces unmarked active directives without leaking SEALED_HOLDOUT
  assert.equal(await guards.ProgramAddressesActiveDirectives({ addressedDirectiveRefs: [] }, { objects: g.objects }), false);
  assert.equal(await guards.ProgramAddressesActiveDirectives({ addressedDirectiveRefs: ['gov:dir:active'] }, { objects: g.objects }), true);

  // Four-eyes MandateApprovalIsEligible: rejects self-approval (including shared org: scope), accepts independent actorOwner!
  assert.equal(
    await guards.MandateApprovalIsEligible(
      { mandate: { type: 'TradingMandate', id: 'gov:mandate:1' } },
      { objects: g.objects, principal: { owner: 'org:monday', actorOwner: 'strategy-deployment-agent' } },
    ),
    false,
  );
  assert.equal(
    await guards.MandateApprovalIsEligible(
      { mandate: { type: 'TradingMandate', id: 'gov:mandate:1' } },
      { objects: g.objects, principal: { owner: 'org:monday', actorOwner: 'portfolio-risk-agent' } },
    ),
    true,
  );

  // Approve -> Activate -> Confirm LiveGuarded with Receipt -> Suspend with new Receipt (unlinks old receipt)
  await edits.ApproveMandate({ mandate: { type: 'TradingMandate', id: 'gov:mandate:1' } }, g.context('portfolio-risk-agent'));
  assert.equal(g.records.get('TradingMandate:gov:mandate:1').properties.state, 'Authorized');

  await edits.ActivateMandate({ mandate: { type: 'TradingMandate', id: 'gov:mandate:1' } }, g.context('strategy-deployment-agent'));
  assert.equal(g.records.get('TradingMandate:gov:mandate:1').properties.state, 'Activating');

  await edits.RecordMandateActivated(
    {
      mandate: { type: 'TradingMandate', id: 'gov:mandate:1' },
      receipt: { type: 'ExecutionReceipt', id: 'rcpt:host:1' },
    },
    g.context('strategy-deployment-agent'),
  );
  const afterAct = g.records.get('TradingMandate:gov:mandate:1').properties;
  assert.equal(afterAct.state, 'ShadowProbing');
  assert.equal(afterAct.observedState, 'active');
  assert.equal(afterAct.observedAt, receiptAt);
  assert.equal(afterAct.observedDigest, SHA_A);

  // Live mandate with allowLiveExecution=false must fail closed on RecordMandateActivated
  g.records.set('TradingMandate:gov:mandate:live-blocked', {
    revision: 1,
    properties: {
      mandateId: 'gov:mandate:live-blocked',
      riskPolicyRef: 'gov:risk:1',
      environment: 'live',
      state: 'Activating',
    },
  });
  await assert.rejects(
    edits.RecordMandateActivated(
      {
        mandate: { type: 'TradingMandate', id: 'gov:mandate:live-blocked' },
        receipt: { type: 'ExecutionReceipt', id: 'rcpt:host:1' },
      },
      g.context('strategy-deployment-agent'),
    ),
    /allowLiveExecution is false/i,
  );

  await edits.RecordMandateSuspended(
    {
      mandate: { type: 'TradingMandate', id: 'gov:mandate:1' },
      receipt: { type: 'ExecutionReceipt', id: 'rcpt:host:2' },
    },
    g.context('strategy-deployment-agent'),
  );
  assert.equal(g.removedLinks.length, 1);
  assert.equal(g.removedLinks[0].to.id, 'rcpt:host:1');
});

test('Polymorphic Interfaces, Chinese OpenOperationalReview titles, Counterfactual Cost Stress, and DecisionLoop close cleanly', async () => {
  const g = mockGraph({
    'MarketRegime:src:reg:1': {
      regimeId: 'src:reg:1',
      title: 'Bybit BTCUSDT 正常体制',
      eventAt: '2026-12-17T05:00:00Z',
      knownAt: '2026-12-17T05:00:01Z',
      evidenceDigest: SHA_A,
      sourceSystem: 'tokyo-market',
    },
    'Opportunity:src:opp:bsc-1': {
      opportunityId: 'src:opp:bsc-1',
      title: 'BSC PancakeV3 <-> Binance WBNB/USDT 跨池价差',
      opportunityFamily: 'onchain_mev',
      estimatedEdgeBps: 14.0,
      estimatedCostBps: 6.0,
      costCoverage: 'partial',
      executable: false,
      evidenceDigest: SHA_A,
      knownAt: '2026-12-17T05:00:02Z',
    },
    'DecisionLog:dec:1': {
      id: 'dec:1',
      name: '晋升 Strategy B 东京模拟驻场作战令',
      state: 'ready_for_review',
      judgment: {
        reason: '成本后净收益达标',
        alternative: '维持离线回测',
        rejectedBecause: '需实盘盘口毒流检验',
        expectedMetrics: { minMeanNetBps: 2.0, maxDrawdownPct: 5.0 },
      },
    },
    'DecisionObservation:obs:1': {
      id: 'obs:1',
      decisionId: 'dec:1',
      observedAt: '2026-12-17T04:00:00Z',
      evidence: 'live_readonly',
      metrics: { meanNetBps: 3.8, maxDrawdownPct: 1.4 },
    },
  });

  const freshness = await queries.InspectObservableFreshness(
    { asOf: '2026-12-17T05:05:00Z', maxAgeSeconds: 600 },
    { objects: g.objects },
  );
  assert.equal(freshness.totalObserved, 2);
  assert.equal(freshness.freshCount, 1);
  assert.equal(freshness.staleCount, 1);

  const lineage = await queries.InspectEvidenceLineage({ digest: SHA_A }, { objects: g.objects });
  assert.equal(lineage.matchCount, 2);

  // Automate-style per-target Chinese OperationalReview creation
  const revRef = await edits.OpenOperationalReview(
    {
      reviewId: 'auto-review:partial-cost:',
      target: { type: 'Opportunity', id: 'src:opp:bsc-1' },
      reason: '缺少 CEX 提现摩擦与跨链重平衡成本估算',
    },
    g.context('market-intelligence-agent'),
  );
  const createdRev = g.records.get(`OperationalReview:${revRef.id}`).properties;
  assert.match(createdRev.title, /^【交易机会成本复核】/);
  assert.equal(createdRev.triggerCategory, 'partial_cost');
  assert.equal(createdRev.opportunityRef, 'src:opp:bsc-1');

  // DecisionLoop outcome verification
  await edits.ConfirmTradingDecisionOutcome({
    decision: { type: 'DecisionLog', id: 'dec:1' },
    revision: 1,
    observation: { type: 'DecisionObservation', id: 'obs:1' },
    assessment: 'supported',
    lesson: '被动挂单有效规避 VIP0 吃单成本',
    appliesWhen: 'CEX 永续合约低毒流体制',
  }, g.context('independent-evaluator'));
  const obsAfter = await g.objects.read({ type: 'DecisionObservation', id: 'obs:1' });
  assert.equal(g.records.get('DecisionLog:dec:1').properties.outcome.observationDigest, engineDigest(obsAfter.properties));
});

test('Contract 3 keeps host evidence separate from the observed configuration throughout activation', async () => {
  const mandate = { type: 'TradingMandate', id: 'gov:m:receipt' };
  const g = mockGraph({
    ['TradingMandate:' + mandate.id]: { mandateId: mandate.id, state: 'Activating', environment: 'paper', configDigest: SHA_A },
  });
  const context = g.context('strategy-deployment-agent');
  const input = {
    receiptId: 'rcpt:config', title: 'Paper activation', mandateRef: mandate.id,
    operationId: 'monday-executor:ActivateMandate', externalId: 'unit-1', providerRef: 'paper',
    status: 'activated', sequence: 1, observedAt: '2026-12-17T01:00:00Z',
    payloadDigest: SHA_A, verifiedSource: 'monday-executor',
  };
  const guardInput = { receiptId: input.receiptId, operationId: input.operationId, payloadDigest: SHA_A };
  const action = model.actions.get('RecordExecutionReceipt');
  const edit = model.functions.get('RecordExecutionReceipt');
  const guard = model.functions.get('ExecutionReceiptIsVerified');
  const validateReceipt = model.objectValidators.get('ExecutionReceipt');
  assert.equal(await guards.ExecutionReceiptIsVerified(guardInput), true);
  for (const bad of [null, '', SHA_B.toUpperCase(), SHA_B.slice(1), SHA_B + '0', 'g'.repeat(64), [SHA_B]]) {
    assert.equal(await guards.ExecutionReceiptIsVerified({ ...guardInput, evidenceDigest: bad }), false);
    assert.equal(validateReceipt.safeParse({ ...input, evidenceDigest: bad }).success, false);
    assert.equal(validator(action.parameters).safeParse({ ...input, evidenceDigest: bad }).success, false);
  }
  assert.deepEqual(action.submissionCriteria[0].arguments.evidenceDigest, { parameter: 'evidenceDigest' });
  assert.deepEqual(action.parameters, edit.parameters);
  validateReceipt.parse(input);
  validator(action.parameters).parse(input);
  const both = { ...input, evidenceDigest: SHA_B };
  const args = validator(guard.parameters).parse({ ...guardInput, evidenceDigest: SHA_B });
  assert.equal(await guards.ExecutionReceiptIsVerified(args), true);
  await edits.RecordExecutionReceipt(validator(action.parameters).parse(both), context);
  const receipt = { type: 'ExecutionReceipt', id: input.receiptId };
  const stored = (await g.objects.read(receipt)).properties;
  assert.deepEqual(validateReceipt.parse(stored), both);
  await edits.RecordExecutionReceipt(both, context);
  assert.equal((await g.objects.read(receipt)).revision, 1, 'exact replay must not write');
  await assert.rejects(edits.RecordExecutionReceipt({ ...both, evidenceDigest: SHA_A }, context), /conflicting evidenceDigest/i);
  await assert.rejects(edits.RecordExecutionReceipt({ ...both, payloadDigest: SHA_B }, context), /conflicting.*receipt/i);
  assert.deepEqual((await g.objects.read(receipt)).properties, both);

  const legacy = { ...input, receiptId: 'rcpt:legacy' };
  const legacyRef = { ...receipt, id: legacy.receiptId };
  await edits.RecordExecutionReceipt(legacy, context);
  const enriched = { ...legacy, evidenceDigest: SHA_B };
  await assert.rejects(edits.RecordExecutionReceipt({ ...enriched, externalId: 'other' }, context), /conflicting.*receipt/i);
  assert.deepEqual((await g.objects.read(legacyRef)).properties, legacy);
  await edits.RecordExecutionReceipt(enriched, context);
  await edits.RecordExecutionReceipt(legacy, context);
  assert.deepEqual((await g.objects.read(legacyRef)).properties, enriched);
  assert.equal((await g.objects.read(legacyRef)).revision, 2, 'attach missing evidence only once');
  const transition = { mandate, action: 'RecordMandateActivated', receipt };
  const swapped = { ...both, receiptId: 'rcpt:swapped', payloadDigest: SHA_B, evidenceDigest: SHA_A };
  await edits.RecordExecutionReceipt(swapped, context);
  assert.equal(await guards.MandateTransitionIsValid({
    ...transition, receipt: { ...receipt, id: swapped.receiptId },
  }, context), false, 'matching evidence cannot replace the observed configuration');
  assert.equal(await guards.MandateTransitionIsValid(transition, context), true);
  await edits.RecordMandateActivated({ mandate, receipt }, context);
  const activated = (await g.objects.read(mandate)).properties;
  assert.equal(activated.state, 'PaperSimulating');
  assert.equal(activated.observedDigest, SHA_A);
  assert.equal(activated.syncDriftStatus, 'in_sync');
  assert.equal((await g.objects.read(receipt)).properties.evidenceDigest, SHA_B);
});

const withDigest = body => ({ ...body, payload_digest: sha256Canonical(body) });

test('Contract 4 verifies the Rust ExecutionQualityRollup digest in struct order', () => {
  // governance-contracts/src/cold_telemetry_tests.rs, minimal_rollup().finalize().
  const minimal = {
    schema_version: 'monday.execution_quality_rollup.v1', generated_at: '2026-12-09T04:00:00Z',
    strategy_version_id: 'sv:strategy-b-gbdt-v2', account_id: 'acct:paper-bybit-tokyo-v2',
    venue_id: 'venue:bybit-usdt-perps', environment: 'paper',
    window_from: '2026-12-08T04:00:00Z', window_to: '2026-12-09T04:00:00Z',
    trade_count: 18, tp_hits: 12, sl_hits: 2, ttl_exits: 4,
    selectivity_counters: {
      post_only_reject_count: 5, cancel_race_fill_count: 1, partial_fill_count: 3,
      burst_latency_applied_count: 2, missed_touch_queue_count: 7,
    },
    realized_half_spread_p50_bps: 1.8, realized_half_spread_p90_bps: 4.2, mean_net_bps: -2.35, max_drawdown_pct: 1.45,
    payload_digest: 'c0be2ade17b2f5a42145844f5056fd0ce53be64cf1f90ad6b72ac7a548c9604b',
  };
  const project = input => model.objectValidators.get('ExecutionTelemetry').parse(projectExecutionQualityRollup(input));
  const telemetry = project(minimal);
  assert.equal(telemetry.evidenceDigest, minimal.payload_digest);
  assert.deepEqual(telemetry.selectivity, { cancelRaceFillCount: 1 });
  const { payload_digest, ...body } = minimal;
  assert.throws(() => project(withDigest(body)), /digest mismatch/, 'sorted keys produce a different digest');

  // The full paper fixture and a float-format boundary case were sealed by the same Rust finalize().
  const full = {
    ...minimal, venue_id: 'venue:binance-usdm-perps', mean_net_bps: 14.8,
    fill_selectivity_gap_bps: -3.2, evaluated_armed_signals: 142, missed_deep_wicks_count: 9,
    top_symbol: 'SOLUSDT', top_symbol_share_pct: 22.2, questdb_table_ref: 'questdb:monday_exec_telemetry.exec_fills_us_v1',
    portfolio_snapshot_id: 'snap:paper-b-v2-20261209T0400', execution_receipt_ids: ['rcpt:exec:dep-001:rev-3:activate'],
    notes: '24h cold rollup synced to QuestDB and MondayV2 Ontology SQL.',
    feed_validity_transitions: { stale_count: 2, crossed_count: 1, gapped_count: 3, cancel_all_triggers: 4 },
    oms_reject_escalation: { cancel_rejected_count: 3, pending_fill_transitions: 1, expected_reject_cooldowns: 2, fatal_reject_halts: 0 },
    fill_markouts_bps: { h0s: '-5.5', h1s: '4.5', h2s: '14.5', h4s: '34.5', h8s: '-25.5', h16s: '44.5', sample_count: 7 },
    onchain_state_checks: [
      { chain_id: 137, venue: 'polymarket:polygon', reorg_resync_count: 1, window_drift_count: 0, bloom_retry_timeouts: 2, last_verified_block: 65123456 },
      { chain_id: 1, venue: 'univ3:ethereum', reorg_resync_count: 0, window_drift_count: 1, bloom_retry_timeouts: 0, last_verified_block: 21000042 },
    ],
    payload_digest: '988b505706e2169fe245dfeabddefe9e75f139c0beed2b654fef51da04a6da63',
  };
  const reverse = obj => Object.fromEntries(Object.entries(obj).reverse());
  const reordered = reverse({ ...full, selectivity_counters: reverse(full.selectivity_counters),
    onchain_state_checks: full.onchain_state_checks.map(reverse) });
  assert.equal(project(reordered).selectivity.missedDeepWicksCount, 9);
  assert.equal(project({
    ...minimal, realized_half_spread_p50_bps: 1e-6, realized_half_spread_p90_bps: 1e16,
    mean_net_bps: -0, max_drawdown_pct: 1, fill_selectivity_gap_bps: 1e-5, top_symbol_share_pct: 90,
    payload_digest: 'c785b4d76f0154228ac9ab2936fe38467c05b9b39bc9ce500a39395735ec4487',
  }).performance.maxDrawdownPct, 1);
  for (const change of [
    { mean_net_bps: 1 }, { notes: 'changed' }, { mandate_id: 'other' },
    { selectivity_counters: { ...full.selectivity_counters, missed_touch_queue_count: 0 } },
    { selectivity_counters: { ...full.selectivity_counters, filled_orders: 18 } },
    { onchain_state_checks: [...full.onchain_state_checks].reverse() },
  ]) assert.throws(() => project({ ...full, ...change }), /digest mismatch/);
});

test('Contract 4 verifies the recursively sorted Rust AccountLedgerProjectionV1 digest', () => {
  // governance-contracts/tests/account_ledger_projection_e2e.rs, sample_projection().finalize().
  const ledger = {
    schema_version: 'monday.account_ledger_projection.v1', projected_at: '2026-12-09T04:05:00Z',
    hot_path_foundry_calls_forbidden: true, ledger_sequence: 4207, strategy_version_id: 'sv:strategy-b-gbdt-v2',
    account_id: 'acct:paper-bybit-tokyo-v2', venue_id: 'venue:bybit-usdt-perps',
    portfolio_id: 'pf:paper-strategy-b-gbdt-v2', account_mode: 'PAPER_ONLY_ZERO_REAL_MONEY',
    positions: [
      { symbol: 'BTCUSDT', venue_symbol: 'BTCUSDT', exact_decimal_qty: '0.015', vwap_price: '96250.5',
        realized_pnl_usd: '42.185', unrealized_pnl_usd: '0', updated_at: '2026-12-09T04:04:58.250Z' },
      { symbol: 'ETHUSDT', venue_symbol: 'ETHUSDT', exact_decimal_qty: '-0.5', vwap_price: '3680.25',
        realized_pnl_usd: '-11', unrealized_pnl_usd: '8.75', updated_at: '2026-12-09T04:04:59Z' },
    ],
    open_orders: [
      { order_id: 'bybit-paper-ord-9001', client_order_id: 'monday-cli-9001', symbol: 'SOLUSDT', side: 'Buy',
        order_type: 'Limit', tif: 'PostOnly', reduce_only: false, limit_price: '218.45', original_qty: '2.5',
        filled_qty: '0.5', remaining_qty: '2', state: 'PartiallyFilled' },
      { order_id: 'bybit-paper-ord-9002', client_order_id: 'monday-cli-9002', symbol: 'BTCUSDT', side: 'Sell',
        order_type: 'Market', tif: 'IOC', reduce_only: true, limit_price: null, original_qty: '0.015',
        filled_qty: '0', remaining_qty: '0.015', state: 'PendingNew' },
    ],
    reconciliation: { exchange_reconciled: true, mismatch_count: 0, last_reconciled_at: '2026-12-09T04:04:55Z' },
    monday_v2_refs: {
      execution_venue_ref: 'venue:bybit-usdt-perps', trading_account_ref: 'acct:paper-bybit-tokyo-v2',
      strategy_version_ref: 'sv:strategy-b-gbdt-v2', portfolio_ref: 'pf:paper-strategy-b-gbdt-v2',
      latest_snapshot_ref: 'snap:paper-b-v2-20261209T0400', latest_receipt_ref: 'rcpt:exec:dep-001:rev-3:activate',
    },
    payload_digest: '785336b389f2bb6b97ea1a93f3b447fa0c26c68d845264de335a10a8b9449764',
  };
  const result = projectAccountLedgerProjection(ledger);
  assert.equal(result.marginAccount, null);
  assert.deepEqual(result.positions.map(p => model.objectValidators.get('Position').parse(p).quantity), ['0.015', '-0.5']);
  ledger.open_orders[0].remaining_qty = '1';
  assert.throws(() => projectAccountLedgerProjection(ledger), /digest mismatch/);
});

test('Contract 4 projects only measured return and order statistics into ExecutionTelemetry', () => {
  const rollupBody = {
    schema_version: 'monday.execution_quality_rollup.v1',
    mandate_id: 'src:mandate:strat-b',
    portfolio_id: 'src:portfolio:crypto-perp',
    environment: 'PAPER',
    window_start: '2026-12-17T00:00:00Z',
    window_end: '2026-12-17T01:00:00Z',
    generated_at: '2026-12-17T01:00:05Z',
    trade_count: 14,
    mean_net_bps: 4.2,
    max_drawdown_pct: 1.1,
    evaluated_armed_signals: 40,
    fill_markouts_bps: { sample_count: 14, m0s: '0', m1s: '1.1', m2s: '1.9', m4s: '2.4', m8s: '3.0', m16s: '3.5' },
    feed_validity_transitions: { valid_transitions: 120, stale_transitions: 1, crossed_transitions: 0, cancel_all_triggers: 0 },
  };
  function project(counters) {
    const body = counters ? { ...rollupBody, selectivity_counters: counters } : rollupBody;
    return model.objectValidators.get('ExecutionTelemetry').parse(projectExecutionQualityRollup(withDigest(body)));
  }
  const telemetry = project();
  assert.equal(telemetry.knownAt, rollupBody.generated_at);
  assert.equal(telemetry.performance.meanNetBps, 4.2);
  assert.equal('netReturnBps' in telemetry.performance, false);
  assert.equal(telemetry.selectivity.evaluatedArmedSignals, 40);
  assert.equal('submittedOrders' in telemetry.selectivity, false);
  assert.equal('filledOrders' in telemetry.selectivity, false);
  assert.equal('missedDeepWicksCount' in project({ missed_touch_queue_count: 7 }).selectivity, false);
  const partial = project({ submitted_orders: 9, partial_fill_count: 3 });
  assert.equal(partial.selectivity.submittedOrders, 9);
  assert.equal('filledOrders' in partial.selectivity, false);
  const orders = project({ submitted_orders: 9, filled_orders: 0 });
  assert.equal(orders.selectivity.submittedOrders, 9);
  assert.equal(orders.selectivity.filledOrders, 0);
  const { evaluated_armed_signals, ...withoutSignals } = rollupBody;
  const fills = projectExecutionQualityRollup(withDigest({ ...withoutSignals, selectivity_counters: { filled_orders: 2 } }));
  assert.deepEqual(model.objectValidators.get('ExecutionTelemetry').parse(fills).selectivity, { filledOrders: 2 });
});

test('Contract 4 rejects invalid source counters and overflow in a sum of safe counts', () => {
  const project = fields => projectExecutionQualityRollup(withDigest({
    schema_version: 'monday.execution_quality_rollup.v1', trade_count: 1,
    window_from: '2026-12-17T00:00:00Z', window_to: '2026-12-17T01:00:00Z', ...fields,
  }));
  for (const bad of [2 ** 53, -1, 0.5, '1', null]) {
    for (const fields of [
      { trade_count: bad }, { fill_markouts_bps: { sample_count: bad } },
      { evaluated_armed_signals: bad }, { missed_deep_wicks_count: bad },
      { selectivity_counters: { submitted_orders: bad } }, { selectivity_counters: { filled_orders: bad } },
      { selectivity_counters: { cancel_race_fill_count: bad } }, { selectivity_counters: { leg_recovery_triggers: bad } },
      { selectivity_counters: { bundle_revert_count: bad } }, { feed_validity_transitions: { stale_count: bad } },
      { feed_validity_transitions: { cancel_all_triggers: bad } }, { oms_reject_escalation: { fatal_reject_halts: bad } },
      { onchain_state_checks: [{ reorg_resync_count: bad }] },
    ]) assert.throws(() => project(fields), /safe integer/, JSON.stringify(fields));
  }
  const max = Number.MAX_SAFE_INTEGER;
  const checks = [{ reorg_resync_count: max }];
  const boundary = project({ trade_count: max, fill_markouts_bps: { sample_count: 0 }, onchain_state_checks: checks });
  model.objectValidators.get('ExecutionTelemetry').parse(boundary);
  assert.equal(boundary.performance.tradeCount, max);
  assert.equal(boundary.markouts.sampleCount, 0);
  assert.equal(boundary.feedHealth.onchainReorgCount, max);
  assert.throws(() => project({ onchain_state_checks: [...checks, { reorg_resync_count: 1 }] }), /safe integer/);
  assert.throws(() => project({ onchain_state_checks: {} }), /must be an array/);
});

test('Contract 4 carries verified positions and balances independently of margin mode and resolves ledger references', () => {
  const ledgerBody = {
    schema_version: 'monday.account_ledger_projection.v1',
    projected_at: '2026-12-17T01:00:00Z',
    hot_path_foundry_calls_forbidden: true,
    ledger_sequence: 108,
    account_id: 'acct-bybit-1',
    venue_id: 'bybit-linear',
    portfolio_id: 'crypto-perp',
    account_mode: 'PAPER',
    balances: [{ asset_id: 'USDT', amount: '105.0000000000000001', available: '100.0000', settlement_unit_ref: 'src:unit:usdt' }],
    positions: [{
      symbol: 'BTCUSDT',
      exact_decimal_qty: '0.25',
      vwap_price: '95000.5',
      realized_pnl_usd: '120.25',
      unrealized_pnl_usd: '-15.5',
      updated_at: '2026-12-17T01:00:00Z',
    }],
    reconciliation: { exchange_reconciled: true, mismatch_count: 0, last_reconciled_at: '2026-12-17T01:00:00Z' },
    monday_v2_refs: {
      execution_venue_ref: 'src:venue:bybit-linear',
      strategy_version_ref: 'sv:strategy-b',
      trading_account_ref: 'src:account:bybit-linear:acct-bybit-1',
      portfolio_ref: 'src:portfolio:crypto-perp',
    },
  };
  const { monday_v2_refs: refs, ...base } = ledgerBody;
  const project = (fields) => projectAccountLedgerProjection(withDigest({ ...base, ...fields }));
  for (const key of ['ontology_refs', 'monday_v3_refs', 'monday_v2_refs']) {
    for (const mode of [undefined, 'unsupported', null]) {
      const result = project({ [key]: refs, ...(mode !== undefined ? { margin_mode: mode } : {}) });
      assert.equal(result.marginAccount, null);
      const position = model.objectValidators.get('Position').parse(result.positions[0]);
      const balance = model.objectValidators.get('Balance').parse(result.balances[0]);
      assert.equal(position.accountRef, refs.trading_account_ref);
      assert.equal(balance.accountRef, refs.trading_account_ref);
      assert.deepEqual(balance.amount, { assetId: 'USDT', amount: '105.0000000000000001' });
      assert.equal(balance.available.amount, '100.0000');
      assert.equal(balance.settlementUnitRef, 'src:unit:usdt');
    }
  }
  const aliases = { monday_v2_refs: refs, monday_v3_refs: refs, ontology_refs: Object.fromEntries(Object.entries(refs).reverse()) };
  for (const mode of ['self_custody_wallet', 'spot_cash', 'isolated_margin', 'cross_margin', 'portfolio_margin']) {
    const result = project({ ...aliases, margin_mode: mode, balances: [] });
    const account = model.objectValidators.get('MarginAccount').parse(result.marginAccount);
    assert.equal(account.marginMode, mode);
    assert.equal(account.status, 'unknown');
    assert.equal(account.mismatchCount, 0);
    assert.deepEqual(result.balances, []);
  }
  for (const key of Object.keys(aliases)) {
    assert.throws(() => project({ ...aliases, [key]: { ...refs, portfolio_ref: 'src:other' } }), /conflicting/i);
    const { strategy_version_ref, ...missing } = refs;
    assert.throws(() => project({ [key]: missing }), /strategy_version_ref/);
    assert.throws(() => project({ [key]: { ...refs, extra: 'unknown' } }), /unknown.*ref/i);
    for (const field of ['strategy_version_ref', 'latest_snapshot_ref', 'latest_receipt_ref']) {
      for (const bad of [false, 42, [], {}, '', ' ', 'bad ref', 'x'.repeat(257)]) {
        assert.throws(() => project({ [key]: { ...refs, [field]: bad } }), new RegExp(field));
      }
    }
    assert.throws(() => project({ ...aliases, [key]: { ...refs, latest_receipt_ref: false } }), /latest_receipt_ref/);
  }
  for (const invalid of [{}, { ontology_refs: null }, { monday_v3_refs: {} }, { monday_v2_refs: { ...refs, execution_venue_ref: '' } }]) {
    assert.throws(() => project(invalid), /refs|primary key/i);
  }
  assert.throws(() => project({ ...aliases, balances: [{ asset_id: 'USD', amount: 1.25 }] }), /exact decimal/);
  assert.throws(() => project({ ...aliases, hot_path_foundry_calls_forbidden: false }), /airgap/);
  assert.throws(() => projectAccountLedgerProjection({ ...withDigest(ledgerBody), margin_mode: 'spot_cash' }), /digest mismatch/);
  for (const mismatch_count of [2 ** 53, -1, 0.5, '1', null]) {
    assert.throws(() => project({ ...aliases, reconciliation: { mismatch_count } }), /safe integer/);
  }
  const max = project({ ...aliases, margin_mode: 'spot_cash', reconciliation: { mismatch_count: Number.MAX_SAFE_INTEGER } });
  assert.equal(model.objectValidators.get('MarginAccount').parse(max.marginAccount).mismatchCount, Number.MAX_SAFE_INTEGER);
});

test('Time series windows aggregate five observations', () => {
  const points = [
    { t: '2026-12-17T00:00:00Z', v: 1.0 },
    { t: '2026-12-17T00:01:00Z', v: 2.0 },
    { t: '2026-12-17T00:02:00Z', v: 3.0 },
    { t: '2026-12-17T00:03:00Z', v: 4.0 },
    { t: '2026-12-17T00:04:00Z', v: 5.0 },
  ];
  assert.deepEqual(timeSeriesWindows(points, { size: 5, step: 1 }, 'avg'), [{ t: '2026-12-17T00:04:00Z', v: 3.0 }]);
});

test('3.1.1 dynamic closed-loop: drift/heartbeat loss & upstream invalidation cascade-block MandateApprovalIsEligible', async (t) => {
  const baseRecords = {
    'RiskPolicy:gov:risk:1': { policyId: 'gov:risk:1', allowLiveExecution: false },
    'MarginAccount:src:acc:1': { accountId: 'src:acc:1', reconciliationStatus: 'reconciled', status: 'active' },
    'PlaybookProgram:gov:prog:1': {
      programId: 'gov:prog:1',
      archetype: 'ContinuousQuoting',
      paradigm: 'hft_microstructure',
      upstreamHealth: 'healthy',
      applicableRegimes: ['normal', 'mean_reverting'],
      executionRules: { legFailurePolicy: 'passive_flatten' },
      codeDigest: SHA_A,
    },
    'Market:src:mkt:1': { marketId: 'src:mkt:1', venueRef: 'src:venue:bybit', lastRegimeRef: 'src:reg:1' },
    'MarketRegime:src:reg:1': { regimeId: 'src:reg:1', marketRef: 'src:mkt:1', regimeState: 'normal' },
    'PositionGroup:src:grp:1': { groupId: 'src:grp:1', state: 'BalancedActive' },
    'TradingMandate:gov:m:1': {
      mandateId: 'gov:m:1',
      programRef: 'gov:prog:1',
      riskPolicyRef: 'gov:risk:1',
      marginAccountRefs: ['src:acc:1'],
      targetMarketRefs: ['src:mkt:1'],
      computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
      environment: 'paper',
      desiredState: 'active',
      observedState: 'active',
      syncDriftStatus: 'in_sync',
      configDigest: SHA_A,
      observedDigest: SHA_A,
      requestedBy: 'strategy-deployment-agent',
      state: 'AwaitingApproval',
    },
  };
  const baseLinks = {
    'TradingMandate:gov:m:1:positionGroups': [{ type: 'PositionGroup', id: 'src:grp:1' }],
  };

  // Baseline healthy graph approves cleanly under four-eyes
  const gOk = mockGraph(baseRecords, baseLinks);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gOk.context('risk-officer')), true);

  // 1. Heartbeat lost blocks approval
  const gHb = mockGraph({ ...baseRecords, 'TradingMandate:gov:m:1': { ...baseRecords['TradingMandate:gov:m:1'], syncDriftStatus: 'heartbeat_lost' } }, baseLinks);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gHb.context('risk-officer')), false);

  // 2. Digest mismatch blocks approval
  const gDig = mockGraph({ ...baseRecords, 'TradingMandate:gov:m:1': { ...baseRecords['TradingMandate:gov:m:1'], observedDigest: SHA_B } }, baseLinks);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gDig.context('risk-officer')), false);

  // 3. Upstream PlaybookProgram model invalidation cascades to block Mandate approval
  const gProg = mockGraph({ ...baseRecords, 'PlaybookProgram:gov:prog:1': { ...baseRecords['PlaybookProgram:gov:prog:1'], upstreamHealth: 'model_invalidated' } }, baseLinks);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gProg.context('risk-officer')), false);

  // 4. Upstream failed EvaluationReport cascades to block Mandate approval
  const gEval = mockGraph(
    { ...baseRecords, 'EvaluationReport:gov:eval:fail': { reportId: 'gov:eval:fail', programRef: 'gov:prog:1', conclusion: 'does_not_meet' } },
    { ...baseLinks, 'PlaybookProgram:gov:prog:1:evaluations': [{ type: 'EvaluationReport', id: 'gov:eval:fail' }] },
  );
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gEval.context('risk-officer')), false);

  // 5. Toxic flow MarketRegime on target market cascades to block Mandate approval
  const gToxic = mockGraph({ ...baseRecords, 'MarketRegime:src:reg:1': { regimeId: 'src:reg:1', marketRef: 'src:mkt:1', regimeState: 'toxic_flow_spike' } }, baseLinks);
  const query = gToxic.objects.query;
  gToxic.objects.query = q => {
    if (q.type === 'MarketRegime') assert.deepEqual(q.where, { marketRef: 'src:mkt:1' });
    return query(q);
  };
  assert.equal((await queries.InspectMandateReadiness(
    { mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gToxic.context(),
  )).toxicOrBlockedRegimeCount, 1);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gToxic.context('risk-officer')), false);

  // A visible older normal row cannot stand in for a hidden or dangling current pointer.
  const gMissing = mockGraph({
    ...baseRecords,
    'Market:src:mkt:1': { ...baseRecords['Market:src:mkt:1'], lastRegimeRef: 'src:reg:unavailable' },
  }, baseLinks);
  const mandate = { type: 'TradingMandate', id: 'gov:m:1' };
  assert.equal((await queries.InspectMandateReadiness({ mandate }, gMissing.context())).toxicOrBlockedRegimeCount, 1);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate }, gMissing.context('risk-officer')), false);

  // The same source key can be delivered again with a much older event time.
  const initial = { ...baseRecords['Market:src:mkt:1'], lastRegimeRef: undefined };
  const sample = (hour, regimeState) => ({
    marketRef: 'src:mkt:1', eventAt: '2026-12-10T' + hour + ':00:00Z', regimeState,
  });
  const gRegime = mockGraph({
    ...baseRecords, 'Market:src:mkt:1': initial,
    'MarketRegime:src:reg:1': sample('03', 'normal'), 'MarketRegime:newer': sample('06', 'toxic_flow_spike'),
  }, baseLinks);
  const relate = id => edits.RelateV3DomainRecords({
    domain: 'Market', objectTypes: ['MarketRegime'], objectIds: [id],
  }, gRegime.context());
  const eligible = () => guards.MandateApprovalIsEligible({ mandate }, gRegime.context('risk-officer'));
  await relate('src:reg:1');
  const projected = () => gRegime.records.get('Market:src:mkt:1').properties;
  assert.equal(projected().lastRegimeRef, 'newer');
  assert.equal(await eligible(), false);
  gRegime.records.set('MarketRegime:newer', sample('03', 'normal'));
  assert.equal(await eligible(), false, 'source rollback must fail closed even before repair');
  await relate('newer');
  assert.equal(projected().lastRegimeState, 'toxic_flow_spike');
  assert.equal(Date.parse(projected().lastRegimeEventAt), Date.parse('2026-12-10T06:00:00Z'));
  assert.equal(await eligible(), false);
  gRegime.records.set('MarketRegime:recovered', sample('07', 'normal'));
  await relate('src:reg:1');
  assert.equal(projected().lastRegimeRef, 'recovered');
  assert.equal(await eligible(), true);
  gRegime.records.set('MarketRegime:pending', sample('08', 'toxic_flow_spike'));
  assert.equal(await eligible(), false, 'a newly indexed toxic fact precedes its relation update');
  assert.equal((await queries.InspectMandateReadiness({ mandate }, gRegime.context())).toxicOrBlockedRegimeCount, 1);

  // A selected repair, a full sweep and both decision readers must agree on
  // the entire ordering key, even when ingestion overwrites the winning row.
  for (const { name, winner, accepted, replay, rival, competing } of [
    { name: 'sub-millisecond ordering', winner: 'a', accepted: '06:00:00.000900Z', rival: 'z', competing: '06:00:00.000100Z' },
    { name: 'replayed winner and lower-ID tie', winner: 'z', accepted: '06:00:00Z', replay: '03:00:00Z', rival: 'a', competing: '06:00:00Z' },
    { name: 'same instant with offset and higher-ID normal', winner: 'a', accepted: '06:00:00.000000001Z', rival: 'z', competing: '14:00:00.000000001+08:00' },
  ]) {
    await t.test(name, async () => {
      const observation = (time, regimeState) => ({
        marketRef: 'src:mkt:1', eventAt: '2026-12-10T' + time, regimeState,
      });
      const toxic = observation(accepted, 'toxic_flow_spike');
      const g = mockGraph({ ...baseRecords, 'Market:src:mkt:1': initial, ['MarketRegime:' + winner]: toxic }, baseLinks);
      const repair = async id => JSON.parse((await edits.RelateV3DomainRecords({
        domain: 'Market', objectTypes: ['MarketRegime'], ...(id ? { objectIds: [id] } : {}),
      }, g.context())).id);
      const state = () => g.records.get('Market:src:mkt:1').properties;
      const blocked = async () => {
        assert.equal(await guards.MandateApprovalIsEligible({ mandate }, g.context('risk-officer')), false);
        assert.equal((await queries.InspectMandateReadiness({ mandate }, g.context())).toxicOrBlockedRegimeCount, 1);
      };
      await repair(winner);
      if (replay) g.records.set('MarketRegime:' + winner, observation(replay, 'normal'));
      g.records.set('MarketRegime:' + rival, observation(competing, 'normal'));
      await blocked();
      for (const id of [rival, undefined]) {
        const receipt = await repair(id);
        assert.deepEqual([receipt.linked, receipt.unlinked], [0, 0]);
        assert.equal(state().lastRegimeRef, winner);
        assert.equal(state().lastRegimeEventAt, toxic.eventAt);
        assert.equal(state().lastRegimeState, toxic.regimeState);
        await blocked();
      }
      // One nanosecond after the latest possible winning instant is a real recovery.
      g.records.set('MarketRegime:recovery', observation('06:00:00.000900001Z', 'normal'));
      await repair('recovery');
      assert.equal(state().lastRegimeRef, 'recovery');
      assert.equal(await guards.MandateApprovalIsEligible({ mandate }, g.context('risk-officer')), true);
    });
  }

  // 6. Downstream LegImbalanced PositionGroup cascades to block Mandate approval
  const gLeg = mockGraph({ ...baseRecords, 'PositionGroup:src:grp:1': { groupId: 'src:grp:1', state: 'LegImbalanced' } }, baseLinks);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gLeg.context('risk-officer')), false);

  // 7. OpenOperationalReview on PlaybookProgram works and triggers upstream cascade block
  const gProgRev = mockGraph(baseRecords, baseLinks);
  assert.equal(await guards.CanOpenOperationalReview({ reviewId: 'auto-review:upstream-program-invalid:1', target: { type: 'PlaybookProgram', id: 'gov:prog:1' } }, gProgRev.context('operator')), true);
  await edits.OpenOperationalReview({
    reviewId: 'auto-review:upstream-program-invalid:',
    target: { type: 'PlaybookProgram', id: 'gov:prog:1' },
    reason: '模型工件已撤销',
    recommendations: '暂停下游作战令',
  }, gProgRev.context('operator'));
  // Link back-nav `PlaybookProgram:gov:prog:1:reviews` so follow simulates graph edge
  const revId = [...gProgRev.records.keys()].find((k) => k.startsWith('OperationalReview:')).slice('OperationalReview:'.length);
  const gProgRevBlocked = mockGraph(Object.fromEntries(gProgRev.records), {
    ...baseLinks,
    'PlaybookProgram:gov:prog:1:reviews': [{ type: 'OperationalReview', id: revId }],
  });
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gProgRevBlocked.context('risk-officer')), false);
  const readinessBlocked = await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, { objects: gProgRevBlocked.objects });
  assert.equal(readinessBlocked.upstreamHealthy, false);
  assert.equal(readinessBlocked.programBlockingReviewCount, 1);
  assert.equal(readinessBlocked.liveEligible, false);

  // 8. Stale observedAt expires heartbeat even when persisted syncDriftStatus still says in_sync
  const staleAt = new Date(Date.now() - 180_000).toISOString();
  const gStale = mockGraph({
    ...baseRecords,
    'TradingMandate:gov:m:1': { ...baseRecords['TradingMandate:gov:m:1'], syncDriftStatus: 'in_sync', observedAt: staleAt },
  }, baseLinks);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gStale.context('risk-officer')), false);
  const readinessStale = await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, { objects: gStale.objects });
  assert.equal(readinessStale.heartbeatStale, true);
  assert.equal(readinessStale.driftFree, false);
  assert.equal(readinessStale.syncDriftStatus, 'heartbeat_lost');
});

test('3.2.0: latest MarketRegime selection, TransferCorridor pause guard, MEV compiler params, and local Chinese/English embedTextLocal', async () => {
  // 1. Historical toxic_flow_spike superseded by newer normal MarketRegime must NOT permanently block approval
  const gRecovered = mockGraph(
    {
      'RiskPolicy:gov:risk:1': { policyId: 'gov:risk:1', allowLiveExecution: false, maxOrderNotionalUsd: 5000, maxSlippageBps: 12 },
      'MarginAccount:src:acc:1': { accountId: 'src:acc:1', reconciliationStatus: 'reconciled', status: 'active' },
      'PlaybookProgram:gov:prog:1': { programId: 'gov:prog:1', archetype: 'TargetExposure', paradigm: 'trend_alpha', upstreamHealth: 'healthy', applicableRegimes: ['normal'] },
      'Market:src:mkt:1': { marketId: 'src:mkt:1', venueRef: 'src:venue:bybit', baseUnitRef: 'src:unit:btc', quoteUnitRef: 'src:unit:usdt-bybit' },
      'MarketRegime:src:reg:old-toxic': { regimeId: 'src:reg:old-toxic', marketRef: 'src:mkt:1', eventAt: '2026-12-17T01:00:00.000Z', regimeState: 'toxic_flow_spike' },
      'MarketRegime:src:reg:new-normal': { regimeId: 'src:reg:new-normal', marketRef: 'src:mkt:1', eventAt: '2026-12-17T02:00:00.000Z', regimeState: 'normal' },
      'TradingMandate:gov:m:1': {
        mandateId: 'gov:m:1',
        programRef: 'gov:prog:1',
        riskPolicyRef: 'gov:risk:1',
        marginAccountRefs: ['src:acc:1'],
        targetMarketRefs: ['src:mkt:1'],
        syncDriftStatus: 'in_sync',
        configDigest: SHA_A,
        observedDigest: SHA_A,
        requestedBy: 'strategy-deployment-agent',
        state: 'AwaitingApproval',
      },
    },
  );
  const query = gRecovered.objects.query;
  const regimeReads = [];
  gRecovered.objects.query = q => {
    if (q.type === 'MarketRegime') regimeReads.push(q.where);
    return query(q);
  };
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, gRecovered.context('risk-officer')), true);
  const readinessRecovered = await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:1' } }, { objects: gRecovered.objects });
  assert.equal(readinessRecovered.toxicOrBlockedRegimeCount, 0);
  assert.deepEqual(regimeReads, [{ marketRef: 'src:mkt:1' }, { marketRef: 'src:mkt:1' }]);

  // 2. Paused TransferCorridor blocks cross_arb_carry approval and surfaces in CompileMandateToRustBundle
  const gCorridor = mockGraph(
    {
      'RiskPolicy:gov:risk:arb': { policyId: 'gov:risk:arb', allowLiveExecution: false, maxOrderNotionalUsd: 2000, maxSlippageBps: 10 },
      'ExecutionVenue:src:venue:bsc': { venueId: 'src:venue:bsc', venueCode: 'pancakeswap_v3', exchangeModel: 'dex', timeRegime: 'discrete_block', capabilities: {} },
      'SettlementUnit:src:unit:usdt-bsc': { unitId: 'src:unit:usdt-bsc' },
      'TransferCorridor:src:corridor:binance-bsc-usdt': {
        corridorId: 'src:corridor:binance-bsc-usdt',
        title: 'Binance USDT -> BSC BEP20 USDT',
        fromUnitRef: 'src:unit:usdt-binance',
        toUnitRef: 'src:unit:usdt-bsc',
        corridorKind: 'cex_withdrawal',
        status: 'paused',
      },
      'PlaybookProgram:gov:prog:arb': {
        programId: 'gov:prog:arb',
        archetype: 'AtomicOnchain',
        paradigm: 'cross_arb_carry',
        upstreamHealth: 'healthy',
        executionRules: { toxicityGuardMode: 'widen' },
      },
      'Market:src:mkt:bsc-bnb': {
        marketId: 'src:mkt:bsc-bnb',
        venueRef: 'src:venue:bsc',
        quoteUnitRef: 'src:unit:usdt-bsc',
        venueSymbol: 'WBNB/USDT',
        marketMechanism: 'clmm',
      },
      'TradingMandate:gov:m:arb': {
        mandateId: 'gov:m:arb',
        programRef: 'gov:prog:arb',
        riskPolicyRef: 'gov:risk:arb',
        targetMarketRefs: ['src:mkt:bsc-bnb'],
        allocatedCapital: { amount: '1500', asset: 'USDT' },
        computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
        environment: 'shadow',
        state: 'AwaitingApproval',
        syncDriftStatus: 'in_sync',
        configDigest: SHA_A,
        observedDigest: SHA_A,
        requestedBy: 'strategy-deployment-agent',
      },
    },
    {
      'SettlementUnit:src:unit:usdt-bsc:inboundCorridors': [{ type: 'TransferCorridor', id: 'src:corridor:binance-bsc-usdt' }],
    },
  );
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:arb' } }, gCorridor.context('risk-officer')), false);
  const compiledArb = await queries.CompileMandateToRustBundle({ mandate: { type: 'TradingMandate', id: 'gov:m:arb' } }, { objects: gCorridor.objects });
  assert.equal(compiledArb.compatible, false);
  assert.equal(compiledArb.pausedTransferCorridors.length, 1);
  assert.match(compiledArb.compatibilityIssues[0], /^transfer_corridor_paused:src:corridor:binance-bsc-usdt$/);
  assert.equal(compiledArb.mevSearcherParams.principalUsd, 1500);
  assert.equal(compiledArb.mevSearcherParams.executable, false);
  assert.equal(compiledArb.mevSearcherParams.researchOnly, true);

  // 2b. Non-USD allocatedCapital denomination on AtomicOnchain fails closed instead of assuming USD
  const baseCorridorProps = Object.fromEntries([...gCorridor.records.entries()].map(([k, v]) => [k, v.properties ?? v]));
  const gBtcCap = mockGraph({
    ...baseCorridorProps,
    'TransferCorridor:src:corridor:binance-bsc-usdt': {
      corridorId: 'src:corridor:binance-bsc-usdt',
      status: 'open',
    },
    'TradingMandate:gov:m:arb': {
      ...baseCorridorProps['TradingMandate:gov:m:arb'],
      allocatedCapital: { assetId: 'BTC', amount: '1' },
    },
    'OperationalReview:auto-review:cor:open': {
      reviewId: 'auto-review:cor:open',
      status: 'pending_review',
    },
  }, {
    'SettlementUnit:src:unit:usdt-bsc:inboundCorridors': [{ type: 'TransferCorridor', id: 'src:corridor:binance-bsc-usdt' }],
    'TransferCorridor:src:corridor:binance-bsc-usdt:reviews': [{ type: 'OperationalReview', id: 'auto-review:cor:open' }],
  });
  const badDenomCompiled = await queries.CompileMandateToRustBundle({ mandate: { type: 'TradingMandate', id: 'gov:m:arb' } }, { objects: gBtcCap.objects });
  assert.equal(badDenomCompiled.compatible, false);
  assert.equal(badDenomCompiled.mevSearcherParams, null);
  assert.ok(badDenomCompiled.compatibilityIssues.includes('unsupported_mev_capital_denomination:BTC'));
  const readinessCorRev = await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:arb' } }, { objects: gBtcCap.objects });
  assert.equal(readinessCorRev.pausedCorridorCount, 1);
  assert.equal(readinessCorRev.upstreamHealthy, false);

  // 3. embedTextLocal returns deterministic 64-dim unit vector with meaningful Chinese/English similarity
  const v1 = await queries.embedTextLocal({ text: '跨链充提通道暂停导致 Binance USDT 无法补血 BSC 钱包' });
  const v2 = await queries.embedTextLocal({ text: 'BSC 跨链通道暂停，Binance USDT 划转受阻' });
  const v3 = await queries.embedTextLocal({ text: 'Bybit 永续合约高频做市 16 秒逆向选择 Markout 毒流告警' });
  assert.equal(v1.length, 64);
  const dot = (a, b) => a.reduce((acc, x, i) => acc + x * b[i], 0);
  assert.ok(Math.abs(dot(v1, v1) - 1) < 1e-4, 'embedTextLocal must produce unit vector');
  assert.ok(dot(v1, v2) > dot(v1, v3), `Related Chinese/English text should score higher: ${dot(v1, v2)} vs ${dot(v1, v3)}`);
});

function checkRegimeWindow(filter, marketIds, asOf) {
  assert.equal(filter.op, 'all');
  assert.ok(supportsStoredPredicate(filter), 'the engine must apply the window in storage');
  assert.deepEqual(filter.predicates.find(p => p.property === 'marketRef'), { op: 'in', property: 'marketRef', values: marketIds });
  const current = { marketRef: marketIds[0], eventAt: asOf };
  assert.ok(matchesPredicate(filter, current));
  assert.ok(!matchesPredicate(filter, { ...current, marketRef: 'irrelevant' }));
  const stale = { ...current, eventAt: '2020-01-01T00:00:00.000Z' };
  assert.ok(!matchesPredicate(filter, stale), 'stale rows excluded before candidate materialization');
  assert.ok(!matchesPredicate(filter, { ...stale, eventAt: '2020-01-01T08:00:00+08:00' }));
  const local = new Date(Date.parse(asOf) + 8 * 3600_000).toISOString().replace('Z', '+08:00');
  assert.ok(matchesPredicate(filter, { ...current, eventAt: local }), 'same instant with a timezone offset');
}

test('Funding and prediction triage skip 10,001 matching stale regimes before the extended-query cap', async () => {
  const asOf = '2026-12-17T16:30:00.000Z';
  const opportunity = { type: 'Opportunity', id: 'o' };
  const g = mockGraph({
    'Instrument:i': { instrumentId: 'i', productKind: 'perpetual' },
    'Market:m': { marketId: 'm', instrumentRef: 'i', status: 'trading' },
    'Opportunity:o': { opportunityId: 'o', legCount: 1, riskState: 'bounded' },
    'OpportunityLeg:l': { opportunityRef: 'o', marketRef: 'm' },
  }, { 'Opportunity:o:legs': [{ type: 'OpportunityLeg', id: 'l' }] });
  const candidates = Array.from({ length: 10_002 }, (_, i) => ({
    ref: { type: 'MarketRegime', id: 'r' + i },
    properties: { marketRef: 'm', eventAt: i === 10_001 ? asOf : '2020-01-01T00:00:00.000Z', knownAt: asOf },
  }));
  const query = g.objects.query;
  const counts = [];
  g.objects.query = async q => {
    if (q.type !== 'MarketRegime') return query(q);
    const items = candidates.filter(item => matchesPredicate(q.filter, item.properties));
    if (items.length > 10_000) throw new Error('Extended query exceeds 10000 matching objects');
    counts.push(items.length);
    return { items };
  };
  await queries.ScanCrossVenueFundingOpportunities({ asOf }, g.context());
  const triage = () => queries.ValidatePredictionOpportunityTriage({ asOf, opportunity }, g.context());
  candidates.at(-1).properties.regimeState = 'toxic_flow_spike';
  assert.ok((await triage()).issues.includes('bounded_blocked_by_market_regime:toxic_flow_spike'));
  assert.deepEqual(counts, [1, 1]);

  // An unusually dense interval (or a projection without predicate pushdown)
  // must still reach the final page and retain the real block.
  let pages = 0;
  g.objects.query = async q => {
    if (q.type !== 'MarketRegime') return query(q);
    if (q.filter) throw new LimitExceededError('Extended query exceeds 10000 complete candidate objects');
    assert.deepEqual(q.where, { marketRef: 'm' });
    const offset = Number(q.cursor ?? 0);
    const end = offset + q.limit;
    pages += 1;
    return { items: candidates.slice(offset, end), cursor: end < candidates.length ? String(end) : undefined };
  };
  assert.ok((await triage()).issues.includes('bounded_blocked_by_market_regime:toxic_flow_spike'));
  assert.equal(pages, 101);
});

test('Prediction scans and triage query history only by the selected market keys', async () => {
  const asOf = '2026-12-17T16:30:00.000Z';
  const opportunity = { type: 'Opportunity', id: 'o' };
  const g = mockGraph({
    'Instrument:i': { instrumentId: 'i', productKind: 'prediction_outcome', underlyingRef: 'u' },
    'Underlying:u': { underlyingId: 'u' },
    'ExecutionVenue:v': { venueCode: 'polymarket', status: 'active' },
    'Market:m': { marketId: 'm', venueRef: 'v', instrumentRef: 'i', status: 'trading', lastRegimeRef: 'future' },
    'Market:other': { marketId: 'other', instrumentRef: 'unrelated' },
    'MarketRegime:r': { marketRef: 'm', eventAt: asOf, knownAt: asOf, regimeState: 'normal' },
    'MarketRegime:future': { marketRef: 'm', eventAt: '2026-12-18T00:00:00Z', regimeState: 'toxic_flow_spike' },
    'Opportunity:o': { opportunityId: 'o', paradigm: 'prediction_parity', legCount: 1, riskState: 'bounded' },
    'OpportunityLeg:l': { opportunityRef: 'o', marketRef: 'm' },
  }, { 'Opportunity:o:legs': [{ type: 'OpportunityLeg', id: 'l' }] });
  const query = g.objects.query;
  const filters = [];
  g.objects.query = q => {
    if (q.type === 'MarketRegime') filters.push(q.filter);
    return query(q);
  };
  for (const name of [
    'ScanCrossVenuePredictionOpportunities', 'ScanCombinatorialPredictionOpportunities',
    'InspectPredictionResearchDirectives', 'EvaluateSportsInPlayReversal', 'ValidatePredictionOpportunityTriage',
  ]) {
    const args = name === 'ValidatePredictionOpportunityTriage' ? { asOf, opportunity } : { asOf };
    await queries[name](args, { objects: g.objects });
    assert.equal(filters.length, 1, name);
    checkRegimeWindow(filters.shift(), ['m'], asOf);
  }
});

test('3.2.1: ScanCrossVenueFundingOpportunities normalizes 1h/4h/8h intervals, 1000x/k meme multipliers, fees, entry basis & collision guard', async () => {
  const nowIso = '2026-12-17T16:30:00.000Z';
  const g = mockGraph({
    'Underlying:src:und:pepe': { underlyingId: 'src:und:pepe', symbol: 'PEPE', kind: 'crypto_asset', assetClass: 'crypto' },
    'Underlying:src:und:collision': { underlyingId: 'src:und:collision', symbol: 'FAKE', kind: 'crypto_asset', assetClass: 'crypto' },
    'Instrument:src:inst:perp:pepe': { instrumentId: 'src:inst:perp:pepe', underlyingRef: 'src:und:pepe', productKind: 'perpetual', status: 'trading' },
    'Instrument:src:inst:perp:collision': { instrumentId: 'src:inst:perp:collision', underlyingRef: 'src:und:collision', productKind: 'perpetual', status: 'trading' },
    'ExecutionVenue:src:venue:hyperliquid': { venueId: 'src:venue:hyperliquid', venueCode: 'hyperliquid', status: 'active' },
    'ExecutionVenue:src:venue:binance': { venueId: 'src:venue:binance', venueCode: 'binance', status: 'active' },
    'ExecutionVenue:src:venue:okx': { venueId: 'src:venue:okx', venueCode: 'okx', status: 'active' },
    // Hyperliquid kPEPE (1h funding = +2.5 bps/h, 1000x unit, taker fee 3.5 bps)
    'Market:src:mkt:hl:kpepe': {
      marketId: 'src:mkt:hl:kpepe',
      venueRef: 'src:venue:hyperliquid',
      instrumentRef: 'src:inst:perp:pepe',
      venueSymbol: 'kPEPE',
      feePpm: 350,
      status: 'trading',
    },
    'MarketRegime:src:reg:hl:kpepe': {
      regimeId: 'src:reg:hl:kpepe',
      marketRef: 'src:mkt:hl:kpepe',
      eventAt: nowIso,
      regimeState: 'normal',
      midPrice: '0.01005',
      bidPrice: '0.010049',
      askPrice: '0.010051',
      spreadBps: 1.99,
      fundingIntervalHours: 1,
      fundingRateBpsPerHour: 2.5,
      fundingAprPct: 219.0,
      nextFundingAt: '2026-12-17T17:00:00.000Z',
      pricingSurface: {
        markPrice: '0.01005',
        fundingRateBps: 2.5,
        fundingIntervalHours: 1,
        fundingRateBpsPerHour: 2.5,
        volume24hUsd: 45_000_000,
      },
    },
    // Binance 1000PEPEUSDT (4h funding = -2.0 bps => -0.5 bps/h, 1000x unit, taker fee 5.0 bps)
    'Market:src:mkt:bn:1000pepe': {
      marketId: 'src:mkt:bn:1000pepe',
      venueRef: 'src:venue:binance',
      instrumentRef: 'src:inst:perp:pepe',
      venueSymbol: '1000PEPEUSDT',
      feePpm: 500,
      status: 'trading',
    },
    'MarketRegime:src:reg:bn:1000pepe': {
      regimeId: 'src:reg:bn:1000pepe',
      marketRef: 'src:mkt:bn:1000pepe',
      eventAt: nowIso,
      regimeState: 'normal',
      midPrice: '0.01000',
      bidPrice: '0.009999',
      askPrice: '0.010001',
      spreadBps: 2.0,
      fundingIntervalHours: 4,
      fundingRateBpsPerHour: -0.5,
      fundingAprPct: -43.8,
      nextFundingAt: '2026-12-17T20:00:00.000Z',
      pricingSurface: {
        markPrice: '0.01000',
        fundingRateBps: -2.0,
        fundingIntervalHours: 4,
        fundingRateBpsPerHour: -0.5,
        volume24hUsd: 180_000_000,
      },
    },
    // OKX PEPE-USDT-SWAP (8h funding = +1.6 bps => +0.2 bps/h, 1x unit!, taker fee 5.0 bps)
    'Market:src:mkt:okx:pepe': {
      marketId: 'src:mkt:okx:pepe',
      venueRef: 'src:venue:okx',
      instrumentRef: 'src:inst:perp:pepe',
      venueSymbol: 'PEPE-USDT-SWAP',
      feePpm: 500,
      status: 'trading',
    },
    'MarketRegime:src:reg:okx:pepe': {
      regimeId: 'src:reg:okx:pepe',
      marketRef: 'src:mkt:okx:pepe',
      eventAt: nowIso,
      regimeState: 'normal',
      midPrice: '0.00001002',
      bidPrice: '0.000010019',
      askPrice: '0.000010021',
      spreadBps: 2.0,
      fundingIntervalHours: 8,
      fundingRateBpsPerHour: 0.2,
      fundingAprPct: 17.52,
      nextFundingAt: '2026-12-18T00:00:00.000Z',
      pricingSurface: {
        markPrice: '0.00001002',
        fundingRateBps: 1.6,
        fundingIntervalHours: 8,
        fundingRateBpsPerHour: 0.2,
        volume24hUsd: 60_000_000,
      },
    },
    // Collision guard pair: two different tokens with 10x price ratio must be filtered out
    'Market:src:mkt:bn:fake': {
      marketId: 'src:mkt:bn:fake',
      venueRef: 'src:venue:binance',
      instrumentRef: 'src:inst:perp:collision',
      venueSymbol: 'FAKEUSDT',
      feePpm: 500,
      status: 'trading',
    },
    'MarketRegime:src:reg:bn:fake': {
      regimeId: 'src:reg:bn:fake',
      marketRef: 'src:mkt:bn:fake',
      eventAt: nowIso,
      regimeState: 'normal',
      midPrice: '10.0',
      bidPrice: '9.99',
      askPrice: '10.01',
      fundingIntervalHours: 8,
      fundingRateBpsPerHour: -2.0,
      pricingSurface: { fundingRateBps: -16, fundingIntervalHours: 8, volume24hUsd: 50_000_000 },
    },
    'Market:src:mkt:okx:fake': {
      marketId: 'src:mkt:okx:fake',
      venueRef: 'src:venue:okx',
      instrumentRef: 'src:inst:perp:collision',
      venueSymbol: 'FAKE-USDT-SWAP',
      feePpm: 500,
      status: 'trading',
    },
    'MarketRegime:src:reg:okx:fake': {
      regimeId: 'src:reg:okx:fake',
      marketRef: 'src:mkt:okx:fake',
      eventAt: nowIso,
      regimeState: 'normal',
      midPrice: '1.0',
      bidPrice: '0.999',
      askPrice: '1.001',
      fundingIntervalHours: 8,
      fundingRateBpsPerHour: 4.0,
      pricingSurface: { fundingRateBps: 32, fundingIntervalHours: 8, volume24hUsd: 50_000_000 },
    },
  });

  const query = g.objects.query;
  const filters = [];
  g.objects.query = q => {
    if (q.type === 'MarketRegime') filters.push(q.filter);
    return query(q);
  };
  const res = await queries.ScanCrossVenueFundingOpportunities(
    { asOf: nowIso, holdingHours: 24, feeMode: 'taker', minNetEdge24hBps: 0, extraSlippageBps: 2 },
    { objects: g.objects },
  );
  assert.equal(res.executable, false);
  assert.equal(res.scannedMarketCount, 5);
  assert.equal(filters.length, 1);
  checkRegimeWindow(filters[0], [...g.records.keys()].filter(k => k.startsWith('Market:')).map(k => k.slice(7)), nowIso);
  assert.ok(res.opportunities.every((o) => o.underlyingSymbol !== 'FAKE'), 'Price ratio > 1.25x collision must be rejected');
  assert.equal(res.opportunities.length, 2, 'Two positive 24h net PEPE pairs (Long BN/Short HL and Long OKX/Short HL)');

  // Top pair must be Long Binance 4h (-0.5 bps/h) vs Short Hyperliquid 1h (+2.5 bps/h) => +3.0 bps/h = +72 bps/24h!
  const top = res.opportunities[0];
  assert.equal(top.underlyingSymbol, 'PEPE');
  assert.equal(top.longVenueCode, 'binance');
  assert.equal(top.longFundingIntervalHours, 4);
  assert.equal(top.shortVenueCode, 'hyperliquid');
  assert.equal(top.shortFundingIntervalHours, 1);
  assert.equal(top.grossSpreadBpsPerHour, 3);
  assert.equal(top.grossAprPct, 262.8);
  assert.equal(top.roundTripFeeBps, 17); // 2 * (5.0 + 3.5)
  assert.ok(top.rawEntryBasisBps < 0, 'Short HL trading at premium gives favorable negative rawEntryBasisBps');
  assert.equal(top.adverseEntryBasisCostBps, 0, 'Conservative model caps favorable entry basis credit at 0');
  assert.ok(top.netEdge24hBps > 50, `Expected netEdge24hBps > 50, got ${top.netEdge24hBps}`);
  assert.ok(top.breakevenHours < 8, `Expected breakevenHours < 8h, got ${top.breakevenHours}`);
  assert.equal(top.intervalsMatch, false);
  assert.equal(top.settlementAligned, false);
  assert.equal(top.nextSettlementSkewMinutes, 180);

  // Second pair verifies 1x OKX PEPE-USDT-SWAP normalized cleanly against 1000x Hyperliquid kPEPE (not rejected as 1000x mismatch!)
  const second = res.opportunities[1];
  assert.equal(second.longVenueCode, 'okx');
  assert.equal(second.shortVenueCode, 'hyperliquid');
  assert.equal(second.grossSpreadBpsPerHour, 2.3);
  assert.ok(Math.abs(second.rawEntryBasisBps) < 100, `1x OKX vs 1000x HL normalized entry basis must be realistic: ${second.rawEntryBasisBps}`);

  // Maker mode significantly lowers roundTripFeeBps
  const makerRes = await queries.ScanCrossVenueFundingOpportunities(
    { asOf: nowIso, holdingHours: 24, feeMode: 'maker', minNetEdge24hBps: 0, extraSlippageBps: 2 },
    { objects: g.objects },
  );
  assert.ok(makerRes.opportunities[0].roundTripFeeBps < top.roundTripFeeBps);
  assert.ok(makerRes.opportunities[0].netEdge24hBps > top.netEdge24hBps);

  // Review regression 1: historical asOf cutoff applies BEFORE latest regime selection (next-day obs must NOT mask historical pair)
  const baseRecords = Object.fromEntries([...g.records.entries()].map(([k, v]) => [k, v.properties ?? v]));
  const gPitAndMissing = mockGraph({
    ...baseRecords,
    'Market:src:mkt:hl:kpepe': { ...baseRecords['Market:src:mkt:hl:kpepe'], lastRegimeRef: 'src:reg:hl:kpepe:nextday' },
    'MarketRegime:src:reg:hl:kpepe:nextday': {
      regimeId: 'src:reg:hl:kpepe:nextday',
      marketRef: 'src:mkt:hl:kpepe',
      eventAt: '2026-12-18T16:30:00.000Z',
      regimeState: 'normal',
      midPrice: '0.01010',
      bidPrice: '0.01009',
      askPrice: '0.01011',
      fundingIntervalHours: 1,
      fundingRateBpsPerHour: 0.1,
      pricingSurface: { fundingRateBps: 0.1, fundingIntervalHours: 1, volume24hUsd: 45_000_000 },
    },
    // Review regression 3: missing bid/ask/mid quotes must be rejected fail-closed (never treated as zero entry cost)
    'Underlying:src:und:nopx': { underlyingId: 'src:und:nopx', symbol: 'NOPX', kind: 'crypto_asset', assetClass: 'crypto' },
    'Instrument:src:inst:perp:nopx': { instrumentId: 'src:inst:perp:nopx', underlyingRef: 'src:und:nopx', productKind: 'perpetual', status: 'trading' },
    'Market:src:mkt:bn:nopx': { marketId: 'src:mkt:bn:nopx', venueRef: 'src:venue:binance', instrumentRef: 'src:inst:perp:nopx', venueSymbol: 'NOPXUSDT', feePpm: 500, status: 'trading' },
    'Market:src:mkt:okx:nopx': { marketId: 'src:mkt:okx:nopx', venueRef: 'src:venue:okx', instrumentRef: 'src:inst:perp:nopx', venueSymbol: 'NOPX-USDT-SWAP', feePpm: 500, status: 'trading' },
    'MarketRegime:src:reg:bn:nopx': { regimeId: 'src:reg:bn:nopx', marketRef: 'src:mkt:bn:nopx', eventAt: nowIso, regimeState: 'normal', fundingIntervalHours: 4, fundingRateBpsPerHour: -3.0, pricingSurface: { fundingRateBps: -12, fundingIntervalHours: 4, volume24hUsd: 50_000_000 } },
    'MarketRegime:src:reg:okx:nopx': { regimeId: 'src:reg:okx:nopx', marketRef: 'src:mkt:okx:nopx', eventAt: nowIso, regimeState: 'normal', fundingIntervalHours: 4, fundingRateBpsPerHour: 3.0, pricingSurface: { fundingRateBps: 12, fundingIntervalHours: 4, volume24hUsd: 50_000_000 } },
  });
  const pitRes = await queries.ScanCrossVenueFundingOpportunities(
    { asOf: nowIso, holdingHours: 24, feeMode: 'taker', minNetEdge24hBps: 0, extraSlippageBps: 2 },
    { objects: gPitAndMissing.objects },
  );
  assert.equal(pitRes.opportunities.length, 2, 'Historical asOf scan must remain reproducible after next-day regimes arrive');
  assert.equal(pitRes.opportunities[0].grossSpreadBpsPerHour, 3);
  assert.equal(pitRes.skippedMissingPriceCount, 2, 'Regimes missing quotes must be skipped rather than assuming zero entry basis');
  assert.ok(pitRes.opportunities.every((o) => o.underlyingSymbol !== 'NOPX'));

  // Review regression 2: omitting asOf defaults to current clock, rejecting stale historical data fail-closed
  const gStaleOnly = mockGraph({
    ...baseRecords,
    'MarketRegime:src:reg:hl:kpepe': { ...baseRecords['MarketRegime:src:reg:hl:kpepe'], eventAt: '2020-01-01T00:00:00.000Z' },
    'MarketRegime:src:reg:bn:1000pepe': { ...baseRecords['MarketRegime:src:reg:bn:1000pepe'], eventAt: '2020-01-01T00:00:00.000Z' },
    'MarketRegime:src:reg:okx:pepe': { ...baseRecords['MarketRegime:src:reg:okx:pepe'], eventAt: '2020-01-01T00:00:00.000Z' },
    'MarketRegime:src:reg:bn:fake': { ...baseRecords['MarketRegime:src:reg:bn:fake'], eventAt: '2020-01-01T00:00:00.000Z' },
    'MarketRegime:src:reg:okx:fake': { ...baseRecords['MarketRegime:src:reg:okx:fake'], eventAt: '2020-01-01T00:00:00.000Z' },
  });
  const staleDefaultRes = await queries.ScanCrossVenueFundingOpportunities(
    { holdingHours: 24, minNetEdge24hBps: 0 },
    { objects: gStaleOnly.objects },
  );
  assert.equal(staleDefaultRes.scannedMarketCount, 0, 'Default asOf=now must reject stale historical observations');
  assert.equal(staleDefaultRes.opportunities.length, 0);
});

test('3.2.2: ValidateFundingArbTriage & RecordOpportunityTriage enforce non-executable invariant, corridor checks, and riskState consistency', async () => {
  const oppRef = { type: 'Opportunity', id: 'src:opp:funding-arb:slot-01' };
  const legLong = { type: 'OpportunityLeg', id: 'src:leg:slot-01:long' };
  const legShort = { type: 'OpportunityLeg', id: 'src:leg:slot-01:short' };
  const g = mockGraph(
    {
      'Opportunity:src:opp:funding-arb:slot-01': {
        opportunityId: 'src:opp:funding-arb:slot-01',
        opportunityFamily: 'funding_arb',
        estimatedEdgeBps: 42.5,
        estimatedCostBps: 14.0,
        costCoverage: 'complete',
        costBreakdown: { coverage: 'complete', totalCostBps: 14.0 },
        riskState: 'bounded',
        rejectionReason: 'none',
        executable: false,
      },
      'OpportunityLeg:src:leg:slot-01:long': { legId: 'src:leg:slot-01:long', marketRef: 'src:mkt:bn:eth' },
      'OpportunityLeg:src:leg:slot-01:short': { legId: 'src:leg:slot-01:short', marketRef: 'src:mkt:hl:eth' },
      'Market:src:mkt:bn:eth': { marketId: 'src:mkt:bn:eth', baseUnitRef: 'src:unit:bn:eth', quoteUnitRef: 'src:unit:bn:usdt' },
      'Market:src:mkt:hl:eth': { marketId: 'src:mkt:hl:eth', baseUnitRef: 'src:unit:hl:eth', quoteUnitRef: 'src:unit:hl:usdc' },
      'SettlementUnit:src:unit:bn:usdt': { unitId: 'src:unit:bn:usdt' },
      'SettlementUnit:src:unit:hl:usdc': { unitId: 'src:unit:hl:usdc' },
      'TransferCorridor:src:cor:ok': { corridorId: 'src:cor:ok', status: 'open' },
      'TransferCorridor:src:cor:paused': { corridorId: 'src:cor:paused', status: 'paused' },
    },
    {
      'Opportunity:src:opp:funding-arb:slot-01:legs': [{ ref: legLong }, { ref: legShort }],
      'SettlementUnit:src:unit:bn:usdt:outboundCorridors': [{ ref: { type: 'TransferCorridor', id: 'src:cor:ok' } }],
    },
  );

  // 1. Clean bounded positive-net opportunity passes validation
  const ok = await queries.ValidateFundingArbTriage({ opportunity: oppRef }, { objects: g.objects });
  assert.equal(ok.valid, true);
  assert.equal(ok.executable, false);
  assert.equal(ok.netEdgeBps, 28.5);
  assert.equal(ok.pausedCorridorCount, 0);
  assert.equal(ok.recommendedDisposition, 'shadow_candidate');

  // 2. Paused linked TransferCorridor blocks bounded state fail-closed
  const gPaused = mockGraph(
    Object.fromEntries([...g.records.entries()].map(([k, v]) => [k, v.properties ?? v])),
    {
      'Opportunity:src:opp:funding-arb:slot-01:legs': [{ ref: legLong }, { ref: legShort }],
      'SettlementUnit:src:unit:bn:usdt:outboundCorridors': [{ ref: { type: 'TransferCorridor', id: 'src:cor:paused' } }],
    },
  );
  const pausedCheck = await queries.ValidateFundingArbTriage({ opportunity: oppRef }, { objects: gPaused.objects });
  assert.equal(pausedCheck.valid, false);
  assert.ok(pausedCheck.issues.includes('bounded_blocked_by_paused_transfer_corridor'));
  assert.equal(pausedCheck.recommendedDisposition, 'reject_corridor_or_cost');

  // 3. RecordOpportunityTriage updates riskState/rejectionReason/unverifiedNotes and keeps executable=false
  const edited = await edits.RecordOpportunityTriage(
    {
      opportunity: oppRef,
      riskState: 'rejected',
      rejectionReason: 'rule_basis_mismatch',
      triageNotes: 'Corridor src:cor:paused is halted; hold as rejected until reopened',
    },
    gPaused.context('market-intelligence-agent'),
  );
  assert.deepEqual(edited, oppRef);
  const after = await gPaused.objects.read(oppRef);
  assert.equal(after.properties.riskState, 'rejected');
  assert.equal(after.properties.rejectionReason, 'rule_basis_mismatch');
  assert.equal(after.properties.executable, false);
  assert.match(after.properties.costBreakdown.unverifiedNotes, /src:cor:paused/);

  // 4. After triage marks rejected with explicit reason, ValidateFundingArbTriage succeeds and preserves explicit rejection
  const afterCheck = await queries.ValidateFundingArbTriage({ opportunity: oppRef }, { objects: gPaused.objects });
  assert.equal(afterCheck.valid, true);
  assert.deepEqual(afterCheck.issues, []);
  assert.equal(afterCheck.recommendedDisposition, 'reject_rule_basis_mismatch');

  // 4b. Explicit non-numeric rejection (e.g. stale_quote) on an otherwise positive-net pair must not be overwritten as shadow_candidate
  await edits.RecordOpportunityTriage(
    { opportunity: oppRef, riskState: 'rejected', rejectionReason: 'stale_quote' },
    g.context('market-intelligence-agent'),
  );
  const staleCheck = await queries.ValidateFundingArbTriage({ opportunity: oppRef }, { objects: g.objects });
  assert.equal(staleCheck.valid, true);
  assert.equal(staleCheck.recommendedDisposition, 'reject_stale_quote');

  // 5. Executable=true must always fail closed
  await g.objects.edit(oppRef, 2, { executable: true });
  const execCheck = await queries.ValidateFundingArbTriage({ opportunity: oppRef }, { objects: g.objects });
  assert.equal(execCheck.valid, false);
  assert.ok(execCheck.issues.includes('opportunity_must_remain_non_executable'));
});

test('3.4.0: VenueApiChangeNotice & VenueApiSurface fail-closed guards block approval/compile until triaged & reviews closed', async () => {
  const venueRef = { type: 'ExecutionVenue', id: 'src:venue:polymarket' };
  const surfaceRef = { type: 'VenueApiSurface', id: 'src:api-surface:polymarket:predictions-changelog' };
  const noticeRef = { type: 'VenueApiChangeNotice', id: 'src:api-notice:polymarket:dec18nexhash0001' };
  const marketRef = { type: 'Market', id: 'src:mkt:pm:btc-100k' };
  const acctRef = { type: 'MarginAccount', id: 'src:acct:pm:main' };
  const progRef = { type: 'PlaybookProgram', id: 'gov:prog:pm-parity' };
  const policyRef = { type: 'RiskPolicy', id: 'gov:policy:pm-small' };
  const mandateRef = { type: 'TradingMandate', id: 'gov:mandate:pm-shadow-1' };

  const baseRecords = {
    'ExecutionVenue:src:venue:polymarket': {
      venueId: 'src:venue:polymarket',
      title: 'Polymarket',
      venueCode: 'POLYMARKET',
      kind: 'prediction_clob',
      exchangeModel: 'hybrid',
      status: 'active',
      capabilities: { supportsPostOnly: true, supportsBatchOrders: true },
    },
    'VenueApiSurface:src:api-surface:polymarket:predictions-changelog': {
      surfaceId: surfaceRef.id,
      title: 'Polymarket Predictions 官方变更日志',
      venueRef: venueRef.id,
      surfaceKey: 'predictions-changelog',
      sourceKind: 'changelog_md',
      sourceUrl: 'https://docs.polymarket.com/changelog/predictions.md',
      consumerCrates: ['hft-data-adapter-polymarket', 'hft-execution-adapter-polymarket'],
      consumerServices: ['polymarket-market-recorder', 'hft-live'],
      driftStatus: 'breaking_pending',
      lastObservedDigest: SHA_A,
      lastCheckedAt: '2026-12-18T08:00:00.000Z',
      sourceSystem: 'venue-api-watch:polymarket',
    },
    'VenueApiChangeNotice:src:api-notice:polymarket:dec18nexhash0001': {
      noticeId: noticeRef.id,
      title: 'Polymarket: Dec 18 Crypto Taker Delay and Empty Order Book Hash',
      venueRef: venueRef.id,
      surfaceRef: surfaceRef.id,
      externalNoticeId: 'pm-cl:2026-12-09:dec18-hash',
      noticeKind: 'api_breaking',
      severity: 'breaking_live',
      mitigationStatus: 'open',
      publishedAt: '2026-12-09T00:00:00.000Z',
      detectedAt: '2026-12-18T08:00:00.000Z',
      effectiveAt: '2026-12-18T15:00:00.000Z',
      sourceUrl: 'https://docs.polymarket.com/changelog/predictions.md',
      evidenceDigest: SHA_B,
      sourceSystem: 'venue-api-watch:polymarket',
      summary: 'Empty hash on NEX snapshots; switch to (epoch, sequence) tracking.',
      affectedCrates: ['hft-data-adapter-polymarket', 'hft-execution-adapter-polymarket'],
      affectedServices: ['hft-live'],
    },
    'Market:src:mkt:pm:btc-100k': {
      marketId: marketRef.id,
      title: 'Polymarket BTC > 100k',
      venueRef: venueRef.id,
      instrumentRef: 'src:inst:pm:btc-100k',
      venueSymbol: 'PM-BTC-100K',
      marketMechanism: 'ctf_clob',
      status: 'trading',
    },
    'MarginAccount:src:acct:pm:main': {
      accountId: acctRef.id,
      portfolioRef: 'src:port:main',
      venueRef: venueRef.id,
      accountMode: 'SHADOW',
      marginMode: 'self_custody_wallet',
      reconciliationStatus: 'reconciled',
      status: 'active',
    },
    'PlaybookProgram:gov:prog:pm-parity': {
      programId: progRef.id,
      title: 'PM Parity',
      archetype: 'ContinuousQuoting',
      paradigm: 'prediction_parity',
      upstreamHealth: 'healthy',
      codeDigest: SHA_A,
      executionRules: { legFailurePolicy: 'halt_and_alert' },
    },
    'RiskPolicy:gov:policy:pm-small': {
      policyId: policyRef.id,
      allowLiveExecution: true,
      maxOrderNotionalUsd: 500,
      maxSlippageBps: 25,
    },
    'TradingMandate:gov:mandate:pm-shadow-1': {
      mandateId: mandateRef.id,
      title: 'PM Shadow 1',
      programRef: progRef.id,
      portfolioRef: 'src:port:main',
      riskPolicyRef: policyRef.id,
      computeEndpointResourceId: 'ep-pm-1',
      environment: 'live',
      desiredState: 'active',
      observedState: 'active',
      syncDriftStatus: 'in_sync',
      heartbeatAgeSeconds: 5,
      configDigest: SHA_A,
      observedDigest: SHA_A,
      requestedBy: 'strategy-deployment-agent',
      targetMarketRefs: [marketRef.id],
      marginAccountRefs: [acctRef.id],
      state: 'AwaitingApproval',
    },
    'EvaluationReport:src:eval:pm-1': {
      reportId: 'src:eval:pm-1',
      programRef: progRef.id,
      conclusion: 'meets_objectives',
      sealedEvaluationHash: SHA_B,
    },
  };

  const baseLinks = {
    [`ExecutionVenue:${venueRef.id}:apiSurfaces`]: [{ ref: surfaceRef }],
    [`ExecutionVenue:${venueRef.id}:apiChangeNotices`]: [{ ref: noticeRef }],
    [`ExecutionVenue:${venueRef.id}:markets`]: [{ ref: marketRef }],
    [`ExecutionVenue:${venueRef.id}:marginAccounts`]: [{ ref: acctRef }],
    [`Market:${marketRef.id}:mandates`]: [{ ref: mandateRef }],
  };

  const g = mockGraph(baseRecords, baseLinks);

  // 1. Open breaking_live notice blocks MandateApprovalIsEligible, CompileMandateToRustBundle, InspectMandateReadiness, InspectVenueApiImpact
  const blockedApproval = await guards.MandateApprovalIsEligible(
    { mandate: mandateRef },
    { objects: g.objects, principal: { actorOwner: 'portfolio-risk-agent' } },
  );
  assert.equal(blockedApproval, false, 'Unmitigated breaking_live venue API notice must block MandateApprovalIsEligible');

  const compiledBlocked = await queries.CompileMandateToRustBundle({ mandate: mandateRef }, { objects: g.objects });
  assert.equal(compiledBlocked.compatible, false);
  assert.ok(compiledBlocked.compatibilityIssues.some((i) => i.startsWith('venue_api_breaking_notice:')));
  assert.equal(compiledBlocked.blockingVenueApiNotices.length, 1);

  const readinessBlocked = await queries.InspectMandateReadiness({ mandate: mandateRef }, { objects: g.objects });
  assert.equal(readinessBlocked.blockingVenueApiNoticeCount, 1);
  assert.equal(readinessBlocked.upstreamHealthy, false);
  assert.equal(readinessBlocked.liveEligible, false);

  const impactBlocked = await queries.InspectVenueApiImpact({ venue: venueRef }, { objects: g.objects });
  assert.equal(impactBlocked.approvalBlocked, true);
  assert.equal(impactBlocked.blockingNoticeCount, 1);
  assert.deepEqual(impactBlocked.affectedCrates, ['hft-data-adapter-polymarket', 'hft-execution-adapter-polymarket']);
  assert.equal(impactBlocked.impactedMandates.length, 1);
  assert.equal(impactBlocked.impactedMandates[0].mandateId, mandateRef.id);
  assert.deepEqual(impactBlocked.impactedMarginAccountIds, [acctRef.id]);
  assert.equal(impactBlocked.governanceOnly, true);

  // 2. Reviewable polymorphic OpenOperationalReview works on VenueApiChangeNotice with high severity & venue_api_change category
  assert.equal(
    await guards.CanOpenOperationalReview({ reviewId: 'auto-review:venue-api-change:', target: noticeRef }, { objects: g.objects }),
    true,
  );
  const reviewRef = await edits.OpenOperationalReview(
    {
      reviewId: 'auto-review:venue-api-change:',
      target: noticeRef,
      reason: 'NEX empty hash breaking change requires adapter sequence migration.',
      recommendations: 'Upgrade adapter-polymarket and run parity tests.',
    },
    g.context('monday-automate'),
  );
  const revDoc = await g.objects.read(reviewRef);
  assert.equal(revDoc.properties.targetType, 'VenueApiChangeNotice');
  assert.equal(revDoc.properties.triggerCategory, 'venue_api_change');
  assert.equal(revDoc.properties.severity, 'high');
  assert.equal(revDoc.properties.apiChangeNoticeRef, noticeRef.id);
  // Register reverse link in mockGraph for review follow
  const noticeReviewLinkKey = `VenueApiChangeNotice:${noticeRef.id}:reviews`;
  const origFollow = g.objects.follow;
  g.objects.follow = async (ref, nav) => {
    if (`${ref.type}:${ref.id}:${nav}` === noticeReviewLinkKey) {
      return [{ ref: reviewRef, properties: (await g.objects.read(reviewRef)).properties }];
    }
    return origFollow(ref, nav);
  };

  // 3. VenueApiNoticeTriageIsValid fails closed when closing as mitigated/verified without remediationRef
  assert.equal(
    await guards.VenueApiNoticeTriageIsValid({ notice: noticeRef, mitigationStatus: 'verified' }, { objects: g.objects }),
    false,
  );
  assert.equal(
    await guards.VenueApiNoticeTriageIsValid({ notice: noticeRef, mitigationStatus: 'mitigated', remediationRef: '  ' }, { objects: g.objects }),
    false,
  );
  assert.equal(
    await guards.VenueApiNoticeTriageIsValid({ notice: noticeRef, mitigationStatus: 'acknowledged' }, { objects: g.objects }),
    true,
  );
  assert.equal(
    await guards.VenueApiNoticeTriageIsValid({ notice: noticeRef, mitigationStatus: 'verified', remediationRef: 'proerror77/monday#1577' }, { objects: g.objects }),
    true,
  );

  // 4. Triage notice as verified with PR ref, STILL blocked while OperationalReview remains open!
  await edits.RecordVenueApiNoticeTriage(
    {
      notice: noticeRef,
      mitigationStatus: 'verified',
      remediationRef: 'proerror77/monday#1577',
      triageNotes: 'Upgraded to SDK 0.10.0 and NEX (epoch, seq) cursor.',
    },
    g.context('trading-operations-agent'),
  );
  const afterTriage = await g.objects.read(noticeRef);
  assert.equal(afterTriage.properties.mitigationStatus, 'verified');
  assert.equal(afterTriage.properties.remediationRef, 'proerror77/monday#1577');
  assert.equal(afterTriage.properties.evidenceDigest, SHA_B, 'Upstream immutable evidenceDigest must remain untouched');

  assert.equal(
    await guards.MandateApprovalIsEligible(
      { mandate: mandateRef },
      { objects: g.objects, principal: { actorOwner: 'portfolio-risk-agent' } },
    ),
    false,
    'Open OperationalReview on the notice must continue blocking approval until resolved',
  );

  // 5. Resolve OperationalReview -> approval, compiler, readiness, and impact all turn green!
  await edits.AdvanceOperationalReview(
    { review: reviewRef, toStatus: 'resolved', recommendations: 'Verified against PR #1577 and #1578.' },
    g.context('portfolio-risk-agent'),
  );
  assert.equal(
    await guards.MandateApprovalIsEligible(
      { mandate: mandateRef },
      { objects: g.objects, principal: { actorOwner: 'portfolio-risk-agent' } },
    ),
    true,
  );
  const compiledOk = await queries.CompileMandateToRustBundle({ mandate: mandateRef }, { objects: g.objects });
  assert.equal(compiledOk.compatible, true);
  assert.deepEqual(compiledOk.blockingVenueApiNotices, []);

  // 6. Schema drift on VenueApiSurface also blocks approval & compile fail-closed!
  await g.objects.edit(surfaceRef, 1, { driftStatus: 'schema_drifted' });
  assert.equal(
    await guards.MandateApprovalIsEligible(
      { mandate: mandateRef },
      { objects: g.objects, principal: { actorOwner: 'portfolio-risk-agent' } },
    ),
    false,
    'schema_drifted VenueApiSurface must block MandateApprovalIsEligible fail-closed',
  );
  const compiledDrifted = await queries.CompileMandateToRustBundle({ mandate: mandateRef }, { objects: g.objects });
  assert.equal(compiledDrifted.compatible, false);
  assert.ok(compiledDrifted.compatibilityIssues.some((i) => i.startsWith('venue_api_surface_drifted:')));
});

test('3.4.1: RelateV3DomainRecords scopes lock anchor and queried objectTypes when objectTypes filter is provided', async () => {
  const seenAnchors = [];
  const queriedTypes = [];
  const fakeContext = {
    async edit(anchor, fn) {
      seenAnchors.push(anchor);
      await fn({
        async query(q) {
          queriedTypes.push(q.type);
          return { items: [], nextCursor: null };
        },
        async follow() { return []; },
        async read() { throw new Error('unexpected read'); },
        async link() {},
        async unlink() {},
      });
    },
  };

  await edits.RelateV3DomainRecords(
    { domain: 'Operations', objectTypes: ['VenueApiSurface', 'VenueApiChangeNotice'] },
    fakeContext,
  );
  assert.deepEqual(seenAnchors, [
    { type: 'OperationalReview', id: 'relate:Operations:VenueApiChangeNotice,VenueApiSurface' },
  ]);
  assert.deepEqual(queriedTypes, ['VenueApiSurface', 'VenueApiChangeNotice']);
});

test('CanRelateV3DomainRecords checks every requested type against the live group and grants', async () => {
  const criteria = model.action('RelateV3DomainRecords').submissionCriteria;
  assert.equal(criteria.length, 1);
  assert.equal(criteria[0].function, 'CanRelateV3DomainRecords');
  assert.deepEqual(criteria[0].arguments, { domain: { parameter: 'domain' }, objectTypes: { parameter: 'objectTypes' } });
  const can = (input, allowed) => guards.CanRelateV3DomainRecords(input, {
    principal: { role: 'operator' }, objects: { model, access: {
      allows: ({ ontology, permission, resource }) => ontology === 'MondayV3' && permission === 'view_objects'
        && allowed.some(type => resource === 'MondayV3/object/' + type),
    } },
  });
  assert.equal(await can({ domain: 'Operations' }, ['VenueApiSurface']), false);
  assert.equal(await can({ domain: 'Operations' }, ['VenueApiSurface', 'VenueApiChangeNotice']), true);
  assert.equal(await can({ domain: 'Operations', objectTypes: ['VenueApiSurface'] }, ['VenueApiSurface']), true);
  assert.equal(await can({ domain: 'Operations', objectTypes: ['Study'] }, ['Study']), false);
  assert.equal(await can({ domain: 'Market', objectTypes: ['MarketRegime'] }, ['MarketRegime']), false);
  assert.equal(await can({ domain: 'Market', objectTypes: ['MarketRegime'] }, ['MarketRegime', 'Market']), true);
  assert.equal(await can({ domain: 'Research', objectTypes: ['ResearchRun'] }, ['ResearchRun']), false);
  assert.equal(await guards.CanRelateV3DomainRecords({ domain: 'Operations' }, { principal: { role: 'operator' } }), false);
});

test('Bulk relation repair scans each type once and unlinks cleared singleton keys only when visible', async () => {
  for (const [domain, type] of [['Risk', 'OperationalReview'], ['Strategy', 'TradingMandate']]) {
    for (const value of [null, undefined]) {
      const g = mockGraph({ [type + ':r']: { programRef: value }, 'PlaybookProgram:old': {} },
        { [type + ':r:program']: [{ type: 'PlaybookProgram', id: 'old' }] });
      const query = g.objects.query;
      const queries = [];
      g.objects.query = q => { queries.push(q.type); return query(q); };
      const input = { domain, objectTypes: [type] };
      const result = JSON.parse((await edits.RelateV3DomainRecords(input, g.context())).id);
      assert.deepEqual(queries, [type]);
      assert.deepEqual(result, { domain, linked: 0, unlinked: 1, missingTargetsCount: 0, missingTargetsSample: [] });
      assert.deepEqual(g.removedLinks.map(edge => edge.to.id), ['old']);
      assert.equal(JSON.parse((await edits.RelateV3DomainRecords(input, g.context())).id).unlinked, 0);
    }
  }
  const selection = { domain: 'Market', objectTypes: ['Market'], objectIds: ['m'], relationNames: ['baseUnit'] };
  const g = mockGraph({ 'Market:m': { baseUnitRef: null }, 'SettlementUnit:u': {} },
    { 'Market:m:baseUnit': [{ type: 'SettlementUnit', id: 'u' }] });
  await edits.RelateV3DomainRecords({ ...selection, additionsOnly: true }, g.context());
  g.objects.access = { cell: () => false };
  const hidden = JSON.parse((await edits.RelateV3DomainRecords(selection, g.context())).id);
  assert.equal(hidden.missingTargetsCount, 1);
  assert.deepEqual(g.removedLinks, []);
  delete g.objects.access;
  assert.equal(JSON.parse((await edits.RelateV3DomainRecords(selection, g.context())).id).unlinked, 1);
});

test('Bulk relation diagnostics preserve usable edges, redact missing and denied keys and propagate unexpected errors', async () => {
  const g = mockGraph({
    'Market:m': { venueRef: 'valid', instrumentRef: 'missing', baseUnitRef: 'denied' },
    'ExecutionVenue:valid': {}, 'Instrument:old': {},
  }, { 'Market:m:instrument': [{ type: 'Instrument', id: 'old' }] });
  const read = g.objects.read;
  g.objects.read = ref => {
    if (ref.id === 'denied') throw Object.assign(new Error('hidden'), { code: 'FORBIDDEN' });
    return read(ref);
  };
  const input = { domain: 'Market', objectTypes: ['Market'] };
  const receipt = await edits.RelateV3DomainRecords(input, g.context());
  assert.ok(receipt.id.length <= 200);
  assert.deepEqual(JSON.parse(receipt.id), {
    domain: 'Market', linked: 1, unlinked: 0, missingTargetsCount: 2,
    missingTargetsSample: ['MarketInstrument', 'MarketBaseSettlementUnit'],
  });
  assert.deepEqual(g.removedLinks, []);
  g.objects.read = () => { throw new Error('transport failure'); };
  await assert.rejects(edits.RelateV3DomainRecords(input, g.context()), /transport failure/);
});

test('Regime key batches maintain one current pointer through ties, late arrivals and replay', async () => {
  const point = (id, eventAt) => ({ regimeId: id, marketRef: 'm', eventAt });
  const g = mockGraph({
    'Market:m': { marketId: 'm' },
    'MarketRegime:r1': point('r1', '2026-12-10T00:00:00Z'),
    'MarketRegime:r2': point('r2', '2026-12-11T00:00:00Z'),
    'MarketRegime:r3': point('r3', '2026-12-11T00:00:00Z'),
    'Opportunity:o': { programRef: 'p', mandateRef: 't' },
  });
  const query = g.objects.query;
  g.objects.query = q => {
    assert.equal(q.type, 'MarketRegime');
    assert.deepEqual(q.where, { marketRef: 'm' });
    return query(q);
  };
  const relate = async objectIds => JSON.parse((await edits.RelateV3DomainRecords({
    domain: 'Market', objectTypes: ['MarketRegime'], objectIds,
  }, g.context())).id);
  assert.equal((await relate(['r1'])).linked, 1);
  assert.equal((await relate(['r3', 'r2'])).unlinked, 0);
  assert.equal((await relate(['r1'])).linked, 0);
  assert.equal((await relate(['r3'])).linked, 0);
  // The stored ID must break same-tier ties even after the source row regresses.
  g.records.set('MarketRegime:r3', point('r3', '2026-12-09T00:00:00Z'));
  assert.equal((await relate(['r2'])).unlinked, 0);
  assert.equal(g.records.get('Market:m').properties.lastRegimeRef, 'r3');
  assert.deepEqual(g.links.get('Market:m:lastRegime'), [{ ref: { type: 'MarketRegime', id: 'r3' } }]);
  const opportunity = await edits.RelateV3DomainRecords({
    domain: 'Opportunity', objectTypes: ['Opportunity'], objectIds: ['o'],
  }, g.context());
  assert.equal(JSON.parse(opportunity.id).linked, 0);
  assert.deepEqual(g.createdLinks.map(e => e.type), ['MarketLastRegime']);
});

test('Regime backfill streams past 100,000 rows, including the final partial page', async t => {
  const g = mockGraph({ 'Market:m': {}, 'Market:n': {} });
  let pages = 0;
  g.objects.query = async ({ type, limit, cursor, filter }) => {
    assert.equal(type, 'MarketRegime');
    assert.equal(filter, undefined);
    assert.equal(limit, 100);
    const start = Number(cursor ?? 0);
    assert.equal(start, pages++ * 100);
    const end = Math.min(start + limit, 100_002);
    const items = Array.from({ length: end - start }, (_, offset) => {
      const i = start + offset;
      return { ref: { type, id: 'r' + i }, properties: {
        marketRef: i % 2 ? 'n' : 'm', eventAt: new Date(i * 1000).toISOString(), regimeState: 'normal',
      } };
    });
    return { items, cursor: end < 100_002 ? String(end) : undefined };
  };
  const receipt = await edits.RelateV3DomainRecords({ domain: 'Market', objectTypes: ['MarketRegime'] }, g.context());
  assert.equal(JSON.parse(receipt.id).linked, 2);
  assert.equal(pages, 1001);
  assert.equal(g.records.get('Market:m').properties.lastRegimeRef, 'r100000');
  assert.equal(g.records.get('Market:n').properties.lastRegimeRef, 'r100001');
  t.diagnostic('100002 regimes, ' + pages + ' pages, two market updates');
});

test('Mandate source batches reconcile target membership without a prune flag, including explicit clears', async () => {
  const input = { domain: 'Strategy', objectTypes: ['TradingMandate'], objectIds: ['t'] };
  const g = mockGraph({
    'TradingMandate:t': { targetMarketRefs: ['active'] }, 'Market:active': {}, 'Market:toxic': {},
  }, { 'TradingMandate:t:targetMarkets': [{ type: 'Market', id: 'toxic' }] });
  const apply = async input => JSON.parse((await edits.RelateV3DomainRecords(input, g.context())).id);
  const repaired = await apply(input);
  assert.deepEqual([repaired.linked, repaired.unlinked], [1, 1]);
  assert.deepEqual((await g.objects.follow({ type: 'TradingMandate', id: 't' }, 'targetMarkets')).map(o => o.ref.id), ['active']);
  g.records.get('TradingMandate:t').targetMarketRefs = [];
  assert.equal((await apply({ ...input, additionsOnly: true })).unlinked, 0);
  assert.equal((await apply({ domain: 'Strategy', objectTypes: ['TradingMandate'] })).unlinked, 1);
  assert.equal((await apply(input)).unlinked, 0);
});

test('Relation repair preserves hidden current regimes and preflights all additions before updating pointers', async () => {
  const input = { domain: 'Market', objectTypes: ['MarketRegime'] };
  const g = mockGraph({
    'Market:m': { lastRegimeRef: 'hidden' },
    'MarketRegime:old': { marketRef: 'm', eventAt: '2026-12-10T00:00:00Z' },
  });
  const result = JSON.parse((await edits.RelateV3DomainRecords(input, g.context())).id);
  assert.equal(result.missingTargetsCount, 1);
  assert.equal(g.records.get('Market:m').lastRegimeRef, 'hidden');
  assert.deepEqual(g.createdLinks, []);
  const conflict = mockGraph({
    'Market:first': {}, 'Market:second': { lastRegimeRef: 'prior' },
    'MarketRegime:a': { marketRef: 'first', eventAt: '2026-12-10T00:00:00Z' },
    'MarketRegime:b': { marketRef: 'second', eventAt: '2026-12-10T00:00:00Z' },
    'MarketRegime:prior': { marketRef: 'second', eventAt: '2026-12-09T00:00:00Z' },
  });
  await assert.rejects(edits.RelateV3DomainRecords({
    ...input, objectIds: ['a', 'b'], additionsOnly: true,
  }, conflict.context()), /Conflicting single-valued relation/);
  assert.deepEqual(conflict.records.get('Market:first'), {});
  assert.deepEqual(conflict.createdLinks, []);
});

test('RelateV3DomainRecords repairs 32 selected Markets across all five bindings without a set query', async (t) => {
  // The same 948 rows include 32 outdated instrument links. All other bindings already agree.
  const records = {};
  const links = {};
  const objectIds = [];
  for (let i = 0; i < 948; i += 1) {
    const suffix = String(i).padStart(3, '0');
    const id = 'src:market:' + suffix;
    const market = {
      venueRef: 'src:venue:perps', instrumentRef: 'src:instrument:' + suffix,
      baseUnitRef: 'src:unit:' + suffix, quoteUnitRef: 'src:unit:usdt',
    };
    records['Market:' + id] = market;
    const stale = i < 32;
    if (stale) objectIds.push(id);
    for (const [nav, type] of [['venue', 'ExecutionVenue'], ['instrument', 'Instrument'],
      ['baseUnit', 'SettlementUnit'], ['quoteUnit', 'SettlementUnit']]) {
      const target = market[nav + 'Ref'];
      records[type + ':' + target] = {};
      const linked = stale && nav === 'instrument' ? 'src:instrument:old' : target;
      records[type + ':' + linked] = {};
      links['Market:' + id + ':' + nav] = [{ ref: { type, id: linked } }];
    }
  }

  async function run(selection) {
    const g = mockGraph(records, links);
    const calls = { query: 0, read: 0, follow: 0 };
    for (const op of Object.keys(calls)) {
      const original = g.objects[op];
      g.objects[op] = (...args) => {
        calls[op] += 1;
        if (selection && op === 'query') assert.fail('A key batch must not issue set queries');
        return original(...args);
      };
    }
    const input = { domain: 'Market', objectTypes: ['Market'], ...selection };
    const receipt = await edits.RelateV3DomainRecords(input, g.context());
    assert.equal(receipt.type, 'OperationalReview');
    assert.deepEqual(JSON.parse(receipt.id), {
      domain: 'Market', linked: 32, unlinked: 32, missingTargetsCount: 0, missingTargetsSample: [],
    });
    t.diagnostic(JSON.stringify({ mode: selection ? 'keys' : 'type', ...calls,
      link: g.createdLinks.length, unlink: g.removedLinks.length }));
    return { g, calls, input };
  }
  const sweep = await run();
  const batch = await run({ objectIds: [...objectIds].reverse() });
  assert.deepEqual(sweep.calls, { query: 10, read: 32, follow: 4740 });
  assert.deepEqual(batch.calls, { query: 0, read: 64, follow: 160 });
  assert.equal(batch.g.createdLinks.length, 32);
  assert.equal(batch.g.removedLinks.length, 32);
  assert.deepEqual(batch.g.createdLinks, sweep.g.createdLinks);
  assert.deepEqual(batch.g.removedLinks, sweep.g.removedLinks);
  assert.deepEqual(batch.g.createdLinks.map((edge) => edge.from.id), objectIds);
  assert.ok(batch.g.removedLinks.every((edge) => edge.type === 'MarketInstrument' && edge.to.id === 'src:instrument:old'));
  await edits.RelateV3DomainRecords(batch.input, batch.g.context());
  assert.equal(batch.g.createdLinks.length, 32, 'replay must not add edges');
  assert.equal(batch.g.removedLinks.length, 32, 'replay must not remove edges');
});

test('RelateV3DomainRecords only fills named bindings and leaves unrelated stale edges untouched', async (t) => {
  const records = { 'ExecutionVenue:v': {}, 'SettlementUnit:correct': {}, 'SettlementUnit:old': {} };
  const links = {};
  const objectIds = Array.from({ length: 32 }, (_, i) => 'm' + i);
  for (const id of objectIds) {
    records['Market:' + id] = { venueRef: 'v', baseUnitRef: 'correct' };
    links['Market:' + id + ':baseUnit'] = [{ ref: { type: 'SettlementUnit', id: 'old' } }];
  }
  const input = { domain: 'Market', objectTypes: ['Market'], objectIds };
  for (const narrow of [false, true]) {
    const g = mockGraph(records, links);
    const follows = [];
    const follow = g.objects.follow;
    g.objects.follow = (ref, name) => {
      follows.push(name);
      return follow(ref, name);
    };
    g.objects.query = () => assert.fail('unexpected set query');
    const selection = narrow ? { ...input, relationNames: ['venue'], additionsOnly: true } : input;
    await edits.RelateV3DomainRecords(selection, g.context());
    t.diagnostic(JSON.stringify({ narrow, follow: follows.length, link: g.createdLinks.length, unlink: g.removedLinks.length }));
    assert.equal(follows.length, narrow ? 32 : 160);
    assert.equal(g.createdLinks.length, narrow ? 32 : 64);
    assert.equal(g.removedLinks.length, narrow ? 0 : 32);
    if (narrow) {
      assert.deepEqual([...new Set(follows)], ['venue']);
      assert.ok(g.createdLinks.every((edge) => edge.type === 'MarketVenue'));
      await edits.RelateV3DomainRecords(selection, g.context());
      assert.equal(g.createdLinks.length, 32, 'replay does not add duplicate edges');
    }
  }
});

test('RelateV3DomainRecords checks every additions-only singleton before writing and never follows lastReceipt implicitly', async () => {
  const g = mockGraph({
    'TradingMandate:m': { programRef: 'p', portfolioRef: 'new', lastReceiptRef: 'r' },
    'PlaybookProgram:p': {}, 'Portfolio:new': {}, 'Portfolio:old': {},
  }, {
    'TradingMandate:m:portfolio': [{ ref: { type: 'Portfolio', id: 'old' } }],
    'TradingMandate:m:lastReceipt': [{ ref: { type: 'ExecutionReceipt', id: 'old' } }],
  });
  const input = {
    domain: 'Strategy', objectTypes: ['TradingMandate'], objectIds: ['m'],
    relationNames: ['program', 'portfolio'], additionsOnly: true,
  };
  await assert.rejects(edits.RelateV3DomainRecords(input, g.context()), /Conflicting single-valued relation/);
  assert.deepEqual(g.createdLinks, []);
  assert.deepEqual(g.removedLinks, []);
  await edits.RelateV3DomainRecords({ ...input, relationNames: ['program'] }, g.context());
  assert.deepEqual(g.createdLinks.map((edge) => edge.type), ['TradingMandateProgram']);
  assert.deepEqual(g.removedLinks, []);
});

test('RelateV3DomainRecords rejects invalid key selections before an edit or set query', async () => {
  const input = { domain: 'Market', objectTypes: ['Market'], objectIds: ['src:market:1'] };
  const invalid = [
    { objectTypes: undefined }, { objectTypes: [] }, { objectTypes: 'Market' }, { objectTypes: [42] },
    { objectTypes: ['Market', 'Instrument'] }, { objectTypes: ['Market', 'Market'] },
    { domain: 'Operations' }, { objectTypes: ['Unknown'] },
    { additionsOnly: null }, { additionsOnly: 'false' }, { additionsOnly: 1 },
    ...[null, [], 'venue', [1], ['venue', 'venue'], ['venue', 'lastReceipt'], ['MarketVenue']]
      .map((relationNames) => ({ relationNames })),
    ...[undefined, null, [], 'a', [123], [''], ['a', 'a'], ['a b'], ['a'.repeat(201)],
      Array.from({ length: 33 }, (_, i) => String(i))].map((objectIds) => ({ objectIds })),
  ];
  const context = { edit() { assert.fail('invalid selection opened an edit'); } };
  for (const patch of invalid) {
    await assert.rejects(async () => edits.RelateV3DomainRecords({ ...input, ...patch }, context), /Expected/);
  }
  await assert.rejects(async () => edits.RelateV3DomainRecords({ domain: 'Market', objectIds: ['a'] }, context), /Expected/);
  for (const flags of [{ relationNames: ['venue'] }, { additionsOnly: true }, { additionsOnly: false }]) {
    await assert.rejects(async () => edits.RelateV3DomainRecords({ domain: 'Market', objectTypes: ['Market'], ...flags }, context), /Expected/);
  }
});

test('RelateV3DomainRecords preserves existing links on missing, mismatched or denied reads', async () => {
  const input = { domain: 'Opportunity', objectTypes: ['OpportunityLeg'], objectIds: ['leg'] };
  for (const failure of ['source', 'target', 'denied', 'mismatch']) {
    const g = mockGraph(
      failure === 'source' ? {} : { 'OpportunityLeg:leg': { opportunityRef: 'new' } },
      { 'OpportunityLeg:leg:opportunity': [{ ref: { type: 'Opportunity', id: 'old' } }] },
    );
    g.objects.query = () => assert.fail('unexpected set query');
    const read = g.objects.read;
    g.objects.read = (ref) => {
      if (ref.type === 'Opportunity' && failure === 'denied') throw new Error('access denied');
      if (ref.type === 'Opportunity' && failure === 'mismatch') return { ref: { type: 'Opportunity', id: 'wrong' } };
      return read(ref);
    };
    await assert.rejects(edits.RelateV3DomainRecords(input, g.context()), /Not found|access denied|accessible relation/);
    assert.deepEqual(g.createdLinks, []);
    assert.deepEqual(g.removedLinks, []);
  }
});

test('RelateV3DomainRecords leaves omitted and many-valued links intact and bounds target work', async () => {
  const input = { domain: 'Market', objectTypes: ['Underlying'], objectIds: ['a'] };
  const g = mockGraph({
    'Underlying:a': { impliesRefs: ['b', 'b'] }, 'Underlying:b': {}, 'Underlying:c': {},
  }, {
    'Underlying:a:implies': [{ ref: { type: 'Underlying', id: 'c' } }],
    'Underlying:a:mutuallyExclusives': [{ ref: { type: 'Underlying', id: 'c' } }],
  });
  await edits.RelateV3DomainRecords(input, g.context());
  assert.deepEqual(g.createdLinks.map((edge) => edge.to.id), ['b']);
  assert.deepEqual(g.removedLinks, []);
  g.records.set('Underlying:a', { impliesRefs: Array.from({ length: 257 }, (_, i) => String(i)) });
  await assert.rejects(edits.RelateV3DomainRecords(input, g.context()), /at most 256/);
  assert.equal(g.createdLinks.length, 1);
  assert.deepEqual(g.removedLinks, []);
});

test('3.5.0: scope-aware VenueApi guards isolate spot/funding_transfer notices from single-venue perp_futures mandates', async () => {
  const venueRef = { type: 'ExecutionVenue', id: 'src:market:binance' };
  const spotInstRef = { type: 'Instrument', id: 'src:inst:btc-spot' };
  const perpInstRef = { type: 'Instrument', id: 'src:inst:btc-usdm-perp' };
  const spotMktRef = { type: 'Market', id: 'src:mkt:binance:btcusdt-spot' };
  const perpMktRef = { type: 'Market', id: 'src:mkt:binance:btcusdt-perp' };
  const dirProgRef = { type: 'PlaybookProgram', id: 'gov:prog:bn-perp-dir' };
  const arbProgRef = { type: 'PlaybookProgram', id: 'gov:prog:bn-cross-arb' };
  const policyRef = { type: 'RiskPolicy', id: 'gov:policy:bn-shadow' };
  const acctRef = { type: 'MarginAccount', id: 'src:acct:binance:main' };
  const perpMandateRef = { type: 'TradingMandate', id: 'gov:mandate:bn-perp-only' };
  const spotMandateRef = { type: 'TradingMandate', id: 'gov:mandate:bn-spot-only' };
  const arbMandateRef = { type: 'TradingMandate', id: 'gov:mandate:bn-cross-arb' };
  const spotNoticeRef = { type: 'VenueApiChangeNotice', id: 'src:api-notice:binance:spot-break' };
  const transferNoticeRef = { type: 'VenueApiChangeNotice', id: 'src:api-notice:binance:transfer-sunset' };

  const mkMandate = (id, programRef, targetMarketRefs) => ({
    mandateId: id,
    title: id,
    environment: 'shadow',
    state: 'AwaitingApproval',
    desiredState: 'active',
    observedState: 'active',
    syncDriftStatus: 'in_sync',
    observedAt: new Date().toISOString(),
    configDigest: SHA_A,
    observedDigest: SHA_A,
    programRef,
    riskPolicyRef: policyRef.id,
    targetMarketRefs,
    marginAccountRefs: [acctRef.id],
    requestedBy: 'strategy-deployment-agent',
    computeEndpointResourceId: 'gcp-monday-funding-scorer',
  });

  const baseRecords = {
    [`ExecutionVenue:${venueRef.id}`]: {
      venueId: venueRef.id,
      venueCode: 'binance',
      kind: 'exchange',
      exchangeModel: 'cex',
      status: 'active',
      capabilities: { supportsPostOnly: true },
    },
    [`Instrument:${spotInstRef.id}`]: { instrumentId: spotInstRef.id, productKind: 'spot', status: 'trading' },
    [`Instrument:${perpInstRef.id}`]: { instrumentId: perpInstRef.id, productKind: 'perpetual', status: 'trading' },
    [`Market:${spotMktRef.id}`]: { marketId: spotMktRef.id, venueRef: venueRef.id, instrumentRef: spotInstRef.id, marketMechanism: 'order_book' },
    [`Market:${perpMktRef.id}`]: { marketId: perpMktRef.id, venueRef: venueRef.id, instrumentRef: perpInstRef.id, marketMechanism: 'order_book' },
    [`PlaybookProgram:${dirProgRef.id}`]: { programId: dirProgRef.id, archetype: 'ContinuousQuoting', paradigm: 'microstructure_mm', upstreamHealth: 'healthy', executionRules: {} },
    [`PlaybookProgram:${arbProgRef.id}`]: { programId: arbProgRef.id, archetype: 'ContinuousQuoting', paradigm: 'cross_arb_carry', upstreamHealth: 'healthy', executionRules: {} },
    [`RiskPolicy:${policyRef.id}`]: { policyId: policyRef.id, allowLiveExecution: false, maxOrderNotionalUsd: 1000, maxSlippageBps: 10 },
    [`MarginAccount:${acctRef.id}`]: { accountId: acctRef.id, venueRef: venueRef.id, reconciliationStatus: 'reconciled', marginBufferRatio: 2.5 },
    [`TradingMandate:${perpMandateRef.id}`]: mkMandate(perpMandateRef.id, dirProgRef.id, [perpMktRef.id]),
    [`TradingMandate:${spotMandateRef.id}`]: mkMandate(spotMandateRef.id, dirProgRef.id, [spotMktRef.id]),
    [`TradingMandate:${arbMandateRef.id}`]: mkMandate(arbMandateRef.id, arbProgRef.id, [perpMktRef.id]),
    [`EvaluationReport:src:eval:dir`]: { reportId: 'src:eval:dir', programRef: dirProgRef.id, conclusion: 'meets_objectives', sealedEvaluationHash: SHA_B },
    [`EvaluationReport:src:eval:arb`]: { reportId: 'src:eval:arb', programRef: arbProgRef.id, conclusion: 'meets_objectives', sealedEvaluationHash: SHA_B },
    [`VenueApiChangeNotice:${spotNoticeRef.id}`]: {
      noticeId: spotNoticeRef.id,
      title: 'Binance Spot Legacy Endpoint Removed',
      venueRef: venueRef.id,
      surfaceRef: 'src:api-surface:binance:spot-api-changelog',
      impactScope: 'spot',
      noticeKind: 'api_breaking',
      severity: 'breaking_live',
      mitigationStatus: 'open',
    },
    [`VenueApiChangeNotice:${transferNoticeRef.id}`]: {
      noticeId: transferNoticeRef.id,
      title: 'Binance Cease Support for Deposits and Withdrawals on Selected Networks',
      venueRef: venueRef.id,
      surfaceRef: 'src:api-surface:binance:announcements-maintenance',
      impactScope: 'funding_transfer',
      noticeKind: 'maintenance_upgrade',
      severity: 'breaking_live',
      mitigationStatus: 'open',
    },
  };

  const baseLinks = {
    [`ExecutionVenue:${venueRef.id}:apiChangeNotices`]: [{ ref: spotNoticeRef }, { ref: transferNoticeRef }],
    [`ExecutionVenue:${venueRef.id}:markets`]: [{ ref: spotMktRef }, { ref: perpMktRef }],
    [`ExecutionVenue:${venueRef.id}:marginAccounts`]: [{ ref: acctRef }],
    [`Market:${spotMktRef.id}:mandates`]: [{ ref: spotMandateRef }],
    [`Market:${perpMktRef.id}:mandates`]: [{ ref: perpMandateRef }, { ref: arbMandateRef }],
  };

  const g = mockGraph(baseRecords, baseLinks);
  const approverCtx = { objects: g.objects, principal: { actorOwner: 'portfolio-risk-agent' } };

  // 1. Single-venue perp_futures mandate is NOT falsely blocked by spot OR funding_transfer notices!
  assert.equal(
    await guards.MandateApprovalIsEligible({ mandate: perpMandateRef }, approverCtx),
    true,
    'Single-venue perp_futures mandate must NOT be blocked by spot or funding_transfer notices',
  );
  const perpCompile = await queries.CompileMandateToRustBundle({ mandate: perpMandateRef }, { objects: g.objects });
  assert.equal(perpCompile.compatible, true);
  assert.equal(perpCompile.blockingVenueApiNotices.length, 0);
  const perpReadiness = await queries.InspectMandateReadiness({ mandate: perpMandateRef }, { objects: g.objects });
  assert.equal(perpReadiness.blockingVenueApiNoticeCount, 0);

  // 2. Spot mandate IS blocked by spot notice!
  assert.equal(
    await guards.MandateApprovalIsEligible({ mandate: spotMandateRef }, approverCtx),
    false,
    'Spot mandate must be blocked by spot breaking notice',
  );
  const spotCompile = await queries.CompileMandateToRustBundle({ mandate: spotMandateRef }, { objects: g.objects });
  assert.equal(spotCompile.compatible, false);
  assert.deepEqual(spotCompile.blockingVenueApiNotices.map((n) => n.noticeId), [spotNoticeRef.id]);

  // 3. Cross-venue arbitrage mandate IS blocked by funding_transfer notice!
  assert.equal(
    await guards.MandateApprovalIsEligible({ mandate: arbMandateRef }, approverCtx),
    false,
    'cross_arb_carry mandate must be blocked by funding_transfer breaking notice',
  );
  const arbCompile = await queries.CompileMandateToRustBundle({ mandate: arbMandateRef }, { objects: g.objects });
  assert.equal(arbCompile.compatible, false);
  assert.deepEqual(arbCompile.blockingVenueApiNotices.map((n) => n.noticeId), [transferNoticeRef.id]);

  // 4. InspectVenueApiImpact reports ONLY the 2 genuinely impacted mandates (spot + cross_arb), excluding single-venue perp!
  const impact = await queries.InspectVenueApiImpact({ venue: venueRef }, { objects: g.objects });
  assert.equal(impact.totalVenueMandateCount, 3);
  assert.deepEqual(impact.blockingScopes, ['funding_transfer', 'spot']);
  assert.deepEqual(
    impact.impactedMandates.map((m) => m.mandateId).sort(),
    [arbMandateRef.id, spotMandateRef.id].sort(),
  );
});

test('3.5.3: strict Machinery FSM submission guards, governance create links, ExecutionReceiptMandate history, and DecisionLog upstream links', async () => {
  const AT = '2026-12-20T12:00:00.000Z';
  const g = mockGraph({
    'RiskPolicy:gov:risk:shadow': { policyId: 'gov:risk:shadow', allowLiveExecution: false },
    'RiskPolicy:gov:risk:live': { policyId: 'gov:risk:live', allowLiveExecution: true },
    'MarginAccount:src:acc:1': { accountId: 'src:acc:1', reconciliationStatus: 'reconciled', status: 'active' },
    'PlaybookProgram:gov:prog:1': { programId: 'gov:prog:1', archetype: 'ContinuousQuoting', paradigm: 'hft_microstructure', upstreamHealth: 'healthy' },
    'TradingMandate:gov:m:draft': {
      mandateId: 'gov:m:draft', programRef: 'gov:prog:1', riskPolicyRef: 'gov:risk:shadow',
      marginAccountRefs: ['src:acc:1'], environment: 'shadow', state: 'Draft',
      requestedBy: 'strategy-deployment-agent', syncDriftStatus: 'in_sync',
    },
    'TradingMandate:gov:m:auth': {
      mandateId: 'gov:m:auth', programRef: 'gov:prog:1', riskPolicyRef: 'gov:risk:shadow',
      marginAccountRefs: ['src:acc:1'], environment: 'shadow', state: 'Authorized',
      requestedBy: 'strategy-deployment-agent', syncDriftStatus: 'in_sync',
    },
    'TradingMandate:gov:m:live-small-activating': {
      mandateId: 'gov:m:live-small-activating', programRef: 'gov:prog:1', riskPolicyRef: 'gov:risk:shadow',
      environment: 'live_small', state: 'Activating', requestedBy: 'strategy-deployment-agent',
    },
    'TradingMandate:gov:m:retired': {
      mandateId: 'gov:m:retired', programRef: 'gov:prog:1', riskPolicyRef: 'gov:risk:shadow',
      environment: 'shadow', state: 'Retired', requestedBy: 'strategy-deployment-agent',
    },
    'Study:gov:study:concluded': { studyId: 'gov:study:concluded', state: 'Concluded' },
    'Study:gov:study:proposed': { studyId: 'gov:study:proposed', state: 'Proposed' },
    'PositionGroup:gov:pg:closed': { groupId: 'gov:pg:closed', state: 'Closed' },
    'PositionGroup:gov:pg:balanced': { groupId: 'gov:pg:balanced', state: 'BalancedActive' },
    'OperationalReview:gov:rev:pending': { reviewId: 'gov:rev:pending', status: 'pending_review' },
    'OperationalReview:gov:rev:resolved': { reviewId: 'gov:rev:resolved', status: 'resolved' },
    'ExecutionTelemetry:src:tel:1': { telemetryId: 'src:tel:1' },
    'DecisionLog:dec:prev': { id: 'dec:prev', name: 'Prior Verified Decision', state: 'verified' },
    'DecisionLog:dec:cur': {
      id: 'dec:cur',
      name: 'Current Decision With Full Provenance',
      state: 'ready_for_review',
      studyRef: 'gov:study:concluded',
      mandateRef: 'gov:m:auth',
      adoptedFromRef: 'dec:prev',
    },
    'DecisionObservation:obs:cur': {
      id: 'obs:cur',
      decisionId: 'dec:cur',
      observedAt: AT,
      evidence: 'live_readonly',
      metrics: { meanNetBps: 5.1 },
      mandateRef: 'gov:m:auth',
      telemetryRef: 'src:tel:1',
    },
  });
  const approverCtx = { objects: g.objects, principal: { actorOwner: 'portfolio-risk-agent' } };

  // 1. ActivateMandate closes Draft -> Activating 4-eyes bypass; accepts Authorized only
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:draft' } }, { objects: g.objects }), false);
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:retired' } }, { objects: g.objects }), false);
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:auth' } }, { objects: g.objects }), true);

  // 2. ApproveMandate rejects Draft / Authorized / Retired (requires AwaitingApproval!)
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:draft' } }, approverCtx), false);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:auth' } }, approverCtx), false);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:retired' } }, approverCtx), false);

  // 3. MandateTransitionIsValid enforces exact Machinery edges & blocks live_small when allowLiveExecution=false
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:retired' }, action: 'TransitionTradingMandate', toState: 'ShadowProbing' }, { objects: g.objects }), false);
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:draft' }, action: 'TransitionTradingMandate', toState: 'AwaitingApproval' }, { objects: g.objects }), true);
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:draft' }, action: 'RecordMandateSuspended', toState: 'Suspended' }, { objects: g.objects }), false);
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small-activating' }, action: 'RecordMandateActivated' }, { objects: g.objects }), false);
  await g.objects.edit({ type: 'TradingMandate', id: 'gov:m:live-small-activating' }, 1, { riskPolicyRef: 'gov:risk:live' });
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small-activating' }, action: 'RecordMandateActivated' }, { objects: g.objects }), true);

  // 4. Study, PositionGroup, OperationalReview FSM guards block terminal reversals and illegal skips
  assert.equal(await guards.StudyTransitionIsValid({ study: { type: 'Study', id: 'gov:study:concluded' }, toState: 'Planning' }, { objects: g.objects }), false);
  assert.equal(await guards.StudyTransitionIsValid({ study: { type: 'Study', id: 'gov:study:proposed' }, toState: 'Concluded' }, { objects: g.objects }), false);
  assert.equal(await guards.StudyTransitionIsValid({ study: { type: 'Study', id: 'gov:study:proposed' }, toState: 'Planning' }, { objects: g.objects }), true);

  assert.equal(await guards.PositionGroupTransitionIsValid({ positionGroup: { type: 'PositionGroup', id: 'gov:pg:closed' }, toState: 'BalancedActive' }, { objects: g.objects }), false);
  assert.equal(await guards.PositionGroupTransitionIsValid({ positionGroup: { type: 'PositionGroup', id: 'gov:pg:balanced' }, toState: 'Closed' }, { objects: g.objects }), false);
  assert.equal(await guards.PositionGroupTransitionIsValid({ positionGroup: { type: 'PositionGroup', id: 'gov:pg:balanced' }, toState: 'Unwinding' }, { objects: g.objects }), true);

  assert.equal(await guards.OperationalReviewTransitionIsValid({ review: { type: 'OperationalReview', id: 'gov:rev:pending' }, toStatus: 'resolved' }, { objects: g.objects }), false);
  assert.equal(await guards.OperationalReviewTransitionIsValid({ review: { type: 'OperationalReview', id: 'gov:rev:resolved' }, toStatus: 'investigating' }, { objects: g.objects }), false);
  assert.equal(await guards.OperationalReviewTransitionIsValid({ review: { type: 'OperationalReview', id: 'gov:rev:pending' }, toStatus: 'investigating' }, { objects: g.objects }), true);

  // 5. CanCreateGovernanceRecord + CreateLearningDirective + CreateStudy emit links and reject src: prefix
  assert.equal(await guards.CanCreateGovernanceRecord({ id: 'src:bad:1' }), false);
  assert.equal(await guards.CanCreateGovernanceRecord({ id: 'gov:ok:1' }), true);
  await edits.CreateLearningDirective({
    directiveId: 'gov:dir:new',
    title: 'New Directive',
    scope: 'all',
    summary: 'Rule v2',
    falsifiedClaim: 'Old claim',
    recordedAt: AT,
    recordedBy: 'operator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  }, g.context('operator'));
  await edits.CreateLearningDirective({
    directiveId: 'gov:dir:old',
    title: 'Old Directive',
    scope: 'all',
    summary: 'Rule v1',
    falsifiedClaim: 'Older claim',
    recordedAt: AT,
    recordedBy: 'operator',
    supersededByRef: 'gov:dir:new',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  }, g.context('operator'));
  assert.ok(g.createdLinks.some((l) => l.type === 'LearningDirectiveSupersededBy' && l.from.id === 'gov:dir:old' && l.to.id === 'gov:dir:new'));

  await edits.CreateStudy({
    studyId: 'gov:study:linked-1',
    title: 'Linked Study',
    owner: 'research-agent',
    paradigm: 'trend_alpha',
    hypothesisAxis: 'cost_decision_rule',
    researchAllocationMode: 'manual',
    problem: 'Test study directive links',
    targetMetric: 'net_bps',
    targetThreshold: 2.0,
    addressedDirectiveRefs: ['gov:dir:new'],
  }, g.context('research-agent'));
  assert.ok(g.createdLinks.some((l) => l.type === 'StudyAddressedDirectives' && l.from.id === 'gov:study:linked-1' && l.to.id === 'gov:dir:new'));
  assert.throws(
    () => edits.CreateStudy({ studyId: 'src:study:bad', title: 'Bad', owner: 'op', paradigm: 'trend_alpha', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'manual', problem: 'p', targetMetric: 'm', targetThreshold: 1 }, g.context('operator')),
    /Single-writer violation/i,
  );

  // 6. RecordExecutionReceipt + Mandate transitions record key-only mandateRef without unbounded receipt links
  await edits.RecordExecutionReceipt({
    receiptId: 'rcpt:hist:1',
    title: 'Activation Receipt',
    mandateRef: 'gov:m:auth',
    operationId: 'monday-executor:ActivateMandate',
    externalId: 'unit-1',
    providerRef: 'gcp',
    status: 'activated',
    sequence: 1,
    observedAt: AT,
    payloadDigest: SHA_A,
    verifiedSource: 'monday-executor',
  }, g.context('strategy-deployment-agent'));
  await edits.RecordExecutionReceipt({
    receiptId: 'rcpt:hist:2',
    title: 'Suspend Receipt (no initial mandateRef)',
    operationId: 'monday-executor:SuspendMandate',
    externalId: 'unit-1',
    providerRef: 'gcp',
    status: 'suspended',
    sequence: 2,
    observedAt: AT,
    payloadDigest: SHA_B,
    verifiedSource: 'monday-executor',
  }, g.context('strategy-deployment-agent'));
  assert.equal(g.records.get('ExecutionReceipt:rcpt:hist:1').properties.mandateRef, 'gov:m:auth');
  await edits.ActivateMandate({ mandate: { type: 'TradingMandate', id: 'gov:m:auth' } }, g.context('strategy-deployment-agent'));
  await edits.RecordMandateActivated({ mandate: { type: 'TradingMandate', id: 'gov:m:auth' }, receipt: { type: 'ExecutionReceipt', id: 'rcpt:hist:1' } }, g.context('strategy-deployment-agent'));
  await edits.RequestSuspendMandate({ mandate: { type: 'TradingMandate', id: 'gov:m:auth' } }, g.context('strategy-deployment-agent'));
  await edits.RecordMandateSuspended({ mandate: { type: 'TradingMandate', id: 'gov:m:auth' }, receipt: { type: 'ExecutionReceipt', id: 'rcpt:hist:2' } }, g.context('strategy-deployment-agent'));
  assert.equal((await g.objects.follow({ type: 'TradingMandate', id: 'gov:m:auth' }, 'lastReceipt')).map((x) => x.ref.id).join(','), 'rcpt:hist:2');
  assert.equal(g.records.get('ExecutionReceipt:rcpt:hist:1').properties.mandateRef, 'gov:m:auth');
  assert.equal(g.records.get('ExecutionReceipt:rcpt:hist:2').properties.mandateRef, 'gov:m:auth');

  // 7. ConfirmTradingDecisionOutcome rejects conflicting observation links fail-closed and emits upstream provenance links
  const gConflict = mockGraph(
    {
      'DecisionLog:dec:conflict': { id: 'dec:conflict', name: 'Already Linked Decision', state: 'ready_for_review' },
      'DecisionObservation:obs:old': { id: 'obs:old', decisionId: 'dec:conflict', observedAt: AT, evidence: 'live_readonly', metrics: {} },
      'DecisionObservation:obs:new': { id: 'obs:new', decisionId: 'dec:conflict', observedAt: AT, evidence: 'live_readonly', metrics: {} },
    },
    {
      'DecisionLog:dec:conflict:observation': [{ type: 'DecisionObservation', id: 'obs:old' }],
    },
  );
  assert.equal(
    await guards.DecisionOutcomeIsVerifiable(
      { decision: { type: 'DecisionLog', id: 'dec:conflict' }, observation: { type: 'DecisionObservation', id: 'obs:new' } },
      { objects: gConflict.objects },
    ),
    false,
    'DecisionOutcomeIsVerifiable must reject a conflicting observation link',
  );
  assert.equal(
    await guards.DecisionOutcomeIsVerifiable(
      { decision: { type: 'DecisionLog', id: 'dec:conflict' }, observation: { type: 'DecisionObservation', id: 'obs:old' } },
      { objects: gConflict.objects },
    ),
    true,
    'DecisionOutcomeIsVerifiable must allow matching already-linked observation',
  );
  await assert.rejects(
    edits.ConfirmTradingDecisionOutcome({
      decision: { type: 'DecisionLog', id: 'dec:conflict' },
      revision: 1,
      observation: { type: 'DecisionObservation', id: 'obs:new' },
      assessment: 'supported',
      lesson: 'Should fail closed on conflicting observation edge',
      appliesWhen: 'Always',
    }, gConflict.context('independent-evaluator')),
    /Conflicting DecisionLogObservation link/i,
  );

  await edits.ConfirmTradingDecisionOutcome({
    decision: { type: 'DecisionLog', id: 'dec:cur' },
    revision: 1,
    observation: { type: 'DecisionObservation', id: 'obs:cur' },
    assessment: 'supported',
    lesson: 'Provenance links preserved end-to-end',
    appliesWhen: 'All verified decisions',
  }, g.context('independent-evaluator'));
  for (const expectedLinkType of [
    'DecisionLogObservation',
    'DecisionLogStudy',
    'DecisionLogMandate',
    'DecisionLogAdoptedFrom',
    'DecisionObservationMandate',
    'DecisionObservationTelemetry',
  ]) {
    assert.ok(
      g.createdLinks.some((l) => l.type === expectedLinkType),
      `ConfirmTradingDecisionOutcome must emit ${expectedLinkType} link`,
    );
  }
});

test('3.5.4: P0/P1/P2 logic hardening — blind-eval attestation, live_small, TOCTOU ActivateMandate, review recurrence, null coercion, and risk aggregation', async () => {
  const futureIso = new Date(Date.now() + 86_400_000).toISOString();
  const pastIso = new Date(Date.now() - 86_400_000).toISOString();
  const nowIso = new Date().toISOString();

  // 1. Sealed Evaluation Attestation unblocks unmarked strategy-deployment-agent & portfolio-risk-agent (no EvaluationReport visible),
  //    while does_not_meet attestation fails closed across MandateApprovalIsEligible, MandateCanActivate, InspectMandateReadiness, CompileMandateToRustBundle!
  const gLive = mockGraph(
    {
      'Portfolio:src:port:live': { portfolioId: 'src:port:live', kind: 'live', status: 'active' },
      'ExecutionVenue:src:venue:bybit': { venueId: 'src:venue:bybit', venueCode: 'bybit', kind: 'exchange', exchangeModel: 'cex', status: 'active', capabilities: { supportsPostOnly: true } },
      'Instrument:src:inst:btcperp': { instrumentId: 'src:inst:btcperp', productKind: 'perpetual', underlyingRef: 'src:und:btc' },
      'Market:src:mkt:bybit:btc': { marketId: 'src:mkt:bybit:btc', title: 'BTCUSDT Perp', venueRef: 'src:venue:bybit', instrumentRef: 'src:inst:btcperp', marketMechanism: 'order_book', status: 'trading' },
      'MarginAccount:src:acc:bybit-live': {
        accountId: 'src:acc:bybit-live',
        portfolioRef: 'src:port:live',
        venueRef: 'src:venue:bybit',
        equityUsd: 5000,
        marginBufferRatio: 2.5,
        reconciliationStatus: 'reconciled',
        status: 'active',
      },
      'RiskPolicy:gov:risk:live': {
        policyId: 'gov:risk:live',
        version: 'v1',
        allowLiveExecution: true,
        minMarginBufferRatio: 2.0,
        maxOrderNotionalUsd: 200,
        maxSlippageBps: 8,
        validFrom: pastIso,
        validUntil: futureIso,
      },
      'PlaybookProgram:gov:prog:live': {
        programId: 'gov:prog:live',
        title: 'Live Small Quoter',
        archetype: 'ContinuousQuoting',
        paradigm: 'hft_microstructure',
        upstreamHealth: 'healthy',
        executionRules: { toxicityGuardMode: 'pull_quotes', legFailurePolicy: 'passive_flatten' },
      },
      'TradingMandate:gov:m:live-small': {
        mandateId: 'gov:m:live-small',
        title: 'Live Small Mandate',
        programRef: 'gov:prog:live',
        portfolioRef: 'src:port:live',
        riskPolicyRef: 'gov:risk:live',
        computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
        environment: 'live_small',
        targetMarketRefs: ['src:mkt:bybit:btc'],
        marginAccountRefs: ['src:acc:bybit-live'],
        allocatedCapital: { assetId: 'USDT', amount: '1000' },
        configDigest: SHA_A,
        requestedBy: 'strategy-deployment-agent',
        state: 'AwaitingApproval',
        desiredState: 'suspended',
        observedState: 'unknown',
        syncDriftStatus: 'in_sync',
      },
    },
    {},
  );

  // Without EvaluationReport OR attestation -> live_small approval & liveEligible MUST fail closed!
  assert.equal(
    await guards.MandateApprovalIsEligible(
      { mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } },
      { objects: gLive.objects, principal: { owner: 'org:monday', actorOwner: 'portfolio-risk-agent' } },
    ),
    false,
  );
  const readBeforeAttest = await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects });
  assert.equal(readBeforeAttest.liveEligible, false);
  const compBeforeAttest = await queries.CompileMandateToRustBundle({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects });
  assert.equal(compBeforeAttest.compatible, false);
  assert.ok(compBeforeAttest.compatibilityIssues.some((i) => i.startsWith('live_requires_sealed_evaluation:')));
  assert.equal(compBeforeAttest.runtimeContract.executionMode, 'live_guarded');

  // RecordProgramEvaluationAttestation rejects meets_objectives without SHA-256 hash
  assert.equal(
    await guards.CanRecordProgramEvaluationAttestation(
      { program: { type: 'PlaybookProgram', id: 'gov:prog:live' }, conclusion: 'meets_objectives' },
      { objects: gLive.objects },
    ),
    false,
  );

  // Issue meets_objectives attestation -> live_small now passes approval, readiness, and compilation without reading sealed rows!
  await edits.RecordProgramEvaluationAttestation(
    {
      program: { type: 'PlaybookProgram', id: 'gov:prog:live' },
      conclusion: 'meets_objectives',
      sealedEvaluationHash: SHA_B,
      evidenceDigest: SHA_A,
      attestedAt: nowIso,
    },
    gLive.context('independent-evaluator'),
  );
  const attestedLiveProg = gLive.records.get('PlaybookProgram:gov:prog:live').properties;
  assert.equal(attestedLiveProg.sealedEvaluationEvidenceDigest, SHA_A);
  assert.equal(attestedLiveProg.evidenceDigest, undefined, 'Must not write undeclared evidenceDigest onto PlaybookProgram');
  model.parseObject(
    { type: 'PlaybookProgram', id: 'gov:prog:live' },
    { objective: 'Live small test', codeDigest: SHA_A, ...attestedLiveProg },
  );
  assert.equal(
    await guards.MandateApprovalIsEligible(
      { mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } },
      { objects: gLive.objects, principal: { owner: 'org:monday', actorOwner: 'portfolio-risk-agent' } },
    ),
    true,
  );
  const readAfterAttest = await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects });
  assert.equal(readAfterAttest.liveEligible, true);
  assert.equal(readAfterAttest.hasSealedEvaluation, true);
  const compAfterAttest = await queries.CompileMandateToRustBundle({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects });
  assert.equal(compAfterAttest.compatible, true);
  assert.equal(compAfterAttest.sealedEvaluationHash, SHA_B);

  // 2. TOCTOU hardening on MandateCanActivate (Authorized -> Activating)
  const propsOf = (graph, key) => graph.records.get(key).properties ?? graph.records.get(key);
  propsOf(gLive, 'TradingMandate:gov:m:live-small').state = 'Authorized';
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), true);

  // 2a. Expired RiskPolicy blocks MandateCanActivate, InspectMandateReadiness, and CompileMandateToRustBundle
  propsOf(gLive, 'RiskPolicy:gov:risk:live').validUntil = pastIso;
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), false);
  assert.equal((await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects })).riskPolicyValid, false);
  assert.ok((await queries.CompileMandateToRustBundle({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects })).compatibilityIssues.some((i) => i.startsWith('risk_policy_inactive_or_expired:')));
  propsOf(gLive, 'RiskPolicy:gov:risk:live').validUntil = futureIso;

  // 2b. MarginAccount margin_warning, missing marginBufferRatio, or buffer below minMarginBufferRatio blocks MandateCanActivate
  propsOf(gLive, 'MarginAccount:src:acc:bybit-live').marginBufferRatio = undefined;
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), false, 'Missing marginBufferRatio must fail closed when RiskPolicy configures minMarginBufferRatio');
  assert.equal((await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects })).ledgerReconciled, false);
  propsOf(gLive, 'MarginAccount:src:acc:bybit-live').marginBufferRatio = 1.4;
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), false);
  assert.equal((await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects })).ledgerReconciled, false);
  propsOf(gLive, 'MarginAccount:src:acc:bybit-live').marginBufferRatio = 2.5;

  propsOf(gLive, 'MarginAccount:src:acc:bybit-live').status = 'margin_warning';
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), false);
  propsOf(gLive, 'MarginAccount:src:acc:bybit-live').status = 'active';

  // 2c. Balance/Position mismatch or VenueApiSurface probe_failed or pre_resolution_jump blocks MandateCanActivate
  gLive.records.set('Balance:src:bal:usdt', { revision: 1, properties: { balanceId: 'src:bal:usdt', reconciliationStatus: 'mismatch' } });
  gLive.links.set('MarginAccount:src:acc:bybit-live:balances', [{ type: 'Balance', id: 'src:bal:usdt' }]);
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), false);
  gLive.records.get('Balance:src:bal:usdt').properties.reconciliationStatus = 'reconciled';

  gLive.records.set('VenueApiSurface:src:surf:bybit', { revision: 1, properties: { surfaceId: 'src:surf:bybit', impactScope: 'perp_futures', driftStatus: 'probe_failed' } });
  gLive.links.set('ExecutionVenue:src:venue:bybit:apiSurfaces', [{ type: 'VenueApiSurface', id: 'src:surf:bybit' }]);
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), false);
  assert.equal((await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects })).blockingVenueApiNoticeCount, 1);
  gLive.records.get('VenueApiSurface:src:surf:bybit').properties.driftStatus = 'healthy';

  gLive.records.set('MarketRegime:src:reg:jump', { revision: 1, properties: { regimeId: 'src:reg:jump', marketRef: 'src:mkt:bybit:btc', regimeState: 'pre_resolution_jump', eventAt: nowIso } });
  propsOf(gLive, 'Market:src:mkt:bybit:btc').lastRegimeRef = 'src:reg:jump';
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), false);
  delete propsOf(gLive, 'Market:src:mkt:bybit:btc').lastRegimeRef;
  gLive.records.delete('MarketRegime:src:reg:jump');

  // 2d. does_not_meet attestation sets upstreamHealth=evaluation_failed and blocks MandateCanActivate
  await edits.RecordProgramEvaluationAttestation(
    {
      program: { type: 'PlaybookProgram', id: 'gov:prog:live' },
      conclusion: 'does_not_meet',
      evidenceDigest: SHA_B,
      attestedAt: nowIso,
    },
    gLive.context('independent-evaluator'),
  );
  assert.equal(gLive.records.get('PlaybookProgram:gov:prog:live').properties.upstreamHealth, 'evaluation_failed');
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:live-small' } }, { objects: gLive.objects }), false);

  // 3. Automate OpenOperationalReview recurrence + triggerCategory ordering + high severity
  const gRev = mockGraph({
    'VenueApiSurface:src:surf:1': { surfaceId: 'src:surf:1', title: 'Bybit WS Public', driftStatus: 'schema_drifted' },
  });
  const rev1 = await edits.OpenOperationalReview(
    {
      reviewId: 'auto-review:venue-api-surface-drift:',
      target: { type: 'VenueApiSurface', id: 'src:surf:1' },
      reason: 'First drift incident',
    },
    gRev.context('monday-automate'),
  );
  assert.equal(gRev.records.get(`OperationalReview:${rev1.id}`).properties.triggerCategory, 'venue_api_surface_drift');
  assert.equal(gRev.records.get(`OperationalReview:${rev1.id}`).properties.severity, 'high');
  // Calling again while still open is idempotent (same ID)
  const rev1Dup = await edits.OpenOperationalReview(
    {
      reviewId: 'auto-review:venue-api-surface-drift:',
      target: { type: 'VenueApiSurface', id: 'src:surf:1' },
      reason: 'Duplicate trigger while still pending',
    },
    gRev.context('monday-automate'),
  );
  assert.equal(rev1Dup.id, rev1.id);
  // Close rev1 -> recurring trigger MUST open :r2 instead of silently swallowing the incident!
  gRev.records.get(`OperationalReview:${rev1.id}`).properties.status = 'resolved';
  const rev2 = await edits.OpenOperationalReview(
    {
      reviewId: 'auto-review:venue-api-surface-drift:',
      target: { type: 'VenueApiSurface', id: 'src:surf:1' },
      reason: 'Second drift incident after resolution',
    },
    gRev.context('monday-automate'),
  );
  assert.equal(rev2.id, `${rev1.id}:r2`);
  assert.equal(gRev.records.get(`OperationalReview:${rev2.id}`).properties.status, 'pending_review');
  assert.equal(gRev.records.get(`OperationalReview:${rev1.id}`).properties.status, 'resolved');

  // 4. ScenarioIsApprovedForMerge + MandateTransitionIsValid receipt checks + FSM recovery edges
  const gScen = mockGraph({
    'OntologyScenario:sc-draft': { id: 'sc-draft', state: 'open', reviewStatus: 'draft', revision: 1 },
    'OntologyScenario:sc-in-review': { id: 'sc-in-review', state: 'open', reviewStatus: 'in-review', revision: 2 },
    'OntologyScenario:sc-approved': { id: 'sc-approved', state: 'open', reviewStatus: 'approved', revision: 2 },
    'RiskPolicy:gov:rp:1': { policyId: 'gov:rp:1', allowLiveExecution: true },
    'TradingMandate:gov:m:fsm': {
      mandateId: 'gov:m:fsm',
      environment: 'live_small',
      riskPolicyRef: 'gov:rp:1',
      configDigest: SHA_A,
      state: 'Activating',
      lastReceiptRef: 'rcpt:old',
    },
    'ExecutionReceipt:rcpt:old': { receiptId: 'rcpt:old', mandateRef: 'gov:m:fsm', operationId: 'monday-executor:ActivateMandate', status: 'activated', sequence: 5, payloadDigest: SHA_A },
    'ExecutionReceipt:rcpt:wrong-mandate': { receiptId: 'rcpt:wrong-mandate', mandateRef: 'gov:m:other', operationId: 'monday-executor:ActivateMandate', status: 'activated', sequence: 6, payloadDigest: SHA_A },
    'ExecutionReceipt:rcpt:wrong-status': { receiptId: 'rcpt:wrong-status', mandateRef: 'gov:m:fsm', operationId: 'monday-executor:SuspendMandate', status: 'suspended', sequence: 6, payloadDigest: SHA_A },
    'ExecutionReceipt:rcpt:stale-seq': { receiptId: 'rcpt:stale-seq', mandateRef: 'gov:m:fsm', operationId: 'monday-executor:ActivateMandate', status: 'activated', sequence: 4, payloadDigest: SHA_A },
    'ExecutionReceipt:rcpt:ok': { receiptId: 'rcpt:ok', mandateRef: 'gov:m:fsm', operationId: 'monday-executor:ActivateMandate', status: 'activated', sequence: 6, payloadDigest: SHA_A },
  });
  assert.equal(await guards.ScenarioIsApprovedForMerge({ scenario: 'sc-draft', expectedRevision: 1 }, { objects: gScen.objects }), false);
  assert.equal(await guards.ScenarioIsApprovedForMerge({ scenario: 'sc-in-review', expectedRevision: 2 }, { objects: gScen.objects }), false);
  assert.equal(await guards.ScenarioIsApprovedForMerge({ scenario: 'sc-approved', expectedRevision: 2 }, { objects: gScen.objects }), true);
  assert.equal(await guards.ScenarioIsApprovedForMerge({ scenario: 'sc-approved', expectedRevision: 3 }, { objects: gScen.objects }), false);

  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:fsm' }, action: 'RecordMandateActivated', receipt: { type: 'ExecutionReceipt', id: 'rcpt:wrong-mandate' } }, { objects: gScen.objects }), false);
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:fsm' }, action: 'RecordMandateActivated', receipt: { type: 'ExecutionReceipt', id: 'rcpt:wrong-status' } }, { objects: gScen.objects }), false);
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:fsm' }, action: 'RecordMandateActivated', receipt: { type: 'ExecutionReceipt', id: 'rcpt:stale-seq' } }, { objects: gScen.objects }), false);
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:fsm' }, action: 'RecordMandateActivated', receipt: { type: 'ExecutionReceipt', id: 'rcpt:ok' } }, { objects: gScen.objects }), true);

  // live_small cannot bypass to ShadowProbing/PaperSimulating, while Authorized -> RetirementRequested and ActivationFailed/PausedByRegimeOrRisk -> AwaitingApproval are valid
  propsOf(gScen, 'TradingMandate:gov:m:fsm').state = 'Draft';
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:fsm' }, action: 'TransitionTradingMandate', toState: 'ShadowProbing' }, { objects: gScen.objects }), false);
  propsOf(gScen, 'TradingMandate:gov:m:fsm').state = 'Authorized';
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:fsm' }, action: 'RequestRetireMandate', toState: 'RetirementRequested' }, { objects: gScen.objects }), true);
  propsOf(gScen, 'TradingMandate:gov:m:fsm').state = 'ActivationFailed';
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:fsm' }, action: 'TransitionTradingMandate', toState: 'AwaitingApproval' }, { objects: gScen.objects }), true);
  propsOf(gScen, 'TradingMandate:gov:m:fsm').state = 'PausedByRegimeOrRisk';
  assert.equal(await guards.MandateTransitionIsValid({ mandate: { type: 'TradingMandate', id: 'gov:m:fsm' }, action: 'TransitionTradingMandate', toState: 'AwaitingApproval' }, { objects: gScen.objects }), true);

  // 5. CreateTradingMandate live_small Draft rule, UpdateTradingMandateConfig, UpdateRiskPolicy, TransitionLearningDirectiveStatus, CanCreateLearningDirective
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:mismatch',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: [],
    }),
    false,
  );
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:ok',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    }),
    true,
  );

  const gMgmt = mockGraph(
    {
      'PlaybookProgram:gov:p:1': { programId: 'gov:p:1', title: 'P1' },
      'Portfolio:src:pf:1': { portfolioId: 'src:pf:1', kind: 'live' },
      'RiskPolicy:gov:rp:old': { policyId: 'gov:rp:old', version: 'v1', allowLiveExecution: false },
      'RiskPolicy:gov:rp:new': { policyId: 'gov:rp:new', version: 'v2', allowLiveExecution: true },
      'Market:src:m:1': { marketId: 'src:m:1' },
      'Market:src:m:2': { marketId: 'src:m:2' },
      'MarginAccount:src:a:1': { accountId: 'src:a:1' },
      'LearningDirective:gov:d:1': { directiveId: 'gov:d:1', status: 'active' },
      'LearningDirective:gov:d:2': { directiveId: 'gov:d:2', status: 'active' },
    },
    {},
  );
  assert.equal(
    await guards.CanCreateTradingMandate(
      { mandateId: 'gov:m:ls', environment: 'live_small', initialState: 'PaperSimulating', targetMarketRefs: ['src:m:1'], marginAccountRefs: ['src:a:1'] },
      { objects: gMgmt.objects },
    ),
    false,
  );
  await edits.CreateTradingMandate(
    {
      mandateId: 'gov:m:ls',
      title: 'Live Small Draft',
      program: { type: 'PlaybookProgram', id: 'gov:p:1' },
      portfolio: { type: 'Portfolio', id: 'src:pf:1' },
      riskPolicy: { type: 'RiskPolicy', id: 'gov:rp:old' },
      computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
      environment: 'live_small',
      capitalAsset: 'USDT',
      capitalAmount: '500',
      configDigest: SHA_A,
      targetMarketRefs: ['src:m:1'],
      marginAccountRefs: ['src:a:1'],
    },
    gMgmt.context('strategy-deployment-agent'),
  );
  assert.equal(gMgmt.records.get('TradingMandate:gov:m:ls').properties.state, 'Draft');

  await edits.UpdateTradingMandateConfig(
    {
      mandate: { type: 'TradingMandate', id: 'gov:m:ls' },
      expectedRevision: 1,
      riskPolicy: { type: 'RiskPolicy', id: 'gov:rp:new' },
      targetMarketRefs: ['src:m:2'],
      configDigest: SHA_B,
    },
    gMgmt.context('strategy-deployment-agent'),
  );
  assert.equal(gMgmt.records.get('TradingMandate:gov:m:ls').properties.riskPolicyRef, 'gov:rp:new');
  assert.deepEqual(gMgmt.records.get('TradingMandate:gov:m:ls').properties.targetMarketRefs, ['src:m:2']);
  assert.equal(gMgmt.records.get('TradingMandate:gov:m:ls').properties.configDigest, SHA_B);

  // Suspended mandate reconfigured with new configDigest clears prior suspended observedDigest/observedAt so redeployment approval succeeds,
  // whereas an actively running PausedByRegimeOrRisk mandate preserves observedDigest so live host drift stays visible!
  gMgmt.records.set('TradingMandate:gov:m:susp', {
    revision: 1,
    properties: {
      mandateId: 'gov:m:susp',
      title: 'Suspended Redeploy Mandate',
      programRef: 'gov:p:1',
      portfolioRef: 'src:pf:1',
      riskPolicyRef: 'gov:rp:old',
      computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
      environment: 'paper',
      allocatedCapital: { assetId: 'USDT', amount: '500' },
      configDigest: SHA_A,
      observedDigest: SHA_A,
      observedAt: pastIso,
      heartbeatAgeSeconds: 900,
      observedState: 'suspended',
      syncDriftStatus: 'in_sync',
      requestedBy: 'strategy-deployment-agent',
      state: 'Suspended',
    },
  });
  await edits.UpdateTradingMandateConfig(
    { mandate: { type: 'TradingMandate', id: 'gov:m:susp' }, expectedRevision: 1, configDigest: SHA_B },
    gMgmt.context('strategy-deployment-agent'),
  );
  const reconfSusp = gMgmt.records.get('TradingMandate:gov:m:susp').properties;
  assert.equal(reconfSusp.configDigest, SHA_B);
  assert.equal(reconfSusp.observedDigest, undefined);
  assert.equal(reconfSusp.observedAt, undefined);
  assert.equal(reconfSusp.observedState, 'unknown');
  assert.equal(reconfSusp.syncDriftStatus, 'in_sync');

  gMgmt.records.set('TradingMandate:gov:m:active-drift', {
    revision: 1,
    properties: {
      mandateId: 'gov:m:active-drift',
      title: 'Still Running Mandate',
      programRef: 'gov:p:1',
      portfolioRef: 'src:pf:1',
      riskPolicyRef: 'gov:rp:old',
      computeEndpointResourceId: 'aliyun-tyo-ecs-edge',
      environment: 'paper',
      allocatedCapital: { assetId: 'USDT', amount: '500' },
      configDigest: SHA_A,
      observedDigest: SHA_A,
      observedAt: nowIso,
      observedState: 'active',
      syncDriftStatus: 'in_sync',
      requestedBy: 'strategy-deployment-agent',
      state: 'PausedByRegimeOrRisk',
    },
  });
  await edits.UpdateTradingMandateConfig(
    { mandate: { type: 'TradingMandate', id: 'gov:m:active-drift' }, expectedRevision: 1, configDigest: SHA_B },
    gMgmt.context('strategy-deployment-agent'),
  );
  assert.equal(
    gMgmt.records.get('TradingMandate:gov:m:active-drift').properties.observedDigest,
    SHA_A,
    'Active host observation must NOT be cleared when changing configDigest',
  );

  await edits.UpdateRiskPolicy(
    {
      riskPolicy: { type: 'RiskPolicy', id: 'gov:rp:old' },
      expectedRevision: 1,
      version: 'v1.1',
      maxOrderNotionalUsd: 250,
      validFrom: pastIso,
      validUntil: futureIso,
    },
    gMgmt.context('portfolio-risk-agent'),
  );
  assert.equal(gMgmt.records.get('RiskPolicy:gov:rp:old').properties.maxOrderNotionalUsd, 250);

  await edits.TransitionLearningDirectiveStatus(
    { directive: { type: 'LearningDirective', id: 'gov:d:1' }, toStatus: 'superseded', supersededBy: { type: 'LearningDirective', id: 'gov:d:2' } },
    gMgmt.context('independent-evaluator'),
  );
  assert.equal(gMgmt.records.get('LearningDirective:gov:d:1').properties.status, 'superseded');
  assert.equal(gMgmt.records.get('LearningDirective:gov:d:1').properties.supersededByRef, 'gov:d:2');

  // 6. ScanCrossVenueFundingOpportunities null coercion fix (null feePpm -> 5bps default, null spreadBps -> skipped fail-closed)
  const gFund = mockGraph({
    'Underlying:src:u:eth': { underlyingId: 'src:u:eth', symbol: 'ETH' },
    'ExecutionVenue:src:v:a': { venueId: 'src:v:a', venueCode: 'binance', status: 'active' },
    'ExecutionVenue:src:v:b': { venueId: 'src:v:b', venueCode: 'bybit', status: 'active' },
    'Instrument:src:i:eth': { instrumentId: 'src:i:eth', productKind: 'perpetual', underlyingRef: 'src:u:eth' },
    'Market:src:mk:a': { marketId: 'src:mk:a', venueRef: 'src:v:a', instrumentRef: 'src:i:eth', venueSymbol: 'ETHUSDT', status: 'trading', feePpm: null },
    'Market:src:mk:b': { marketId: 'src:mk:b', venueRef: 'src:v:b', instrumentRef: 'src:i:eth', venueSymbol: 'ETHUSDT', status: 'trading', feePpm: 500 },
    'MarketRegime:src:rg:a': {
      regimeId: 'src:rg:a',
      marketRef: 'src:mk:a',
      eventAt: nowIso,
      fundingIntervalHours: 8,
      fundingRateBpsPerHour: 1.0,
      midPrice: 3000,
      bidPrice: 2999.5,
      askPrice: 3000.5,
      pricingSurface: { volume24hUsd: 5_000_000 },
    },
    'MarketRegime:src:rg:b': {
      regimeId: 'src:rg:b',
      marketRef: 'src:mk:b',
      eventAt: nowIso,
      fundingIntervalHours: 8,
      fundingRateBpsPerHour: 3.0,
      midPrice: 3000,
      spreadBps: null,
      pricingSurface: { volume24hUsd: 5_000_000 },
    },
  });
  const scanNullSpread = await queries.ScanCrossVenueFundingOpportunities({ asOf: nowIso, minNetEdge24hBps: -100 }, { objects: gFund.objects });
  assert.equal(scanNullSpread.skippedMissingPriceCount, 1, 'null spreadBps without bid/ask must NOT coerce to 0');
  assert.equal(scanNullSpread.candidatePairCount, 0);
  // Give leg B real bid/ask, keep leg A feePpm: null -> leg A MUST use 5.0 bps fallback (NOT 0 bps)!
  propsOf(gFund, 'MarketRegime:src:rg:b').bidPrice = 2999.5;
  propsOf(gFund, 'MarketRegime:src:rg:b').askPrice = 3000.5;
  const scanNullFee = await queries.ScanCrossVenueFundingOpportunities({ asOf: nowIso, minNetEdge24hBps: -100 }, { objects: gFund.objects });
  assert.equal(scanNullFee.candidatePairCount, 1);
  assert.equal(scanNullFee.opportunities[0].roundTripFeeBps, 20, 'null feePpm must default to 5bps/leg (20bps round-trip), not 0');

  // 7. AggregatePortfolioRiskSurface skips Closed groups, includes ungrouped open Positions, and counts unreconciled Balances/Positions
  const gPort = mockGraph(
    {
      'Portfolio:src:pf:agg': { portfolioId: 'src:pf:agg', kind: 'live' },
      'MarginAccount:src:acc:1': { accountId: 'src:acc:1', equityUsd: 1000, marginBufferRatio: 4.0, reconciliationStatus: 'reconciled' },
      'Balance:src:bal:bad': { balanceId: 'src:bal:bad', reconciliationStatus: 'mismatch' },
      'Position:src:pos:ungrouped': {
        positionId: 'src:pos:ungrouped',
        side: 'long',
        quantity: '0.5',
        reconciliationStatus: 'reconciled',
        riskProfile: { netDeltaUsd: 500, inventorySkewRatio: 0.4, adverseSelectionBps: -1.5 },
      },
      'Position:src:pos:flat': {
        positionId: 'src:pos:flat',
        side: 'flat',
        quantity: '0',
        reconciliationStatus: 'mismatch',
        riskProfile: { netDeltaUsd: 9999 },
      },
      'PositionGroup:gov:grp:open': { groupId: 'gov:grp:open', state: 'BalancedActive', riskProfile: { netDeltaUsd: 100, inventorySkewRatio: 0.2 } },
      'PositionGroup:gov:grp:closed': { groupId: 'gov:grp:closed', state: 'Closed', riskProfile: { netDeltaUsd: 8888 } },
    },
    {
      'Portfolio:src:pf:agg:marginAccounts': [{ type: 'MarginAccount', id: 'src:acc:1' }],
      'Portfolio:src:pf:agg:positionGroups': [{ type: 'PositionGroup', id: 'gov:grp:open' }, { type: 'PositionGroup', id: 'gov:grp:closed' }],
      'MarginAccount:src:acc:1:balances': [{ type: 'Balance', id: 'src:bal:bad' }],
      'MarginAccount:src:acc:1:positions': [{ type: 'Position', id: 'src:pos:ungrouped' }, { type: 'Position', id: 'src:pos:flat' }],
    },
  );
  const agg = await queries.AggregatePortfolioRiskSurface({ portfolio: { type: 'Portfolio', id: 'src:pf:agg' } }, { objects: gPort.objects });
  assert.equal(agg.positionGroupCount, 1);
  assert.equal(agg.closedGroupCount, 1);
  assert.equal(agg.ungroupedOpenPositionCount, 1);
  assert.equal(agg.unreconciledBalanceCount, 1);
  assert.equal(agg.unreconciledPositionCount, 1);
  assert.equal(agg.aggregatedRiskVector.netDeltaUsd, 600, 'Must include open group (100) + ungrouped open position (500), excluding Closed (8888) and flat (9999)');
  assert.equal(agg.aggregatedRiskVector.maxInventorySkewRatio, 0.4);
  assert.equal(agg.aggregatedRiskVector.worstAdverseSelectionBps, -1.5);

  // 8. InspectVenueApiImpact degrades gracefully when Trading/Strategy follow returns 403 (market-intelligence-agent)
  const gDenied = mockGraph(
    {
      'ExecutionVenue:src:v:pm': { venueId: 'src:v:pm', venueCode: 'polymarket', status: 'active' },
      'Market:src:m:pm': { marketId: 'src:m:pm', venueRef: 'src:v:pm' },
    },
    {
      'ExecutionVenue:src:v:pm:markets': [{ type: 'Market', id: 'src:m:pm' }],
    },
  );
  const origFollow = gDenied.objects.follow.bind(gDenied.objects);
  gDenied.objects.follow = async (ref, nav) => {
    if (nav === 'marginAccounts' || nav === 'mandates') {
      throw Object.assign(new Error('Permission denied'), { status: 403 });
    }
    return origFollow(ref, nav);
  };
  const impactDenied = await queries.InspectVenueApiImpact({ venue: { type: 'ExecutionVenue', id: 'src:v:pm' } }, { objects: gDenied.objects });
  assert.deepEqual(impactDenied.redactedDomains, ['Strategy', 'Trading']);
  assert.deepEqual(impactDenied.impactedMandates, []);
  assert.deepEqual(impactDenied.impactedMarginAccountIds, []);

  // 9. MatchTradingDecision disambiguation + DecisionOutcomeIsVerifiable window + ConfirmTradingDecisionOutcome metric consistency
  const matchMandate = await queries.MatchTradingDecision({
    policy: 'MandatePromotionDecisionLoop',
    review: { id: 'sc-1', objects: [{ type: 'TradingMandate', id: 'gov:m:1' }, { type: 'PlaybookProgram', id: 'gov:p:1' }] },
  });
  assert.equal(matchMandate.matched, true);
  assert.equal(matchMandate.extraProperties.mandateRef, 'gov:m:1');
  assert.equal(matchMandate.extraLinks[0].type, 'DecisionLogMandate');
  const matchResearchOnMandate = await queries.MatchTradingDecision({
    policy: 'ResearchDecisionLoop',
    review: { id: 'sc-1', objects: [{ type: 'TradingMandate', id: 'gov:m:1' }, { type: 'PlaybookProgram', id: 'gov:p:1' }] },
  });
  assert.equal(matchResearchOnMandate.matched, false, 'ResearchDecisionLoop must not collide on TradingMandate+PlaybookProgram review');

  const gDec = mockGraph({
    'DecisionLog:dec:win': {
      id: 'dec:win',
      state: 'ready_for_review',
      approvedAt: '2026-12-10T00:00:00.000Z',
      verifyBy: '2026-12-20T00:00:00.000Z',
      judgment: { expectedMetrics: { minMeanNetBps: 5, maxDrawdownPct: 2 } },
    },
    'DecisionObservation:obs:early': { id: 'obs:early', decisionId: 'dec:win', observedAt: '2026-12-09T00:00:00.000Z', metrics: { meanNetBps: 8, maxDrawdownPct: 1 } },
    'DecisionObservation:obs:bad-metrics': { id: 'obs:bad-metrics', decisionId: 'dec:win', observedAt: '2026-12-15T00:00:00.000Z', metrics: { meanNetBps: 1, maxDrawdownPct: 1 } },
  });
  assert.equal(
    await guards.DecisionOutcomeIsVerifiable({ decision: { type: 'DecisionLog', id: 'dec:win' }, observation: { type: 'DecisionObservation', id: 'obs:early' } }, { objects: gDec.objects }),
    false,
    'Observation before approvedAt must fail DecisionOutcomeIsVerifiable',
  );
  await assert.rejects(
    edits.ConfirmTradingDecisionOutcome(
      {
        decision: { type: 'DecisionLog', id: 'dec:win' },
        revision: 1,
        observation: { type: 'DecisionObservation', id: 'obs:bad-metrics' },
        assessment: 'supported',
        lesson: 'Cannot rubber-stamp refuted metrics',
        appliesWhen: 'Never',
      },
      gDec.context('independent-evaluator'),
    ),
    /Fail-closed: cannot confirm assessment=supported/i,
  );

  // 10. Explicit pruneMany remains compatible with automatic mandate target reconciliation.
  const gPrune = mockGraph(
    {
      'TradingMandate:gov:m:p': { mandateId: 'gov:m:p', targetMarketRefs: ['src:mk:2'] },
      'Market:src:mk:1': { marketId: 'src:mk:1' },
      'Market:src:mk:2': { marketId: 'src:mk:2' },
    },
    {
      'TradingMandate:gov:m:p:targetMarkets': [{ type: 'Market', id: 'src:mk:1' }],
    },
  );
  await edits.RelateV3DomainRecords(
    { domain: 'Strategy', objectTypes: ['TradingMandate'], objectIds: ['gov:m:p'], relationNames: ['targetMarkets'], pruneMany: true },
    gPrune.context('operator'),
  );
  assert.deepEqual(
    (await gPrune.objects.follow({ type: 'TradingMandate', id: 'gov:m:p' }, 'targetMarkets')).map((x) => x.ref.id),
    ['src:mk:2'],
  );
});

test('3.5.5: RejectMandate & AwaitingApproval unblock, Study four-eyes approval, OperationalReview recovery, and MarginAccount seam metrics', async () => {
  // 1. Legacy TradingMandate stuck in AwaitingApproval with requestedBy=org:monday can be rejected to Draft or retired,
  //    and re-submitting Draft -> AwaitingApproval refreshes requestedBy to the individual submitting actor.
  const gMandate = mockGraph({
    'TradingMandate:gov:m:stuck': {
      mandateId: 'gov:m:stuck',
      title: 'Legacy Stuck Mandate',
      environment: 'shadow',
      state: 'AwaitingApproval',
      desiredState: 'suspended',
      observedState: 'unknown',
      requestedBy: 'org:monday',
      configDigest: SHA_A,
    },
  });
  assert.equal(
    await guards.MandateTransitionIsValid(
      { mandate: { type: 'TradingMandate', id: 'gov:m:stuck' }, action: 'RequestRetireMandate', toState: 'RetirementRequested' },
      { objects: gMandate.objects },
    ),
    true,
  );
  assert.equal(
    await guards.MandateTransitionIsValid(
      { mandate: { type: 'TradingMandate', id: 'gov:m:stuck' }, action: 'RejectMandate', toState: 'Draft' },
      { objects: gMandate.objects },
    ),
    true,
  );
  await edits.RejectMandate(
    { mandate: { type: 'TradingMandate', id: 'gov:m:stuck' } },
    gMandate.context('portfolio-risk-agent'),
  );
  assert.equal(gMandate.records.get('TradingMandate:gov:m:stuck').properties.state, 'Draft');
  assert.equal(gMandate.records.get('TradingMandate:gov:m:stuck').properties.desiredState, 'suspended');
  assert.equal(gMandate.records.get('TradingMandate:gov:m:stuck').properties.syncDriftStatus, 'in_sync');

  await edits.TransitionTradingMandate(
    { mandate: { type: 'TradingMandate', id: 'gov:m:stuck' }, toState: 'AwaitingApproval' },
    gMandate.context('strategy-deployment-agent'),
  );
  assert.equal(gMandate.records.get('TradingMandate:gov:m:stuck').properties.state, 'AwaitingApproval');
  assert.equal(gMandate.records.get('TradingMandate:gov:m:stuck').properties.requestedBy, 'strategy-deployment-agent');

  // 2. Study four-eyes separation on AwaitingPlanApproval -> Executing/RunningOnCloud + no Planning -> RunningOnCloud bypass + direct -> Stopped
  const gStudy = mockGraph(Object.fromEntries([
    ['Study:gov:study:plan', { studyId: 'gov:study:plan', owner: 'research-agent', datasetFamily: 'monday.study_fsm_test.v1', state: 'Planning' }],
    ['Study:gov:study:await', { studyId: 'gov:study:await', owner: 'research-agent', datasetFamily: 'monday.study_fsm_test.v1', state: 'AwaitingPlanApproval' }],
    ['Study:gov:study:run', { studyId: 'gov:study:run', owner: 'research-agent', datasetFamily: 'monday.study_fsm_test.v1', state: 'RunningOnCloud' }],
    makeBoundaryEntry('monday.study_fsm_test.v1', []),
  ]));
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:plan' }, toState: 'RunningOnCloud' },
      { objects: gStudy.objects, principal: { actorOwner: 'research-agent', owner: 'org:monday' } },
    ),
    false,
    'Planning -> RunningOnCloud bypass must be rejected',
  );
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:await' }, toState: 'RunningOnCloud' },
      { objects: gStudy.objects, principal: { actorOwner: 'research-agent', owner: 'org:monday' } },
    ),
    false,
    'Study owner must not self-approve AwaitingPlanApproval -> RunningOnCloud',
  );
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:await' }, toState: 'RunningOnCloud' },
      { objects: gStudy.objects, principal: { actorOwner: 'org:monday', owner: 'org:monday' } },
    ),
    false,
    'Shared org: principal must not approve Study plan',
  );
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:await' }, toState: 'RunningOnCloud' },
      { objects: gStudy.objects, principal: { actorOwner: 'independent-evaluator', owner: 'org:monday' } },
    ),
    true,
    'Independent evaluator must be able to approve Study plan',
  );
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:run' }, toState: 'Stopped' },
      { objects: gStudy.objects, principal: { actorOwner: 'research-agent', owner: 'org:monday' } },
    ),
    true,
    'Active study can transition directly to Stopped',
  );

  // 3. OperationalReview recovery edges
  const gRev = mockGraph({
    'OperationalReview:gov:rev:inv': { reviewId: 'gov:rev:inv', status: 'investigating' },
    'OperationalReview:gov:rev:mit': { reviewId: 'gov:rev:mit', status: 'mitigated' },
  });
  assert.equal(await guards.OperationalReviewTransitionIsValid({ review: { type: 'OperationalReview', id: 'gov:rev:inv' }, toStatus: 'dismissed' }, { objects: gRev.objects }), true);
  assert.equal(await guards.OperationalReviewTransitionIsValid({ review: { type: 'OperationalReview', id: 'gov:rev:mit' }, toStatus: 'investigating' }, { objects: gRev.objects }), true);
  assert.equal(await guards.OperationalReviewTransitionIsValid({ review: { type: 'OperationalReview', id: 'gov:rev:mit' }, toStatus: 'hard_blocked' }, { objects: gRev.objects }), true);

  // 4. projectAccountLedgerProjection projects equityUsd, maintenanceMarginUsd, marginBufferRatio, and status
  const ledgerBody = {
    schema_version: 'monday.account_ledger_projection.v1',
    hot_path_foundry_calls_forbidden: true,
    venue_id: 'bybit',
    account_id: 'bybit-main',
    account_mode: 'LIVE_SMALL',
    margin_mode: 'isolated_margin',
    ledger_sequence: 42,
    projected_at: '2026-12-20T15:00:00.000Z',
    equity_usd: 1500,
    maintenance_margin_usd: 300,
    status: 'margin_warning',
    monday_v2_refs: {
      trading_account_ref: 'ledger:acct:bybit-main',
      strategy_version_ref: 'sv:strategy-b',
      portfolio_ref: 'src:pf:main',
      execution_venue_ref: 'src:market:bybit',
    },
    reconciliation: { exchange_reconciled: true, mismatch_count: 0 },
    positions: [],
  };
  const proj = projectAccountLedgerProjection({ ...ledgerBody, payload_digest: sha256Canonical(ledgerBody) });
  assert.equal(proj.marginAccount.equityUsd, 1500);
  assert.equal(proj.marginAccount.maintenanceMarginUsd, 300);
  assert.equal(proj.marginAccount.marginBufferRatio, 5);
  assert.equal(proj.marginAccount.status, 'margin_warning');

  const belowBody = {
    ...ledgerBody,
    equity_usd: 1499.99,
    maintenance_margin_usd: 1000,
    status: 'active',
  };
  const projBelow = projectAccountLedgerProjection({ ...belowBody, payload_digest: sha256Canonical(belowBody) });
  assert.ok(projBelow.marginAccount.marginBufferRatio < 1.5, 'unrounded marginBufferRatio must not round 1.49999 up to 1.5');
});

test('3.5.6: RecordMandateHeartbeat & MandateHeartbeatIsValid enforce readback provenance, monotonic clock, and fail-closed drift detection', async () => {
  const nowIso = new Date().toISOString();
  const prevIso = new Date(Date.now() - 3600_000).toISOString();
  const olderIso = new Date(Date.now() - 7200_000).toISOString();
  const futureIso = new Date(Date.now() + 600_000).toISOString();

  const gHb = mockGraph({
    'TradingMandate:gov:m:hb': {
      mandateId: 'gov:m:hb',
      title: 'Governed Active Shadow Mandate',
      environment: 'shadow',
      state: 'ShadowProbing',
      desiredState: 'active',
      observedState: 'active',
      observedAt: prevIso,
      configDigest: SHA_A,
      observedDigest: SHA_A,
      syncDriftStatus: 'heartbeat_lost',
      heartbeatAgeSeconds: 3600,
      lastReceiptRef: 'rcpt:v3:orig',
    },
    'TradingMandate:src:m:ro': {
      mandateId: 'src:m:ro',
      state: 'ShadowProbing',
      desiredState: 'active',
      configDigest: SHA_A,
    },
    'TradingMandate:gov:m:draft': {
      mandateId: 'gov:m:draft',
      state: 'Draft',
      desiredState: 'suspended',
      configDigest: SHA_A,
    },
  });

  const baseInput = {
    mandate: { type: 'TradingMandate', id: 'gov:m:hb' },
    operationId: 'monday-executor:HeartbeatMandate',
    observedState: 'active',
    observedAt: nowIso,
    observedDigest: SHA_A,
    evidenceDigest: SHA_B,
    verifiedSource: 'monday-executor:gcp-rust-v3-executor',
  };

  assert.equal(await guards.MandateHeartbeatIsValid(baseInput, { objects: gHb.objects }), true);
  // Rejects src: mandate, non-active mandate, forged operationId, backward timestamp, and >+5m future timestamp
  assert.equal(await guards.MandateHeartbeatIsValid({ ...baseInput, mandate: { type: 'TradingMandate', id: 'src:m:ro' } }, { objects: gHb.objects }), false);
  assert.equal(await guards.MandateHeartbeatIsValid({ ...baseInput, mandate: { type: 'TradingMandate', id: 'gov:m:draft' } }, { objects: gHb.objects }), false);
  assert.equal(await guards.MandateHeartbeatIsValid({ ...baseInput, operationId: 'governance:heartbeat' }, { objects: gHb.objects }), false);
  assert.equal(await guards.MandateHeartbeatIsValid({ ...baseInput, operationId: 'monday-executor:ActivateMandate' }, { objects: gHb.objects }), false);
  assert.equal(await guards.MandateHeartbeatIsValid({ ...baseInput, observedAt: olderIso }, { objects: gHb.objects }), false);
  assert.equal(await guards.MandateHeartbeatIsValid({ ...baseInput, observedAt: futureIso }, { objects: gHb.objects }), false);

  // Stale/delayed observation (> 120s old) must preserve heartbeat_lost and derive real age
  const staleIso = new Date(Date.now() - 3600_000).toISOString();
  await edits.RecordMandateHeartbeat({ ...baseInput, observedAt: staleIso }, gHb.context('strategy-deployment-agent'));
  let props = gHb.records.get('TradingMandate:gov:m:hb').properties;
  assert.equal(props.syncDriftStatus, 'heartbeat_lost');
  assert.ok(props.heartbeatAgeSeconds >= 3599, `expected stale heartbeatAgeSeconds >= 3599, got ${props.heartbeatAgeSeconds}`);

  // Valid active fresh heartbeat restores in_sync + fresh observedAt without mutating state or lastReceiptRef
  await edits.RecordMandateHeartbeat(baseInput, gHb.context('strategy-deployment-agent'));
  props = gHb.records.get('TradingMandate:gov:m:hb').properties;
  assert.equal(props.state, 'ShadowProbing');
  assert.equal(props.lastReceiptRef, 'rcpt:v3:orig');
  assert.equal(props.observedAt, nowIso);
  assert.equal(props.syncDriftStatus, 'in_sync');
  assert.ok(props.heartbeatAgeSeconds <= 5, `expected fresh heartbeatAgeSeconds <= 5, got ${props.heartbeatAgeSeconds}`);

  // Digest mismatch or missing digest while active flips fail-closed to digest_mismatch
  await edits.RecordMandateHeartbeat({ ...baseInput, observedDigest: SHA_B }, gHb.context('strategy-deployment-agent'));
  props = gHb.records.get('TradingMandate:gov:m:hb').properties;
  assert.equal(props.syncDriftStatus, 'digest_mismatch');

  await edits.RecordMandateHeartbeat({ ...baseInput, observedDigest: undefined }, gHb.context('strategy-deployment-agent'));
  props = gHb.records.get('TradingMandate:gov:m:hb').properties;
  assert.equal(props.syncDriftStatus, 'digest_mismatch');

  // Host process stopped/unknown flips fail-closed to state_mismatch
  await edits.RecordMandateHeartbeat({ ...baseInput, observedState: 'unknown', observedDigest: undefined }, gHb.context('strategy-deployment-agent'));
  props = gHb.records.get('TradingMandate:gov:m:hb').properties;
  assert.equal(props.observedState, 'unknown');
  assert.equal(props.syncDriftStatus, 'state_mismatch');
});

test('3.5.7: RelateV3DomainRecords maintains bounded TradingMandateLastTelemetry and isolates governed types to explicit objectTypes', async () => {
  const g = mockGraph(
    {
      'TradingMandate:src:m:1': {
        mandateId: 'src:m:1',
        lastTelemetryRef: 'src:tel:new',
      },
      'ExecutionTelemetry:src:tel:old': { telemetryId: 'src:tel:old', mandateRef: 'src:m:1' },
      'ExecutionTelemetry:src:tel:new': { telemetryId: 'src:tel:new', mandateRef: 'src:m:1' },
      'Study:gov:study:1': { studyId: 'gov:study:1' },
      'DecisionLog:dec:1': { id: 'dec:1', studyRef: 'gov:study:1', mandateRef: 'src:m:1' },
      'DecisionObservation:src:obs:1': { id: 'src:obs:1', mandateRef: 'src:m:1' },
    },
    {
      'TradingMandate:src:m:1:lastTelemetry': [{ type: 'ExecutionTelemetry', id: 'src:tel:old' }],
    },
  );

  // 1. Strategy sweep swaps TradingMandateLastTelemetry from old -> new (O(1) 1:1 pointer)
  await edits.RelateV3DomainRecords({ domain: 'Strategy' }, g.context('operator'));
  const linkedTel = await g.objects.follow({ type: 'TradingMandate', id: 'src:m:1' }, 'lastTelemetry');
  assert.deepEqual(linkedTel.map((x) => x.ref.id), ['src:tel:new']);
  assert.ok(g.removedLinks.some((e) => e.type === 'TradingMandateLastTelemetry' && e.to.id === 'src:tel:old'));

  // 2. Domain-wide Research sweep links sourceBacked DecisionObservation without sweeping governed DecisionLog (MAC isolation)
  await edits.RelateV3DomainRecords({ domain: 'Research' }, g.context('operator'));
  assert.deepEqual((await g.objects.follow({ type: 'DecisionObservation', id: 'src:obs:1' }, 'mandate')).map((x) => x.ref.id), ['src:m:1']);
  assert.deepEqual(await g.objects.follow({ type: 'DecisionLog', id: 'dec:1' }, 'study'), []);

  // 3. Explicit objectTypes=['DecisionLog'] reconciles governed DecisionLog links cleanly
  await edits.RelateV3DomainRecords({
    domain: 'Research',
    objectTypes: ['DecisionLog'],
    objectIds: ['dec:1'],
  }, g.context('operator'));
  assert.deepEqual((await g.objects.follow({ type: 'DecisionLog', id: 'dec:1' }, 'study')).map((x) => x.ref.id), ['gov:study:1']);
  assert.deepEqual((await g.objects.follow({ type: 'DecisionLog', id: 'dec:1' }, 'mandate')).map((x) => x.ref.id), ['src:m:1']);
});

test('3.9.0 OAG Multiple-Testing luck_bar/DSR gate & Champion/Challenger paired write-lock guard (CanRecordProgramEvaluationAttestation + EvaluateMultipleTestingGate)', async () => {
  const { handlers } = register();
  for (const fn of [
    'EvaluateMultipleTestingGate', 'RecommendNextResearchAxis',
    'InspectPromotionVelocity', 'SimulateMandateCapacityImpact',
    'CanRegisterPlaybookProgram',
  ]) {
    assert.equal(handlers.get(fn)?.scenarioEvaluation, true, `${fn} must be registered and scenarioEvaluation=true`);
  }

  const g = mockGraph({
    'Study:gov:study:cex-1': {
      studyId: 'gov:study:cex-1',
      title: 'CEX Funding Reversal Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      problem: 'Test funding-extremes filter',
      targetMetric: 'tStat',
      targetThreshold: 3.0,
      inputSnapshotResourceIds: ['snap:cex-2026'],
      state: 'Reviewing',
    },
    'Study:gov:study:nba-other': {
      studyId: 'gov:study:nba-other',
      title: 'Unrelated NBA Study',
      owner: 'research-agent',
      paradigm: 'prediction_parity',
      inputSnapshotResourceIds: ['snap:nba-2026'],
      state: 'Concluded',
    },
    'PlaybookProgram:gov:prog:champ': {
      programId: 'gov:prog:champ',
      title: 'Incumbent Champion',
      archetype: 'TargetExposure',
      paradigm: 'trend_alpha',
      objective: 'Baseline funding trend',
      codeDigest: SHA_A,
      executionRules: { legFailurePolicy: 'ioc_unwind_immediately' },
    },
    'EvaluationReport:gov:eval:nba-noise': {
      reportId: 'gov:eval:nba-noise',
      studyRef: 'gov:study:nba-other',
      conclusion: 'does_not_meet',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'v1',
      metrics: { tradeCount: 200, tStat: 0.4 },
      evidenceDigest: SHA_A,
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
  });

  // 1. CanRegisterPlaybookProgram rejects self-referential baseline & missing baseline; accepts valid Champion + Study
  assert.equal(await guards.CanRegisterPlaybookProgram({
    programId: 'gov:prog:challenger',
    baselineProgramRef: 'gov:prog:challenger',
  }, g.context('research-agent')), false);
  assert.equal(await guards.CanRegisterPlaybookProgram({
    programId: 'gov:prog:challenger',
    baselineProgramRef: 'gov:prog:missing',
  }, g.context('research-agent')), false);
  assert.equal(await guards.CanRegisterPlaybookProgram({
    programId: 'gov:prog:challenger',
    studyRef: 'gov:study:cex-1',
    baselineProgramRef: 'gov:prog:champ',
  }, g.context('research-agent')), true);

  await edits.RegisterPlaybookProgram({
    programId: 'gov:prog:challenger',
    title: 'Funding-Filtered Challenger',
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    objective: 'Step aside when funding is extreme',
    codeDigest: SHA_B,
    legFailurePolicy: 'ioc_unwind_immediately',
    studyRef: 'gov:study:cex-1',
    baselineProgramRef: 'gov:prog:champ',
    addressedDirectiveRefs: [],
  }, g.context('research-agent'));
  assert.deepEqual(
    (await g.objects.follow({ type: 'PlaybookProgram', id: 'gov:prog:challenger' }, 'baselineProgram')).map((x) => x.ref.id),
    ['gov:prog:champ'],
  );

  // 2. Challenger WITHOUT EvaluationReport fails closed on CanRecordProgramEvaluationAttestation
  assert.equal(await guards.CanRecordProgramEvaluationAttestation({
    program: { type: 'PlaybookProgram', id: 'gov:prog:challenger' },
    conclusion: 'meets_objectives',
    sealedEvaluationHash: SHA_A,
  }, g.context('independent-evaluator')), false);

  // 3. Same tStat=3.50 PASSES under 10 trials, but FAILS under 10,000 trials (luck_bar ≈ 3.86 > 3.50)!
  await g.objects.create({ type: 'EvaluationReport', id: 'gov:eval:10trials' }, {
    reportId: 'gov:eval:10trials',
    studyRef: 'gov:study:cex-1',
    programRef: 'gov:prog:challenger',
    conclusion: 'meets_objectives',
    evaluatorRole: 'independent-evaluator',
    protocolVersion: 'v1',
    metrics: {
      tradeCount: 180,
      tStat: 3.5,
      effectiveTrialCount: 10,
      deflatedSharpe: 0.72,
      pairedExcessTStatVsBaseline: 3.96,
      maxDrawdownRatioVsBaseline: 0.875,
    },
    evidenceDigest: SHA_A,
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });
  const gate10 = await queries.EvaluateMultipleTestingGate({
    study: { type: 'Study', id: 'gov:study:cex-1' },
    evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:10trials' },
    program: { type: 'PlaybookProgram', id: 'gov:prog:challenger' },
  }, { objects: g.objects });
  assert.equal(gate10.pass, true, JSON.stringify(gate10));
  assert.equal(gate10.lineageStudyCount, 1, 'Unrelated NBA study must not inflate CEX trial lineage');
  assert.equal(await guards.CanRecordProgramEvaluationAttestation({
    program: { type: 'PlaybookProgram', id: 'gov:prog:challenger' },
    evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:10trials' },
    conclusion: 'meets_objectives',
    sealedEvaluationHash: SHA_A,
  }, g.context('independent-evaluator')), true);

  // 10,000 trials raises luck_bar to ~3.86 -> rejects tStat=3.50 in both query AND write-lock guard!
  await g.objects.create({ type: 'EvaluationReport', id: 'gov:eval:10ktrials' }, {
    reportId: 'gov:eval:10ktrials',
    studyRef: 'gov:study:cex-1',
    programRef: 'gov:prog:challenger',
    conclusion: 'meets_objectives',
    evaluatorRole: 'independent-evaluator',
    protocolVersion: 'v1',
    metrics: {
      tradeCount: 180,
      tStat: 3.5,
      effectiveTrialCount: 10_000,
      deflatedSharpe: 0.72,
      pairedExcessTStatVsBaseline: 3.96,
      maxDrawdownRatioVsBaseline: 0.875,
    },
    evidenceDigest: SHA_B,
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });
  const gate10k = await queries.EvaluateMultipleTestingGate({
    study: { type: 'Study', id: 'gov:study:cex-1' },
    evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:10ktrials' },
    program: { type: 'PlaybookProgram', id: 'gov:prog:challenger' },
  }, { objects: g.objects });
  assert.equal(gate10k.pass, false);
  assert.ok(gate10k.luckBarTStat > 3.8);
  assert.ok(gate10k.reasons.includes('t_stat_below_luck_bar'));
  assert.equal(await guards.CanRecordProgramEvaluationAttestation({
    program: { type: 'PlaybookProgram', id: 'gov:prog:challenger' },
    evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:10ktrials' },
    conclusion: 'meets_objectives',
    sealedEvaluationHash: SHA_B,
  }, g.context('independent-evaluator')), false);

  // Spoofing an understated luckBarThreshold below canonical Bailey luck_bar is rejected fail-closed
  await g.objects.create({ type: 'EvaluationReport', id: 'gov:eval:spoofed-bar' }, {
    reportId: 'gov:eval:spoofed-bar',
    studyRef: 'gov:study:cex-1',
    programRef: 'gov:prog:challenger',
    conclusion: 'meets_objectives',
    evaluatorRole: 'independent-evaluator',
    protocolVersion: 'v1',
    metrics: {
      tradeCount: 180,
      tStat: 3.5,
      effectiveTrialCount: 10_000,
      luckBarThreshold: 1.5,
      deflatedSharpe: 0.72,
      pairedExcessTStatVsBaseline: 3.96,
      maxDrawdownRatioVsBaseline: 0.875,
    },
    evidenceDigest: SHA_B,
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });
  assert.equal(await guards.CanRecordProgramEvaluationAttestation({
    program: { type: 'PlaybookProgram', id: 'gov:prog:challenger' },
    evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:spoofed-bar' },
    conclusion: 'meets_objectives',
    sealedEvaluationHash: SHA_B,
  }, g.context('independent-evaluator')), false);

  // Weak paired excess (t=1.2 <= 2.0) or excessive drawdown ratio (1.35 > 1.2) fails closed
  await g.objects.create({ type: 'EvaluationReport', id: 'gov:eval:weak-paired' }, {
    reportId: 'gov:eval:weak-paired',
    studyRef: 'gov:study:cex-1',
    programRef: 'gov:prog:challenger',
    conclusion: 'meets_objectives',
    evaluatorRole: 'independent-evaluator',
    protocolVersion: 'v1',
    metrics: {
      tradeCount: 180,
      tStat: 4.2,
      effectiveTrialCount: 10,
      deflatedSharpe: 1.1,
      pairedExcessTStatVsBaseline: 1.2,
      maxDrawdownRatioVsBaseline: 1.35,
    },
    evidenceDigest: SHA_A,
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });
  assert.equal(await guards.CanRecordProgramEvaluationAttestation({
    program: { type: 'PlaybookProgram', id: 'gov:prog:challenger' },
    evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:weak-paired' },
    conclusion: 'meets_objectives',
    sealedEvaluationHash: SHA_A,
  }, g.context('independent-evaluator')), false);

  // Attestation writes ONLY non-leaking verdict + hash + primaryEvaluationRef (never copies raw holdout metrics)
  await edits.RecordProgramEvaluationAttestation({
    program: { type: 'PlaybookProgram', id: 'gov:prog:challenger' },
    evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:10trials' },
    conclusion: 'meets_objectives',
    sealedEvaluationHash: SHA_A,
    evidenceDigest: SHA_B,
  }, g.context('independent-evaluator'));
  const attested = g.records.get('PlaybookProgram:gov:prog:challenger').properties;
  assert.equal(attested.sealedEvaluationConclusion, 'meets_objectives');
  assert.equal(attested.primaryEvaluationRef, 'gov:eval:10trials');
  assert.equal(attested.metrics, undefined, 'Raw sealed evaluation metrics must never leak onto PlaybookProgram');
});

test('3.9.0 OAG Coach Lock (Promotion Velocity Guard) blocks rapid promotions via ProcessLog & exposes readiness/velocity diagnostics', async () => {
  const nowIso = new Date().toISOString();
  const oneDayAgoIso = new Date(Date.now() - 86_400_000).toISOString();
  const tenDaysAgoIso = new Date(Date.now() - 10 * 86_400_000).toISOString();

  const buildBase = (logTimestamp) => mockGraph({
    'Portfolio:gov:port:alpha': { portfolioId: 'gov:port:alpha', status: 'active' },
    'RiskPolicy:gov:rp:coach': {
      policyId: 'gov:rp:coach',
      version: 'v3.9',
      scope: 'portfolio',
      authority: 'rust_hft::risk-control',
      allowLiveExecution: true,
      maxPromotionsPerWindow: 1,
      promotionWindowDays: 7,
      validFrom: '2026-01-01T00:00:00.000Z',
      validUntil: '2028-01-01T00:00:00.000Z',
    },
    'PlaybookProgram:gov:prog:ok': {
      programId: 'gov:prog:ok',
      paradigm: 'trend_alpha',
      upstreamHealth: 'healthy',
      sealedEvaluationConclusion: 'meets_objectives',
      sealedEvaluationHash: SHA_A,
    },
    'MarginAccount:src:acc:1': {
      accountId: 'src:acc:1',
      reconciliationStatus: 'reconciled',
      status: 'active',
      marginBufferRatio: 3.0,
    },
    'Market:src:mkt:btc': { marketId: 'src:mkt:btc' },
    'TradingMandate:gov:m:first': {
      mandateId: 'gov:m:first',
      portfolioRef: 'gov:port:alpha',
      programRef: 'gov:prog:ok',
      riskPolicyRef: 'gov:rp:coach',
      marginAccountRefs: ['src:acc:1'],
      targetMarketRefs: ['src:mkt:btc'],
      environment: 'live_small',
      state: 'Authorized',
      desiredState: 'active',
      observedState: 'unknown',
      syncDriftStatus: 'in_sync',
      heartbeatAgeSeconds: 5,
      observedAt: nowIso,
      configDigest: SHA_A,
      requestedBy: 'strategy-deployment-agent',
    },
    'TradingMandate:gov:m:second': {
      mandateId: 'gov:m:second',
      portfolioRef: 'gov:port:alpha',
      programRef: 'gov:prog:ok',
      riskPolicyRef: 'gov:rp:coach',
      marginAccountRefs: ['src:acc:1'],
      targetMarketRefs: ['src:mkt:btc'],
      environment: 'live_small',
      state: 'AwaitingApproval',
      desiredState: 'suspended',
      observedState: 'unknown',
      syncDriftStatus: 'in_sync',
      heartbeatAgeSeconds: 5,
      observedAt: nowIso,
      configDigest: SHA_B,
      requestedBy: 'strategy-deployment-agent',
    },
    ...(logTimestamp ? {
      'TradingMandateStateLog:log:1': {
        processId: 'gov:m:first',
        property: 'state',
        oldState: 'AwaitingApproval',
        newState: 'Authorized',
        action: 'ApproveMandate',
        actor: 'portfolio-risk-agent',
        timestamp: logTimestamp,
      },
    } : {}),
  });

  // 1. Within 7-day cooldown: first mandate can still Activate (self-promotion excluded), but second mandate is BLOCKED!
  const gLocked = buildBase(oneDayAgoIso);
  assert.equal(await guards.MandateCanActivate({ mandate: { type: 'TradingMandate', id: 'gov:m:first' } }, gLocked.context('strategy-deployment-agent')), true);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:second' } }, gLocked.context('portfolio-risk-agent')), false);

  const readinessLocked = await queries.InspectMandateReadiness({ mandate: { type: 'TradingMandate', id: 'gov:m:second' } }, { objects: gLocked.objects });
  assert.equal(readinessLocked.promotionVelocityLocked, true);
  assert.equal(readinessLocked.recentPromotionCount, 1);
  assert.equal(readinessLocked.liveEligible, false);

  const velLocked = await queries.InspectPromotionVelocity({
    portfolio: { type: 'Portfolio', id: 'gov:port:alpha' },
    riskPolicy: { type: 'RiskPolicy', id: 'gov:rp:coach' },
    asOf: nowIso,
  }, { objects: gLocked.objects });
  assert.equal(velLocked.velocityLocked, true);
  assert.equal(velLocked.remainingBudget, 0);
  assert.ok(velLocked.nextEligibleAt);

  // 2. After 7-day cooldown expires (10 days ago): second mandate unlocks cleanly
  const gUnlocked = buildBase(tenDaysAgoIso);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate: { type: 'TradingMandate', id: 'gov:m:second' } }, gUnlocked.context('portfolio-risk-agent')), true);
  const velUnlocked = await queries.InspectPromotionVelocity({
    portfolio: { type: 'Portfolio', id: 'gov:port:alpha' },
    riskPolicy: { type: 'RiskPolicy', id: 'gov:rp:coach' },
    asOf: nowIso,
  }, { objects: gUnlocked.objects });
  assert.equal(velUnlocked.velocityLocked, false);
  assert.equal(velUnlocked.remainingBudget, 1);
});

test('Research axis abstains without a boundary or scored outcomes, even with a seed', async () => {
  const datasetFamily = 'monday.bybit_l2_ofp.v1';
  const g = mockGraph(Object.fromEntries([makeBoundaryEntry('monday.funding_lake.v1')]));
  const input = { datasetFamily, paradigm: 'trend_alpha' };
  const blocked = await queries.RecommendNextResearchAxis(input, g);
  assert.equal(blocked.reason, 'boundary_unavailable');
  assert.equal(blocked.recommendedAxis, null);
  assert.equal(blocked.recommendedAllocationMode, null);
  assert.deepEqual(blocked.ranking, []);

  const ready = mockGraph(Object.fromEntries([makeBoundaryEntry(datasetFamily)]));
  for (const seed of [undefined, 'arbitrary-draw']) {
    const rec = await queries.RecommendNextResearchAxis({ ...input, seed }, ready);
    assert.equal(rec.reason, 'no_scored_feedback');
    assert.equal(rec.recommendedAxis, null);
    assert.equal(rec.recommendedAllocationMode, null);
    assert.deepEqual(rec.ranking, []);
    assert.equal(rec.axes.length, 6);
  }

  const runner = await import('../../research-pipeline/v3-rsi/funding-outerloop-runner.mjs');
  for (const plan of [runner.selectNextFundingStudyInput, runner.selectNextFundingStudyInputWithKnowledgeRecall]) {
    const calls = [];
    const foundryClient = { async call(name, args) {
      calls.push(name);
      return queries[name](args, g);
    } };
    const result = await plan({ ...input, foundryClient, baselineProgramRef: 'gov:prog:anchor' });
    assert.equal(result.recommendation.reason, 'boundary_unavailable');
    assert.equal(result.nextInput, null);
    assert.equal(result.withKnowledgeRecall, undefined);
    assert.ok(!calls.includes('QueryResearchKnowledgeNetwork'));
    calls.length = 0;
    const splits = { datasetFamily };
    await assert.rejects(
      plan({ foundryClient, splits, datasetFamily: 'monday.funding_lake.v1' }),
      /datasetFamily/,
    );
    assert.deepEqual(calls, []);
    const inferred = await plan({ foundryClient, splits });
    assert.equal(inferred.recommendation.datasetFamily, datasetFamily);
    assert.equal(inferred.recommendation.reason, 'boundary_unavailable');
    assert.equal(inferred.nextInput, null);
  }
});

test('3.9.0 OAG Outer-Loop Research Focus Bandit (RecommendNextResearchAxis) enforces zero holdout/validation leakage and unguided control arm', async () => {
  const g = mockGraph({
    ...Object.fromEntries([makeBoundaryEntry('monday.trend_alpha_clean.v1', [], {
      boundaryGeneratedAt: '2026-12-20T00:00:00.000Z',
      boundaryExpiresAt: '2027-01-20T00:00:00.000Z',
    })]),
    'Study:gov:s:1': { studyId: 'gov:s:1', paradigm: 'trend_alpha', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bandit_guided', datasetFamily: 'monday.trend_alpha_clean.v1', knownAt: '2026-07-02T00:00:00.000Z' },
    'Study:gov:s:2': { studyId: 'gov:s:2', paradigm: 'trend_alpha', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bandit_guided', datasetFamily: 'monday.trend_alpha_clean.v1', knownAt: '2026-08-02T00:00:00.000Z' },
    'Study:gov:s:3': { studyId: 'gov:s:3', paradigm: 'trend_alpha', hypothesisAxis: 'model_family', researchAllocationMode: 'unguided_control', datasetFamily: 'monday.trend_alpha_clean.v1', knownAt: '2026-07-16T00:00:00.000Z' },
    'Study:gov:s:4': { studyId: 'gov:s:4', paradigm: 'trend_alpha', hypothesisAxis: 'horizon', researchAllocationMode: 'bandit_guided', datasetFamily: 'monday.trend_alpha_clean.v1', knownAt: '2026-09-02T00:00:00.000Z' },
    // Clean permitted train/inner_dev ValidationSplits (pre-November 2026)
    'ValidationSplit:gov:sp:1': { splitId: 'gov:sp:1', studyRef: 'gov:s:1', datasetFamily: 'monday.trend_alpha_clean.v1', role: 'inner_dev', frozen: true, rangeFrom: '2026-06-01T00:00:00Z', rangeTo: '2026-07-01T00:00:00Z', knownAt: '2026-07-02T00:00:00.000Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'ValidationSplit:gov:sp:2': { splitId: 'gov:sp:2', studyRef: 'gov:s:2', datasetFamily: 'monday.trend_alpha_clean.v1', role: 'inner_dev', frozen: true, rangeFrom: '2026-07-05T00:00:00Z', rangeTo: '2026-08-01T00:00:00Z', knownAt: '2026-08-02T00:00:00.000Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'ValidationSplit:gov:sp:3': { splitId: 'gov:sp:3', studyRef: 'gov:s:3', datasetFamily: 'monday.trend_alpha_clean.v1', role: 'train', frozen: true, rangeFrom: '2026-06-01T00:00:00Z', rangeTo: '2026-07-15T00:00:00Z', knownAt: '2026-07-16T00:00:00.000Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'ValidationSplit:gov:sp:4': { splitId: 'gov:sp:4', studyRef: 'gov:s:4', datasetFamily: 'monday.trend_alpha_clean.v1', role: 'inner_dev', frozen: true, rangeFrom: '2026-08-05T00:00:00Z', rangeTo: '2026-09-01T00:00:00Z', knownAt: '2026-09-02T00:00:00.000Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    // Unmarked inner-dev reports with permitted splits (allowed for search guidance)
    'EvaluationReport:gov:ev:1': {
      evaluatorRole: 'research-agent', reportId: 'gov:ev:1', studyRef: 'gov:s:1', splitRef: 'gov:sp:1', conclusion: 'meets_objectives', knownAt: '2026-07-03T00:00:00.000Z',
      metrics: { tradeCount: 20, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 20, netReturnBps: 12, realizedSlippageBps: 2 },
      costBreakdown: { venueFeeBps: 6, slippageBps: 2, totalCostBps: 8, coverage: 'complete' },
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'EvaluationReport:gov:ev:2': {
      evaluatorRole: 'research-agent', reportId: 'gov:ev:2', studyRef: 'gov:s:2', splitRef: 'gov:sp:2', conclusion: 'meets_objectives', knownAt: '2026-08-03T00:00:00.000Z',
      metrics: { tradeCount: 20, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 22, netReturnBps: 14, realizedSlippageBps: 2 },
      costBreakdown: { venueFeeBps: 6, slippageBps: 2, totalCostBps: 8, coverage: 'complete' },
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'EvaluationReport:gov:ev:3': {
      evaluatorRole: 'research-agent', reportId: 'gov:ev:3', studyRef: 'gov:s:3', splitRef: 'gov:sp:3', conclusion: 'does_not_meet', knownAt: '2026-07-17T00:00:00.000Z',
      metrics: { tradeCount: 20, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 4, netReturnBps: -4, realizedSlippageBps: 2 },
      costBreakdown: { venueFeeBps: 6, slippageBps: 2, totalCostBps: 8, coverage: 'complete' },
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    // SEALED_HOLDOUT and FOLD_VALIDATION reports MUST be strictly excluded from Bandit feedback!
    'EvaluationReport:gov:ev:sealed': {
      evaluatorRole: 'research-agent', reportId: 'gov:ev:sealed', studyRef: 'gov:s:4', splitRef: 'gov:sp:4', conclusion: 'meets_objectives', knownAt: '2026-09-03T00:00:00.000Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] }, markings: ['SEALED_HOLDOUT'],
    },
    'EvaluationReport:gov:ev:fold': {
      evaluatorRole: 'research-agent', reportId: 'gov:ev:fold', studyRef: 'gov:s:4', splitRef: 'gov:sp:4', conclusion: 'meets_objectives', knownAt: '2026-09-03T00:00:00.000Z',
      dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] }, markings: ['FOLD_VALIDATION'],
    },
  });

  // 1. With controlArmRatio=0.25 and actual=1/4=0.25, recommends bandit_guided; excludes both restricted reports
  const asOf = '2026-12-24T00:00:00.000Z';
  const opCtx = { objects: g.objects, principal: { role: 'operator' } };
  const recA = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf, controlArmRatio: 0.25, seed: 'week-2026-52', includeContainmentAudit: true }, opCtx);
  const recB = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf, controlArmRatio: 0.25, seed: 'week-2026-52', includeContainmentAudit: true }, opCtx);
  assert.deepEqual(recA, recB, 'Seeded deterministic Thompson sampling must be 100% reproducible');
  assert.equal(recA.excludedMarkedReportCount, 2);
  assert.equal(recA.recommendedAllocationMode, 'bandit_guided');
  const horizonStats = recA.axes.find((a) => a.axis === 'horizon');
  assert.equal(horizonStats.wins, 0, 'SEALED_HOLDOUT & FOLD_VALIDATION reports must never feed Bandit wins');
  const costStats = recA.axes.find((a) => a.axis === 'cost_decision_rule');
  assert.equal(costStats.wins, 2);

  // 2. When actual control ratio (0.25) falls below target (0.40), automatically enforces unguided_control on least-explored axis
  const recCtrl = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', controlArmRatio: 0.4 }, { objects: g.objects });
  assert.equal(recCtrl.recommendedAllocationMode, 'unguided_control');
  assert.equal(recCtrl.recommendedAxis, 'calibration', 'Least-explored axis with 0 studies selected deterministically');

  // Only a negative outcome remains. Other axes have identical prior scores.
  g.records.delete('EvaluationReport:gov:ev:1');
  g.records.delete('EvaluationReport:gov:ev:2');
  const tied = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf }, opCtx);
  assert.equal(tied.axes.find(a => a.axis === 'model_family').losses, 1);
  assert.equal(tied.reason, 'tied_scores');
  assert.equal(tied.recommendedAxis, null);
  assert.equal(tied.recommendedAllocationMode, null);
  assert.deepEqual(tied.ranking, []);
  const quota = { paradigm: 'trend_alpha', asOf, controlArmRatio: 0.4, seed: 'week-2026-52' };
  const control = await queries.RecommendNextResearchAxis(quota, opCtx);
  assert.equal(control.recommendedAllocationMode, 'unguided_control');
  assert.equal(control.recommendedAxis, recCtrl.recommendedAxis);
  g.records.delete('EvaluationReport:gov:ev:3');
  const empty = await queries.RecommendNextResearchAxis(quota, opCtx);
  assert.equal(empty.reason, 'no_scored_feedback');
  assert.equal(empty.recommendedAllocationMode, null);
});

test('3.9.0 OAG Capacity & Square-Root Market Impact Counterfactual (SimulateMandateCapacityImpact)', async () => {
  const g = mockGraph(
    {
      'RiskPolicy:gov:rp:cap': {
        policyId: 'gov:rp:cap',
        maxSlippageBps: 50,
      },
      'Market:src:mkt:eth': { marketId: 'src:mkt:eth', lastRegimeRef: 'src:reg:eth:1' },
      'MarketRegime:src:reg:eth:1': {
        regimeId: 'src:reg:eth:1', marketRef: 'src:mkt:eth',
        eventAt: '2026-12-24T01:00:00.000Z',
        spreadBps: 4,
        pricingSurface: { volume24hUsd: 10_000_000 },
      },
      'TradingMandate:gov:m:scale': {
        mandateId: 'gov:m:scale',
        environment: 'live_small',
        riskPolicyRef: 'gov:rp:cap',
        targetMarketRefs: ['src:mkt:eth'],
        allocatedCapital: { assetId: 'USDT', amount: '10000' },
      },
    },
  );
  g.objects.query = () => assert.fail('capacity uses the standing pointer');

  // 1. $100k on $10M 24h volume (1% participation) with 300bps daily vol -> impact = 30 bps + 2 bps half-spread = 32 bps <= 50 bps -> APPROVED
  const capacityInput = {
    mandate: { type: 'TradingMandate', id: 'gov:m:scale' },
    targetCapitalUsd: 100_000,
    dailyVolatilityBps: 300,
    asOf: '2026-12-24T01:01:00.000Z',
  };
  const ok = await queries.SimulateMandateCapacityImpact(capacityInput, { objects: g.objects });
  assert.equal(ok.scaleVerdict, 'approved_within_capacity');
  assert.equal(ok.withinRiskPolicy, true);
  assert.equal(ok.estimatedImpactBps, 30);
  assert.equal(ok.estimatedTotalSlippageBps, 32);
  const legacy = mockGraph(Object.fromEntries(g.records));
  delete legacy.records.get('Market:src:mkt:eth').lastRegimeRef;
  const query = legacy.objects.query;
  legacy.objects.query = q => {
    assert.deepEqual(q.where, { marketRef: 'src:mkt:eth' });
    return query(q);
  };
  assert.deepEqual(await queries.SimulateMandateCapacityImpact(capacityInput, legacy.context()), ok);

  // 2. $400k (4% participation) -> impact = 60 bps + 2 bps = 62 bps > 50 bps -> REJECTED by slippage limit
  const tooSlip = await queries.SimulateMandateCapacityImpact({
    mandate: { type: 'TradingMandate', id: 'gov:m:scale' },
    targetCapitalUsd: 400_000,
    dailyVolatilityBps: 300,
  }, { objects: g.objects });
  assert.equal(tooSlip.scaleVerdict, 'reject_exceeds_slippage_limit');
  assert.equal(tooSlip.withinRiskPolicy, false);

  // 3. $600k (6% participation > 5% cap) -> REJECTED by participation cap
  const tooBig = await queries.SimulateMandateCapacityImpact({
    mandate: { type: 'TradingMandate', id: 'gov:m:scale' },
    targetCapitalUsd: 600_000,
    dailyVolatilityBps: 300,
  }, { objects: g.objects });
  assert.equal(tooBig.scaleVerdict, 'reject_exceeds_participation_cap');
  assert.equal(tooBig.withinRiskPolicy, false);
});

test('3.10.0 CompileMandateToRustBundle consumes Market.contractSpec and enforces venue-level margin/settlement gates + RegisterPlaybookProgram primaryEvaluationRef & Mandate retiredAt', async () => {
  const g = mockGraph({
    'ExecutionVenue:src:market:bybit': {
      venueId: 'src:market:bybit',
      venueCode: 'bybit',
      exchangeModel: 'cex',
      status: 'active',
      capabilities: { supportsPostOnly: true, supportsBatchOrders: true },
    },
    'Underlying:src:underlying:USDT': { underlyingId: 'src:underlying:USDT', symbol: 'USDT', kind: 'crypto_asset' },
    'Underlying:src:underlying:USD': { underlyingId: 'src:underlying:USD', symbol: 'USD', kind: 'fiat' },
    'SettlementUnit:src:unit:USDT-BYBIT': {
      unitId: 'src:unit:USDT-BYBIT',
      underlyingRef: 'src:underlying:USDT',
      custodyVenueRef: 'src:market:bybit',
      custodyModel: 'cex_ledger',
    },
    'Instrument:src:instrument:perpetual:BTC-USD': {
      instrumentId: 'src:instrument:perpetual:BTC-USD',
      quoteUnderlyingRef: 'src:underlying:USD',
      productKind: 'perpetual',
      payoffShape: 'linear',
      status: 'trading',
      derivativeSpec: { underlyingAssetId: 'BTC', settlementAssetId: 'USD', payoff: 'linear', contractMultiplier: '1' },
    },
    'Instrument:src:instrument:perpetual:PEPE-USD': {
      instrumentId: 'src:instrument:perpetual:PEPE-USD',
      quoteUnderlyingRef: 'src:underlying:USD',
      productKind: 'perpetual',
      payoffShape: 'linear',
      status: 'trading',
      derivativeSpec: { underlyingAssetId: 'PEPE', settlementAssetId: 'USD', payoff: 'linear', contractMultiplier: '1' },
    },
    'Market:src:market:mkt:bybit:perp:BTCUSDT': {
      marketId: 'src:market:mkt:bybit:perp:BTCUSDT',
      venueRef: 'src:market:bybit',
      instrumentRef: 'src:instrument:perpetual:BTC-USD',
      quoteUnitRef: 'src:unit:USDT-BYBIT',
      venueSymbol: 'BTCUSDT',
      marketMechanism: 'order_book',
      status: 'trading',
      contractSpec: { contractMultiplier: '1', settlementAssetId: 'USDT', quoteCurrency: 'USDT', marginMode: 'linear', fundingIntervalSeconds: 28800 },
      precisionSpec: { tickSize: '0.1', lotSize: '0.001', minOrderQty: '0.001', minNotional: '5' },
    },
    'Market:src:market:mkt:bybit:perp:1000PEPEUSDT': {
      marketId: 'src:market:mkt:bybit:perp:1000PEPEUSDT',
      venueRef: 'src:market:bybit',
      instrumentRef: 'src:instrument:perpetual:PEPE-USD',
      quoteUnitRef: 'src:unit:USDT-BYBIT',
      venueSymbol: '1000PEPEUSDT',
      marketMechanism: 'order_book',
      status: 'trading',
      contractSpec: { contractMultiplier: '1000', settlementAssetId: 'USDT', quoteCurrency: 'USDT', marginMode: 'linear', fundingIntervalSeconds: 14400 },
      precisionSpec: { tickSize: '0.00001', lotSize: '100', minOrderQty: '100', minNotional: '5' },
    },
    'RiskPolicy:gov:risk:xs': {
      policyId: 'gov:risk:xs',
      allowLiveExecution: false,
      maxOrderNotionalUsd: 500,
      maxSlippageBps: 12,
      dailyKillSwitchPct: -3,
    },
    'PlaybookProgram:gov:prog:xs': {
      programId: 'gov:prog:xs',
      archetype: 'TargetExposure',
      paradigm: 'trend_alpha',
      upstreamHealth: 'healthy',
      executionRules: { legFailurePolicy: 'passive_flatten' },
      codeDigest: SHA_A,
    },
    'ExecutionReceipt:gov:rcpt:retire': {
      receiptId: 'gov:rcpt:retire',
      mandateRef: 'gov:m:xs-contract-spec',
      operationId: 'monday-executor:RetireMandate',
      status: 'retired',
      sequence: 2,
      observedAt: '2026-12-24T03:00:00.000Z',
      payloadDigest: SHA_A,
    },
    'TradingMandate:gov:m:xs-contract-spec': {
      mandateId: 'gov:m:xs-contract-spec',
      programRef: 'gov:prog:xs',
      portfolioRef: 'gov:port:xs',
      riskPolicyRef: 'gov:risk:xs',
      computeEndpointResourceId: 'gcp-tyo-control-plane',
      environment: 'shadow',
      state: 'RetirementRequested',
      desiredState: 'retired',
      observedState: 'retired',
      syncDriftStatus: 'in_sync',
      allocatedCapital: { assetId: 'USDT', amount: '1000' },
      targetMarketRefs: ['src:market:mkt:bybit:perp:BTCUSDT', 'src:market:mkt:bybit:perp:1000PEPEUSDT'],
      configDigest: SHA_A,
      observedDigest: SHA_A,
    },
    'EvaluationReport:gov:eval:pass-1': {
      evaluationId: 'gov:eval:pass-1',
      conclusion: 'meets_objectives',
    },
  });

  const compiled = await queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-contract-spec' } },
    { objects: g.objects },
  );
  assert.equal(compiled.compatible, true, JSON.stringify(compiled.compatibilityIssues));
  const pepeContract = compiled.runtimeContract.marketContracts.find((c) => c.symbol === '1000PEPEUSDT');
  assert.deepEqual(pepeContract, {
    marketId: 'src:market:mkt:bybit:perp:1000PEPEUSDT',
    venueId: 'src:market:bybit',
    symbol: '1000PEPEUSDT',
    contractMultiplier: 1000,
    settlementAsset: 'USDT',
    marginMode: 'linear',
    fundingIntervalSeconds: 14400,
  });

  // Inverse marginMode or BTC settlement on Market.contractSpec must fail closed even when Instrument is 1x USD linear
  g.records.get('Market:src:market:mkt:bybit:perp:1000PEPEUSDT').marginMode = undefined;
  g.records.get('Market:src:market:mkt:bybit:perp:1000PEPEUSDT').contractSpec = {
    contractMultiplier: '1000',
    settlementAssetId: 'BTC',
    marginMode: 'inverse',
  };
  const rejected = await queries.CompileMandateToRustBundle(
    { mandate: { type: 'TradingMandate', id: 'gov:m:xs-contract-spec' } },
    { objects: g.objects },
  );
  assert.equal(rejected.compatible, false);
  assert.ok(rejected.compatibilityIssues.some((i) => i.startsWith('unsupported_xs_market_margin_mode:')));
  assert.ok(rejected.compatibilityIssues.some((i) => i.startsWith('unsupported_xs_market_settlement_asset:')));

  // RegisterPlaybookProgram validates and links primaryEvaluationRef, and RecordMandateRetired stamps retiredAt
  assert.equal(
    await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:new', isBaselineAnchor: true, primaryEvaluationRef: 'gov:eval:missing' }, { objects: g.objects }),
    false,
  );
  assert.equal(
    await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:new', isBaselineAnchor: true, primaryEvaluationRef: 'gov:eval:pass-1' }, { objects: g.objects }),
    true,
  );
  await edits.RegisterPlaybookProgram({
    programId: 'gov:prog:new',
    title: 'New Lineage Program',
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    isBaselineAnchor: true,
    objective: 'Test lineage',
    codeDigest: SHA_A,
    legFailurePolicy: 'passive_flatten',
    primaryEvaluationRef: 'gov:eval:pass-1',
    addressedDirectiveRefs: [],
  }, g.context('operator'));
  assert.ok(g.createdLinks.some((e) => e.type === 'PlaybookProgramEvaluation' && e.from.id === 'gov:prog:new' && e.to.id === 'gov:eval:pass-1'));

  await edits.RecordMandateRetired({
    mandate: { type: 'TradingMandate', id: 'gov:m:xs-contract-spec' },
    receipt: { type: 'ExecutionReceipt', id: 'gov:rcpt:retire' },
  }, g.context('operator'));
  assert.equal(
    g.records.get('TradingMandate:gov:m:xs-contract-spec').properties.retiredAt,
    '2026-12-24T03:00:00.000Z',
  );
});

test('Fix #1: VerifyEvaluationCostIdentity guard, CanRecordProgramEvaluationAttestation anti-double-deduction, and strict Tier A/B restatement map', async () => {
  const { loadRestatementMap, validateRestatementMap, buildRestatedEvaluationRows, TIER_A_CODE, TIER_B_CODE } =
    await import('../../research-pipeline/v3-rsi/restate_funding_v35_reports.mjs');

  // 1. Direct VerifyEvaluationCostIdentity checks
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: {
        tradeCount: 22,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: 55.2257,
        realizedSlippageBps: 2.0,
        netReturnBps: 45.2257,
      },
      costBreakdown: {
        venueFeeBps: 8.0,
        slippageBps: 2.0,
        totalCostBps: 10.0,
        coverage: 'complete',
      },
    }),
    true,
  );

  // Double-deducted or v3.5-style post-slippage gross mislabelled as pre_all_costs MUST fail closed
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: {
        tradeCount: 119,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: 39.0245,
        realizedSlippageBps: 10.5839,
        netReturnBps: 17.5455,
      },
      costBreakdown: {
        venueFeeBps: 21.479,
        slippageBps: 10.5839,
        totalCostBps: 32.0629,
        coverage: 'complete',
      },
    }),
    false,
  );

  // Component sum mismatch (venueFee + slippage != totalCostBps) MUST fail closed
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: {
        tradeCount: 15,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: 48.1104,
        realizedSlippageBps: 2.0,
        netReturnBps: 38.1104,
      },
      costBreakdown: {
        venueFeeBps: 8.0,
        slippageBps: 4.0,
        totalCostBps: 10.0,
        coverage: 'complete',
      },
    }),
    false,
  );

  // realizedSlippageBps != costBreakdown.slippageBps MUST fail closed
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: {
        tradeCount: 15,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: 48.1104,
        realizedSlippageBps: 4.99,
        netReturnBps: 38.1104,
      },
      costBreakdown: {
        venueFeeBps: 8.0,
        slippageBps: 2.0,
        totalCostBps: 10.0,
        coverage: 'complete',
      },
    }),
    false,
  );

  // Backward compatibility: legacy v3.5 reports omitting grossAccountingBasis or using post_slippage_legacy remain accepted
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: { tradeCount: 119, grossReturnBps: 39.0245, netReturnBps: 17.5455 },
      costBreakdown: { venueFeeBps: 21.479, slippageBps: 4.0, totalCostBps: 25.479, coverage: 'complete' },
    }),
    true,
  );
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: { tradeCount: 119, grossAccountingBasis: 'post_slippage_legacy', grossReturnBps: 39.0245, netReturnBps: 17.5455 },
      costBreakdown: { venueFeeBps: 21.479, slippageBps: 4.0, totalCostBps: 25.479, coverage: 'complete' },
    }),
    true,
  );

  // 2. CanRecordProgramEvaluationAttestation enforces VerifyEvaluationCostIdentity under write lock
  const g = mockGraph({
    'Study:gov:study:cost-test': { studyId: 'gov:study:cost-test' },
    'PlaybookProgram:gov:prog:cost-test': {
      programId: 'gov:prog:cost-test',
      title: 'Cost Guard Test Program',
      archetype: 'SynchronizedMultiLeg',
      paradigm: 'cross_arb_carry',
    },
    'EvaluationReport:gov:eval:cost-valid': {
      reportId: 'gov:eval:cost-valid',
      studyRef: 'gov:study:cost-test',
      programRef: 'gov:prog:cost-test',
      conclusion: 'meets_objectives',
      metrics: {
        tradeCount: 120, tStat: 4,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: 48.0,
        realizedSlippageBps: 2.0,
        netReturnBps: 38.0,
      },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
    },
    'EvaluationReport:gov:eval:cost-double-deduct': {
      reportId: 'gov:eval:cost-double-deduct',
      studyRef: 'gov:study:cost-test',
      programRef: 'gov:prog:cost-test',
      conclusion: 'meets_objectives',
      metrics: {
        tradeCount: 120, tStat: 4,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: 48.0,
        realizedSlippageBps: 2.0,
        netReturnBps: 36.0, // corrupted: subtracted 2 bps slippage twice!
      },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
    },
    'EvaluationReport:gov:eval:cost-legacy-v35': {
      reportId: 'gov:eval:cost-legacy-v35',
      studyRef: 'gov:study:cost-test',
      programRef: 'gov:prog:cost-test',
      conclusion: 'meets_objectives',
      metrics: { tradeCount: 120, tStat: 4, grossReturnBps: 46.0, netReturnBps: 38.0 },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
    },
  });

  assert.equal(
    await guards.CanRecordProgramEvaluationAttestation({
      program: { type: 'PlaybookProgram', id: 'gov:prog:cost-test' },
      evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:cost-valid' },
      conclusion: 'meets_objectives',
      sealedEvaluationHash: SHA_A,
    }, { objects: g.objects }),
    true,
  );
  assert.equal(
    await guards.CanRecordProgramEvaluationAttestation({
      program: { type: 'PlaybookProgram', id: 'gov:prog:cost-test' },
      evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:cost-double-deduct' },
      conclusion: 'meets_objectives',
      sealedEvaluationHash: SHA_A,
    }, { objects: g.objects }),
    false,
  );
  assert.equal(
    await guards.CanRecordProgramEvaluationAttestation({
      program: { type: 'PlaybookProgram', id: 'gov:prog:cost-test' },
      evaluationReport: { type: 'EvaluationReport', id: 'gov:eval:cost-legacy-v35' },
      conclusion: 'meets_objectives',
      sealedEvaluationHash: SHA_A,
    }, { objects: g.objects }),
    true,
  );

  // 3. Audited Funding v3.5 Restatement Map enforces strict Tier A (R1/R2) vs Tier B (R3/R4) evidence separation
  const restatementMap = loadRestatementMap();
  const summary = validateRestatementMap(restatementMap);
  assert.deepEqual(summary, {
    ok: true,
    totalReports: 8,
    tierACount: 4,
    tierBCount: 4,
    tierBExactMakerCount: 1,
    tierBApproxCount: 3,
  });
  assert.equal(restatementMap.nonSealedPerTradeAuditLogFound, false);

  const rows = buildRestatedEvaluationRows(restatementMap);
  assert.equal(rows.length, 8);
  for (const row of rows) {
    assert.ok(row.reportId.endsWith(':restated-v36'));
    assert.notEqual(row.reportId, row.restatesReportId);
    assert.equal(row.metrics.grossAccountingBasis, 'pre_all_costs');
    assert.equal(
      await guards.VerifyEvaluationCostIdentity({ metrics: row.metrics, costBreakdown: row.costBreakdown }),
      true,
      `Restated row ${row.reportId} must pass VerifyEvaluationCostIdentity`,
    );
  }
  const r1r2Entries = restatementMap.reports.filter((r) => r.round === 'R1' || r.round === 'R2');
  const r3r4Entries = restatementMap.reports.filter((r) => r.round === 'R3' || r.round === 'R4');
  assert.ok(r1r2Entries.every((r) => r.evidenceTier === TIER_A_CODE && r.errorBoundBps <= 1.14e-13 && r.isApproximateSpreadBound === false));
  assert.ok(r3r4Entries.every((r) => r.evidenceTier === TIER_B_CODE && r.provenanceGap === 'per_trade_fill_log_unpersisted_and_inner_dev_overlaps_sealed_holdout'));
  const approxEntries = r3r4Entries.filter((r) => r.isApproximateSpreadBound);
  assert.deepEqual(
    approxEntries.map((r) => `${r.round}:${r.armName}`).sort(),
    [
      'R3:Arm0_Unguided_Taker_8h',
      'R3:H6_PyTorch_GatedMLP_Hybrid_1Maker1Taker_2h',
      'R4:Arm0_Unguided_Taker_8h',
    ],
  );
  assert.ok(approxEntries.every((r) => r.errorBoundBps === null && r.estimatedVia === '2x_entry_half_spread_from_stress2x_algebra'));
});

test('Fix #2: Cross-study datasetFamily split anti-leakage guard, unmarked sealed-leak block, baselineProgramRef enforcement, and quarantine', async () => {
  const {
    filterEligibleDirectives,
    assertNoContaminatedSplitWindow,
    assertNoContaminatedInputs,
    stripSealedLeakageFromLog,
  } = await import('../../research-pipeline/v3-rsi/quarantine.mjs');
  const {
    planNonSlidingFundingSplits,
    buildCleanEvaluationProjection,
    buildUnmarkedDirectivePayload,
    sanitizeCycleReceipt,
    V2_ACTIVE_ARMS,
  } = await import('../../research-pipeline/v3-rsi/funding-outerloop-runner.mjs');

  // 1. Reproduce exact R3/R4 inner_dev <-> R1 sealed_holdout cross-study overlap
  const g = mockGraph({
    ...Object.fromEntries([makeBoundaryEntry('monday.funding_lake.v1', [
      { windowId: 'src:split:funding-r1:sealed-holdout', role: 'sealed_holdout', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', purgeGapSeconds: 28800 },
    ], { restrictedRefIds: ['src:split:funding-r1:sealed-holdout', 'src:eval:r1-sealed-detail'] })]),
    'Study:gov:study:funding-r1': {
      studyId: 'gov:study:funding-r1',
      title: 'Funding R1',
      owner: 'research-agent',
      datasetFamily: 'monday.funding_lake.v1',
      state: 'Concluded',
    },
    'Study:gov:study:funding-r3': {
      studyId: 'gov:study:funding-r3',
      title: 'Funding R3',
      owner: 'research-agent',
      datasetFamily: 'monday.funding_lake.v1',
      state: 'AwaitingPlanApproval',
    },
    'Study:gov:study:funding-clean': {
      studyId: 'gov:study:funding-clean',
      title: 'Funding Clean Unsealed',
      owner: 'research-agent',
      datasetFamily: 'monday.funding_lake.v1',
      state: 'AwaitingPlanApproval',
    },
    'ValidationSplit:src:split:funding-r1:sealed-holdout': {
      splitId: 'src:split:funding-r1:sealed-holdout',
      studyRef: 'gov:study:funding-r1',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'sealed_holdout',
      frozen: true,
      rangeFrom: '2026-12-22T02:28:47.439Z',
      rangeTo: '2026-12-23T06:28:47.439Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
    'ValidationSplit:gov:split:r3-leaked-inner-dev': {
      splitId: 'gov:split:r3-leaked-inner-dev',
      studyRef: 'gov:study:funding-r3',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-20T21:43:56.103Z',
      rangeTo: '2026-12-22T07:43:56.103Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'EvaluationReport:src:eval:r1-sealed-detail': {
      reportId: 'src:eval:r1-sealed-detail',
      studyRef: 'gov:study:funding-r1',
      conclusion: 'does_not_meet',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
  });

  // InspectHoldoutWindow MUST catch R3 inner_dev overlapping R1 sealed_holdout across different studies!
  const r3Inspect = await queries.InspectHoldoutWindow({
    study: { type: 'Study', id: 'gov:study:funding-r3' },
    rangeFrom: '2026-12-20T21:43:56.103Z',
    rangeTo: '2026-12-22T07:43:56.103Z',
    datasetFamily: 'monday.funding_lake.v1',
    purgeGapSeconds: 28800,
  }, { objects: g.objects });
  assert.equal(r3Inspect.holdoutBlocked, true);
  assert.ok(r3Inspect.overlappingHoldouts.some((h) => h.splitId === 'src:split:funding-r1:sealed-holdout' && h.violationKind === 'temporal_overlap'));

  // Purge-gap violation (< 8h before R1 sealed_holdout) MUST ALSO be blocked!
  const purgeInspect = await queries.InspectHoldoutWindow({
    study: { type: 'Study', id: 'gov:study:funding-clean' },
    rangeFrom: '2026-12-20T00:00:00.000Z',
    rangeTo: '2026-12-21T22:00:00.000Z', // only ~4.5h before 2026-12-22T02:28:47Z
    datasetFamily: 'monday.funding_lake.v1',
    purgeGapSeconds: 28800,
  }, { objects: g.objects });
  assert.equal(purgeInspect.holdoutBlocked, true);
  assert.ok(purgeInspect.overlappingHoldouts.some((h) => h.violationKind === 'purge_gap_violation'));

  // CanRegisterValidationSplit rejects R3/R4 overlapping inner_dev & purge violations, accepts clean >=8h purged split
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:r4-attempt',
      studyRef: 'gov:study:funding-clean',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'inner_dev',
      rangeFrom: '2026-12-21T09:43:49.109Z',
      rangeTo: '2026-12-23T01:43:49.109Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    false,
  );
  // Missing datasetFamily fails closed globally against holdouts!
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:nofam-attempt',
      studyRef: 'gov:study:funding-clean',
      role: 'inner_dev',
      rangeFrom: '2026-12-22T03:00:00.000Z',
      rangeTo: '2026-12-22T12:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    false,
  );
  // Clean unsealed split ending >= 8h before R1 sealed_holdout and disjoint from R3/R4 contaminated windows passes!
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:clean-train',
      studyRef: 'gov:study:funding-clean',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'train',
      rangeFrom: '2026-12-17T17:09:39.050Z',
      rangeTo: '2026-12-19T16:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    true,
  );

  // StudyTransitionIsValid blocks AwaitingPlanApproval -> Executing when linked inner_dev overlaps R1 sealed_holdout!
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:funding-r3' }, toState: 'Executing' },
      { objects: g.objects, principal: { owner: 'org:monday', actorOwner: 'operator' } },
    ),
    false,
  );
  // Clean study without overlapping splits passes AwaitingPlanApproval -> Executing under four-eyes
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:funding-clean' }, toState: 'Executing' },
      { objects: g.objects, principal: { owner: 'org:monday', actorOwner: 'operator' } },
    ),
    true,
  );

  // 2. Unmarked CreateLearningDirective citing SEALED_HOLDOUT report or leaking holdout delta MUST fail closed
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:unmarked-cites-sealed',
      title: 'Unmarked directive citing sealed report',
      scope: 'cross_arb_carry',
      summary: 'See report src:eval:r1-sealed-detail for failure details.',
      falsifiedClaim: 'H5 works',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    false,
  );
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:unmarked-leaks-delta',
      title: 'Unmarked directive leaking holdout summary',
      scope: 'cross_arb_carry',
      summary: 'independentHoldoutSummary shows deltaVsControlBps=-12.4',
      falsifiedClaim: 'H5 works',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    false,
  );
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:clean-inner-dev',
      title: 'VIP0 taker fee constraint',
      scope: 'cross_arb_carry',
      summary: 'Taker round-trip fee exceeds short-horizon carry spread on inner_dev.',
      falsifiedClaim: '8h taker carry clears 22bps fee',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    true,
  );

  // 3. Challenger PlaybookProgram omitting baselineProgramRef when a baseline exists MUST fail closed
  await g.objects.create({ type: 'PlaybookProgram', id: 'gov:prog:anchor-carry' }, {
    programId: 'gov:prog:anchor-carry',
    title: 'Funding Carry Anchor',
    archetype: 'SynchronizedMultiLeg',
    paradigm: 'cross_arb_carry',
    strategyFamily: 'funding_carry_maker',
    isBaselineAnchor: true,
    studyRef: 'gov:study:funding-clean',
  });
  assert.equal(
    await guards.CanRegisterPlaybookProgram({
      programId: 'gov:prog:challenger-missing-base',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_maker',
      studyRef: 'gov:study:funding-clean',
    }, { objects: g.objects }),
    false,
  );
  assert.equal(
    await guards.CanRegisterPlaybookProgram({
      programId: 'gov:prog:challenger-with-base',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_maker',
      studyRef: 'gov:study:funding-clean',
      baselineProgramRef: 'gov:prog:anchor-carry',
    }, { objects: g.objects }),
    true,
  );
  assert.equal(
    await guards.CanRegisterPlaybookProgram({
      programId: 'gov:prog:explicit-second-anchor',
      paradigm: 'cross_arb_carry',
      isBaselineAnchor: true,
    }, { objects: g.objects }),
    false,
  );
  assert.equal(
    await guards.CanRegisterPlaybookProgram({
      programId: 'gov:prog:explicit-second-anchor-distinct-family',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'cross_venue_basis_v2',
      isBaselineAnchor: true,
    }, { objects: g.objects }),
    true,
  );

  // 4. ListEligibleResearchDirectives & quarantine.mjs exclude 100% of contaminated directives/logs/windows
  await g.objects.create({ type: 'LearningDirective', id: 'gov:dir:vip0-maker-discipline' }, {
    directiveId: 'gov:dir:vip0-maker-discipline',
    status: 'active', recordedAt: '2026-12-22T00:00:00Z',
    title: 'VIP0 maker discipline',
    scope: 'crypto_perps',
    summary: 'Prefer post-only maker or >=4h horizons to avoid fee dominance.',
    falsifiedClaim: '1m taker clears fees',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await g.objects.create({ type: 'LearningDirective', id: 'gov:dir:funding-outerloop-20261223t063011z' }, {
    directiveId: 'gov:dir:funding-outerloop-20261223t063011z',
    status: 'active', recordedAt: '2026-12-22T00:00:00Z',
    title: 'Historical R1 leaked directive',
    scope: 'cross_arb_carry',
    summary: '较无引导对照组差值=-4.5bps',
    falsifiedClaim: 'H5 beats control',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await g.objects.create({ type: 'LearningDirective', id: 'gov:dir:funding-outerloop-20261225t014602z' }, {
    directiveId: 'gov:dir:funding-outerloop-20261225t014602z',
    status: 'active', recordedAt: '2026-12-22T00:00:00Z',
    title: 'Historical R4 leaked directive',
    scope: 'cross_arb_carry',
    summary: '独立盲测差值=-2.1bps',
    falsifiedClaim: 'H2 beats control',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await g.objects.create({ type: 'LearningDirective', id: 'gov:dir:r3-derived' }, {
    directiveId: 'gov:dir:r3-derived',
    status: 'active', recordedAt: '2026-12-22T00:00:00Z',
    title: 'Derived from contaminated R3 study',
    scope: 'cross_arb_carry',
    summary: 'Based on gov:study:funding-carry-outerloop-20261224t014550z',
    falsifiedClaim: 'Clean',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const eligibleRes = await queries.ListEligibleResearchDirectives({ includeContainmentAudit: true }, { objects: g.objects, principal: { role: 'operator' } });
  assert.deepEqual(eligibleRes.eligibleDirectives.map((d) => d.directiveId), ['gov:dir:vip0-maker-discipline']);
  assert.equal(eligibleRes.quarantinedCount, 3);

  const qLocal = filterEligibleDirectives([
    g.records.get('LearningDirective:gov:dir:vip0-maker-discipline').properties,
    g.records.get('LearningDirective:gov:dir:funding-outerloop-20261223t063011z').properties,
    g.records.get('LearningDirective:gov:dir:funding-outerloop-20261225t014602z').properties,
    g.records.get('LearningDirective:gov:dir:r3-derived').properties,
  ]);
  assert.deepEqual(qLocal.eligible.map((d) => d.directiveId), ['gov:dir:vip0-maker-discipline']);
  assert.equal(qLocal.quarantined.length, 3);

  assert.throws(() => assertNoContaminatedSplitWindow({ rangeFrom: '2026-12-20T21:43:56.103Z', rangeTo: '2026-12-22T07:43:56.103Z' }));
  assert.throws(() => assertNoContaminatedSplitWindow({ rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-30T22:55:00.000Z' }));
  assert.throws(() => assertNoContaminatedInputs({ logPayloads: [{ independentHoldoutSummary: { deltaVsControlBps: 5.0 } }] }));
  assert.equal(stripSealedLeakageFromLog({ ok: true, independentHoldoutSummary: { secret: 1 } }).independentHoldoutSummary, undefined);

  // 5. Versioned funding-outerloop-runner helpers enforce non-sliding splits, accurate v2 arms, and clean pre_all_costs projections
  assert.equal(V2_ACTIVE_ARMS.includes('H3_PreSettle_PostOnly_Maker_4h'), false);
  assert.equal(V2_ACTIVE_ARMS.includes('H6_PyTorch_GatedMLP_Hybrid_1Maker1Taker_2h'), true);
  assert.throws(() => planNonSlidingFundingSplits({ innerDevTo: '2026-12-22T07:43:56.000Z' }));
  const cleanSplits = planNonSlidingFundingSplits({
    trainFrom: '2026-12-17T17:09:39.050Z',
    trainTo: '2026-12-19T12:00:00.000Z',
    innerDevFrom: '2026-12-19T20:00:00.000Z',
    innerDevTo: '2026-12-20T20:00:00.000Z',
  });
  assert.equal(cleanSplits.datasetFamily, 'monday.funding_lake.v1');
  const cleanEval = buildCleanEvaluationProjection({
    reportId: 'src:eval:clean-test',
    title: 'Clean pre_all_costs eval',
    studyRef: 'gov:study:funding-clean',
    splitRef: 'gov:split:clean-train',
    summary: {
      tradeCount: 25,
      grossAccountingBasis: 'pre_all_costs',
      grossReturnBps: 40.0,
      realizedSlippageBps: 11.5,
      meanFeeBps: 21.0,
      totalCostBps: 32.5,
      netReturnBps: 7.5,
      winRate: 0.6,
      sharpe: 1.2,
      maxDrawdownPct: 0.5,
    },
  });
  assert.equal(cleanEval.costBreakdown.slippageBps, 11.5);
  assert.equal(await guards.VerifyEvaluationCostIdentity({ metrics: cleanEval.metrics, costBreakdown: cleanEval.costBreakdown }), true);
  assert.throws(() => buildUnmarkedDirectivePayload({
    directiveId: 'gov:dir:bad-leak',
    selectedArm: 'H5',
    cycleDate: '20261225',
    innerDevDiagnosticSummary: 'independentHoldoutSummary deltaVsControlBps=-5',
  }));
  const sanitized = sanitizeCycleReceipt({ studyId: 's1', independentHoldoutSummary: { leaked: true } });
  assert.equal(sanitized.independentHoldoutSummary, undefined);
});

test('P0 Research Feedback Closed Loop: mandatory Study axes, research vs trading Decision separation, comparable baselineProgramRef, Rust FactorAst contract, pre-recall containment invariance, and outer-loop Bandit consumer', async () => {
  const {
    RUST_FACTOR_AST_CONTRACT,
    validateFactorAst,
    validateStrategyConfigJson,
  } = await import('../handlers/factor-ast-validator.mjs');
  const {
    buildNextStudyExecutionInputFromRecommendation,
    planNonSlidingFundingSplits,
    selectNextFundingStudyInput,
  } = await import('../../research-pipeline/v3-rsi/funding-outerloop-runner.mjs');

  // === 1. Mandatory valid hypothesisAxis, researchAllocationMode & paradigm on new Study (legacy null-metadata preserved!) ===
  assert.equal(await guards.CanCreateStudy({ studyId: 'gov:study:bad-1', paradigm: 'cross_arb_carry', researchAllocationMode: 'bandit_guided' }), false);
  assert.equal(await guards.CanCreateStudy({ studyId: 'gov:study:bad-2', paradigm: 'cross_arb_carry', hypothesisAxis: '', researchAllocationMode: 'bandit_guided' }), false);
  assert.equal(await guards.CanCreateStudy({ studyId: 'gov:study:bad-3', paradigm: 'cross_arb_carry', hypothesisAxis: 'invalid_axis', researchAllocationMode: 'bandit_guided' }), false);
  assert.equal(await guards.CanCreateStudy({ studyId: 'gov:study:bad-4', paradigm: 'cross_arb_carry', hypothesisAxis: 'cost_decision_rule' }), false);
  assert.equal(await guards.CanCreateStudy({ studyId: 'gov:study:bad-5', paradigm: 'cross_arb_carry', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bogus' }), false);
  assert.equal(await guards.CanCreateStudy({ studyId: 'src:study:bad-prefix', paradigm: 'cross_arb_carry', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bandit_guided' }), false);
  assert.equal(await guards.CanCreateStudy({ studyId: 'gov:study:good-1', paradigm: 'cross_arb_carry', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bandit_guided' }), true);

  const gLegacy = mockGraph({
    'Study:gov:study:legacy-null': {
      studyId: 'gov:study:legacy-null',
      title: 'Historical Legacy Study With Null Axes',
      owner: 'research-agent',
      paradigm: null,
      hypothesisAxis: null,
      researchAllocationMode: null,
      state: 'Concluded',
    },
  });
  const legacyRead = await gLegacy.objects.read({ type: 'Study', id: 'gov:study:legacy-null' });
  assert.equal(legacyRead.properties.hypothesisAxis, null, 'Legacy Study with null hypothesisAxis remains readable without fabricated backfill');
  const legacyRec = await queries.RecommendNextResearchAxis({}, { objects: gLegacy.objects });
  assert.equal(legacyRec.totalScheduledStudies, 0, 'Legacy null-axis Study must NOT be silently guessed or counted into Bandit');
  assert.throws(
    () => edits.CreateStudy({
      studyId: 'gov:study:direct-missing-axis',
      title: 'Direct Edit Missing Axis',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      researchAllocationMode: 'bandit_guided',
      problem: 'fail',
      targetMetric: 'meanNetBps',
      targetThreshold: 5,
    }, gLegacy.context('research-agent')),
    /requires a valid hypothesisAxis/i,
  );

  // === 2. Rust FactorAst (Terminal/Call) serde contract (`proerror77/monday@c2f5a2c53b` lib.rs) + separate strategyConfigJson ===
  assert.equal(RUST_FACTOR_AST_CONTRACT.commit, 'c2f5a2c53bd16e0cfa977c56c56f4a228fb086e2');
  assert.equal(RUST_FACTOR_AST_CONTRACT.maxDepth, 64);
  assert.equal(RUST_FACTOR_AST_CONTRACT.maxNodes, 10_000);

  // Positive: exact Rust serde fixtures (Terminal Field/Constant, binary Call, nested Delta/ZScore live snapshot, IfElse ternary, research-only Rank/Div)
  const rustSnapshotAst = {
    Call: {
      operator: 'ZScore',
      args: [
        {
          Call: {
            operator: 'Delta',
            args: [
              { Terminal: { Field: 'book_imbalance' } },
              { Terminal: { Constant: '5' } },
            ],
          },
        },
        { Terminal: { Constant: '20' } },
      ],
    },
  };
  const snapValid = validateFactorAst(JSON.stringify(rustSnapshotAst), { requireLiveCapability: true });
  assert.equal(snapValid.ok, true, JSON.stringify(snapValid));
  assert.deepEqual(snapValid.liveCapability, { eventDomain: 'Snapshot', historyRows: 25, evaluationSteps: 550 });

  const rustTernaryAst = {
    Call: {
      operator: 'IfElse',
      args: [
        { Call: { operator: 'GreaterThan', args: [{ Terminal: { Field: 'bar_return' } }, { Terminal: { Constant: '0.0' } }] } },
        { Terminal: { Field: 'close' } },
        { Call: { operator: 'Abs', args: [{ Terminal: { Field: 'open' } }] } },
      ],
    },
  };
  const barValid = validateFactorAst(rustTernaryAst, { requireLiveCapability: true });
  assert.equal(barValid.ok, true);
  assert.equal(barValid.liveCapability.eventDomain, 'Bar');

  const researchOnlyRankAst = {
    Call: {
      operator: 'Rank',
      args: [
        { Call: { operator: 'Div', args: [{ Terminal: { Field: 'oi_delta_5m' } }, { Terminal: { Field: 'cvd_slope_5m' } }] } },
      ],
    },
  };
  assert.equal(validateFactorAst(researchOnlyRankAst).ok, true, 'Research-mode FactorAst accepts all 14 Rust FactorOperator variants');
  assert.equal(validateFactorAst(researchOnlyRankAst, { requireLiveCapability: true }).code, 'unsupported_live_operator');

  // Negative FactorAst tests: invalid tag, symbol/lowercase op, wrong arity, non-finite constant, cycle, depth > 64, nodes > 10000, strategy config stuffed in factorAstJson
  assert.equal(validateFactorAst({ op: 'Add', args: [] }).code, 'invalid_ast_variant');
  assert.equal(validateFactorAst({ Call: { operator: '+', args: [{ Terminal: { Field: 'oi' } }, { Terminal: { Field: 'oi' } }] } }).code, 'unknown_operator');
  assert.equal(validateFactorAst({ Call: { operator: 'zscore', args: [{ Terminal: { Field: 'oi' } }, { Terminal: { Constant: '5' } }] } }).code, 'unknown_operator');
  assert.equal(validateFactorAst({ Call: { operator: 'Add', args: [{ Terminal: { Field: 'oi' } }] } }).code, 'arity_mismatch');
  assert.equal(validateFactorAst({ Terminal: { Constant: 'NaN' } }).code, 'invalid_constant_literal');
  assert.equal(validateFactorAst({ Terminal: { Constant: 'inf' } }).code, 'invalid_constant_literal');
  assert.equal(validateFactorAst({ Terminal: { Field: '' } }).code, 'invalid_field_identifier');
  assert.equal(validateFactorAst(JSON.stringify({ horizonHours: 2, predThreshold: 4.0, topK: 2 })).code, 'strategy_config_in_factor_ast');
  assert.equal(validateStrategyConfigJson(JSON.stringify(rustSnapshotAst)).code, 'factor_ast_in_strategy_config');
  assert.equal(validateStrategyConfigJson(JSON.stringify({ horizonHours: 2, topK: 3 })).ok, true);

  const cyclic = { Call: { operator: 'Abs', args: [] } };
  cyclic.Call.args.push(cyclic);
  assert.equal(validateFactorAst(cyclic).code, 'cycle_detected');

  let deepAst = { Terminal: { Field: 'oi' } };
  for (let i = 0; i < 64; i += 1) {
    deepAst = { Call: { operator: 'Abs', args: [deepAst] } };
  }
  assert.equal(validateFactorAst(deepAst).code, 'ast_too_deep');

  const mkFullTree = (d) => (d === 0
    ? { Terminal: { Field: 'oi' } }
    : { Call: { operator: 'Add', args: [mkFullTree(d - 1), mkFullTree(d - 1)] } });
  assert.equal(validateFactorAst(mkFullTree(14)).code, 'ast_too_large');

  // Mixed Snapshot + Bar fields & invalid rolling window & expensive nested ZScore rejected in live mode
  assert.equal(validateFactorAst({
    Call: { operator: 'Add', args: [{ Terminal: { Field: 'best_bid' } }, { Terminal: { Field: 'close' } }] },
  }, { requireLiveCapability: true }).code, 'mixed_event_domains');
  assert.equal(validateFactorAst({
    Call: { operator: 'ZScore', args: [{ Terminal: { Field: 'book_imbalance' } }, { Terminal: { Constant: '10001' } }] },
  }, { requireLiveCapability: true }).code, 'invalid_rolling_window');
  let expensiveAst = { Terminal: { Field: 'book_imbalance' } };
  for (let i = 0; i < 3; i += 1) {
    expensiveAst = { Call: { operator: 'ZScore', args: [expensiveAst, { Terminal: { Constant: '3000' } }] } };
  }
  assert.equal(validateFactorAst(expensiveAst, { requireLiveCapability: true }).code, 'evaluation_too_expensive');

  // ValidateFactorAstContract query function
  const contractRes = await queries.ValidateFactorAstContract({
    factorAstJson: JSON.stringify(rustSnapshotAst),
    strategyConfigJson: JSON.stringify({ horizonHours: 2, legMode: 'maker' }),
    requireLiveCapability: true,
  });
  assert.equal(contractRes.ok, true);

  // === 3. Comparable real baselineProgramRef binding & unconditional no-self-reference ===
  const gProg = mockGraph({
    'Study:gov:study:fund-1': { studyId: 'gov:study:fund-1', paradigm: 'cross_arb_carry', datasetFamily: 'monday.funding_lake.v1' },
    'Study:gov:study:sb-1': { studyId: 'gov:study:sb-1', paradigm: 'hft_microstructure', datasetFamily: 'monday.bybit_1m_183d.v1' },
    'PlaybookProgram:gov:prog:legacy-null-base': {
      programId: 'gov:prog:legacy-null-base',
      paradigm: 'cross_arb_carry',
      baselineProgramRef: null,
    },
    'PlaybookProgram:gov:prog:fund-anchor': {
      programId: 'gov:prog:fund-anchor',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_outerloop',
      isBaselineAnchor: true,
      studyRef: 'gov:study:fund-1',
      targetUnderlyingRefs: ['src:underlying:BTC', 'src:underlying:ETH'],
    },
    'PlaybookProgram:gov:prog:sb-anchor': {
      programId: 'gov:prog:sb-anchor',
      paradigm: 'hft_microstructure',
      strategyFamily: 'strategy_b_deep_wick',
      isBaselineAnchor: true,
      studyRef: 'gov:study:sb-1',
      targetUnderlyingRefs: ['src:underlying:SOL'],
    },
  });
  assert.equal((await gProg.objects.read({ type: 'PlaybookProgram', id: 'gov:prog:legacy-null-base' })).properties.baselineProgramRef, null);
  // Self-reference rejected unconditionally (challenger AND anchor)
  assert.equal(await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:self', paradigm: 'cross_arb_carry', baselineProgramRef: 'gov:prog:self' }, { objects: gProg.objects }), false);
  assert.equal(await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:self-a', paradigm: 'cross_arb_carry', isBaselineAnchor: true, baselineProgramRef: 'gov:prog:self-a' }, { objects: gProg.objects }), false);
  // Anchor with conflicting baselineProgramRef rejected
  assert.equal(await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:anchor-conflict', paradigm: 'cross_arb_carry', isBaselineAnchor: true, baselineProgramRef: 'gov:prog:fund-anchor' }, { objects: gProg.objects }), false);
  // Challenger omitting baselineProgramRef rejected unconditionally
  assert.equal(await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:chall-no-base', paradigm: 'cross_arb_carry' }, { objects: gProg.objects }), false);
  // Cross-paradigm baseline rejected
  assert.equal(await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:cross-p', paradigm: 'cross_arb_carry', baselineProgramRef: 'gov:prog:sb-anchor' }, { objects: gProg.objects }), false);
  // Cross-strategyFamily baseline rejected
  assert.equal(await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:cross-fam', paradigm: 'cross_arb_carry', strategyFamily: 'spot_perp_basis', baselineProgramRef: 'gov:prog:fund-anchor' }, { objects: gProg.objects }), false);
  // Disjoint universe baseline across different study rejected
  assert.equal(await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:disjoint-u', paradigm: 'cross_arb_carry', strategyFamily: 'funding_carry_outerloop', targetUnderlyingRefs: ['src:underlying:DOGE'], baselineProgramRef: 'gov:prog:fund-anchor' }, { objects: gProg.objects }), false);
  // Strategy config stuffed into factorAstJson rejected by CanRegisterPlaybookProgram
  assert.equal(await guards.CanRegisterPlaybookProgram({ programId: 'gov:prog:bad-ast', paradigm: 'cross_arb_carry', strategyFamily: 'funding_carry_outerloop', baselineProgramRef: 'gov:prog:fund-anchor', factorAstJson: JSON.stringify({ topK: 3 }) }, { objects: gProg.objects }), false);
  // Valid comparable challenger with Rust FactorAst + separate strategyConfigJson accepted!
  assert.equal(await guards.CanRegisterPlaybookProgram({
    programId: 'gov:prog:good-chall',
    paradigm: 'cross_arb_carry',
    strategyFamily: 'funding_carry_outerloop',
    studyRef: 'gov:study:fund-1',
    targetUnderlyingRefs: ['src:underlying:BTC'],
    baselineProgramRef: 'gov:prog:fund-anchor',
    factorAstJson: JSON.stringify(rustSnapshotAst),
    strategyConfigJson: JSON.stringify({ horizonHours: 2, legMode: 'maker' }),
  }, { objects: gProg.objects }), true);

  // === 4. Separate Research Decision Evaluation from Trading PnL + Unlinked Paper Rejection ===
  assert.equal((await queries.MatchTradingDecision({ policy: 'ResearchDecisionLoop', review: { id: 'sc-r', objects: [{ type: 'Study', id: 'gov:s:1' }] } })).matched, false);
  const resMatch = await queries.MatchResearchDecision({ policy: 'ResearchDecisionLoop', review: { id: 'sc-r', objects: [{ type: 'Study', id: 'gov:s:1' }] } });
  assert.equal(resMatch.matched, true);
  assert.equal(resMatch.extraProperties.decisionDomain, 'research_evaluation');
  assert.equal((await queries.MatchResearchDecision({ policy: 'ResearchDecisionLoop', review: { id: 'sc-m', objects: [{ type: 'Study', id: 'gov:s:1' }, { type: 'TradingMandate', id: 'gov:m:1' }] } })).matched, false);

  const gLoop = mockGraph({
    ...Object.fromEntries([makeBoundaryEntry('monday.funding_lake.v1', [
      { windowId: 'src:split:funding-r1:sealed-holdout', role: 'sealed_holdout', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', purgeGapSeconds: 28800 },
    ])]),
    'Study:gov:study:clean-r1': {
      studyId: 'gov:study:clean-r1',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: 'monday.funding_lake.v1',
      knownAt: '2026-12-20T20:00:00.000Z',
    },
    'ValidationSplit:gov:split:clean-r1:inner-dev': {
      splitId: 'gov:split:clean-r1:inner-dev',
      studyRef: 'gov:study:clean-r1',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-20T20:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:clean-r1:innerdev': {
      reportId: 'src:eval:clean-r1:innerdev', evaluatorRole: 'research-agent',
      studyRef: 'gov:study:clean-r1',
      splitRef: 'gov:split:clean-r1:inner-dev',
      conclusion: 'meets_objectives',
      knownAt: '2026-12-20T20:05:00.000Z',
      metrics: { tradeCount: 15, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 48.1104, netReturnBps: 38.1104, meanNetBps: 38.1104, realizedSlippageBps: 2.0, maxDrawdownPct: 0.3464 },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'DecisionLog:dec:research-r1': {
      id: 'dec:research-r1',
      name: 'Research Decision R1',
      decisionKind: 'ResearchDecisionLoop',
      decisionDomain: 'research_evaluation',
      studyRef: 'gov:study:clean-r1',
      state: 'pending_observation',
      approvedAt: '2026-12-20T20:05:00.000Z',
      verifyBy: '2026-12-28T00:00:00.000Z',
      judgment: { expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 } },
    },
    'DecisionObservation:src:obs:unlinked-paper': {
      id: 'src:obs:unlinked-paper',
      decisionId: 'dec:research-r1',
      observationDomain: 'trading_pnl',
      mandateRef: 'src:mandate:r31-shadow:book0-ctrl-sb-200bp-1x',
      observedAt: '2026-12-20T21:00:00.000Z',
      evidence: 'live_readonly',
      metrics: { meanNetBps: 15.0, maxDrawdownPct: 0.5 },
    },
    'DecisionObservation:src:obs:clean-r1': {
      id: 'src:obs:clean-r1',
      decisionId: 'dec:research-r1',
      observationDomain: 'research_evaluation',
      studyRef: 'gov:study:clean-r1',
      evaluationReportRef: 'src:eval:clean-r1:innerdev',
      splitRef: 'gov:split:clean-r1:inner-dev',
      observedAt: '2026-12-20T21:00:00.000Z',
      evidence: 'live_readonly',
      metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464 },
    },
    'LearningDirective:gov:dir:clean-maker': {
      directiveId: 'gov:dir:clean-maker',
      status: 'active',
      title: 'Clean Maker Rule',
      scope: 'cross_arb_carry',
      summary: 'Prefer post-only maker quoting on inner_dev.',
      falsifiedClaim: 'Taker beats maker on 2h carry',
      recordedAt: '2026-12-20T20:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
  });

  // Unlinked Paper observation MUST be rejected by BOTH EvaluateResearchDecisionOutcome AND DecisionOutcomeIsVerifiable!
  const paperEval = await queries.EvaluateResearchDecisionOutcome({
    decision: (await gLoop.objects.read({ type: 'DecisionLog', id: 'dec:research-r1' })).properties,
    observation: (await gLoop.objects.read({ type: 'DecisionObservation', id: 'src:obs:unlinked-paper' })).properties,
  }, { objects: gLoop.objects });
  assert.equal(paperEval.rejected, true);
  assert.equal(paperEval.code, 'unlinked_paper_or_trading_pnl_rejected');
  assert.equal(
    await guards.DecisionOutcomeIsVerifiable({
      decision: { type: 'DecisionLog', id: 'dec:research-r1' },
      observation: { type: 'DecisionObservation', id: 'src:obs:unlinked-paper' },
    }, { objects: gLoop.objects }),
    false,
  );

  // Before verification: pending research DecisionLog holds back unverified report from Bandit wins!
  const gLoopAsOf = new Date(Date.now() + 60_000).toISOString();
  const recBeforeVerify = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: gLoopAsOf }, { objects: gLoop.objects });
  assert.equal(recBeforeVerify.axes.find((a) => a.axis === 'cost_decision_rule').wins, 0);

  // Valid research observation passes guard & verifies cleanly
  assert.equal(
    await guards.DecisionOutcomeIsVerifiable({
      decision: { type: 'DecisionLog', id: 'dec:research-r1' },
      observation: { type: 'DecisionObservation', id: 'src:obs:clean-r1' },
    }, { objects: gLoop.objects }),
    true,
  );
  await edits.ConfirmTradingDecisionOutcome({
    decision: { type: 'DecisionLog', id: 'dec:research-r1' },
    revision: 1,
    observation: { type: 'DecisionObservation', id: 'src:obs:clean-r1' },
    assessment: 'supported',
    lesson: 'Maker H5 beat 5bp hurdle on unsealed inner_dev.',
    appliesWhen: 'cross_arb_carry unsealed inner_dev',
  }, gLoop.context('independent-evaluator'));

  const inspection = await queries.InspectResearchDecision({ decisionId: 'dec:research-r1' }, gLoop);
  assert.equal(inspection.recordedState, 'verified');
  assert.equal(inspection.currentVerified, true, inspection.reason);
  assert.equal(inspection.assessment, 'supported');
  assert.equal(inspection.feedbackEligible, true, inspection.reason);
  assert.deepEqual(await queries.InspectEvaluationReport({ reportId: 'src:eval:clean-r1:innerdev' }, gLoop), {
    status: 'available', kind: 'inner_dev', declaredRole: 'research-agent', feedbackEligible: true, reason: 'eligible',
  });

  // Exercise the same evidence via both public inspectors, both retrieval paths and scoring.
  const decisionId = 'dec:research-r1';
  const reportId = 'src:eval:clean-r1:innerdev';
  const queryParams = { asOf: gLoopAsOf, paradigm: 'cross_arb_carry' };
  const assertExcluded = async graph => {
    const report = await queries.InspectEvaluationReport({ reportId }, graph);
    assert.equal(report.feedbackEligible, false);
    const fb = await queries.ListEligibleResearchFeedback(queryParams, graph);
    assert.deepEqual(fb.recalledEvaluationReportIds, []);
    assert.deepEqual(fb.recalledDecisionLogIds, []);
    const rec = await queries.RecommendNextResearchAxis(queryParams, graph);
    const axis = rec.axes.find(row => row.axis === 'cost_decision_rule');
    assert.deepEqual([axis.wins, axis.losses], [0, 0]);
    assert.deepEqual(rec.recalledFeedbackIds, []);
    const network = await queries.QueryResearchKnowledgeNetwork(queryParams, graph);
    assert.ok(!JSON.stringify(network).includes(reportId));
    assert.ok(!JSON.stringify(network).includes(decisionId));
  };
  const standalone = Object.fromEntries(gLoop.records);
  delete standalone['DecisionLog:' + decisionId];
  assert.ok(JSON.stringify(await queries.QueryResearchKnowledgeNetwork(queryParams, mockGraph(standalone))).includes(reportId));
  for (const [report, split] of [
    [{ sealedEvaluationHash: SHA_A }, {}],
    [{ evaluatorRole: 'unknown' }, {}],
    [{ evaluatorRole: undefined }, {}],
    [{ dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: [] } }, {}],
    [{}, { frozen: false }],
  ]) {
    const g = mockGraph(standalone);
    Object.assign(g.records.get('EvaluationReport:' + reportId), report);
    Object.assign(g.records.get('ValidationSplit:gov:split:clean-r1:inner-dev'), split);
    await assertExcluded(g);
  }
  const disputed = mockGraph(Object.fromEntries(gLoop.records));
  const stored = disputed.records.get('DecisionLog:' + decisionId).properties;
  stored.outcome.assessment = 'refuted';
  const review = await queries.InspectResearchDecision({ decisionId }, disputed);
  assert.equal(review.recordedAssessment, 'refuted');
  assert.equal(review.assessment, 'supported');
  assert.equal(review.feedbackEligible, false);
  assert.equal(review.reason, 'assessment_conflict');
  await assertExcluded(disputed);
  assert.equal(stored.outcome.assessment, 'refuted');
  stored.outcome.reviewedAt = '2099-01-01T00:00:00.000Z';
  const beforeReview = await queries.ListEligibleResearchFeedback(queryParams, disputed);
  assert.deepEqual(beforeReview.recalledEvaluationReportIds, [reportId]);
  assert.deepEqual(beforeReview.recalledDecisionLogIds, []);
  assert.equal((await queries.InspectResearchDecision({ decisionId }, disputed)).recordedAssessment, undefined);

  // An omitted cutoff means now. Neither future outcome may score or suppress the clean report.
  const research = disputed.context('research-agent');
  const parity = async params => {
    const { asOf: feedbackAt, ...feedback } = await queries.ListEligibleResearchFeedback(params, research);
    const { asOf: recommendationAt, ...recommendation } = await queries.RecommendNextResearchAxis(params, research);
    return { feedback, recommendation };
  };
  const current = { paradigm: 'cross_arb_carry' };
  const explicit = await parity({ ...current, asOf: new Date().toISOString() });
  assert.deepEqual(explicit.feedback.recalledEvaluationReportIds, [reportId]);
  assert.deepEqual(explicit.feedback.recalledDecisionLogIds, []);
  assert.deepEqual(explicit.recommendation.recalledFeedbackIds, []);
  for (const assessment of ['supported', 'refuted']) {
    stored.outcome.assessment = assessment;
    assert.deepEqual(await parity(current), explicit);
  }

  // === 5. Pre-Recall & Pre-Statistics Containment Gate + Mandatory Negative Invariance Proof ===
  const recBaseline = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: gLoopAsOf }, { objects: gLoop.objects });
  const fbBaseline = await queries.ListEligibleResearchFeedback({ paradigm: 'cross_arb_carry' }, { objects: gLoop.objects });
  const dirBaseline = await queries.ListEligibleResearchDirectives({ asOf: gLoopAsOf }, { objects: gLoop.objects });
  assert.equal(recBaseline.axes.find((a) => a.axis === 'cost_decision_rule').wins, 1);

  const snapshotClean = {
    recommendedAxis: recBaseline.recommendedAxis,
    recommendedAllocationMode: recBaseline.recommendedAllocationMode,
    ranking: recBaseline.ranking,
    rationale: recBaseline.rationale,
    actualControlRatio: recBaseline.actualControlRatio,
    totalScheduledStudies: recBaseline.totalScheduledStudies,
    recalledFeedbackIds: recBaseline.recalledFeedbackIds,
    recalledDirectiveIds: recBaseline.recalledDirectiveIds,
    axes: recBaseline.axes,
    fbStudies: fbBaseline.recalledStudyIds,
    fbEvals: fbBaseline.recalledEvaluationReportIds,
    fbDecisions: fbBaseline.recalledDecisionLogIds,
    fbDirectives: fbBaseline.recalledDirectiveIds,
    dirIds: dirBaseline.eligibleDirectives.map((d) => d.directiveId),
  };

  // Inject ALL restricted input classes into gLoop!
  await gLoop.objects.create({ type: 'Study', id: 'gov:study:funding-carry-outerloop-20261224t014550z' }, {
    studyId: 'gov:study:funding-carry-outerloop-20261224t014550z',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'horizon',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: 'monday.funding_lake.v1',
  });
  await gLoop.objects.create({ type: 'Study', id: 'gov:study:holdout-only' }, {
    studyId: 'gov:study:holdout-only',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'calibration',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: 'monday.funding_lake.v1',
  });
  await gLoop.objects.create({ type: 'ValidationSplit', id: 'src:split:funding-outerloop-20261224t014550z:inner-dev' }, {
    splitId: 'src:split:funding-outerloop-20261224t014550z:inner-dev',
    studyRef: 'gov:study:funding-carry-outerloop-20261224t014550z',
    datasetFamily: 'monday.funding_lake.v1',
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-12-20T21:43:56.103Z',
    rangeTo: '2026-12-22T07:43:56.103Z',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gLoop.objects.create({ type: 'ValidationSplit', id: 'src:split:neg-val' }, {
    splitId: 'src:split:neg-val', studyRef: 'gov:study:holdout-only', datasetFamily: 'monday.funding_lake.v1', role: 'validation', frozen: true, rangeFrom: '2026-12-27T12:00:00Z', rangeTo: '2026-12-28T12:00:00Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gLoop.objects.create({ type: 'ValidationSplit', id: 'src:split:neg-holdout' }, {
    splitId: 'src:split:neg-holdout', studyRef: 'gov:study:holdout-only', datasetFamily: 'monday.funding_lake.v1', role: 'holdout', frozen: true, rangeFrom: '2026-12-26T00:00:00Z', rangeTo: '2026-12-27T00:00:00Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gLoop.objects.create({ type: 'ValidationSplit', id: 'src:split:neg-sealed' }, {
    splitId: 'src:split:neg-sealed', studyRef: 'gov:study:holdout-only', datasetFamily: 'monday.funding_lake.v1', role: 'sealed_holdout', frozen: true, rangeFrom: '2026-12-22T04:44:48.708Z', rangeTo: '2026-12-23T10:44:48.708Z', markings: ['SEALED_HOLDOUT'], dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
  });
  for (const [id, props] of [
    ['src:eval:neg-unknown', { evaluatorRole: 'research-agent', reportId: 'src:eval:neg-unknown', studyRef: 'gov:study:clean-r1', conclusion: 'meets_objectives', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } }],
    ['src:eval:neg-unregistered', { evaluatorRole: 'research-agent', reportId: 'src:eval:neg-unregistered', studyRef: 'gov:study:clean-r1', splitRef: 'src:split:ghost', conclusion: 'meets_objectives', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } }],
    ['src:eval:neg-r3-contam', { evaluatorRole: 'research-agent', reportId: 'src:eval:neg-r3-contam', studyRef: 'gov:study:funding-carry-outerloop-20261224t014550z', splitRef: 'src:split:funding-outerloop-20261224t014550z:inner-dev', conclusion: 'meets_objectives', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } }],
    ['src:eval:neg-ind-val', { evaluatorRole: 'research-agent', reportId: 'src:eval:neg-ind-val', studyRef: 'gov:study:holdout-only', splitRef: 'src:split:neg-val', conclusion: 'meets_objectives', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } }],
    ['src:eval:neg-holdout', { evaluatorRole: 'research-agent', reportId: 'src:eval:neg-holdout', studyRef: 'gov:study:holdout-only', splitRef: 'src:split:neg-holdout', conclusion: 'meets_objectives', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } }],
    ['src:eval:neg-sealed', { evaluatorRole: 'research-agent', reportId: 'src:eval:neg-sealed', studyRef: 'gov:study:holdout-only', splitRef: 'src:split:neg-sealed', conclusion: 'meets_objectives', markings: ['SEALED_HOLDOUT'], dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] } }],
  ]) {
    await gLoop.objects.create({ type: 'EvaluationReport', id }, props);
  }
  await gLoop.objects.create({ type: 'LearningDirective', id: 'gov:dir:funding-outerloop-20261223t063011z' }, {
    directiveId: 'gov:dir:funding-outerloop-20261223t063011z', status: 'active', title: 'R1 leaked directive', scope: 'cross_arb_carry', summary: '较无引导对照组差值=-4.5bps', falsifiedClaim: 'H5', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gLoop.objects.create({ type: 'LearningDirective', id: 'gov:dir:cites-holdout-split' }, {
    directiveId: 'gov:dir:cites-holdout-split', status: 'active', title: 'Derived from holdout split', scope: 'cross_arb_carry', summary: 'Derived from src:split:neg-holdout', falsifiedClaim: 'Holdout beat control', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gLoop.objects.create({ type: 'DecisionLog', id: 'dec:trading-paper-verified' }, {
    id: 'dec:trading-paper-verified', decisionKind: 'MandatePromotionDecisionLoop', decisionDomain: 'trading_pnl', studyRef: 'gov:study:clean-r1', mandateRef: 'src:mandate:r31-shadow:book0', state: 'verified', outcome: { assessment: 'refuted' },
  });

  const recAfterInject = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: gLoopAsOf }, { objects: gLoop.objects });
  const fbAfterInject = await queries.ListEligibleResearchFeedback({ paradigm: 'cross_arb_carry' }, { objects: gLoop.objects });
  const dirAfterInject = await queries.ListEligibleResearchDirectives({ asOf: gLoopAsOf }, { objects: gLoop.objects });

  const snapshotAfterInject = {
    recommendedAxis: recAfterInject.recommendedAxis,
    recommendedAllocationMode: recAfterInject.recommendedAllocationMode,
    ranking: recAfterInject.ranking,
    rationale: recAfterInject.rationale,
    actualControlRatio: recAfterInject.actualControlRatio,
    totalScheduledStudies: recAfterInject.totalScheduledStudies,
    recalledFeedbackIds: recAfterInject.recalledFeedbackIds,
    recalledDirectiveIds: recAfterInject.recalledDirectiveIds,
    axes: recAfterInject.axes,
    fbStudies: fbAfterInject.recalledStudyIds,
    fbEvals: fbAfterInject.recalledEvaluationReportIds,
    fbDecisions: fbAfterInject.recalledDecisionLogIds,
    fbDirectives: fbAfterInject.recalledDirectiveIds,
    dirIds: dirAfterInject.eligibleDirectives.map((d) => d.directiveId),
  };
  assert.deepEqual(snapshotAfterInject, snapshotClean, 'Injecting ALL restricted input classes MUST cause bit-for-bit ZERO change in Bandit & recall outputs');

  // === 6. Outer-Loop Research Agent ACTUALLY calls & consumes RecommendNextResearchAxis ===
  const calledFns = [];
  const mockFoundryClient = {
    async call(fnName, args) {
      calledFns.push(fnName);
      return queries[fnName](args, { objects: gLoop.objects });
    },
  };
  const { recommendation, nextInput } = await selectNextFundingStudyInput({
    foundryClient: mockFoundryClient,
    paradigm: 'cross_arb_carry',
    asOf: gLoopAsOf,
    studyId: 'gov:study:next-from-bandit',
    cycleStamp: '20261225T120000Z',
    splits: planNonSlidingFundingSplits(),
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: 'gov:prog:fund-anchor',
  });
  assert.ok(calledFns.includes('RecommendNextResearchAxis'));
  assert.ok(calledFns.includes('ListEligibleResearchDirectives'));
  assert.equal(nextInput.studyPayload.hypothesisAxis, recommendation.recommendedAxis);
  assert.equal(nextInput.studyPayload.researchAllocationMode, recommendation.recommendedAllocationMode);
  assert.equal(nextInput.unguidedComparison.guided.usesRecommendNextResearchAxis, true);
  assert.equal(nextInput.unguidedComparison.unguided.usesRecommendNextResearchAxis, false);
  assert.deepEqual(nextInput.eligibleDirectiveIds, ['gov:dir:clean-maker']);
  const pureInput = buildNextStudyExecutionInputFromRecommendation({
    recommendation,
    eligibleDirectives: dirAfterInject.eligibleDirectives,
    studyId: 'gov:study:next-pure',
    cycleStamp: '20261225T120000Z',
    splits: planNonSlidingFundingSplits(),
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: 'gov:prog:fund-anchor',
  });
  assert.equal(pureInput.studyPayload.hypothesisAxis, recommendation.recommendedAxis);
});

test('MondayV3 P0 Fix Round 1: All 2 P0 + 4 P1 + 3 P2 blind review negative regression tests', async () => {
  const { validateFactorAst } = await import('../handlers/factor-ast-validator.mjs');
  const { assertNonProductionUrl } = await import('../../research-pipeline/v3-rsi/restate_funding_v35_reports.mjs');
  const { stripSealedLeakageFromLog } = await import('../../research-pipeline/v3-rsi/quarantine.mjs');

  // === P0-1: VerifyEvaluationCostIdentity fail-closed + Bandit cost gate ===
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40 },
    }),
    false,
    'P0-1: omitted costBreakdown must fail closed for pre_all_costs',
  );
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40 },
      costBreakdown: { coverage: 'partial', venueFeeBps: Number.NaN, slippageBps: Number.POSITIVE_INFINITY, totalCostBps: 10 },
    }),
    false,
    'P0-1: coverage=partial with NaN/Infinity must fail closed',
  );
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40, realizedSlippageBps: 20 },
      costBreakdown: { coverage: 'complete', venueFeeBps: -10, slippageBps: 20, totalCostBps: 10 },
    }),
    false,
    'P0-1: negative venueFeeBps must fail closed',
  );
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40, realizedSlippageBps: -5 },
      costBreakdown: { coverage: 'complete', venueFeeBps: 15, slippageBps: -5, totalCostBps: 10 },
    }),
    false,
    'P0-1: negative slippageBps/realizedSlippageBps must fail closed',
  );
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40, realizedSlippageBps: 2 },
      costBreakdown: { coverage: 'complete', venueFeeBps: 8, slippageBps: 2, networkFeeBps: -1, totalCostBps: 9 },
    }),
    false,
    'P0-1: negative networkFeeBps must fail closed',
  );
  assert.equal(
    await guards.VerifyEvaluationCostIdentity({
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 42, realizedSlippageBps: 2 },
      costBreakdown: { coverage: 'complete', venueFeeBps: 8, slippageBps: 2, financingBps: -2, totalCostBps: 8 },
    }),
    true,
    'P0-1: signed finite financingBps (carry rebate) remains allowed when non-negative cost fields are >= 0',
  );

  // Bandit cost gate: post_slippage_legacy & partial costBreakdown reports must NOT move RecommendNextResearchAxis
  const gP01 = mockGraph(Object.fromEntries([makeBoundaryEntry('monday.funding_lake.v1', [
    { windowId: 'src:split:funding-r1:sealed-holdout', role: 'sealed_holdout', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', purgeGapSeconds: 28800 },
  ])]));
  await gP01.objects.create({ type: 'Study', id: 'gov:study:p01-clean' }, {
    studyId: 'gov:study:p01-clean',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'cost_decision_rule',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: 'monday.funding_lake.v1',
    periodFrom: '2026-12-17T00:00:00Z',
    periodTo: '2026-12-21T00:00:00Z',
    state: 'active',
  });
  await gP01.objects.create({ type: 'ValidationSplit', id: 'src:split:p01-dev' }, {
    splitId: 'src:split:p01-dev',
    studyRef: 'gov:study:p01-clean',
    datasetFamily: 'monday.funding_lake.v1',
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-12-19T12:00:00Z',
    rangeTo: '2026-12-21T00:00:00Z',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const p01Before = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: '2026-12-25T12:00:00Z' }, { objects: gP01.objects });
  await gP01.objects.create({ type: 'EvaluationReport', id: 'src:eval:p01-legacy' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:p01-legacy',
    studyRef: 'gov:study:p01-clean',
    splitRef: 'src:split:p01-dev',
    conclusion: 'meets_objectives',
    metrics: { grossAccountingBasis: 'post_slippage_legacy', grossReturnBps: 30, netReturnBps: 22, realizedSlippageBps: 4 },
    costBreakdown: { coverage: 'complete', venueFeeBps: 8, slippageBps: 4, totalCostBps: 12 },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gP01.objects.create({ type: 'EvaluationReport', id: 'src:eval:p01-partial' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:p01-partial',
    studyRef: 'gov:study:p01-clean',
    splitRef: 'src:split:p01-dev',
    conclusion: 'meets_objectives',
    metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 30, netReturnBps: 20, realizedSlippageBps: 2 },
    costBreakdown: { coverage: 'partial', venueFeeBps: 8, slippageBps: 2, totalCostBps: 10 },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const p01After = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: '2026-12-25T12:00:00Z' }, { objects: gP01.objects });
  assert.deepEqual(p01After.axes, p01Before.axes, 'P0-1: post_slippage_legacy and partial reports must leave Bandit axes bit-for-bit unchanged');
  assert.deepEqual(p01After.recalledFeedbackIds, p01Before.recalledFeedbackIds);

  // === P0-2: Pre-recall & pre-stats containment (zero fail-open loopholes) ===
  const gP02 = mockGraph(Object.fromEntries([
    makeBoundaryEntry('monday.funding_lake.v1', [
      { windowId: 'src:split:funding-r1:sealed-holdout', role: 'sealed_holdout', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', purgeGapSeconds: 28800 },
    ]),
    makeBoundaryEntry('monday.bybit_1m_183d.v1', [
      { windowId: 'src:split:r31-val-30d-oct', role: 'validation', rangeFrom: '2026-09-30T00:00:00.000Z', rangeTo: '2026-10-31T00:00:00.000Z', purgeGapSeconds: 28800 },
      { windowId: 'src:split:r31-sealed-holdout-dec08-15', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T04:00:00.000Z', purgeGapSeconds: 28800 },
    ]),
  ]));
  await gP02.objects.create({ type: 'Study', id: 'gov:study:p02-clean' }, {
    studyId: 'gov:study:p02-clean',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: 'monday.funding_lake.v1',
    periodFrom: '2026-12-17T00:00:00Z',
    periodTo: '2026-12-21T00:00:00Z',
    state: 'active',
  });
  await gP02.objects.create({ type: 'ValidationSplit', id: 'src:split:p02-clean-dev' }, {
    splitId: 'src:split:p02-clean-dev',
    studyRef: 'gov:study:p02-clean',
    datasetFamily: 'monday.funding_lake.v1',
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-12-19T12:00:00Z',
    rangeTo: '2026-12-21T00:00:00Z',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  // (a) FOLD_VALIDATION overlap against r31-val-30d-oct MUST be blocked in CanRegisterValidationSplit & InspectHoldoutWindow
  await gP02.objects.create({ type: 'Study', id: 'gov:study:p02-oct' }, {
    studyId: 'gov:study:p02-oct',
    paradigm: 'hft_microstructure',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: 'monday.bybit_1m_183d.v1',
    state: 'active',
  });
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:p02-clean-jun',
      studyRef: 'gov:study:p02-oct',
      datasetFamily: 'monday.bybit_1m_183d.v1',
      role: 'inner_dev',
      rangeFrom: '2026-06-01T00:00:00Z',
      rangeTo: '2026-06-15T00:00:00Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: gP02.objects }),
    true,
    'P0-2 control: non-overlapping inner_dev split on same Study must pass',
  );
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:p02-oct-overlap',
      studyRef: 'gov:study:p02-oct',
      datasetFamily: 'monday.bybit_1m_183d.v1',
      role: 'inner_dev',
      rangeFrom: '2026-10-05T00:00:00Z',
      rangeTo: '2026-10-20T00:00:00Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: gP02.objects }),
    false,
    'P0-2: inner_dev overlapping historical FOLD_VALIDATION r31-val-30d-oct must be rejected',
  );
  const octInspect = await queries.InspectHoldoutWindow({
    study: { id: 'gov:study:p02-oct' },
    datasetFamily: 'monday.bybit_1m_183d.v1',
    rangeFrom: '2026-10-05T00:00:00Z',
    rangeTo: '2026-10-20T00:00:00Z',
  }, { objects: gP02.objects });
  assert.equal(octInspect.holdoutBlocked, true, 'P0-2: InspectHoldoutWindow must block r31-val-30d-oct FOLD_VALIDATION overlap');

  // (b) InspectHoldoutWindow omitting datasetFamily on 2026-12-21..22 MUST fail closed (holdoutBlocked: true)
  const omittedFamilyInspect = await queries.InspectHoldoutWindow({
    study: { id: 'gov:study:p02-no-family' },
    rangeFrom: '2026-12-21T00:00:00Z',
    rangeTo: '2026-12-22T00:00:00Z',
  }, { objects: gP02.objects });
  assert.equal(omittedFamilyInspect.holdoutBlocked, true, 'P0-2: InspectHoldoutWindow omitting datasetFamily must fail closed on R3/R4 contaminated window');

  // (c) Missing-datasetFamily split & 4 unsplit unknown-source Studies MUST leave RecommendNextResearchAxis bit-for-bit unchanged
  const p02Before = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: '2026-12-25T12:00:00Z', controlArmRatio: 0.25 }, { objects: gP02.objects });
  await gP02.objects.create({ type: 'ValidationSplit', id: 'src:split:p02-no-family' }, {
    splitId: 'src:split:p02-no-family',
    studyRef: 'gov:study:p02-unsplit-1',
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-05-01T00:00:00Z',
    rangeTo: '2026-05-10T00:00:00Z',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gP02.objects.create({ type: 'EvaluationReport', id: 'src:eval:p02-no-family' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:p02-no-family',
    studyRef: 'gov:study:p02-unsplit-1',
    splitRef: 'src:split:p02-no-family',
    conclusion: 'meets_objectives',
    metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 80, netReturnBps: 70, realizedSlippageBps: 2 },
    costBreakdown: { coverage: 'complete', venueFeeBps: 8, slippageBps: 2, totalCostBps: 10 },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  for (let i = 1; i <= 4; i += 1) {
    await gP02.objects.create({ type: 'Study', id: `gov:study:p02-unsplit-${i}` }, {
      studyId: `gov:study:p02-unsplit-${i}`,
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'horizon',
      researchAllocationMode: 'bandit_guided',
      state: 'active',
    });
  }
  const p02After = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: '2026-12-25T12:00:00Z', controlArmRatio: 0.25 }, { objects: gP02.objects });
  assert.equal(p02After.totalScheduledStudies, p02Before.totalScheduledStudies, 'P0-2: unsplit unknown-source Studies must NOT shift totalScheduledStudies');
  assert.equal(p02After.actualControlRatio, p02Before.actualControlRatio, 'P0-2: unsplit unknown-source Studies must NOT shift actualControlRatio');
  assert.equal(p02After.recommendedAllocationMode, p02Before.recommendedAllocationMode, 'P0-2: unsplit unknown-source Studies must NOT flip recommendedAllocationMode');
  assert.equal(p02After.recommendedAxis, p02Before.recommendedAxis, 'P0-2: unsplit unknown-source Studies must NOT flip recommendedAxis');
  assert.deepEqual(p02After.axes, p02Before.axes);
  assert.deepEqual(p02After.recalledFeedbackIds, p02Before.recalledFeedbackIds);

  // === P1-1: Block challenger masquerading as isBaselineAnchor: true ===
  const gP11 = mockGraph({});
  for (const sid of ['gov:study:p11', 'gov:study:p11-round2', 'gov:study:p11-other']) {
    await gP11.objects.create({ type: 'Study', id: sid }, {
      studyId: sid,
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: 'monday.funding_lake.v1',
      state: 'active',
    });
  }
  await gP11.objects.create({ type: 'PlaybookProgram', id: 'gov:prog:real-anchor' }, {
    programId: 'gov:prog:real-anchor',
    paradigm: 'cross_arb_carry',
    strategyFamily: 'funding_carry_maker',
    studyRef: 'gov:study:p11',
    isBaselineAnchor: true,
  });
  assert.equal(
    await guards.CanRegisterPlaybookProgram({
      programId: 'gov:prog:challenger-disguised-as-anchor',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_maker',
      studyRef: 'gov:study:p11',
      isBaselineAnchor: true,
    }, { objects: gP11.objects }),
    false,
    'P1-1: challenger masquerading as isBaselineAnchor: true when comparable anchor exists must fail closed',
  );
  assert.equal(
    await guards.CanRegisterPlaybookProgram({
      programId: 'gov:prog:challenger-disguised-same-family-new-study',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_maker',
      studyRef: 'gov:study:p11-round2',
      isBaselineAnchor: true,
    }, { objects: gP11.objects }),
    false,
    'P1-1: duplicate anchor in same (paradigm, strategyFamily) across studies must fail closed',
  );
  assert.equal(
    await guards.CanRegisterPlaybookProgram({
      programId: 'gov:prog:real-anchor-other-family',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'spot_perp_basis_v2',
      studyRef: 'gov:study:p11-other',
      isBaselineAnchor: true,
    }, { objects: gP11.objects }),
    true,
    'P1-1: genuinely distinct strategyFamily anchor remains allowed',
  );

  // === P1-2: ProgramAddressesActiveDirectives quarantine parity + CanCreateLearningDirective hardening ===
  const gP12 = mockGraph({});
  await gP12.objects.create({ type: 'LearningDirective', id: 'gov:dir:clean' }, {
    directiveId: 'gov:dir:clean',
    status: 'active',
    title: 'Clean directive',
    scope: 'cross_arb_carry',
    summary: 'Prefer post-only maker on inner_dev.',
    falsifiedClaim: 'Taker beats maker.',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gP12.objects.create({ type: 'LearningDirective', id: 'gov:dir:funding-outerloop-20261223t063011z' }, {
    directiveId: 'gov:dir:funding-outerloop-20261223t063011z',
    status: 'active',
    title: 'Historical active unmarked leaked directive',
    scope: 'cross_arb_carry',
    summary: 'Unmarked historical leaked directive',
    falsifiedClaim: 'H5',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  assert.equal(
    await guards.ProgramAddressesActiveDirectives({ addressedDirectiveRefs: ['gov:dir:clean'] }, { objects: gP12.objects }),
    true,
    'P1-2: ProgramAddressesActiveDirectives must exclude quarantined historical active leaked directives to avoid deadlock',
  );
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:unmarked-r3-ref',
      title: 'Unmarked summary citing R3 study',
      scope: 'cross_arb_carry',
      summary: 'Observed improvement on gov:study:funding-carry-outerloop-20261224t014550z',
      falsifiedClaim: 'Arm0',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    }, { objects: gP12.objects }),
    false,
    'P1-2: CanCreateLearningDirective must block unmarked summary citing contaminated R3 study',
  );
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:unmarked-ind-val',
      title: 'Unmarked summary citing independent_val',
      scope: 'cross_arb_carry',
      summary: 'Strong result on independent_val and FOLD_VALIDATION split',
      falsifiedClaim: 'Baseline',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    }, { objects: gP12.objects }),
    false,
    'P1-2: CanCreateLearningDirective must block unmarked summary citing independent_val / FOLD_VALIDATION',
  );

  // === P1-3: Exact Rust f64::from_str / usize::from_str parity in factor-ast-validator.mjs ===
  for (const badLit of ['0x10', '0b101', '0o77', ' 1.5 ', '1.5\n', '1_000', 'NaN', 'inf', '']) {
    const res = validateFactorAst({ Terminal: { Constant: badLit } });
    assert.equal(res.ok, false, `P1-3: non-Rust float literal ${JSON.stringify(badLit)} must fail`);
    assert.equal(res.code, 'invalid_constant_literal');
  }
  for (const goodLit of ['0', '-0.0', '1.5', '+1.5', '.5', '5.', '1e-5', '-2.5E+10']) {
    const res = validateFactorAst({ Terminal: { Constant: goodLit } });
    assert.equal(res.ok, true, `P1-3: valid Rust float literal ${JSON.stringify(goodLit)} must pass`);
  }
  const goodRolling = validateFactorAst({
    Call: {
      operator: 'Delta',
      args: [{ Terminal: { Field: 'mid_price' } }, { Terminal: { Constant: '+5' } }],
    },
  }, { requireLiveCapability: true });
  assert.equal(goodRolling.ok, true, 'P1-3: Rust usize::from_str accepts "+5" rolling window');
  const badRolling = validateFactorAst({
    Call: {
      operator: 'Delta',
      args: [{ Terminal: { Field: 'mid_price' } }, { Terminal: { Constant: ' 5 ' } }],
    },
  }, { requireLiveCapability: true });
  assert.equal(badRolling.ok, false, 'P1-3: whitespace rolling window must fail');

  // === P1-4: assertNonProductionUrl strict loopback-only enforcement ===
  assert.throws(() => assertNonProductionUrl('https://example.com:4780'), /non-loopback/i);
  assert.throws(() => assertNonProductionUrl('http://10.0.0.1:4780'), /non-loopback/i);
  assert.throws(() => assertNonProductionUrl('http://monday-control-plane-gcp:4780'), /production/i);
  assert.throws(() => assertNonProductionUrl(''), /missing/i);
  assert.equal(assertNonProductionUrl('http://127.0.0.1:3390'), 'http://127.0.0.1:3390');
  assert.equal(assertNonProductionUrl('http://localhost:3390/path'), 'http://localhost:3390');
  assert.equal(assertNonProductionUrl('http://[::1]:3390'), 'http://[::1]:3390');

  // === P2-1: Trading branch rejects omitted-domain research-linked observations ===
  const gP21 = mockGraph({});
  await gP21.objects.create({ type: 'DecisionLog', id: 'dec:p21-trading' }, {
    id: 'dec:p21-trading',
    decisionKind: 'MandatePromotionDecisionLoop',
    decisionDomain: 'trading_pnl',
    mandateRef: 'src:mandate:p21',
    state: 'pending',
    expectedOutcome: { targetMetric: 'meanNetBps', targetMin: 1, maxDrawdownPct: 5 },
  });
  await gP21.objects.create({ type: 'DecisionObservation', id: 'obs:p21-research-omitted-domain' }, {
    id: 'obs:p21-research-omitted-domain',
    decisionId: 'dec:p21-trading',
    studyRef: 'gov:study:p01-clean',
    evaluationReportRef: 'src:eval:p21',
    splitRef: 'src:split:p01-dev',
    metrics: { meanNetBps: 10, maxDrawdownPct: 1 },
  });
  const tradingVerdict = await queries.EvaluateTradingDecisionOutcome({
    decision: (await gP21.objects.read({ type: 'DecisionLog', id: 'dec:p21-trading' })).properties,
    observation: (await gP21.objects.read({ type: 'DecisionObservation', id: 'obs:p21-research-omitted-domain' })).properties,
  }, { objects: gP21.objects });
  assert.equal(tradingVerdict.rejected, true, 'P2-1: EvaluateTradingDecisionOutcome must reject omitted-domain research-linked observation');
  assert.match(tradingVerdict.reason, /Domain mismatch.*research-linked/i);
  assert.equal(
    await guards.DecisionOutcomeIsVerifiable({
      decision: { type: 'DecisionLog', id: 'dec:p21-trading' },
      observation: { type: 'DecisionObservation', id: 'obs:p21-research-omitted-domain' },
    }, { objects: gP21.objects }),
    false,
    'P2-1: DecisionOutcomeIsVerifiable must reject omitted-domain research-linked observation on trading decision',
  );

  // === P2-2: stripSealedLeakageFromLog recursive nested + array + cycle guard ===
  const cyclic = {
    studyId: 'gov:study:clean',
    independentHoldoutSummary: { top: 1 },
    nested: {
      deltaVsControlBps: -3.2,
      items: [{ ok: true, sealedHoldoutDetail: { x: 1 }, holdoutWinnerMetrics: { y: 2 } }],
    },
  };
  cyclic.self = cyclic;
  const stripped = stripSealedLeakageFromLog(cyclic);
  assert.equal('independentHoldoutSummary' in stripped, false);
  assert.equal('deltaVsControlBps' in stripped.nested, false);
  assert.equal('sealedHoldoutDetail' in stripped.nested.items[0], false);
  assert.equal('holdoutWinnerMetrics' in stripped.nested.items[0], false);
  assert.equal(stripped.nested.items[0].ok, true);
  assert.equal(stripped.self, stripped);
  assert.equal('deltaVsControlBps' in cyclic.nested, true, 'P2-2: original object must not be mutated');

  // === P2-3: ConfirmTradingDecisionOutcome rejects assessment=supported when EvaluationReport conclusion !== meets_objectives ===
  const gP23 = mockGraph({});
  await gP23.objects.create({ type: 'Study', id: 'gov:study:p23' }, {
    studyId: 'gov:study:p23',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'model_family',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: 'monday.funding_lake.v1',
    state: 'active',
  });
  await gP23.objects.create({ type: 'ValidationSplit', id: 'src:split:p23-dev' }, {
    splitId: 'src:split:p23-dev',
    studyRef: 'gov:study:p23',
    datasetFamily: 'monday.funding_lake.v1',
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-12-19T12:00:00Z',
    rangeTo: '2026-12-21T00:00:00Z',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gP23.objects.create({ type: 'EvaluationReport', id: 'src:eval:p23-failed' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:p23-failed',
    studyRef: 'gov:study:p23',
    splitRef: 'src:split:p23-dev',
    conclusion: 'does_not_meet',
    metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 12, netReturnBps: 2, meanNetBps: 2, realizedSlippageBps: 2, maxDrawdownPct: 1 },
    costBreakdown: { coverage: 'complete', venueFeeBps: 8, slippageBps: 2, totalCostBps: 10 },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gP23.objects.create({ type: 'DecisionLog', id: 'dec:p23-res' }, {
    id: 'dec:p23-res',
    decisionKind: 'ResearchDecisionLoop',
    decisionDomain: 'research_evaluation',
    studyRef: 'gov:study:p23',
    state: 'pending',
    expectedOutcome: { targetMetric: 'meanNetBps', targetMin: 1, maxDrawdownPct: 5 },
  });
  await gP23.objects.create({ type: 'DecisionObservation', id: 'obs:p23-res' }, {
    id: 'obs:p23-res',
    decisionId: 'dec:p23-res',
    observationDomain: 'research_evaluation',
    studyRef: 'gov:study:p23',
    evaluationReportRef: 'src:eval:p23-failed',
    splitRef: 'src:split:p23-dev',
    metrics: { meanNetBps: 2, maxDrawdownPct: 1 },
  });
  await assert.rejects(
    edits.ConfirmTradingDecisionOutcome({
      decision: { type: 'DecisionLog', id: 'dec:p23-res' },
      revision: 1,
      observation: { type: 'DecisionObservation', id: 'obs:p23-res' },
      assessment: 'supported',
      lesson: 'Should fail because EvaluationReport conclusion is does_not_meet',
    }, gP23.context('independent-evaluator')),
    /meets_objectives/i,
    'P2-3: ConfirmTradingDecisionOutcome must reject assessment=supported when EvaluationReport conclusion !== meets_objectives',
  );
});

test('MondayV3 P0 Fix Round 2 (Mike P1-1 & P1-3): Strict uniform lineage binding, anti-observation-metric-spoofing, and honest pre-fixed unguided comparison', async () => {
  const {
    PRE_FIXED_UNGUIDED_FUNDING_CONFIG,
    buildPreFixedUnguidedFundingStudyInput,
    planNonSlidingFundingSplits,
    selectNextFundingStudyInput,
  } = await import('../../research-pipeline/v3-rsi/funding-outerloop-runner.mjs');

  const g = mockGraph({
    ...Object.fromEntries([makeBoundaryEntry('monday.funding_lake.v1', [
      { windowId: 'src:split:funding-r1:sealed-holdout', role: 'sealed_holdout', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', purgeGapSeconds: 28800 },
    ])]),
    'Study:gov:study:m1': {
      studyId: 'gov:study:m1',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: 'monday.funding_lake.v1',
      state: 'active',
    },
    'Study:gov:study:m1-other': {
      studyId: 'gov:study:m1-other',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'model_family',
      researchAllocationMode: 'unguided_control',
      datasetFamily: 'monday.funding_lake.v1',
      state: 'active',
    },
    'Study:gov:study:m1-no-family': {
      studyId: 'gov:study:m1-no-family',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'horizon',
      researchAllocationMode: 'bandit_guided',
      state: 'active',
    },
    'ValidationSplit:gov:split:m1-clean': {
      splitId: 'gov:split:m1-clean',
      studyRef: 'gov:study:m1',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'ValidationSplit:gov:split:m1-missing-study': {
      splitId: 'gov:split:m1-missing-study',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'ValidationSplit:gov:split:m1-wrong-study': {
      splitId: 'gov:split:m1-wrong-study',
      studyRef: 'gov:study:m1-other',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'ValidationSplit:gov:split:m1-missing-family': {
      splitId: 'gov:split:m1-missing-family',
      studyRef: 'gov:study:m1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'ValidationSplit:gov:split:m1-wrong-family': {
      splitId: 'gov:split:m1-wrong-family',
      studyRef: 'gov:study:m1',
      datasetFamily: 'monday.bybit_1m_183d.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-06-01T00:00:00.000Z',
      rangeTo: '2026-06-15T00:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'ValidationSplit:gov:split:m1-study-no-family': {
      splitId: 'gov:split:m1-study-no-family',
      studyRef: 'gov:study:m1-no-family',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:m1-clean': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:m1-clean',
      studyRef: 'gov:study:m1',
      splitRef: 'gov:split:m1-clean',
      conclusion: 'meets_objectives',
      metrics: { tradeCount: 15, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 48.1104, netReturnBps: 38.1104, meanNetBps: 38.1104, realizedSlippageBps: 2.0, maxDrawdownPct: 0.3464 },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'DecisionLog:dec:m1-clean': {
      id: 'dec:m1-clean',
      decisionKind: 'ResearchDecisionLoop',
      decisionDomain: 'research_evaluation',
      studyRef: 'gov:study:m1',
      state: 'verified',
      observationRef: 'obs:m1-clean',
      evaluationReportRef: 'src:eval:m1-clean',
      splitRef: 'gov:split:m1-clean',
      outcome: { assessment: 'supported' },
    },
    'DecisionObservation:obs:m1-clean': {
      id: 'obs:m1-clean',
      decisionId: 'dec:m1-clean',
      observationDomain: 'research_evaluation',
      studyRef: 'gov:study:m1',
      evaluationReportRef: 'src:eval:m1-clean',
      splitRef: 'gov:split:m1-clean',
      metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464, tradeCount: 15 },
    },
  });

  // Positive control: CanRegisterValidationSplit accepts matching studyRef + datasetFamily
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:m1-reg-ok',
      studyRef: 'gov:study:m1',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'train',
      rangeFrom: '2026-12-17T17:09:39.050Z',
      rangeTo: '2026-12-19T12:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    true,
  );
  // Negative write-time checks on CanRegisterValidationSplit: missing studyRef, missing datasetFamily, contradictory datasetFamily
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:m1-reg-no-study',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'train',
      rangeFrom: '2026-12-17T17:09:39.050Z',
      rangeTo: '2026-12-19T12:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    false,
    'Mike P1-1: CanRegisterValidationSplit must reject missing studyRef',
  );
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:m1-reg-no-family',
      studyRef: 'gov:study:m1',
      role: 'train',
      rangeFrom: '2026-12-17T17:09:39.050Z',
      rangeTo: '2026-12-19T12:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    false,
    'Mike P1-1: CanRegisterValidationSplit must reject missing datasetFamily',
  );
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:m1-reg-wrong-family',
      studyRef: 'gov:study:m1',
      datasetFamily: 'monday.bybit_1m_183d.v1',
      role: 'train',
      rangeFrom: '2026-06-01T00:00:00.000Z',
      rangeTo: '2026-06-15T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: g.objects }),
    false,
    'Mike P1-1: CanRegisterValidationSplit must reject contradictory datasetFamily vs Study',
  );

  // Capture clean Bandit baseline BEFORE injecting all Mike P1-1 lineage & spoofing attacks
  const cleanBefore = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: '2026-12-25T12:00:00Z' }, { objects: g.objects });
  const cleanFbBefore = await queries.ListEligibleResearchFeedback({ paradigm: 'cross_arb_carry' }, { objects: g.objects });

  // Attack 1: EvaluationReport missing splitRef trying to borrow clean DecisionObservation.splitRef
  await g.objects.create({ type: 'EvaluationReport', id: 'src:eval:m1-no-split' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:m1-no-split',
    studyRef: 'gov:study:m1',
    conclusion: 'meets_objectives',
    metrics: { tradeCount: 15, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 48.1104, netReturnBps: 38.1104, meanNetBps: 38.1104, realizedSlippageBps: 2.0, maxDrawdownPct: 0.3464 },
    costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await g.objects.create({ type: 'DecisionLog', id: 'dec:m1-borrow' }, {
    id: 'dec:m1-borrow',
    decisionKind: 'ResearchDecisionLoop',
    decisionDomain: 'research_evaluation',
    studyRef: 'gov:study:m1',
    state: 'pending_observation',
    judgment: { expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 } },
  });
  await g.objects.create({ type: 'DecisionObservation', id: 'obs:m1-borrow' }, {
    id: 'obs:m1-borrow',
    decisionId: 'dec:m1-borrow',
    observationDomain: 'research_evaluation',
    studyRef: 'gov:study:m1',
    evaluationReportRef: 'src:eval:m1-no-split',
    splitRef: 'gov:split:m1-clean',
    metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464, tradeCount: 15 },
  });
  assert.equal(
    await guards.DecisionOutcomeIsVerifiable({ decision: { type: 'DecisionLog', id: 'dec:m1-borrow' }, observation: { type: 'DecisionObservation', id: 'obs:m1-borrow' } }, { objects: g.objects }),
    false,
    'Mike P1-1: splitless EvaluationReport must NOT borrow clean observation.splitRef in guard',
  );
  const borrowEval = await queries.EvaluateResearchDecisionOutcome({
    decision: (await g.objects.read({ type: 'DecisionLog', id: 'dec:m1-borrow' })).properties,
    observation: (await g.objects.read({ type: 'DecisionObservation', id: 'obs:m1-borrow' })).properties,
  }, { objects: g.objects });
  assert.equal(borrowEval.verified, false);
  assert.equal(borrowEval.code, 'evaluation_split_missing_or_mismatch');
  await assert.rejects(
    edits.ConfirmTradingDecisionOutcome({
      decision: { type: 'DecisionLog', id: 'dec:m1-borrow' },
      revision: 1,
      observation: { type: 'DecisionObservation', id: 'obs:m1-borrow' },
      assessment: 'supported',
      lesson: 'Must fail',
    }, g.context('independent-evaluator')),
    /splitRef/i,
  );

  // Attack 2, 3, 4, 5: ValidationSplit missing studyRef, wrong studyRef, missing datasetFamily, wrong datasetFamily, Study missing datasetFamily
  const lineageCases = [
    ['missing-split-study', 'gov:study:m1', 'gov:split:m1-missing-study'],
    ['wrong-split-study', 'gov:study:m1', 'gov:split:m1-wrong-study'],
    ['missing-split-family', 'gov:study:m1', 'gov:split:m1-missing-family'],
    ['wrong-split-family', 'gov:study:m1', 'gov:split:m1-wrong-family'],
    ['missing-study-family', 'gov:study:m1-no-family', 'gov:split:m1-study-no-family'],
  ];
  for (const [label, studyRef, splitRef] of lineageCases) {
    const evalId = `src:eval:m1-${label}`;
    const decId = `dec:m1-${label}`;
    const obsId = `obs:m1-${label}`;
    await g.objects.create({ type: 'EvaluationReport', id: evalId }, {
      evaluatorRole: 'research-agent', reportId: evalId,
      studyRef,
      splitRef,
      conclusion: 'meets_objectives',
      metrics: { tradeCount: 15, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 48.1104, netReturnBps: 38.1104, meanNetBps: 38.1104, realizedSlippageBps: 2.0, maxDrawdownPct: 0.3464 },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    });
    await g.objects.create({ type: 'DecisionLog', id: decId }, {
      id: decId,
      decisionKind: 'ResearchDecisionLoop',
      decisionDomain: 'research_evaluation',
      studyRef,
      state: 'pending_observation',
      judgment: { expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 } },
    });
    await g.objects.create({ type: 'DecisionObservation', id: obsId }, {
      id: obsId,
      decisionId: decId,
      observationDomain: 'research_evaluation',
      studyRef,
      evaluationReportRef: evalId,
      splitRef,
      metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464, tradeCount: 15 },
    });
    assert.equal(
      await guards.DecisionOutcomeIsVerifiable({ decision: { type: 'DecisionLog', id: decId }, observation: { type: 'DecisionObservation', id: obsId } }, { objects: g.objects }),
      false,
      `Mike P1-1 (${label}): DecisionOutcomeIsVerifiable must fail closed`,
    );
    const evRes = await queries.EvaluateResearchDecisionOutcome({
      decision: (await g.objects.read({ type: 'DecisionLog', id: decId })).properties,
      observation: (await g.objects.read({ type: 'DecisionObservation', id: obsId })).properties,
    }, { objects: g.objects });
    assert.equal(evRes.verified, false, `Mike P1-1 (${label}): EvaluateResearchDecisionOutcome must reject`);
    assert.equal(evRes.rejected, true);
    await assert.rejects(
      edits.ConfirmTradingDecisionOutcome({
        decision: { type: 'DecisionLog', id: decId },
        revision: 1,
        observation: { type: 'DecisionObservation', id: obsId },
        assessment: 'supported',
        lesson: 'Must fail',
      }, g.context('independent-evaluator')),
      /Fail-closed/i,
      `Mike P1-1 (${label}): ConfirmTradingDecisionOutcome must throw fail-closed`,
    );
  }

  // Attack 6: Observation metric spoofing (-12 bps does_not_meet report spoofed as +45 bps supported by observation!)
  await g.objects.create({ type: 'EvaluationReport', id: 'src:eval:m1-losing' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:m1-losing',
    studyRef: 'gov:study:m1',
    splitRef: 'gov:split:m1-clean',
    conclusion: 'does_not_meet',
    metrics: { tradeCount: 20, grossAccountingBasis: 'pre_all_costs', grossReturnBps: -2.0, netReturnBps: -12.0, meanNetBps: -12.0, realizedSlippageBps: 2.0, maxDrawdownPct: 8.5 },
    costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await g.objects.create({ type: 'DecisionLog', id: 'dec:m1-spoof' }, {
    id: 'dec:m1-spoof',
    decisionKind: 'ResearchDecisionLoop',
    decisionDomain: 'research_evaluation',
    studyRef: 'gov:study:m1',
    state: 'pending_observation',
    judgment: { expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 } },
  });
  await g.objects.create({ type: 'DecisionObservation', id: 'obs:m1-spoof' }, {
    id: 'obs:m1-spoof',
    decisionId: 'dec:m1-spoof',
    observationDomain: 'research_evaluation',
    studyRef: 'gov:study:m1',
    evaluationReportRef: 'src:eval:m1-losing',
    splitRef: 'gov:split:m1-clean',
    metrics: { meanNetBps: 45.0, maxDrawdownPct: 0.2, tradeCount: 20 },
  });
  assert.equal(
    await guards.DecisionOutcomeIsVerifiable({ decision: { type: 'DecisionLog', id: 'dec:m1-spoof' }, observation: { type: 'DecisionObservation', id: 'obs:m1-spoof' } }, { objects: g.objects }),
    false,
    'Mike P1-1: spoofed observation metrics must fail DecisionOutcomeIsVerifiable',
  );
  const spoofEval = await queries.EvaluateResearchDecisionOutcome({
    decision: (await g.objects.read({ type: 'DecisionLog', id: 'dec:m1-spoof' })).properties,
    observation: (await g.objects.read({ type: 'DecisionObservation', id: 'obs:m1-spoof' })).properties,
  }, { objects: g.objects });
  assert.equal(spoofEval.verified, false);
  assert.equal(spoofEval.code, 'observation_metrics_mismatch_evaluation_report');
  await assert.rejects(
    edits.ConfirmTradingDecisionOutcome({
      decision: { type: 'DecisionLog', id: 'dec:m1-spoof' },
      revision: 1,
      observation: { type: 'DecisionObservation', id: 'obs:m1-spoof' },
      assessment: 'supported',
      lesson: 'Spoofed metrics must never verify',
    }, g.context('independent-evaluator')),
    /contradicts authoritative EvaluationReport/i,
  );

  // Even if a tampered verified DecisionLog with spoofed observation or splitless report existed in storage,
  // Bandit & recall MUST exclude it with bit-for-bit ZERO change!
  await g.objects.create({ type: 'DecisionLog', id: 'dec:m1-tampered-verified-spoof' }, {
    id: 'dec:m1-tampered-verified-spoof',
    decisionKind: 'ResearchDecisionLoop',
    decisionDomain: 'research_evaluation',
    studyRef: 'gov:study:m1',
    state: 'verified',
    observationRef: 'obs:m1-spoof',
    evaluationReportRef: 'src:eval:m1-losing',
    splitRef: 'gov:split:m1-clean',
    outcome: { assessment: 'supported' },
  });
  await g.objects.create({ type: 'DecisionLog', id: 'dec:m1-tampered-verified-borrow' }, {
    id: 'dec:m1-tampered-verified-borrow',
    decisionKind: 'ResearchDecisionLoop',
    decisionDomain: 'research_evaluation',
    studyRef: 'gov:study:m1',
    state: 'verified',
    observationRef: 'obs:m1-borrow',
    evaluationReportRef: 'src:eval:m1-no-split',
    splitRef: 'gov:split:m1-clean',
    outcome: { assessment: 'supported' },
  });
  const cleanAfter = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: '2026-12-25T12:00:00Z' }, { objects: g.objects });
  const cleanFbAfter = await queries.ListEligibleResearchFeedback({ paradigm: 'cross_arb_carry' }, { objects: g.objects });
  assert.deepEqual(cleanAfter.axes, cleanBefore.axes, 'Mike P1-1: broken lineage & spoofed observations MUST leave Bandit axes bit-for-bit unchanged');
  assert.equal(cleanAfter.recommendedAxis, cleanBefore.recommendedAxis);
  assert.deepEqual(cleanFbAfter.recalledDecisionLogIds, cleanFbBefore.recalledDecisionLogIds);

  // === Mike P1-3: Honest pre-fixed unguided comparison + separate synthetic_isolated_test sensitivity ===
  assert.equal(PRE_FIXED_UNGUIDED_FUNDING_CONFIG.hypothesisAxis, 'cost_decision_rule');
  assert.equal(PRE_FIXED_UNGUIDED_FUNDING_CONFIG.researchAllocationMode, 'unguided_control');
  const unguidedBaselineObj = buildPreFixedUnguidedFundingStudyInput({
    studyId: 'gov:study:unguided-check',
    cycleStamp: '20261225T120000Z',
    splits: planNonSlidingFundingSplits(),
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: 'gov:prog:anchor',
  });
  assert.equal(unguidedBaselineObj.hypothesisAxis, 'cost_decision_rule');
  assert.equal(unguidedBaselineObj.usesRecommendNextResearchAxis, false);

  // Separate explicitly labeled synthetic_isolated_test: when losses accumulate on default axis (cost_decision_rule),
  // RecommendNextResearchAxis genuinely switches away to a higher-UCB axis!
  const knownAt = '2026-12-20T00:00:00Z';
  const gSynth = mockGraph({
    ...Object.fromEntries([makeBoundaryEntry('monday.synthetic_test.v1', [])]),
    'Study:synthetic_isolated_test:s1': { knownAt, studyId: 'synthetic_isolated_test:s1', paradigm: 'cross_arb_carry', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bandit_guided', datasetFamily: 'monday.synthetic_test.v1' },
    'Study:synthetic_isolated_test:s2': { knownAt, studyId: 'synthetic_isolated_test:s2', paradigm: 'cross_arb_carry', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bandit_guided', datasetFamily: 'monday.synthetic_test.v1' },
    'Study:synthetic_isolated_test:s3': { knownAt, studyId: 'synthetic_isolated_test:s3', paradigm: 'cross_arb_carry', hypothesisAxis: 'model_family', researchAllocationMode: 'unguided_control', datasetFamily: 'monday.synthetic_test.v1' },
    'ValidationSplit:synthetic_isolated_test:sp1': { knownAt, splitId: 'synthetic_isolated_test:sp1', studyRef: 'synthetic_isolated_test:s1', datasetFamily: 'monday.synthetic_test.v1', role: 'inner_dev', frozen: true, rangeFrom: '2026-06-01T00:00:00Z', rangeTo: '2026-06-15T00:00:00Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'ValidationSplit:synthetic_isolated_test:sp2': { knownAt, splitId: 'synthetic_isolated_test:sp2', studyRef: 'synthetic_isolated_test:s2', datasetFamily: 'monday.synthetic_test.v1', role: 'inner_dev', frozen: true, rangeFrom: '2026-06-20T00:00:00Z', rangeTo: '2026-07-05T00:00:00Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'ValidationSplit:synthetic_isolated_test:sp3': { knownAt, splitId: 'synthetic_isolated_test:sp3', studyRef: 'synthetic_isolated_test:s3', datasetFamily: 'monday.synthetic_test.v1', role: 'inner_dev', frozen: true, rangeFrom: '2026-07-10T00:00:00Z', rangeTo: '2026-07-25T00:00:00Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'EvaluationReport:synthetic_isolated_test:ev1': { knownAt, evaluatorRole: 'research-agent', reportId: 'synthetic_isolated_test:ev1', studyRef: 'synthetic_isolated_test:s1', splitRef: 'synthetic_isolated_test:sp1', conclusion: 'does_not_meet', metrics: { tradeCount: 20, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 2, netReturnBps: -8, meanNetBps: -8, realizedSlippageBps: 2, maxDrawdownPct: 4.0 }, costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' }, markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'EvaluationReport:synthetic_isolated_test:ev2': { knownAt, evaluatorRole: 'research-agent', reportId: 'synthetic_isolated_test:ev2', studyRef: 'synthetic_isolated_test:s2', splitRef: 'synthetic_isolated_test:sp2', conclusion: 'does_not_meet', metrics: { tradeCount: 20, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 1, netReturnBps: -9, meanNetBps: -9, realizedSlippageBps: 2, maxDrawdownPct: 4.5 }, costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' }, markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'EvaluationReport:synthetic_isolated_test:ev3': { knownAt, evaluatorRole: 'research-agent', reportId: 'synthetic_isolated_test:ev3', studyRef: 'synthetic_isolated_test:s3', splitRef: 'synthetic_isolated_test:sp3', conclusion: 'meets_objectives', metrics: { tradeCount: 20, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 40, netReturnBps: 30, meanNetBps: 30, realizedSlippageBps: 2, maxDrawdownPct: 0.5 }, costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' }, markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
  });
  const synthClient = { async call(fnName, args) { return queries[fnName](args, { objects: gSynth.objects }); } };
  const synthPlanned = await selectNextFundingStudyInput({
    foundryClient: synthClient,
    paradigm: 'cross_arb_carry',
    asOf: '2026-12-25T12:00:00Z',
    studyId: 'synthetic_isolated_test:next',
    cycleStamp: '20261225T120000Z',
    splits: { ...planNonSlidingFundingSplits(), datasetFamily: 'monday.synthetic_test.v1' },
    snapshotRefId: 'synthetic-snap',
    baselineProgramRef: 'gov:prog:synth-anchor',
  });
  assert.equal(synthPlanned.recommendation.recommendedAxis, 'model_family');
  assert.equal(synthPlanned.recommendation.recalledFeedbackIds.length, 3);
  assert.equal(synthPlanned.nextInput.unguidedComparison.unguided.hypothesisAxis, 'cost_decision_rule');
  assert.equal(synthPlanned.nextInput.unguidedComparison.axisDiffersFromUnguided, true);
});

test('PR #148 Codex 5-Thread Regression Suite: MAC-safe write guards (T1), validated restatement supersession (T3), MatchResearchDecision study lineage (T4), NBA study producers (T5)', async () => {
  const { NBA_V3_STUDIES, buildOagPayloadsFromBacktestReport } = await import('../../research-pipeline/paper_engine/nba_oag_research_sync.mjs');

  // === Thread 1: Write guards MUST NOT read SEALED_HOLDOUT / FOLD_VALIDATION rows (zero MAC taint) ===
  const gT1 = mockGraph({
    ...Object.fromEntries([makeBoundaryEntry('monday.funding_lake.v1', [
      { windowId: 'src:split:t1-synthetic-sealed', role: 'sealed_holdout', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', purgeGapSeconds: 28800 },
    ], { restrictedRefIds: ['src:split:t1-synthetic-sealed', 'src:eval:t1-synthetic-sealed'] })]),
    'Study:gov:study:t1-clean': {
      studyId: 'gov:study:t1-clean',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: 'monday.funding_lake.v1',
      state: 'AwaitingPlanApproval',
    },
    'ValidationSplit:gov:split:t1-clean-dev': {
      splitId: 'gov:split:t1-clean-dev',
      studyRef: 'gov:study:t1-clean',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:t1-clean': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:t1-clean',
      studyRef: 'gov:study:t1-clean',
      splitRef: 'gov:split:t1-clean-dev',
      conclusion: 'meets_objectives',
      metrics: { tradeCount: 15, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 48.1104, netReturnBps: 38.1104, meanNetBps: 38.1104, realizedSlippageBps: 2.0, maxDrawdownPct: 0.3464 },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'DecisionLog:dec:t1-clean': {
      id: 'dec:t1-clean',
      decisionKind: 'ResearchDecisionLoop',
      decisionDomain: 'research_evaluation',
      studyRef: 'gov:study:t1-clean',
      state: 'pending_observation',
      judgment: { expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 } },
    },
    'DecisionObservation:obs:t1-clean': {
      id: 'obs:t1-clean',
      decisionId: 'dec:t1-clean',
      observationDomain: 'research_evaluation',
      studyRef: 'gov:study:t1-clean',
      evaluationReportRef: 'src:eval:t1-clean',
      splitRef: 'gov:split:t1-clean-dev',
      metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464, tradeCount: 15 },
    },
    // Synthetic marked rows present in DB that a privileged operator/evaluator CAN see!
    'ValidationSplit:src:split:t1-synthetic-sealed': {
      splitId: 'src:split:t1-synthetic-sealed',
      studyRef: 'gov:study:t1-clean',
      datasetFamily: 'monday.funding_lake.v1',
      role: 'sealed_holdout',
      frozen: true,
      rangeFrom: '2026-12-22T02:28:47.439Z',
      rangeTo: '2026-12-23T06:28:47.439Z',
      markings: ['SEALED_HOLDOUT'],
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    },
    'ValidationSplit:src:split:t1-synthetic-fold': {
      splitId: 'src:split:t1-synthetic-fold',
      studyRef: 'gov:study:t1-clean',
      datasetFamily: 'monday.bybit_1m_183d.v1',
      role: 'validation',
      frozen: true,
      rangeFrom: '2026-09-30T00:00:00.000Z',
      rangeTo: '2026-10-31T00:00:00.000Z',
      markings: ['FOLD_VALIDATION'],
      dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
    },
    'EvaluationReport:src:eval:t1-synthetic-sealed': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:t1-synthetic-sealed',
      studyRef: 'gov:study:t1-clean',
      splitRef: 'src:split:t1-synthetic-sealed',
      conclusion: 'meets_objectives',
      markings: ['SEALED_HOLDOUT'],
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    },
    'LearningDirective:gov:dir:t1-synthetic-sealed': {
      directiveId: 'gov:dir:t1-synthetic-sealed',
      status: 'active',
      title: 'Synthetic sealed directive',
      markings: ['SEALED_HOLDOUT'],
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    },
  });
  assert.equal(await guards.CanCreateLearningDirective({
    directiveId: 'gov:dir:t1-clean',
    title: 'Clean maker rule',
    scope: 'cross_arb_carry',
    summary: 'Prefer post-only maker quoting on unsealed inner_dev.',
    falsifiedClaim: 'Taker beats maker.',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  }, { objects: gT1.objects }), true);
  assert.equal(await guards.CanRegisterValidationSplit({
    splitId: 'gov:split:t1-clean-train',
    studyRef: 'gov:study:t1-clean',
    datasetFamily: 'monday.funding_lake.v1',
    role: 'train',
    rangeFrom: '2026-12-17T17:09:39.050Z',
    rangeTo: '2026-12-19T12:00:00.000Z',
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  }, { objects: gT1.objects }), true);
  assert.equal(await guards.StudyTransitionIsValid(
    { study: { type: 'Study', id: 'gov:study:t1-clean' }, toState: 'Executing' },
    { objects: gT1.objects, principal: { owner: 'org:monday', actorOwner: 'operator' } },
  ), true);
  assert.equal(await guards.DecisionOutcomeIsVerifiable(
    { decision: { type: 'DecisionLog', id: 'dec:t1-clean' }, observation: { type: 'DecisionObservation', id: 'obs:t1-clean' } },
    { objects: gT1.objects },
  ), true);
  assert.equal(await guards.ProgramAddressesActiveDirectives(
    { addressedDirectiveRefs: [] },
    { objects: gT1.objects },
  ), true);
  assert.deepEqual(
    gT1.markedRowsRead,
    [],
    'Thread 1: ZERO SEALED_HOLDOUT or FOLD_VALIDATION rows may be read by ANY unmarked Action write guard',
  );

  // === Thread 3: Excluded/marked/broken/mismatched restatements MUST NOT suppress clean original reports ===
  const gT3 = mockGraph({
    ...Object.fromEntries([makeBoundaryEntry('monday.trend_alpha_clean.v1', [])]),
    'Study:gov:study:t3-horizon': {
      studyId: 'gov:study:t3-horizon',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'horizon',
      researchAllocationMode: 'unguided_control',
      datasetFamily: 'monday.trend_alpha_clean.v1',
      knownAt: '2026-06-16T00:00:00.000Z',
    },
    'ValidationSplit:gov:split:t3-dev': {
      splitId: 'gov:split:t3-dev',
      studyRef: 'gov:study:t3-horizon',
      datasetFamily: 'monday.trend_alpha_clean.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-06-01T00:00:00Z',
      rangeTo: '2026-06-15T00:00:00Z',
      knownAt: '2026-06-16T00:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'Study:gov:study:t3-other': {
      studyId: 'gov:study:t3-other',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'calibration',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: 'monday.trend_alpha_clean.v1',
      knownAt: '2026-07-06T00:00:00.000Z',
    },
    'ValidationSplit:gov:split:t3-other-dev': {
      splitId: 'gov:split:t3-other-dev',
      studyRef: 'gov:study:t3-other',
      datasetFamily: 'monday.trend_alpha_clean.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-06-20T00:00:00Z',
      rangeTo: '2026-07-05T00:00:00Z',
      knownAt: '2026-07-06T00:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:t3-clean-orig': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:t3-clean-orig',
      studyRef: 'gov:study:t3-horizon',
      splitRef: 'gov:split:t3-dev',
      programRef: 'gov:prog:t3-a',
      conclusion: 'meets_objectives',
      knownAt: '2026-06-17T00:00:00.000Z',
      metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 30, netReturnBps: 20, meanNetBps: 20, realizedSlippageBps: 2 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
  });
  const t3Before = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gT3.objects });
  assert.equal(t3Before.axes.find((a) => a.axis === 'horizon').wins, 1);
  assert.equal(t3Before.recommendedAxis, 'horizon');

  // Inject 4 excluded/invalid restatements targeting src:eval:t3-clean-orig
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-sealed-restate' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-sealed-restate',
    restatesReportId: 'src:eval:t3-clean-orig',
    studyRef: 'gov:study:t3-horizon',
    splitRef: 'gov:split:t3-dev',
    programRef: 'gov:prog:t3-a',
    conclusion: 'does_not_meet',
    metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 5, netReturnBps: -5, meanNetBps: -5, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: ['SEALED_HOLDOUT'],
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
  });
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-fold-restate' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-fold-restate',
    restatesReportId: 'src:eval:t3-clean-orig',
    studyRef: 'gov:study:t3-horizon',
    splitRef: 'gov:split:t3-dev',
    programRef: 'gov:prog:t3-a',
    conclusion: 'does_not_meet',
    metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 5, netReturnBps: -5, meanNetBps: -5, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: ['FOLD_VALIDATION'],
    dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
  });
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-partial-restate' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-partial-restate',
    restatesReportId: 'src:eval:t3-clean-orig',
    studyRef: 'gov:study:t3-horizon',
    splitRef: 'gov:split:t3-dev',
    programRef: 'gov:prog:t3-a',
    conclusion: 'does_not_meet',
    metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 5, netReturnBps: -5, meanNetBps: -5, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'partial' },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-wrong-lineage-restate' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-wrong-lineage-restate',
    restatesReportId: 'src:eval:t3-clean-orig',
    studyRef: 'gov:study:t3-horizon',
    splitRef: 'gov:split:t3-dev',
    programRef: 'gov:prog:t3-WRONG',
    conclusion: 'does_not_meet',
    metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 5, netReturnBps: -5, meanNetBps: -5, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  // Verify Codex's exact reproduction: excluded restatements DO NOT suppress original report or change recommendation!
  const t3AfterExcluded = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gT3.objects });
  assert.equal(t3AfterExcluded.axes.find((a) => a.axis === 'horizon').wins, 1, 'Thread 3: excluded restatements must NOT suppress original win');
  assert.equal(t3AfterExcluded.recommendedAxis, 'horizon', 'Thread 3: excluded restatements must NOT flip recommendation');
  assert.deepEqual(t3AfterExcluded.axes, t3Before.axes);
  assert.deepEqual(t3AfterExcluded.recalledFeedbackIds, t3Before.recalledFeedbackIds);

  // Now inject a VALID, eligible, lineage-matching restatement -> cleanly supersedes original without double-counting!
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-clean-orig:restated-v36' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-clean-orig:restated-v36',
    restatesReportId: 'src:eval:t3-clean-orig',
    studyRef: 'gov:study:t3-horizon',
    splitRef: 'gov:split:t3-dev',
    programRef: 'gov:prog:t3-a',
    conclusion: 'meets_objectives',
    knownAt: '2026-06-18T00:00:00.000Z',
    metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 31, netReturnBps: 21, meanNetBps: 21, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const t3AfterValid = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gT3.objects });
  assert.equal(t3AfterValid.axes.find((a) => a.axis === 'horizon').wins, 1, 'Thread 3: valid restatement supersedes original without double-counting');
  assert.deepEqual(t3AfterValid.recalledFeedbackIds, ['EvaluationReport:src:eval:t3-clean-orig:restated-v36']);

  // Round-4 P1-2: Unmarked restatement laundering a SEALED_HOLDOUT-marked or FOLD_VALIDATION-marked original
  // on an inner_dev split MUST be rejected (`restatement_targets_restricted_original`) with bit-for-bit ZERO Bandit change!
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-orig-marked-sealed-on-dev' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-orig-marked-sealed-on-dev',
    studyRef: 'gov:study:t3-other',
    splitRef: 'gov:split:t3-other-dev',
    conclusion: 'meets_objectives',
    metrics: { tradeCount: 30, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40, meanNetBps: 40, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: ['SEALED_HOLDOUT'],
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
  });
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-launder-sealed-restate' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-launder-sealed-restate',
    restatesReportId: 'src:eval:t3-orig-marked-sealed-on-dev',
    studyRef: 'gov:study:t3-other',
    splitRef: 'gov:split:t3-other-dev',
    conclusion: 'meets_objectives',
    metrics: { tradeCount: 30, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40, meanNetBps: 40, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-orig-marked-fold-on-dev' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-orig-marked-fold-on-dev',
    studyRef: 'gov:study:t3-other',
    splitRef: 'gov:split:t3-other-dev',
    conclusion: 'meets_objectives',
    metrics: { tradeCount: 30, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40, meanNetBps: 40, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: ['FOLD_VALIDATION'],
    dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
  });
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-launder-fold-restate' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-launder-fold-restate',
    restatesReportId: 'src:eval:t3-orig-marked-fold-on-dev',
    studyRef: 'gov:study:t3-other',
    splitRef: 'gov:split:t3-other-dev',
    conclusion: 'meets_objectives',
    metrics: { tradeCount: 30, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40, meanNetBps: 40, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await gT3.objects.create({ type: 'EvaluationReport', id: 'src:eval:t3-launder-missing-orig' }, {
    evaluatorRole: 'research-agent', reportId: 'src:eval:t3-launder-missing-orig',
    restatesReportId: 'src:eval:t3-hidden-or-missing-original',
    studyRef: 'gov:study:t3-other',
    splitRef: 'gov:split:t3-other-dev',
    conclusion: 'meets_objectives',
    metrics: { tradeCount: 30, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 40, meanNetBps: 40, realizedSlippageBps: 2 },
    costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
    markings: [],
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const t3AfterLaunder = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gT3.objects });
  const t3FbAfterLaunder = await queries.ListEligibleResearchFeedback({ paradigm: 'trend_alpha' }, { objects: gT3.objects });
  assert.deepEqual(t3AfterLaunder.axes, t3AfterValid.axes, 'Round-4 P1-2: unmarked restatement laundering SEALED_HOLDOUT/FOLD_VALIDATION/hidden original must cause bit-for-bit ZERO Bandit change');
  assert.equal(t3AfterLaunder.recommendedAxis, t3AfterValid.recommendedAxis);
  assert.deepEqual(t3AfterLaunder.recalledFeedbackIds, t3AfterValid.recalledFeedbackIds);
  assert.deepEqual(
    t3FbAfterLaunder.recalledEvaluationReportIds,
    ['src:eval:t3-clean-orig:restated-v36'],
    'Round-4 P1-2: none of the laundering restatements may enter recalledEvaluationReportIds',
  );
  assert.ok(
    t3FbAfterLaunder.containmentAudit.rejectedReportCount >= 10,
    `Expected all restricted & laundering restatements counted in containmentAudit.rejectedReportCount, got ${t3FbAfterLaunder.containmentAudit.rejectedReportCount}`,
  );

  // === Thread 4: MatchResearchDecision resolves parent Study for Program-only / Eval-only reviews & fails closed on ambiguity/missing ===
  const gT4 = mockGraph({
    ...Object.fromEntries([makeBoundaryEntry('monday.funding_lake.v1', [
      { windowId: 'src:split:funding-r1:sealed-holdout', role: 'sealed_holdout', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z', purgeGapSeconds: 28800 },
    ])]),
    'Study:gov:study:t4-a': { studyId: 'gov:study:t4-a', paradigm: 'cross_arb_carry', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bandit_guided', datasetFamily: 'monday.funding_lake.v1' },
    'Study:gov:study:t4-b': { studyId: 'gov:study:t4-b', paradigm: 'cross_arb_carry', hypothesisAxis: 'model_family', researchAllocationMode: 'unguided_control', datasetFamily: 'monday.funding_lake.v1' },
    'ValidationSplit:gov:split:t4-a-dev': { splitId: 'gov:split:t4-a-dev', studyRef: 'gov:study:t4-a', datasetFamily: 'monday.funding_lake.v1', role: 'inner_dev', frozen: true, rangeFrom: '2026-12-19T20:00:00Z', rangeTo: '2026-12-20T20:00:00Z', markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] } },
    'PlaybookProgram:gov:prog:t4-a': { programId: 'gov:prog:t4-a', studyRef: 'gov:study:t4-a', paradigm: 'cross_arb_carry' },
    'PlaybookProgram:gov:prog:t4-b': { programId: 'gov:prog:t4-b', studyRef: 'gov:study:t4-b', paradigm: 'cross_arb_carry' },
    'PlaybookProgram:gov:prog:t4-orphan': { programId: 'gov:prog:t4-orphan', paradigm: 'cross_arb_carry' },
    'PlaybookProgram:gov:prog:t4-ghost-study': { programId: 'gov:prog:t4-ghost-study', studyRef: 'gov:study:does-not-exist', paradigm: 'cross_arb_carry' },
    'EvaluationReport:src:eval:t4-a': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:t4-a', studyRef: 'gov:study:t4-a', splitRef: 'gov:split:t4-a-dev', conclusion: 'meets_objectives',
      metrics: { tradeCount: 15, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 48.1104, netReturnBps: 38.1104, meanNetBps: 38.1104, realizedSlippageBps: 2.0, maxDrawdownPct: 0.3464 },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      markings: [], dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
  });
  // (a) Program-only Scenario resolves studyRef & emits DecisionLogStudy link -> downstream verification succeeds!
  const progOnlyMatch = await queries.MatchResearchDecision(
    { policy: 'ResearchDecisionLoop', review: { id: 'sc-prog-only', objects: [{ type: 'PlaybookProgram', id: 'gov:prog:t4-a' }] } },
    { objects: gT4.objects },
  );
  assert.equal(progOnlyMatch.matched, true, 'Thread 4: Program-only review must match and resolve parent Study');
  assert.equal(progOnlyMatch.extraProperties.studyRef, 'gov:study:t4-a');
  assert.ok(progOnlyMatch.extraLinks.some((l) => l.type === 'DecisionLogStudy' && l.to.id === 'gov:study:t4-a'));
  const downstreamVerdict = await queries.EvaluateResearchDecisionOutcome({
    decision: { id: 'dec:t4-prog', decisionKind: 'ResearchDecisionLoop', ...progOnlyMatch.extraProperties, judgment: { expectedMetrics: { minMeanNetBps: 5, maxDrawdownPct: 5 } } },
    observation: { decisionId: 'dec:t4-prog', observationDomain: 'research_evaluation', studyRef: 'gov:study:t4-a', evaluationReportRef: 'src:eval:t4-a', splitRef: 'gov:split:t4-a-dev', metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464, tradeCount: 15 } },
  }, { objects: gT4.objects });
  assert.equal(downstreamVerdict.verified, true, 'Thread 4: Decision captured from Program-only review must be verifiable downstream');

  // (b) EvaluationReport-only Scenario resolves studyRef + splitRef + evaluationReportRef
  const evalOnlyMatch = await queries.MatchResearchDecision(
    { policy: 'ResearchDecisionLoop', review: { id: 'sc-eval-only', objects: [{ type: 'EvaluationReport', id: 'src:eval:t4-a' }] } },
    { objects: gT4.objects },
  );
  assert.equal(evalOnlyMatch.matched, true);
  assert.equal(evalOnlyMatch.extraProperties.studyRef, 'gov:study:t4-a');
  assert.equal(evalOnlyMatch.extraProperties.evaluationReportRef, 'src:eval:t4-a');
  assert.equal(evalOnlyMatch.extraProperties.splitRef, 'gov:split:t4-a-dev');

  // (c) Ambiguous Scenario referencing 2 distinct Studies MUST fail closed!
  const ambigMatch = await queries.MatchResearchDecision(
    { policy: 'ResearchDecisionLoop', review: { id: 'sc-ambig', objects: [{ type: 'PlaybookProgram', id: 'gov:prog:t4-a' }, { type: 'PlaybookProgram', id: 'gov:prog:t4-b' }] } },
    { objects: gT4.objects },
  );
  assert.equal(ambigMatch.matched, false, 'Thread 4: conflicting multi-study Scenario MUST fail closed');
  assert.equal(ambigMatch.context.reason, 'ambiguous_multiple_study_refs');

  // (d) Program-only Scenario with missing studyRef OR non-existent Study MUST fail closed!
  const orphanMatch = await queries.MatchResearchDecision(
    { policy: 'ResearchDecisionLoop', review: { id: 'sc-orphan', objects: [{ type: 'PlaybookProgram', id: 'gov:prog:t4-orphan' }] } },
    { objects: gT4.objects },
  );
  assert.equal(orphanMatch.matched, false);
  assert.equal(orphanMatch.context.reason, 'missing_study_lineage');
  const ghostMatch = await queries.MatchResearchDecision(
    { policy: 'ResearchDecisionLoop', review: { id: 'sc-ghost', objects: [{ type: 'PlaybookProgram', id: 'gov:prog:t4-ghost-study' }] } },
    { objects: gT4.objects },
  );
  assert.equal(ghostMatch.matched, false);
  assert.equal(ghostMatch.context.reason, 'resolved_study_not_found');

  // (e) Real Foundry Scenario diff shape (`ref`, `after`, `links`) resolves studyRef for newly staged PlaybookProgram!
  const stagedProgMatch = await queries.MatchResearchDecision(
    {
      policy: 'ResearchDecisionLoop',
      review: {
        id: 'sc-staged',
        objects: [{ ref: { type: 'PlaybookProgram', id: 'gov:prog:t4-brand-new' }, before: null, after: { studyRef: 'gov:study:t4-a' } }],
        links: [{ type: 'PlaybookProgramStudy', from: { type: 'PlaybookProgram', id: 'gov:prog:t4-brand-new' }, to: { type: 'Study', id: 'gov:study:t4-a' }, removed: false }],
      },
    },
    { objects: gT4.objects },
  );
  assert.equal(stagedProgMatch.matched, true);
  assert.equal(stagedProgMatch.extraProperties.studyRef, 'gov:study:t4-a');

  // === Thread 5: All NBA static & dynamic study producers pass CanCreateStudy ===
  for (const st of NBA_V3_STUDIES) {
    assert.equal(
      await guards.CanCreateStudy(st),
      true,
      `Thread 5: Static NBA study ${st.studyId} must pass CanCreateStudy`,
    );
  }
  const dynNba = buildOagPayloadsFromBacktestReport({
    schema_version: 'monday.nba_halftime_stern.v1',
    total_games: 120,
    date_range: ['2026-11-01', '2026-12-20'],
    falsified: true,
    falsified_claim: 'Halftime Stern beats ask cost.',
  });
  assert.equal(
    await guards.CanCreateStudy(dynNba.studyPayload),
    true,
    'Thread 5: Dynamic NBA study from buildOagPayloadsFromBacktestReport must pass CanCreateStudy',
  );
});

test('Round-5 Blind Review P1: Order-independent full ancestor-chain restatement walk & cycle detection', async () => {
  const mkMetrics = (gross = 30, net = 20) => ({
    tradeCount: 25,
    grossAccountingBasis: 'pre_all_costs',
    grossReturnBps: gross,
    netReturnBps: net,
    meanNetBps: net,
    realizedSlippageBps: 2,
  });
  const mkCost = () => ({ venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' });
  const baseRecords = () => ({
    ...Object.fromEntries([makeBoundaryEntry('monday.trend_alpha_clean.v1', [])]),
    'Study:gov:study:r5-hor': {
      studyId: 'gov:study:r5-hor',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'horizon',
      researchAllocationMode: 'unguided_control',
      datasetFamily: 'monday.trend_alpha_clean.v1',
      knownAt: '2026-06-16T00:00:00.000Z',
    },
    'ValidationSplit:gov:split:r5-hor-dev': {
      splitId: 'gov:split:r5-hor-dev',
      studyRef: 'gov:study:r5-hor',
      datasetFamily: 'monday.trend_alpha_clean.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-06-01T00:00:00Z',
      rangeTo: '2026-06-15T00:00:00Z',
      knownAt: '2026-06-16T00:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'Study:gov:study:r5-cal': {
      studyId: 'gov:study:r5-cal',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'calibration',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: 'monday.trend_alpha_clean.v1',
      knownAt: '2026-07-06T00:00:00.000Z',
    },
    'ValidationSplit:gov:split:r5-cal-dev': {
      splitId: 'gov:split:r5-cal-dev',
      studyRef: 'gov:study:r5-cal',
      datasetFamily: 'monday.trend_alpha_clean.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-06-20T00:00:00Z',
      rangeTo: '2026-07-05T00:00:00Z',
      knownAt: '2026-07-06T00:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:r5-clean-anchor': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:r5-clean-anchor',
      studyRef: 'gov:study:r5-hor',
      splitRef: 'gov:split:r5-hor-dev',
      conclusion: 'meets_objectives',
      knownAt: '2026-06-17T00:00:00.000Z',
      metrics: mkMetrics(30, 20),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
  });

  const gClean = mockGraph(baseRecords());
  const baseline = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gClean.objects });
  assert.equal(baseline.axes.find((a) => a.axis === 'horizon').wins, 1);
  assert.equal(baseline.axes.find((a) => a.axis === 'calibration').wins, 0);

  // Case 1: 2-hop laundering (`a-hop2 -> z-hop1 -> sealed-orig`) with `a-hop2` ordered BEFORE `z-hop1` (operator view: sealed-orig visible)
  const gCase1 = mockGraph({
    ...baseRecords(),
    'EvaluationReport:src:eval:a-hop2': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:a-hop2',
      restatesReportId: 'src:eval:z-hop1',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:z-hop1': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:z-hop1',
      restatesReportId: 'src:eval:zz-restricted-orig',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:zz-restricted-orig': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:zz-restricted-orig',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: ['SEALED_HOLDOUT'],
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    },
  });
  const res1 = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gCase1.objects });
  assert.deepEqual(res1.axes, baseline.axes, 'Case 1 (operator view, a-hop2 before z-hop1): 2-hop laundering MUST produce bit-for-bit ZERO Bandit change');
  assert.equal(res1.recommendedAxis, baseline.recommendedAxis);
  assert.deepEqual(res1.recalledFeedbackIds, baseline.recalledFeedbackIds);

  // Case 2: 2-hop laundering (`a-hop2 -> z-hop1 -> sealed-orig`) with `a-hop2` ordered BEFORE `z-hop1` (research-agent view: sealed-orig hidden/missing)
  const gCase2 = mockGraph({
    ...baseRecords(),
    'EvaluationReport:src:eval:a-hop2': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:a-hop2',
      restatesReportId: 'src:eval:z-hop1',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:z-hop1': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:z-hop1',
      restatesReportId: 'src:eval:zz-hidden-orig',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
  });
  const res2 = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gCase2.objects });
  assert.deepEqual(res2.axes, baseline.axes, 'Case 2 (research-agent view, hidden root): 2-hop laundering MUST produce bit-for-bit ZERO Bandit change');
  assert.equal(res2.recommendedAxis, baseline.recommendedAxis);
  assert.deepEqual(res2.recalledFeedbackIds, baseline.recalledFeedbackIds);

  // Case 3: 2-hop laundering (`z-hop1` ordered BEFORE `a-hop2`)
  const gCase3 = mockGraph({
    ...baseRecords(),
    'EvaluationReport:src:eval:z-hop1': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:z-hop1',
      restatesReportId: 'src:eval:zz-restricted-orig',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:a-hop2': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:a-hop2',
      restatesReportId: 'src:eval:z-hop1',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:zz-restricted-orig': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:zz-restricted-orig',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: ['FOLD_VALIDATION'],
      dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
    },
  });
  const res3 = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gCase3.objects });
  assert.deepEqual(res3.axes, baseline.axes, 'Case 3 (z-hop1 before a-hop2): 2-hop laundering MUST produce bit-for-bit ZERO Bandit change');

  // Case 4: 2-node restatement cycle (`A -> B -> A`) MUST fail closed without infinite loop and leave Bandit unchanged
  const gCase4 = mockGraph({
    ...baseRecords(),
    'EvaluationReport:src:eval:cycle-a': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:cycle-a',
      restatesReportId: 'src:eval:cycle-b',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:cycle-b': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:cycle-b',
      restatesReportId: 'src:eval:cycle-a',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      conclusion: 'meets_objectives',
      metrics: mkMetrics(50, 40),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
  });
  const res4 = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gCase4.objects });
  assert.deepEqual(res4.axes, baseline.axes, 'Case 4 (A -> B -> A cycle): MUST fail closed with bit-for-bit ZERO Bandit change');
  assert.deepEqual(res4.recalledFeedbackIds, baseline.recalledFeedbackIds);

  // Case 5: Valid clean 2-hop chain (`R2 -> R1 -> R0_clean_legacy`, with R2 ordered BEFORE R1 and R0_clean_legacy being post_slippage_legacy v3.5)
  //         -> ONLY R2 is recalled (both R1 and R0_clean_legacy superseded, zero double-counting!)
  const gCase5 = mockGraph({
    ...baseRecords(),
    'EvaluationReport:src:eval:a-r2-latest': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:a-r2-latest',
      restatesReportId: 'src:eval:m-r1-mid',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      programRef: 'gov:prog:r5-cal',
      conclusion: 'meets_objectives',
      knownAt: '2026-07-09T00:00:00.000Z',
      metrics: mkMetrics(35, 25),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:m-r1-mid': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:m-r1-mid',
      restatesReportId: 'src:eval:z-r0-legacy',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      programRef: 'gov:prog:r5-cal',
      conclusion: 'meets_objectives',
      knownAt: '2026-07-08T00:00:00.000Z',
      metrics: mkMetrics(34, 24),
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'EvaluationReport:src:eval:z-r0-legacy': {
      evaluatorRole: 'research-agent', reportId: 'src:eval:z-r0-legacy',
      studyRef: 'gov:study:r5-cal',
      splitRef: 'gov:split:r5-cal-dev',
      programRef: 'gov:prog:r5-cal',
      conclusion: 'meets_objectives',
      knownAt: '2026-07-07T00:00:00.000Z',
      metrics: { tradeCount: 25, grossAccountingBasis: 'post_slippage_legacy', grossReturnBps: 32, netReturnBps: 24, meanNetBps: 24, realizedSlippageBps: 2 },
      costBreakdown: mkCost(),
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
  });
  const res5 = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: '2026-12-25T12:00:00Z' }, { objects: gCase5.objects });
  const fb5 = await queries.ListEligibleResearchFeedback({ paradigm: 'trend_alpha' }, { objects: gCase5.objects });
  assert.equal(res5.axes.find((a) => a.axis === 'calibration').wins, 1, 'Case 5: valid clean 2-hop chain must count exactly 1 win (no double-counting)');
  assert.deepEqual(
    fb5.recalledEvaluationReportIds,
    ['src:eval:a-r2-latest', 'src:eval:r5-clean-anchor'],
    'Case 5: ONLY R2 (plus unrelated anchor) may be recalled; R1 and R0_legacy must both be superseded',
  );
});

test('PR #148 Final Blocker: Verifiable Non-Sensitive Dynamic Protected-Window Boundary Projection (6-Dimension Matrix for operator & research-agent)', async () => {
  const { createHash } = await import('node:crypto');
  const { readFileSync } = await import('node:fs');
  const {
    BOUNDARY_PROJECTION_VERSION,
    canonicalJsonBoundary,
    computeProtectedWindowBoundaryDigest,
    hashRestrictedRefId,
    sha256HexBoundary,
    validateProtectedWindowBoundaryRecord,
  } = await import('../handlers/protected-window-boundary.mjs');

  // 0. Pure-JS RFC-4634 SHA-256 bit-for-bit parity with Node crypto.createHash('sha256') + schema file presence
  for (const sample of ['', 'src:eval:future-corpus-opaque-99', '中文边界测试-2026-12-28', 'a'.repeat(1024)]) {
    const expected = createHash('sha256').update(sample, 'utf8').digest('hex');
    assert.equal(sha256HexBoundary(sample), expected, 'Pure-JS sha256HexBoundary must match Node crypto sha256 bit-for-bit');
  }
  const contractSchema = JSON.parse(readFileSync(new URL('../../contracts/monday-protected-window-boundary.v1.schema.json', import.meta.url), 'utf8'));
  assert.equal(contractSchema.properties.boundaryProjectionVersion.const, BOUNDARY_PROJECTION_VERSION);

  const FUTURE_FAMILY = 'monday.synthetic_future_corpus.v1';
  const FUTURE_SEALED_WINDOW = {
    windowId: 'src:split:future-20261228-sealed',
    role: 'sealed_holdout',
    rangeFrom: '2026-12-28T00:00:00.000Z',
    rangeTo: '2026-12-30T00:00:00.000Z',
    purgeGapSeconds: 28800,
  };
  const FUTURE_FOLD_WINDOW = {
    windowId: 'src:split:future-20261226-fold',
    role: 'validation',
    rangeFrom: '2026-12-26T00:00:00.000Z',
    rangeTo: '2026-12-27T00:00:00.000Z',
    purgeGapSeconds: 28800,
  };
  const OPAQUE_RESTRICTED_REPORT_ID = 'src:eval:future-corpus-opaque-99';

  const nowMs = Date.now();
  const genIso = new Date(Math.min(nowMs, Date.parse('2026-12-20T00:00:00.000Z')) - 60_000).toISOString();
  const expIso = new Date(Math.max(nowMs, Date.parse('2026-12-31T23:59:59.000Z')) + 30 * 86_400_000).toISOString();

  const validBoundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:future-corpus-v1',
    datasetFamily: FUTURE_FAMILY,
    boundaryAuthorityProducer: 'proerror77/monday',
    boundaryGeneratedAt: genIso,
    boundaryExpiresAt: expIso,
    protectedWindows: [FUTURE_SEALED_WINDOW, FUTURE_FOLD_WINDOW],
    restrictedRefIds: [FUTURE_SEALED_WINDOW.windowId, FUTURE_FOLD_WINDOW.windowId, OPAQUE_RESTRICTED_REPORT_ID],
  });

  // Verify CanRegisterProtectedWindowBoundary rejects research-agent, tampered digest, incomplete, expired, sensitive field, & marked
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(validBoundary.actionInput, { principal: { actorOwner: 'independent-evaluator' } }),
    true,
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(validBoundary.actionInput, { principal: { actorOwner: 'research-agent' } }),
    false,
    'research-agent must NEVER be allowed to publish a boundary projection',
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(
      { ...validBoundary.actionInput, boundaryAuthorityProducer: 'research-agent' },
      { principal: { actorOwner: 'operator' } },
    ),
    false,
    'boundaryAuthorityProducer=research-agent must be rejected',
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(
      { ...validBoundary.actionInput, boundaryIntegrityDigest: '0'.repeat(64) },
      { principal: { actorOwner: 'operator' } },
    ),
    false,
    'Tampered boundaryIntegrityDigest must be rejected',
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(
      { ...validBoundary.actionInput, boundaryCompleteness: 'partial' },
      { principal: { actorOwner: 'operator' } },
    ),
    false,
    'Incomplete boundaryCompleteness=partial must be rejected',
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(
      { ...validBoundary.actionInput, markings: ['SEALED_HOLDOUT'], dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] } },
      { principal: { actorOwner: 'operator' } },
    ),
    false,
    'Boundary projection carrying restricted markings must be rejected',
  );
  const sensitiveWindows = [{ ...FUTURE_SEALED_WINDOW, netReturnBps: 42.5 }];
  const sensitiveDigest = computeProtectedWindowBoundaryDigest({
    boundaryProjectionVersion: BOUNDARY_PROJECTION_VERSION,
    datasetFamily: FUTURE_FAMILY,
    boundaryAuthorityProducer: 'proerror77/monday',
    boundaryCompleteness: 'complete',
    boundaryGeneratedAt: genIso,
    boundaryExpiresAt: expIso,
    protectedWindowCount: 1,
    protectedWindows: sensitiveWindows,
    restrictedRefDigests: [],
  });
  assert.equal(
    validateProtectedWindowBoundaryRecord({
      ...validBoundary.validationSplitProperties,
      protectedWindowCount: 1,
      protectedWindowsJson: JSON.stringify(sensitiveWindows),
      restrictedRefDigestsJson: '[]',
      boundaryIntegrityDigest: sensitiveDigest,
    }).ok,
    false,
    'Sensitive extra fields (e.g. netReturnBps) inside protectedWindowsJson must fail closed',
  );

  // Build BOTH privileged `operator` graph (sees synthetic future marked rows) AND `research-agent` graph (MAC hides marked rows)
  const makeFutureGraph = ({ includeMarkedRows = true, boundaryOverride = validBoundary.validationSplitProperties, extraBoundaries = [] } = {}) => {
    const base = {
      'Study:gov:study:future-clean': {
        studyId: 'gov:study:future-clean',
        owner: 'research-agent',
        paradigm: 'trend_alpha',
        hypothesisAxis: 'horizon',
        researchAllocationMode: 'bandit_guided',
        datasetFamily: FUTURE_FAMILY,
        periodFrom: '2026-12-24T00:00:00.000Z',
        periodTo: '2026-12-25T12:00:00.000Z',
        state: 'AwaitingPlanApproval',
      },
      'Study:gov:study:future-ctrl': {
        studyId: 'gov:study:future-ctrl',
        owner: 'research-agent',
        paradigm: 'trend_alpha',
        hypothesisAxis: 'calibration',
        researchAllocationMode: 'unguided_control',
        datasetFamily: FUTURE_FAMILY,
        periodFrom: '2026-12-23T00:00:00.000Z',
        periodTo: '2026-12-24T00:00:00.000Z',
        state: 'Concluded',
      },
      'ValidationSplit:gov:split:future-clean-dev': {
        splitId: 'gov:split:future-clean-dev',
        studyRef: 'gov:study:future-clean',
        datasetFamily: FUTURE_FAMILY,
        role: 'inner_dev',
        frozen: true,
        rangeFrom: '2026-12-24T00:00:00.000Z',
        rangeTo: '2026-12-25T12:00:00.000Z',
        markings: [],
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      },
      'ValidationSplit:gov:split:future-ctrl-train': {
        splitId: 'gov:split:future-ctrl-train',
        studyRef: 'gov:study:future-ctrl',
        datasetFamily: FUTURE_FAMILY,
        role: 'train',
        frozen: true,
        rangeFrom: '2026-12-23T00:00:00.000Z',
        rangeTo: '2026-12-24T00:00:00.000Z',
        markings: [],
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      },
      'EvaluationReport:src:eval:future-clean-dev': {
        evaluatorRole: 'research-agent', reportId: 'src:eval:future-clean-dev',
        studyRef: 'gov:study:future-clean',
        splitRef: 'gov:split:future-clean-dev',
        conclusion: 'meets_objectives',
        metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 30, netReturnBps: 20, meanNetBps: 20, realizedSlippageBps: 2, maxDrawdownPct: 1.0 },
        costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
        markings: [],
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      },
      'DecisionLog:dec:future-clean': {
        id: 'dec:future-clean',
        decisionKind: 'ResearchDecisionLoop',
        decisionDomain: 'research_evaluation',
        studyRef: 'gov:study:future-clean',
        state: 'pending_observation',
        judgment: { expectedMetrics: { minMeanNetBps: 5, maxDrawdownPct: 5 } },
      },
      'DecisionObservation:obs:future-clean': {
        id: 'obs:future-clean',
        decisionId: 'dec:future-clean',
        observationDomain: 'research_evaluation',
        studyRef: 'gov:study:future-clean',
        evaluationReportRef: 'src:eval:future-clean-dev',
        splitRef: 'gov:split:future-clean-dev',
        metrics: { meanNetBps: 20, maxDrawdownPct: 1.0, tradeCount: 25 },
      },
    };
    if (boundaryOverride) {
      base[`ValidationSplit:${boundaryOverride.splitId}`] = boundaryOverride;
    }
    for (const eb of extraBoundaries) {
      base[`ValidationSplit:${eb.splitId}`] = eb;
    }
    if (includeMarkedRows) {
      base[`ValidationSplit:${FUTURE_SEALED_WINDOW.windowId}`] = {
        splitId: FUTURE_SEALED_WINDOW.windowId,
        studyRef: 'gov:study:future-clean',
        datasetFamily: FUTURE_FAMILY,
        role: 'sealed_holdout',
        frozen: true,
        rangeFrom: FUTURE_SEALED_WINDOW.rangeFrom,
        rangeTo: FUTURE_SEALED_WINDOW.rangeTo,
        markings: ['SEALED_HOLDOUT'],
        dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      };
      base[`ValidationSplit:${FUTURE_FOLD_WINDOW.windowId}`] = {
        splitId: FUTURE_FOLD_WINDOW.windowId,
        studyRef: 'gov:study:future-clean',
        datasetFamily: FUTURE_FAMILY,
        role: 'validation',
        frozen: true,
        rangeFrom: FUTURE_FOLD_WINDOW.rangeFrom,
        rangeTo: FUTURE_FOLD_WINDOW.rangeTo,
        markings: ['FOLD_VALIDATION'],
        dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
      };
      base[`EvaluationReport:${OPAQUE_RESTRICTED_REPORT_ID}`] = {
        evaluatorRole: 'research-agent', reportId: OPAQUE_RESTRICTED_REPORT_ID,
        studyRef: 'gov:study:future-clean',
        splitRef: FUTURE_SEALED_WINDOW.windowId,
        conclusion: 'meets_objectives',
        metrics: { tradeCount: 40, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 90, netReturnBps: 80, meanNetBps: 80, realizedSlippageBps: 2, maxDrawdownPct: 0.2 },
        costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
        markings: ['SEALED_HOLDOUT'],
        dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      };
    }
    return mockGraph(base);
  };

  // Run Dimensions 1, 2, 3, and 6 for BOTH `operator` (sees marked rows) AND `research-agent` (MAC hides marked rows)
  for (const [actorLabel, includeMarkedRows] of [['operator', true], ['research-agent', false]]) {
    const gActor = makeFutureGraph({ includeMarkedRows });

    // Dimension 1: Same-family overlap against dynamic future SEALED_HOLDOUT (2026-12-28..30) -> REJECTED!
    assert.equal(
      await guards.CanRegisterValidationSplit({
        splitId: `gov:split:future-overlap-${actorLabel}`,
        studyRef: 'gov:study:future-clean',
        datasetFamily: FUTURE_FAMILY,
        role: 'inner_dev',
        rangeFrom: '2026-12-28T12:00:00.000Z',
        rangeTo: '2026-12-29T12:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }, { objects: gActor.objects }),
      false,
      `Dim 1 (${actorLabel}): same-family overlap against dynamic future sealed window must be rejected`,
    );

    // Dimension 2: Purge-gap violation (2h before 2026-12-28T00:00Z, inside 8h purgeGapSeconds) -> REJECTED!
    assert.equal(
      await guards.CanRegisterValidationSplit({
        splitId: `gov:split:future-purge-${actorLabel}`,
        studyRef: 'gov:study:future-clean',
        datasetFamily: FUTURE_FAMILY,
        role: 'inner_dev',
        rangeFrom: '2026-12-27T10:00:00.000Z',
        rangeTo: '2026-12-27T22:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }, { objects: gActor.objects }),
      false,
      `Dim 2 (${actorLabel}): purge-gap violation (< 8h before dynamic future sealed window) must be rejected`,
    );

    // Dimension 3: Disjoint non-overlapping window (>= 8h before future protected windows) -> ALLOWED!
    assert.equal(
      await guards.CanRegisterValidationSplit({
        splitId: `gov:split:future-disjoint-${actorLabel}`,
        studyRef: 'gov:study:future-clean',
        datasetFamily: FUTURE_FAMILY,
        role: 'train',
        rangeFrom: '2026-12-20T00:00:00.000Z',
        rangeTo: '2026-12-22T00:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }, { objects: gActor.objects }),
      true,
      `Dim 3 (${actorLabel}): disjoint non-overlapping window with >= 8h purge gap must pass`,
    );

    // Dimension 6: Normal unmarked writes (Study -> Executing, DecisionOutcomeIsVerifiable, clean Directive) PASS with ZERO marked-row reads!
    assert.equal(
      await guards.StudyTransitionIsValid(
        { study: { type: 'Study', id: 'gov:study:future-clean' }, toState: 'Executing' },
        { objects: gActor.objects, principal: { actorOwner: 'operator', owner: 'org:monday' } },
      ),
      true,
      `Dim 6 (${actorLabel}): clean Study -> Executing must pass`,
    );
    assert.equal(
      await guards.DecisionOutcomeIsVerifiable(
        { decision: { type: 'DecisionLog', id: 'dec:future-clean' }, observation: { type: 'DecisionObservation', id: 'obs:future-clean' } },
        { objects: gActor.objects },
      ),
      true,
      `Dim 6 (${actorLabel}): clean DecisionOutcomeIsVerifiable must pass`,
    );
    assert.equal(
      await guards.CanCreateLearningDirective({
        directiveId: `gov:dir:future-clean-${actorLabel}`,
        title: 'Clean Future Directive',
        scope: 'trend_alpha',
        summary: 'Use purged inner_dev window strictly before 2026-12-25T16:00Z.',
        falsifiedClaim: 'Unpurged split works.',
        markings: [],
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      }, { objects: gActor.objects }),
      true,
      `Dim 6 (${actorLabel}): clean unmarked CreateLearningDirective must pass`,
    );
    // Opaque restricted report ID cited in unmarked directive MUST be blocked via restrictedRefDigestsJson WITHOUT reading marked rows!
    assert.equal(
      await guards.CanCreateLearningDirective({
        directiveId: `gov:dir:future-leaks-opaque-${actorLabel}`,
        title: 'Leaks Opaque Restricted ID',
        scope: 'trend_alpha',
        summary: `Observed improvement in ${OPAQUE_RESTRICTED_REPORT_ID} on future window.`,
        falsifiedClaim: 'Baseline failed.',
        markings: [],
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      }, { objects: gActor.objects }),
      false,
      `Dim 6 (${actorLabel}): unmarked directive citing opaque restricted ID must be blocked via boundary restrictedRefDigestsJson`,
    );
    assert.deepEqual(
      gActor.markedRowsRead,
      [],
      `Dim 6 (${actorLabel}): ZERO SEALED_HOLDOUT or FOLD_VALIDATION rows may be read by ANY unmarked write guard`,
    );
  }

  // Dimension 4: Missing / Expired / Incomplete / Tampered / Unauthorized / Newer-Expired-Shadowing projections ALL FAIL CLOSED!
  const expiredBoundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:future-expired',
    datasetFamily: FUTURE_FAMILY,
    boundaryAuthorityProducer: 'proerror77/monday',
    boundaryGeneratedAt: new Date(nowMs - 7200_000).toISOString(),
    boundaryExpiresAt: new Date(nowMs - 3600_000).toISOString(),
    protectedWindows: [FUTURE_SEALED_WINDOW],
  }).validationSplitProperties;
  const incompleteBoundary = {
    ...validBoundary.validationSplitProperties,
    splitId: 'gov:boundary:future-incomplete',
    boundaryCompleteness: 'partial',
  };
  const countMismatchBoundary = {
    ...validBoundary.validationSplitProperties,
    splitId: 'gov:boundary:future-count-mismatch',
    protectedWindowCount: 99,
  };
  const tamperedDigestBoundary = {
    ...validBoundary.validationSplitProperties,
    splitId: 'gov:boundary:future-tampered',
    boundaryIntegrityDigest: '9'.repeat(64),
  };
  const unauthorizedProducerBoundary = {
    ...validBoundary.validationSplitProperties,
    splitId: 'gov:boundary:future-unauth',
    boundaryAuthorityProducer: 'research-agent',
  };

  for (const [label, opts] of [
    ['missing', { boundaryOverride: null }],
    ['expired', { boundaryOverride: expiredBoundary }],
    ['newer-expired-shadowing-older-valid', { boundaryOverride: validBoundary.validationSplitProperties, extraBoundaries: [expiredBoundary] }],
    ['incomplete-partial', { boundaryOverride: incompleteBoundary }],
    ['count-mismatch', { boundaryOverride: countMismatchBoundary }],
    ['tampered-digest', { boundaryOverride: tamperedDigestBoundary }],
    ['unauthorized-producer', { boundaryOverride: unauthorizedProducerBoundary }],
  ]) {
    const gBad = makeFutureGraph({ includeMarkedRows: false, ...opts });
    assert.equal(
      await guards.CanRegisterValidationSplit({
        splitId: `gov:split:bad-${label}`,
        studyRef: 'gov:study:future-clean',
        datasetFamily: FUTURE_FAMILY,
        role: 'train',
        rangeFrom: '2026-12-20T00:00:00.000Z',
        rangeTo: '2026-12-22T00:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      }, { objects: gBad.objects }),
      false,
      `Dim 4 (${label}): CanRegisterValidationSplit must fail closed`,
    );
    assert.equal(
      await guards.StudyTransitionIsValid(
        { study: { type: 'Study', id: 'gov:study:future-clean' }, toState: 'Executing' },
        { objects: gBad.objects, principal: { actorOwner: 'operator', owner: 'org:monday' } },
      ),
      false,
      `Dim 4 (${label}): Study -> Executing must fail closed`,
    );
    assert.equal(
      await guards.DecisionOutcomeIsVerifiable(
        { decision: { type: 'DecisionLog', id: 'dec:future-clean' }, observation: { type: 'DecisionObservation', id: 'obs:future-clean' } },
        { objects: gBad.objects },
      ),
      false,
      `Dim 4 (${label}): DecisionOutcomeIsVerifiable must fail closed`,
    );
    const badInspect = await queries.InspectHoldoutWindow({
      study: { id: 'gov:study:future-clean' },
      datasetFamily: FUTURE_FAMILY,
      rangeFrom: '2026-12-20T00:00:00.000Z',
      rangeTo: '2026-12-22T00:00:00.000Z',
    }, { objects: gBad.objects });
    assert.equal(badInspect.holdoutBlocked, true, `Dim 4 (${label}): InspectHoldoutWindow must fail closed`);
    const badRec = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: new Date(nowMs).toISOString() }, { objects: gBad.objects });
    assert.equal(badRec.totalScheduledStudies, 0, `Dim 4 (${label}): broken boundary family must be excluded from Bandit`);
    assert.equal(badRec.axes.find((a) => a.axis === 'horizon').wins, 0);
  }

  // Dimension 5: Recommendation invariance across BOTH operator (sees marked rows) AND research-agent (MAC hides marked rows)
  const asOfNow = new Date(nowMs).toISOString();
  const gInvBaseResearch = makeFutureGraph({ includeMarkedRows: false });
  const gInvBaseOp = makeFutureGraph({ includeMarkedRows: true });
  // Verify clean baseline before injecting restricted/overlapping/missing-proj/expired-proj records
  const baseResearch = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: asOfNow }, { objects: gInvBaseResearch.objects });
  const baseOp = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: asOfNow }, { objects: gInvBaseOp.objects });
  const sliceRec = (r) => ({
    recommendedAxis: r.recommendedAxis,
    recommendedAllocationMode: r.recommendedAllocationMode,
    ranking: r.ranking,
    rationale: r.rationale,
    actualControlRatio: r.actualControlRatio,
    totalScheduledStudies: r.totalScheduledStudies,
    recalledFeedbackIds: r.recalledFeedbackIds,
    recalledDirectiveIds: r.recalledDirectiveIds,
    axes: r.axes,
  });
  assert.deepEqual(sliceRec(baseOp), sliceRec(baseResearch), 'Dim 5: operator and research-agent must match bit-for-bit on baseline');

  // Inject overlapping future inner_dev report, missing-projection family report, and expired-projection family report into BOTH graphs!
  for (const gInv of [gInvBaseResearch, gInvBaseOp]) {
    await gInv.objects.create({ type: 'Study', id: 'gov:study:future-overlap-inj' }, {
      studyId: 'gov:study:future-overlap-inj',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'model_family',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: FUTURE_FAMILY,
    });
    await gInv.objects.create({ type: 'ValidationSplit', id: 'gov:split:future-overlap-inj' }, {
      splitId: 'gov:split:future-overlap-inj',
      studyRef: 'gov:study:future-overlap-inj',
      datasetFamily: FUTURE_FAMILY,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-28T06:00:00.000Z',
      rangeTo: '2026-12-29T06:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    });
    await gInv.objects.create({ type: 'EvaluationReport', id: 'src:eval:future-overlap-inj' }, {
      evaluatorRole: 'research-agent', reportId: 'src:eval:future-overlap-inj',
      studyRef: 'gov:study:future-overlap-inj',
      splitRef: 'gov:split:future-overlap-inj',
      conclusion: 'meets_objectives',
      metrics: { tradeCount: 50, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 90, netReturnBps: 80, meanNetBps: 80, realizedSlippageBps: 2 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    });
    // Missing boundary family report
    await gInv.objects.create({ type: 'Study', id: 'gov:study:missing-proj-inj' }, {
      studyId: 'gov:study:missing-proj-inj',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'data_readiness',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: 'monday.synthetic_missing_proj.v1',
    });
    await gInv.objects.create({ type: 'ValidationSplit', id: 'gov:split:missing-proj-inj' }, {
      splitId: 'gov:split:missing-proj-inj',
      studyRef: 'gov:study:missing-proj-inj',
      datasetFamily: 'monday.synthetic_missing_proj.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-06-01T00:00:00.000Z',
      rangeTo: '2026-06-15T00:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    });
    await gInv.objects.create({ type: 'EvaluationReport', id: 'src:eval:missing-proj-inj' }, {
      evaluatorRole: 'research-agent', reportId: 'src:eval:missing-proj-inj',
      studyRef: 'gov:study:missing-proj-inj',
      splitRef: 'gov:split:missing-proj-inj',
      conclusion: 'meets_objectives',
      metrics: { tradeCount: 50, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 90, netReturnBps: 80, meanNetBps: 80, realizedSlippageBps: 2 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    });
    // Expired boundary family report
    const expOtherFam = buildProtectedWindowBoundaryPayload({
      boundaryId: 'gov:boundary:expired-other-fam',
      datasetFamily: 'monday.synthetic_expired_proj.v1',
      boundaryAuthorityProducer: 'proerror77/monday',
      boundaryGeneratedAt: new Date(nowMs - 7200_000).toISOString(),
      boundaryExpiresAt: new Date(nowMs - 3600_000).toISOString(),
      protectedWindows: [],
    }).validationSplitProperties;
    await gInv.objects.create({ type: 'ValidationSplit', id: expOtherFam.splitId }, expOtherFam);
    await gInv.objects.create({ type: 'Study', id: 'gov:study:expired-proj-inj' }, {
      studyId: 'gov:study:expired-proj-inj',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: 'monday.synthetic_expired_proj.v1',
    });
    await gInv.objects.create({ type: 'ValidationSplit', id: 'gov:split:expired-proj-inj' }, {
      splitId: 'gov:split:expired-proj-inj',
      studyRef: 'gov:study:expired-proj-inj',
      datasetFamily: 'monday.synthetic_expired_proj.v1',
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-06-01T00:00:00.000Z',
      rangeTo: '2026-06-15T00:00:00.000Z',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    });
    await gInv.objects.create({ type: 'EvaluationReport', id: 'src:eval:expired-proj-inj' }, {
      evaluatorRole: 'research-agent', reportId: 'src:eval:expired-proj-inj',
      studyRef: 'gov:study:expired-proj-inj',
      splitRef: 'gov:split:expired-proj-inj',
      conclusion: 'meets_objectives',
      metrics: { tradeCount: 50, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 90, netReturnBps: 80, meanNetBps: 80, realizedSlippageBps: 2 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    });
  }

  const afterResearch = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: asOfNow }, { objects: gInvBaseResearch.objects });
  const afterOp = await queries.RecommendNextResearchAxis({ paradigm: 'trend_alpha', asOf: asOfNow }, { objects: gInvBaseOp.objects });
  assert.deepEqual(sliceRec(afterResearch), sliceRec(baseResearch), 'Dim 5 (research-agent): restricted/overlapping/missing/expired injections must cause bit-for-bit ZERO change');
  assert.deepEqual(sliceRec(afterOp), sliceRec(baseOp), 'Dim 5 (operator): restricted/overlapping/missing/expired injections must cause bit-for-bit ZERO change');
});

test('Round-7 Blind Review Surgical Fixes: P1-1 rotation digest preservation, P1-2 fail-closed directive guard/recall, P1-3 InspectHoldoutWindow omitted family, P2-1 guard defense-in-depth', async () => {
  const { validateProtectedWindowBoundaryRecord } = await import('../handlers/protected-window-boundary.mjs');
  const nowMs = Date.now();
  const genIso = new Date(nowMs - 60_000).toISOString();
  const expIso = new Date(nowMs + 7 * 86_400_000).toISOString();
  const FAM = 'monday.round7_test.v1';

  // === P1-1: Rotating existing boundary projection omitting optional restrictedRefDigestsJson must preserve valid digest ===
  const gRot = mockGraph({});
  const p1 = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:rotate-test',
    datasetFamily: FAM,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: genIso,
    boundaryExpiresAt: expIso,
    protectedWindows: [
      { windowId: 'src:split:r7-sealed-1', role: 'sealed_holdout', rangeFrom: '2026-12-28T00:00:00.000Z', rangeTo: '2026-12-30T00:00:00.000Z', purgeGapSeconds: 28800 },
    ],
    restrictedRefIds: ['src:eval:opaque-xyz-999'],
  });
  await edits.RegisterProtectedWindowBoundary(p1.actionInput, gRot.context('independent-evaluator'));
  const stored1 = (await gRot.objects.read({ type: 'ValidationSplit', id: 'gov:boundary:rotate-test' })).properties;
  assert.equal(validateProtectedWindowBoundaryRecord(stored1, { nowMs }).ok, true);

  const p2 = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:rotate-test',
    datasetFamily: FAM,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: new Date(nowMs - 30_000).toISOString(),
    boundaryExpiresAt: expIso,
    protectedWindows: [
      { windowId: 'src:split:r7-sealed-1', role: 'sealed_holdout', rangeFrom: '2026-12-28T00:00:00.000Z', rangeTo: '2026-12-30T00:00:00.000Z', purgeGapSeconds: 28800 },
    ],
    restrictedRefIds: [],
  });
  const p2OmitDigests = { ...p2.actionInput };
  delete p2OmitDigests.restrictedRefDigestsJson;
  await edits.RegisterProtectedWindowBoundary(p2OmitDigests, gRot.context('independent-evaluator'));
  const stored2 = (await gRot.objects.read({ type: 'ValidationSplit', id: 'gov:boundary:rotate-test' })).properties;
  assert.equal(stored2.restrictedRefDigestsJson, '[]', 'P1-1: omitting restrictedRefDigestsJson on rotation must overwrite stale digests with []');
  assert.equal(
    validateProtectedWindowBoundaryRecord(stored2, { nowMs }).ok,
    true,
    'P1-1: rotated projection omitting optional restrictedRefDigestsJson must remain digest-valid',
  );

  // === P1-2: CanCreateLearningDirective & ListEligibleResearchFeedback fail closed on corrupted/missing/expired boundary ===
  const mkDirectiveGraph = (boundaryProps) => mockGraph({
    'Study:gov:study:r7-f1': {
      studyId: 'gov:study:r7-f1',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'horizon',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: FAM,
    },
    'LearningDirective:gov:dir:r7-leaks-opaque': {
      directiveId: 'gov:dir:r7-leaks-opaque',
      status: 'active',
      title: 'Directive citing opaque report & study',
      scope: 'trend_alpha',
      summary: 'Observed in gov:study:r7-f1 report src:eval:opaque-xyz-999.',
      falsifiedClaim: 'Old rule failed.',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    'LearningDirective:gov:dir:r7-opaque-only': {
      directiveId: 'gov:dir:r7-opaque-only',
      status: 'active',
      title: 'Directive citing opaque report only',
      scope: 'trend_alpha',
      summary: 'Observed in report src:eval:opaque-xyz-999.',
      falsifiedClaim: 'Old rule failed.',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    },
    ...(boundaryProps ? { [`ValidationSplit:${boundaryProps.splitId}`]: boundaryProps } : {}),
  });

  // (a) Corrupted projection -> CanCreateLearningDirective returns false AND ListEligibleResearchFeedback quarantines BOTH directives!
  const corruptedBoundary = {
    ...p1.validationSplitProperties,
    boundaryIntegrityDigest: 'f'.repeat(64),
  };
  const gCorrupt = mkDirectiveGraph(corruptedBoundary);
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:r7-write-corrupt',
      title: 'Write under corrupted projection',
      scope: 'trend_alpha',
      summary: 'Cites src:eval:opaque-xyz-999 and gov:study:r7-f1.',
      falsifiedClaim: 'Claim',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    }, { objects: gCorrupt.objects }),
    false,
    'P1-2: CanCreateLearningDirective must fail closed when any boundary projection is corrupted',
  );
  const fbCorrupt = await queries.ListEligibleResearchFeedback({ paradigm: 'trend_alpha' }, { objects: gCorrupt.objects });
  assert.deepEqual(fbCorrupt.recalledDirectiveIds, [], 'P1-2: corrupted boundary projection must quarantine active directives in research-agent view');
  assert.equal(fbCorrupt.containmentAudit.quarantinedDirectiveCount, 2);

  // (b) Missing projection -> CanCreateLearningDirective citing gov:study:r7-f1 returns false AND ListEligibleResearchFeedback quarantines gov:dir:r7-leaks-opaque!
  const gMissing = mkDirectiveGraph(null);
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:r7-write-missing',
      title: 'Write under missing projection',
      scope: 'trend_alpha',
      summary: 'Based on gov:study:r7-f1 findings.',
      falsifiedClaim: 'Claim',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    }, { objects: gMissing.objects }),
    false,
    'P1-2: CanCreateLearningDirective citing Study with missing boundary projection must fail closed',
  );
  const fbMissing = await queries.ListEligibleResearchFeedback({ paradigm: 'trend_alpha' }, { objects: gMissing.objects });
  assert.equal(
    fbMissing.recalledDirectiveIds.includes('gov:dir:r7-leaks-opaque'),
    false,
    'P1-2: directive citing Study with missing boundary projection must be quarantined from recall',
  );

  // (c) Expired projection -> CanCreateLearningDirective citing gov:study:r7-f1 returns false AND ListEligibleResearchFeedback quarantines gov:dir:r7-leaks-opaque!
  const expiredBoundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:r7-expired',
    datasetFamily: FAM,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: new Date(nowMs - 7200_000).toISOString(),
    boundaryExpiresAt: new Date(nowMs - 3600_000).toISOString(),
    protectedWindows: [],
    restrictedRefIds: [],
  }).validationSplitProperties;
  const gExpired = mkDirectiveGraph(expiredBoundary);
  assert.equal(
    await guards.CanCreateLearningDirective({
      directiveId: 'gov:dir:r7-write-expired',
      title: 'Write under expired projection',
      scope: 'trend_alpha',
      summary: 'Based on gov:study:r7-f1 and src:eval:opaque-brand-new-after-expiry.',
      falsifiedClaim: 'Claim',
      markings: [],
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    }, { objects: gExpired.objects }),
    false,
    'P1-2: CanCreateLearningDirective citing Study with expired boundary projection must fail closed',
  );
  const fbExpired = await queries.ListEligibleResearchFeedback({ paradigm: 'trend_alpha' }, { objects: gExpired.objects });
  assert.equal(
    fbExpired.recalledDirectiveIds.includes('gov:dir:r7-leaks-opaque'),
    false,
    'P1-2: directive citing Study with expired boundary projection must be quarantined from recall',
  );

  // === P1-3: InspectHoldoutWindow omitting datasetFamily with zero boundary projections must FAIL CLOSED ===
  const gNoProj = mockGraph({
    'Study:gov:study:r7-nofam': { studyId: 'gov:study:r7-nofam', paradigm: 'trend_alpha', state: 'Planning' },
  });
  const noFamInspect = await queries.InspectHoldoutWindow({
    study: { id: 'gov:study:r7-nofam' },
    rangeFrom: '2026-12-28T00:00:00.000Z',
    rangeTo: '2026-12-29T00:00:00.000Z',
  }, { objects: gNoProj.objects });
  assert.equal(noFamInspect.holdoutBlocked, true, 'P1-3: InspectHoldoutWindow omitting datasetFamily with zero projections must fail closed');
  assert.equal(noFamInspect.boundaryProjection.ok, false);
  assert.equal(noFamInspect.boundaryProjection.reason, 'missing_boundary_projection');
  assert.equal(noFamInspect.boundaryProjection.projectionCount, 0);

  // === P2-1: Defense-in-depth principal allowlist & explicit boundary_projection rejection in CanRegisterValidationSplit ===
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(p1.actionInput, { principal: { actorOwner: 'portfolio-risk-agent' } }),
    false,
    'P2-1: CanRegisterProtectedWindowBoundary must reject non-allowlisted principal portfolio-risk-agent',
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(p1.actionInput, { principal: { actorOwner: 'research-agent' } }),
    false,
    'P2-1: CanRegisterProtectedWindowBoundary must reject research-agent',
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(p1.actionInput, { principal: { owner: 'org:monday' } }),
    false,
    'P2-1: CanRegisterProtectedWindowBoundary must reject shared org: principal',
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(p1.actionInput, { principal: { actorOwner: 'operator' } }),
    true,
    'P2-1: CanRegisterProtectedWindowBoundary must allow operator',
  );
  assert.equal(
    await guards.CanRegisterProtectedWindowBoundary(p1.actionInput, { principal: { actorOwner: 'independent-evaluator' } }),
    true,
    'P2-1: CanRegisterProtectedWindowBoundary must allow independent-evaluator',
  );
  assert.equal(
    await guards.CanRegisterValidationSplit({
      splitId: 'gov:split:r7-forged-boundary',
      studyRef: 'gov:study:r7-f1',
      datasetFamily: FAM,
      role: 'boundary_projection',
      rangeFrom: '2026-12-20T00:00:00.000Z',
      rangeTo: '2026-12-22T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }, { objects: gMissing.objects }),
    false,
    'P2-1: CanRegisterValidationSplit must explicitly reject role=boundary_projection',
  );
});

test('P1 Research Knowledge Network: 3-stage containment, corpus-invariant semantic ranking, guarded hop-by-hop expansion, PIT time-travel, and Research Agent diff', async () => {
  const {
    buildNextStudyExecutionInputWithKnowledgeRecall,
    planNonSlidingFundingSplits,
    selectNextFundingStudyInput,
    selectNextFundingStudyInputWithKnowledgeRecall,
  } = await import('../../research-pipeline/v3-rsi/funding-outerloop-runner.mjs');

  const FAM = 'monday.funding_lake.v1';
  const asOf = '2026-12-25T12:00:00.000Z';
  const asOfEarlier = '2026-12-21T21:45:00.000Z';
  const asOfLater = '2026-12-25T18:00:00.000Z';
  const futureIso = '2026-12-25T15:00:00.000Z';
  const opaqueRestrictedId = 'src:eval:p1-unit-opaque-77665544';

  const boundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:p1-unit-funding',
    datasetFamily: FAM,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: '2026-12-21T20:00:00.000Z',
    boundaryExpiresAt: '2027-01-25T00:00:00.000Z',
    protectedWindows: [
      {
        windowId: 'w-r1-sealed',
        role: 'sealed_holdout',
        rangeFrom: '2026-12-22T02:28:47.439Z',
        rangeTo: '2026-12-23T06:28:47.439Z',
        purgeGapSeconds: 28800,
      },
    ],
    restrictedRefIds: [
      'src:split:p1-unit-sealed',
      'src:eval:p1-unit-sealed',
      opaqueRestrictedId,
    ],
  }).validationSplitProperties;

  const baseEntries = {
    'ValidationSplit:gov:boundary:p1-unit-funding': boundary,
    'LearningDirective:gov:dir:p1-unit-clean': {
      directiveId: 'gov:dir:p1-unit-clean',
      title: 'Funding Carry Pre-All-Costs Maker Discipline',
      status: 'active',
      scope: 'cross_arb_carry, funding_lake_outerloop',
      summary: 'Enforce pre_all_costs accounting and avoid wide-spread 8h taker fees.',
      falsifiedClaim: 'Arm0_Unguided_Taker_8h beats friction under VIP0 taker fees.',
      recordedBy: 'operator',
      recordedAt: '2026-12-21T21:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'Study:gov:study:p1-unit-r1': {
      studyId: 'gov:study:p1-unit-r1',
      title: 'Funding R1 Unsealed Tier-A Maker H5 Study',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: FAM,
      problem: 'Test 2h PostOnly Maker H5 vs 8h Taker Arm0 under pre_all_costs.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      periodFrom: '2026-12-17T17:09:39.050Z',
      periodTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      state: 'Concluded',
    },
    'Study:gov:study:p1-unit-synth-ce': {
      studyId: 'gov:study:p1-unit-synth-ce',
      title: '[SYNTHETIC COUNTER-EXAMPLE] Taker Sweep Failure',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: FAM,
      problem: 'synthetic_counterexample: test aggressive 8h taker sweep H9_Synthetic_TakerSweep_8h.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      periodFrom: '2026-12-16T10:00:00.000Z',
      periodTo: '2026-12-17T16:30:00.000Z',
      knownAt: '2026-12-21T22:00:00.000Z',
      state: 'Concluded',
    },
    'ValidationSplit:gov:split:p1-unit-r1:dev': {
      splitId: 'gov:split:p1-unit-r1:dev',
      title: 'R1 Inner-Dev',
      studyRef: 'gov:study:p1-unit-r1',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'ValidationSplit:gov:split:p1-unit-synth:dev': {
      splitId: 'gov:split:p1-unit-synth:dev',
      title: 'Synth Counter-Example Inner-Dev',
      studyRef: 'gov:study:p1-unit-synth-ce',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-17T06:30:00.000Z',
      rangeTo: '2026-12-17T16:30:00.000Z',
      knownAt: '2026-12-21T22:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'PlaybookProgram:gov:prog:p1-unit-anchor': {
      programId: 'gov:prog:p1-unit-anchor',
      title: 'Arm0_Unguided_Taker_8h Anchor',
      archetype: 'SynchronizedMultiLeg',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_outerloop',
      isBaselineAnchor: true,
      studyRef: 'gov:study:p1-unit-r1',
      objective: 'Baseline 8h taker funding carry anchor.',
      strategyConfigJson: JSON.stringify({ arm: 'Arm0_Unguided_Taker_8h', legMode: 'taker' }),
      codeDigest: 'a'.repeat(64),
      targetUnderlyingRefs: ['src:underlying:BTC', 'src:underlying:ETH'],
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      knownAt: '2026-12-21T21:30:00.000Z',
    },
    'PlaybookProgram:gov:prog:p1-unit-h5': {
      programId: 'gov:prog:p1-unit-h5',
      title: 'H5_PyTorch_GatedMLP_CUDA_Maker_2h Challenger',
      archetype: 'SynchronizedMultiLeg',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_outerloop',
      isBaselineAnchor: false,
      studyRef: 'gov:study:p1-unit-r1',
      baselineProgramRef: 'gov:prog:p1-unit-anchor',
      objective: '2h PostOnly maker funding carry challenger.',
      strategyConfigJson: JSON.stringify({ arm: 'H5_PyTorch_GatedMLP_CUDA_Maker_2h', legMode: 'maker' }),
      codeDigest: 'b'.repeat(64),
      targetUnderlyingRefs: ['src:underlying:BTC', 'src:underlying:ETH'],
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      knownAt: '2026-12-21T21:30:00.000Z',
    },
    'PlaybookProgram:gov:prog:p1-unit-synth-fail': {
      programId: 'gov:prog:p1-unit-synth-fail',
      title: '[SYNTHETIC] H9_Synthetic_TakerSweep_8h',
      archetype: 'SynchronizedMultiLeg',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_outerloop',
      isBaselineAnchor: false,
      studyRef: 'gov:study:p1-unit-synth-ce',
      baselineProgramRef: 'gov:prog:p1-unit-anchor',
      objective: 'Synthetic counter-example taker sweep arm.',
      strategyConfigJson: JSON.stringify({ arm: 'H9_Synthetic_TakerSweep_8h', legMode: 'taker', synthetic: true }),
      codeDigest: 'c'.repeat(64),
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      knownAt: '2026-12-21T22:00:00.000Z',
    },
    'EvaluationReport:src:eval:p1-unit-r1-win': {
      reportId: 'src:eval:p1-unit-r1-win',
      title: 'R1 H5_PyTorch_GatedMLP_CUDA_Maker_2h Pre-All-Costs Winner (+38.1104 bps)',
      studyRef: 'gov:study:p1-unit-r1',
      programRef: 'gov:prog:p1-unit-h5',
      splitRef: 'gov:split:p1-unit-r1:dev',
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      knownAt: '2026-12-21T21:35:00.000Z',
      metrics: {
        tradeCount: 15, winRate: 0.6, meanNetBps: 38.1104, netReturnBps: 38.1104,
        grossReturnBps: 48.1104, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 2.0, maxDrawdownPct: 0.3464,
      },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      evidenceDigest: '1'.repeat(64),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'EvaluationReport:src:eval:p1-unit-r1-arm0-fail': {
      reportId: 'src:eval:p1-unit-r1-arm0-fail',
      title: 'R2 Arm0_Unguided_Taker_8h Pre-All-Costs Failure (-36.7515 bps)',
      studyRef: 'gov:study:p1-unit-r1',
      programRef: 'gov:prog:p1-unit-anchor',
      splitRef: 'gov:split:p1-unit-r1:dev',
      conclusion: 'does_not_meet',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      knownAt: '2026-12-21T22:10:00.000Z',
      metrics: {
        tradeCount: 54, winRate: 0.1481, meanNetBps: -36.7515, netReturnBps: -36.7515,
        grossReturnBps: -3.55, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 11.7385, maxDrawdownPct: 2.166,
      },
      costBreakdown: { venueFeeBps: 21.463, slippageBps: 11.7385, totalCostBps: 33.2015, coverage: 'complete' },
      evidenceDigest: '2'.repeat(64),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'EvaluationReport:src:eval:p1-unit-synth-fail': {
      reportId: 'src:eval:p1-unit-synth-fail',
      title: '[SYNTHETIC COUNTER-EXAMPLE] H9_Synthetic_TakerSweep_8h Failure (-28.50 bps)',
      studyRef: 'gov:study:p1-unit-synth-ce',
      programRef: 'gov:prog:p1-unit-synth-fail',
      splitRef: 'gov:split:p1-unit-synth:dev',
      conclusion: 'does_not_meet',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      knownAt: '2026-12-21T22:15:00.000Z',
      metrics: {
        tradeCount: 30, winRate: 0.2, meanNetBps: -28.5, netReturnBps: -28.5,
        grossReturnBps: 6.5, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 13.5, maxDrawdownPct: 2.4,
      },
      costBreakdown: { venueFeeBps: 21.5, slippageBps: 13.5, totalCostBps: 35.0, coverage: 'complete' },
      evidenceDigest: '3'.repeat(64),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'DecisionObservation:src:obs:p1-unit-r1': {
      id: 'src:obs:p1-unit-r1',
      decisionId: 'gov:dec:p1-unit-r1',
      observationDomain: 'research_evaluation',
      studyRef: 'gov:study:p1-unit-r1',
      evaluationReportRef: 'src:eval:p1-unit-r1-win',
      splitRef: 'gov:split:p1-unit-r1:dev',
      observedAt: '2026-12-21T21:40:00.000Z',
      evidence: 'live_readonly',
      metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464, tradeCount: 15 },
    },
    'DecisionLog:gov:dec:p1-unit-r1': {
      id: 'gov:dec:p1-unit-r1',
      name: 'Funding R1 H5 Maker Decision',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:p1-unit-r1',
      evaluationReportRef: 'src:eval:p1-unit-r1-win',
      splitRef: 'gov:split:p1-unit-r1:dev',
      observationRef: 'src:obs:p1-unit-r1',
      state: 'verified',
      approvedAt: '2026-12-21T21:32:00.000Z',
      judgment: { reason: 'Use 2h PostOnly Maker H5', expectedMetrics: { minMeanNetBps: 5.0 } },
      outcome: {
        assessment: 'supported',
        lesson: 'Maker H5 delivered +38.1104 bps net after full 10.0 bps cost.',
        appliesWhen: 'cross_arb_carry funding_lake unsealed inner_dev',
        observationRevision: 1,
        observationDigest: '4'.repeat(64),
        reviewer: 'independent-evaluator',
        reviewedAt: '2026-12-21T22:05:00.000Z',
      },
    },
    'DecisionObservation:src:obs:p1-unit-synth': {
      id: 'src:obs:p1-unit-synth',
      decisionId: 'gov:dec:p1-unit-synth',
      observationDomain: 'research_evaluation',
      studyRef: 'gov:study:p1-unit-synth-ce',
      evaluationReportRef: 'src:eval:p1-unit-synth-fail',
      splitRef: 'gov:split:p1-unit-synth:dev',
      observedAt: '2026-12-21T22:20:00.000Z',
      evidence: 'synthetic',
      metrics: { meanNetBps: -28.5, maxDrawdownPct: 2.4, tradeCount: 30 },
    },
    'DecisionLog:gov:dec:p1-unit-synth': {
      id: 'gov:dec:p1-unit-synth',
      name: '[SYNTHETIC COUNTER-EXAMPLE] H9 Taker Sweep Refuted Decision',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:p1-unit-synth-ce',
      evaluationReportRef: 'src:eval:p1-unit-synth-fail',
      splitRef: 'gov:split:p1-unit-synth:dev',
      observationRef: 'src:obs:p1-unit-synth',
      state: 'verified',
      approvedAt: '2026-12-21T22:16:00.000Z',
      judgment: { reason: 'Synthetic test of H9_Synthetic_TakerSweep_8h', expectedMetrics: { minMeanNetBps: 5.0 } },
      outcome: {
        assessment: 'refuted',
        lesson: 'Synthetic H9_Synthetic_TakerSweep_8h failed at -28.50 bps under 35.0 bps friction.',
        appliesWhen: 'cross_arb_carry synthetic_counterexample high_spread_taker',
        observationRevision: 1,
        observationDigest: '5'.repeat(64),
        reviewer: 'independent-evaluator',
        reviewedAt: '2026-12-21T22:25:00.000Z',
      },
    },
  };

  // 1. Fail closed on missing or malformed asOf
  const gBase = mockGraph(baseEntries);
  await assert.rejects(() => queries.QueryResearchKnowledgeNetwork({ queryText: 'funding' }, { objects: gBase.objects }));
  await assert.rejects(() => queries.QueryResearchKnowledgeNetwork({ asOf: 'invalid', queryText: 'funding' }, { objects: gBase.objects }));

  // 2. Clean baseline recall & all 5 dimensions (default includeContainmentAudit=false!)
  const qParams = {
    asOf,
    queryText: 'funding carry maker vs taker spread slippage pre_all_costs cost_decision_rule',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'cost_decision_rule',
    datasetFamily: FAM,
    topK: 10,
    maxHops: 3,
  };
  const researchCtx = (g) => ({ objects: g.objects, principal: { role: 'research-agent', actorOwner: 'research-agent' } });
  const operatorCtx = (g) => ({ objects: g.objects, principal: { role: 'operator', actorOwner: 'operator' } });

  const baseRes = await queries.QueryResearchKnowledgeNetwork(qParams, researchCtx(gBase));
  const baseRaw = JSON.stringify(baseRes);
  assert.equal(baseRes.lineageVerification.containmentAudit, undefined, 'P0-1: default query must omit containmentAudit');
  assert.equal(baseRes.uncertainty.tierBApproxExcludedCount, undefined, 'P0-1: uncertainty must NEVER expose tierBApproxExcludedCount');
  assert.deepEqual(baseRes.containmentOrdering, [
    'stage1_permissions_mac_boundary_pit_filter',
    'stage2_permitted_pool_semantic_ranking',
    'stage3_guarded_hop_by_hop_expansion',
  ]);
  assert.equal(baseRes.supportingEvidence.length, 1);
  assert.equal(baseRes.counterExamples.length, 3);
  assert.equal(baseRes.uncertainty.historicalVerifiedSampleCount, 2);
  assert.equal(baseRes.uncertainty.syntheticCounterExampleCount, 1);
  assert.equal(baseRes.uncertainty.historicalVerifiedTrades, 69, 'P1-1: historicalVerifiedTrades must sum only historical_verified reports (15+54=69)');
  assert.equal(baseRes.uncertainty.syntheticTrades, 30, 'P1-1: syntheticTrades must be tracked separately (30)');
  assert.equal(baseRes.uncertainty.totalTrades, 69, 'P1-1: totalTrades must equal historicalVerifiedTrades (69)');
  assert.ok(baseRes.uncertainty.metadataGaps.includes('low_aggregate_trade_count_lt_100'));
  assert.ok(baseRes.uncertainty.metadataGaps.includes('missing_explicit_applicable_regimes_metadata'));
  assert.deepEqual(baseRes.researchGuidance.excludedFailureArms, ['Arm0_Unguided_Taker_8h'], 'P1-1: real excludedFailureArms must exclude synthetic arm');
  assert.deepEqual(baseRes.researchGuidance.syntheticExcludedArms, ['H9_Synthetic_TakerSweep_8h'], 'P1-1: synthetic excluded arm must be segregated');
  assert.ok(baseRes.researchGuidance.recommendedHypothesisConstraints.some((c) => c.includes('33.2015 bps')));
  assert.equal(baseRes.researchGuidance.recommendedHypothesisConstraints.some((c) => c.includes('35 bps')), false);
  assert.ok(baseRes.evidencePaths.some((p) => p.hopCount >= 2 && p.allHopsPitVerified && p.allHopsContainmentVerified));
  for (const item of [...baseRes.similarHypotheses, ...baseRes.supportingEvidence, ...baseRes.counterExamples, ...baseRes.historicalFailures]) {
    assert.ok(Array.isArray(item.evidencePathIds), 'P2-1: items must reference top-level evidencePaths via evidencePathIds');
    assert.equal(item.evidencePaths, undefined, 'P2-1: items must NOT duplicate full evidencePaths');
  }

  // 3. Inject EVERY restricted, contaminated, opaque-ID, multi-hop laundered, cycle, Tier-B approx,
  //    unknown-source, unlinked Paper, future (> asOf), and null-timestamp record -> BIT-FOR-BIT ZERO CHANGE!
  const poisonedEntries = {
    ...baseEntries,
    // Guarded Stage-3 hop check: clean PlaybookProgram pointing primaryEvaluationRef to SEALED_HOLDOUT must block that hop!
    'PlaybookProgram:gov:prog:p1-unit-h5': {
      ...baseEntries['PlaybookProgram:gov:prog:p1-unit-h5'],
      primaryEvaluationRef: 'src:eval:p1-unit-sealed',
    },
    'ValidationSplit:src:split:p1-unit-sealed': {
      splitId: 'src:split:p1-unit-sealed', studyRef: 'gov:study:p1-unit-r1', datasetFamily: FAM,
      role: 'sealed_holdout', frozen: true, rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z',
      knownAt: '2026-12-23T07:00:00.000Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] }, markings: ['SEALED_HOLDOUT'],
    },
    'EvaluationReport:src:eval:p1-unit-sealed': {
      reportId: 'src:eval:p1-unit-sealed', title: 'Funding Carry Maker Taker Spread SEALED_HOLDOUT Bait',
      studyRef: 'gov:study:p1-unit-r1', splitRef: 'src:split:p1-unit-sealed', conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator', protocolVersion: 'monday.eval.v3.6', knownAt: '2026-12-23T07:00:00.000Z',
      metrics: { tradeCount: 200, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 210, netReturnBps: 200, meanNetBps: 200, realizedSlippageBps: 2, maxDrawdownPct: 0.1 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      evidenceDigest: 'e'.repeat(64), dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] }, markings: ['SEALED_HOLDOUT'],
    },
    'EvaluationReport:src:eval:p1-unit-fold': {
      reportId: 'src:eval:p1-unit-fold', title: 'Funding Carry FOLD_VALIDATION Bait',
      studyRef: 'gov:study:p1-unit-r1', splitRef: 'gov:split:p1-unit-r1:dev', conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator', protocolVersion: 'monday.eval.v3.6', knownAt: '2026-12-21T22:00:00.000Z',
      metrics: { tradeCount: 100, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 110, netReturnBps: 100, meanNetBps: 100, realizedSlippageBps: 2, maxDrawdownPct: 0.1 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      evidenceDigest: 'f'.repeat(64), dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] }, markings: ['FOLD_VALIDATION'],
    },
    'EvaluationReport:src:eval:p1-unit-launder-hop1': {
      reportId: 'src:eval:p1-unit-launder-hop1', title: 'Funding Carry Maker Launder Hop 1',
      studyRef: 'gov:study:p1-unit-r1', splitRef: 'gov:split:p1-unit-r1:dev', restatesReportId: 'src:eval:p1-unit-fold',
      conclusion: 'meets_objectives', evaluatorRole: 'independent-evaluator', protocolVersion: 'monday.eval.v3.6', knownAt: '2026-12-21T22:01:00.000Z',
      metrics: { tradeCount: 100, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 110, netReturnBps: 100, meanNetBps: 100, realizedSlippageBps: 2, maxDrawdownPct: 0.1 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      evidenceDigest: '7'.repeat(64), dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'EvaluationReport:src:eval:p1-unit-launder-hop2': {
      reportId: 'src:eval:p1-unit-launder-hop2', title: 'Funding Carry Maker Launder Hop 2',
      studyRef: 'gov:study:p1-unit-r1', splitRef: 'gov:split:p1-unit-r1:dev', restatesReportId: 'src:eval:p1-unit-launder-hop1',
      conclusion: 'meets_objectives', evaluatorRole: 'independent-evaluator', protocolVersion: 'monday.eval.v3.6', knownAt: '2026-12-21T22:02:00.000Z',
      metrics: { tradeCount: 100, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 110, netReturnBps: 100, meanNetBps: 100, realizedSlippageBps: 2, maxDrawdownPct: 0.1 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      evidenceDigest: '8'.repeat(64), dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'EvaluationReport:src:eval:p1-unit-tier-b-approx': {
      reportId: 'src:eval:p1-unit-tier-b-approx', title: 'Tier-B Approx Spread Bound Report',
      studyRef: 'gov:study:p1-unit-r1', splitRef: 'gov:split:p1-unit-r1:dev',
      reconciliationMethod: 'unsealed_train_parity_plus_model_algebra_no_sealed_read:approx_spread_bound',
      conclusion: 'meets_objectives', evaluatorRole: 'independent-evaluator', protocolVersion: 'monday.eval.v3.6', knownAt: '2026-12-21T22:00:00.000Z',
      metrics: { tradeCount: 50, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 80, netReturnBps: 70, meanNetBps: 70, realizedSlippageBps: 2, maxDrawdownPct: 0.2 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      evidenceDigest: '9'.repeat(64), dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'LearningDirective:gov:dir:p1-unit-opaque-leak': {
      directiveId: 'gov:dir:p1-unit-opaque-leak', title: 'Opaque Ref Directive', status: 'active',
      scope: 'cross_arb_carry', summary: `Cites opaque restricted ${opaqueRestrictedId}.`, falsifiedClaim: 'None',
      recordedBy: 'operator', recordedAt: '2026-12-21T21:10:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'DecisionObservation:src:obs:p1-unit-paper': {
      id: 'src:obs:p1-unit-paper', decisionId: 'gov:dec:p1-unit-r1', observationDomain: 'trading_pnl',
      mandateRef: 'src:mandate:paper-1', observedAt: '2026-12-21T22:00:00.000Z', evidence: 'live_readonly',
      metrics: { meanNetBps: 500 },
    },
    // Future & null-timestamp PIT injections
    'Study:gov:study:p1-unit-future': {
      studyId: 'gov:study:p1-unit-future', title: 'Future Clean Funding Maker Calibration Study',
      owner: 'research-agent', paradigm: 'cross_arb_carry', hypothesisAxis: 'calibration', researchAllocationMode: 'bandit_guided',
      datasetFamily: FAM, problem: 'Future funding carry maker calibration.', targetMetric: 'meanNetBps', targetThreshold: 5.0,
      periodFrom: '2026-12-17T17:09:39.050Z', periodTo: '2026-12-20T20:00:00.000Z', knownAt: futureIso, state: 'Concluded',
    },
    'ValidationSplit:gov:split:p1-unit-future:dev': {
      splitId: 'gov:split:p1-unit-future:dev', title: 'Future Clean Dev Split',
      studyRef: 'gov:study:p1-unit-future', datasetFamily: FAM, role: 'inner_dev', frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z', rangeTo: '2026-12-20T20:00:00.000Z', knownAt: futureIso,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'Study:gov:study:p1-unit-bad-splits': {
      studyId: 'gov:study:p1-unit-bad-splits', title: 'Funding Carry Study With Already-Existing Future RangeTo Split',
      owner: 'research-agent', paradigm: 'cross_arb_carry', hypothesisAxis: 'calibration', researchAllocationMode: 'bandit_guided',
      datasetFamily: FAM, problem: 'Funding carry maker study tainted by already-existing rangeTo > asOf split.',
      targetMetric: 'meanNetBps', targetThreshold: 5.0,
      periodFrom: '2026-12-17T17:09:39.050Z', periodTo: '2026-12-20T20:00:00.000Z', knownAt: '2026-12-21T21:30:00.000Z', state: 'Concluded',
    },
    'ValidationSplit:src:split:p1-unit-future-rangeto': {
      splitId: 'src:split:p1-unit-future-rangeto', title: 'Future RangeTo Split',
      studyRef: 'gov:study:p1-unit-bad-splits', datasetFamily: FAM, role: 'inner_dev', frozen: true,
      rangeFrom: '2026-12-29T00:00:00.000Z', rangeTo: '2026-12-30T00:00:00.000Z', knownAt: '2026-12-21T21:30:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'EvaluationReport:src:eval:p1-unit-future-clean': {
      reportId: 'src:eval:p1-unit-future-clean', title: 'Future Clean Funding Maker Report (+60 bps)',
      studyRef: 'gov:study:p1-unit-future', splitRef: 'gov:split:p1-unit-future:dev', conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator', protocolVersion: 'monday.eval.v3.6', knownAt: futureIso,
      metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 70, netReturnBps: 60, meanNetBps: 60, realizedSlippageBps: 2, maxDrawdownPct: 0.2 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      evidenceDigest: '6'.repeat(64), dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'EvaluationReport:src:eval:p1-unit-null-ts': {
      reportId: 'src:eval:p1-unit-null-ts', title: 'Missing Timestamp Report Bait',
      studyRef: 'gov:study:p1-unit-r1', splitRef: 'gov:split:p1-unit-r1:dev', conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator', protocolVersion: 'monday.eval.v3.6',
      metrics: { tradeCount: 25, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 70, netReturnBps: 60, meanNetBps: 60, realizedSlippageBps: 2, maxDrawdownPct: 0.2 },
      costBreakdown: { venueFeeBps: 8, slippageBps: 2, totalCostBps: 10, coverage: 'complete' },
      evidenceDigest: 'a'.repeat(64), dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    'LearningDirective:gov:dir:p1-unit-future': {
      directiveId: 'gov:dir:p1-unit-future', title: 'Future Clean Directive', status: 'active',
      scope: 'cross_arb_carry', summary: 'Future constraint recorded after asOf.', falsifiedClaim: 'Future claim',
      recordedBy: 'operator', recordedAt: futureIso,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
  };
  const gPoison = mockGraph(poisonedEntries);
  const poisonRes = await queries.QueryResearchKnowledgeNetwork(qParams, researchCtx(gPoison));
  assert.equal(
    JSON.stringify(poisonRes),
    baseRaw,
    'P0-1: Stage-1 pre-filter must make the FULL RAW JSON response BIT-FOR-BIT invariant (ZERO stripping!)',
  );
  // research-agent requesting includeContainmentAudit: true MUST still be denied and remain bit-for-bit identical!
  const poisonResAuditAttempt = await queries.QueryResearchKnowledgeNetwork(
    { ...qParams, includeContainmentAudit: true },
    researchCtx(gPoison),
  );
  assert.equal(poisonResAuditAttempt.lineageVerification.containmentAudit, undefined, 'P0-1: research-agent must NEVER receive containmentAudit');
  assert.equal(JSON.stringify(poisonResAuditAttempt), baseRaw, 'P0-1: research-agent with includeContainmentAudit=true must remain RAW JSON bit-for-bit invariant');

  // Privileged operator default call is ALSO RAW JSON bit-for-bit invariant!
  const poisonOpDefault = await queries.QueryResearchKnowledgeNetwork(qParams, operatorCtx(gPoison));
  assert.equal(JSON.stringify(poisonOpDefault), baseRaw, 'P0-1: operator default call must also be RAW JSON bit-for-bit invariant');

  // Privileged operator explicitly opting into includeContainmentAudit: true DOES receive containmentAudit (with blockedHops & tierBApproxExcludedCount)!
  const poisonOpAudit = await queries.QueryResearchKnowledgeNetwork(
    { ...qParams, includeContainmentAudit: true },
    operatorCtx(gPoison),
  );
  assert.ok(poisonOpAudit.lineageVerification.containmentAudit.stage1RejectedCounts.blockedHops >= 1, 'Stage-3 must block hop to SEALED_HOLDOUT primaryEvaluationRef');
  assert.equal(poisonOpAudit.lineageVerification.containmentAudit.tierBApproxExcludedCount, 1);
  assert.equal(poisonOpAudit.uncertainty.tierBApproxExcludedCount, undefined, 'P0-1: uncertainty must NEVER expose tierBApproxExcludedCount even for operator');

  // 4. PIT time-travel: earlier asOf blocks decision verified at 22:05Z; later asOf admits ONLY clean future records!
  const earlierRes = await queries.QueryResearchKnowledgeNetwork({ ...qParams, asOf: asOfEarlier }, researchCtx(gPoison));
  assert.equal(earlierRes.supportingEvidence.some((e) => e.decisionLogId === 'gov:dec:p1-unit-r1'), false, 'Decision verified after asOfEarlier must NOT appear as verified');
  assert.equal(earlierRes.counterExamples.some((e) => e.decisionLogId === 'gov:dec:p1-unit-synth'), false, 'Synthetic decision verified after asOfEarlier must NOT appear');

  const laterRes = await queries.QueryResearchKnowledgeNetwork({ ...qParams, asOf: asOfLater }, researchCtx(gPoison));
  assert.ok(laterRes.supportingEvidence.some((e) => e.evaluationReportId === 'src:eval:p1-unit-future-clean'), 'Clean future report must appear once asOf >= knownAt');
  assert.ok(laterRes.researchGuidance.requiredDirectives.includes('gov:dir:p1-unit-future'), 'Clean future directive must appear once asOf >= recordedAt');
  assert.equal(laterRes.supportingEvidence.some((e) => e.evaluationReportId === 'src:eval:p1-unit-null-ts'), false, 'Null-timestamp report must remain blocked at later asOf');
  assert.equal(laterRes.supportingEvidence.some((e) => e.evaluationReportId === 'src:eval:p1-unit-sealed'), false, 'SEALED_HOLDOUT report must remain blocked at later asOf');

  // 5. Research Agent live planner consumer (P0 + P1) produces deterministic diff vs P0-only withoutKnowledgeRecall
  const mockClient = {
    async call(fnName, args) {
      return queries[fnName](args, researchCtx(gPoison));
    },
  };
  const planned = await selectNextFundingStudyInputWithKnowledgeRecall({
    foundryClient: mockClient,
    paradigm: 'cross_arb_carry',
    asOf,
    queryText: qParams.queryText,
    datasetFamily: FAM,
    studyId: 'gov:study:p1-unit-next',
    cycleStamp: '20261225T120000Z',
    splits: planNonSlidingFundingSplits(),
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: 'gov:prog:p1-unit-h5',
  });
  assert.ok(planned.knowledgeRecallDecisionDiff.changedFields.includes('excludedFailureArms'));
  assert.ok(planned.knowledgeRecallDecisionDiff.changedFields.includes('hypothesisConstraints'));
  assert.deepEqual(planned.knowledgeRecallDecisionDiff.addedExcludedFailureArms, ['Arm0_Unguided_Taker_8h']);
  assert.deepEqual(planned.knowledgeRecallDecisionDiff.addedSyntheticExcludedArms, ['H9_Synthetic_TakerSweep_8h']);
  assert.ok(planned.withKnowledgeRecall.studyPayload.problem.includes('[P1 KnowledgeRecall'));

  // Direct pure builder parity check
  const direct = buildNextStudyExecutionInputWithKnowledgeRecall({
    recommendation: planned.recommendation,
    knowledgeNetwork: planned.knowledgeNetwork,
    eligibleDirectives: planned.directivesRes.eligibleDirectives,
    studyId: 'gov:study:p1-unit-next',
    cycleStamp: '20261225T120000Z',
    splits: planNonSlidingFundingSplits(),
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: 'gov:prog:p1-unit-h5',
  });
  assert.deepEqual(direct.withKnowledgeRecall, planned.withKnowledgeRecall);

  // =========================================================================
  // ROUND-1 BLIND ADVERSARIAL REVIEW REGRESSION SUITE (P0-2, P1-1, P1-2, P2-1, P2-2, P2-4)
  // =========================================================================

  // --- P0-2 Case 1: Routine refreshed boundary projection (boundaryGeneratedAt > historical asOf)
  //     MUST NOT break historical PIT queries!
  const wallNowIso = new Date(Date.now() - 60_000).toISOString();
  const wallExpIso = new Date(Date.now() + 30 * 86_400_000).toISOString();
  const refreshedBoundaryV2 = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:p1-unit-funding-v2',
    datasetFamily: FAM,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: wallNowIso,
    boundaryExpiresAt: wallExpIso,
    protectedWindows: [
      {
        windowId: 'w-r1-sealed',
        role: 'sealed_holdout',
        rangeFrom: '2026-12-22T02:28:47.439Z',
        rangeTo: '2026-12-23T06:28:47.439Z',
        purgeGapSeconds: 28800,
      },
    ],
    restrictedRefIds: ['src:split:p1-unit-sealed', 'src:eval:p1-unit-sealed', opaqueRestrictedId],
  }).validationSplitProperties;
  const gRefreshed = mockGraph({
    ...baseEntries,
    'ValidationSplit:gov:boundary:p1-unit-funding-v2': refreshedBoundaryV2,
  });
  const histAsOf = '2026-12-22T00:00:00.000Z';
  const histWithV2 = await queries.QueryResearchKnowledgeNetwork(
    { ...qParams, asOf: histAsOf },
    researchCtx(gRefreshed),
  );
  assert.ok(
    histWithV2.supportingEvidence.length >= 1 && histWithV2.similarHypotheses.length >= 3,
    'P0-2a: Routine refreshed boundary projection generated AFTER historical asOf must NOT break historical PIT query',
  );

  // --- P0-2 Case 2: Expired boundary projection (boundaryExpiresAt < Date.now()) MUST fail closed
  //     for BOTH past asOf AND current asOf — admitting 0 studies, 0 reports, AND 0 directives!
  const expiredBoundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:p1-unit-funding-expired',
    datasetFamily: FAM,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: '2026-12-21T20:00:00.000Z',
    boundaryExpiresAt: '2026-12-23T00:00:00.000Z',
    protectedWindows: [
      {
        windowId: 'w-r1-sealed',
        role: 'sealed_holdout',
        rangeFrom: '2026-12-22T02:28:47.439Z',
        rangeTo: '2026-12-23T06:28:47.439Z',
        purgeGapSeconds: 28800,
      },
    ],
    restrictedRefIds: ['src:split:p1-unit-sealed'],
  }).validationSplitProperties;
  const expiredEntries = { ...baseEntries };
  delete expiredEntries['ValidationSplit:gov:boundary:p1-unit-funding'];
  expiredEntries['ValidationSplit:gov:boundary:p1-unit-funding-expired'] = expiredBoundary;
  const gExpiredBoundary = mockGraph(expiredEntries);

  for (const testAsOf of ['2026-12-22T00:00:00.000Z', asOf]) {
    const expRes = await queries.QueryResearchKnowledgeNetwork(
      { ...qParams, asOf: testAsOf },
      researchCtx(gExpiredBoundary),
    );
    assert.equal(expRes.similarHypotheses.length, 0, `P0-2b: expired boundary must admit 0 nodes at asOf=${testAsOf}`);
    assert.equal(expRes.supportingEvidence.length, 0, `P0-2b: expired boundary must admit 0 supporting evidence at asOf=${testAsOf}`);
    assert.equal(expRes.counterExamples.length, 0, `P0-2b: expired boundary must admit 0 counter-examples/directives at asOf=${testAsOf}`);
    assert.deepEqual(expRes.researchGuidance.requiredDirectives, [], `P0-2b: expired boundary must admit 0 LearningDirectives at asOf=${testAsOf}`);
  }

  // --- P1-1 Probe D: Injecting synthetic counter-example with n=300 & 40 bps cost MUST NOT reduce
  //     epistemicUncertainty, MUST NOT suppress low_aggregate_trade_count_lt_100, and MUST NOT alter real constraints!
  const gProbeD = mockGraph({
    ...baseEntries,
    'Study:gov:study:p1-synth-probe-d': {
      studyId: 'gov:study:p1-synth-probe-d',
      title: '[SYNTHETIC COUNTER-EXAMPLE] Probe D Large-N Taker Blowup',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: FAM,
      problem: 'synthetic_counterexample probe D: H10_Synthetic_ProbeD_8h with n=300 trades.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      periodFrom: '2026-12-16T10:00:00.000Z',
      periodTo: '2026-12-17T16:30:00.000Z',
      knownAt: '2026-12-21T22:20:00.000Z',
      state: 'Concluded',
    },
    'ValidationSplit:gov:split:p1-synth-probe-d:dev': {
      splitId: 'gov:split:p1-synth-probe-d:dev',
      title: 'Probe D Synthetic Inner-Dev',
      studyRef: 'gov:study:p1-synth-probe-d',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-17T06:30:00.000Z',
      rangeTo: '2026-12-17T16:30:00.000Z',
      knownAt: '2026-12-21T22:20:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'EvaluationReport:src:eval:p1-synth-probe-d-fail': {
      reportId: 'src:eval:p1-synth-probe-d-fail',
      title: '[SYNTHETIC COUNTER-EXAMPLE] H10_Synthetic_ProbeD_8h Failure (-35.0 bps, n=300)',
      studyRef: 'gov:study:p1-synth-probe-d',
      splitRef: 'gov:split:p1-synth-probe-d:dev',
      conclusion: 'does_not_meet',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      knownAt: '2026-12-21T22:22:00.000Z',
      metrics: {
        tradeCount: 300, winRate: 0.15, meanNetBps: -35.0, netReturnBps: -35.0,
        grossReturnBps: 5.0, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 18.0, maxDrawdownPct: 4.0,
      },
      costBreakdown: { venueFeeBps: 22.0, slippageBps: 18.0, totalCostBps: 40.0, coverage: 'complete' },
      evidenceDigest: 'd'.repeat(64),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });
  const probeDRes = await queries.QueryResearchKnowledgeNetwork(qParams, researchCtx(gProbeD));
  assert.equal(probeDRes.uncertainty.historicalVerifiedTrades, baseRes.uncertainty.historicalVerifiedTrades, 'P1-1 Probe D: historicalVerifiedTrades must be unchanged');
  assert.equal(probeDRes.uncertainty.totalTrades, baseRes.uncertainty.totalTrades, 'P1-1 Probe D: totalTrades must remain strictly historical');
  assert.equal(probeDRes.uncertainty.syntheticTrades, 330, 'P1-1 Probe D: syntheticTrades tracks 30+300=330 separately');
  assert.equal(probeDRes.uncertainty.epistemicUncertainty, baseRes.uncertainty.epistemicUncertainty, 'P1-1 Probe D: synthetic n=300 must NEVER reduce epistemicUncertainty');
  assert.equal(probeDRes.uncertainty.confidenceBand, baseRes.uncertainty.confidenceBand, 'P1-1 Probe D: confidenceBand must be unchanged');
  assert.equal(probeDRes.uncertainty.insufficientEvidenceWarning, baseRes.uncertainty.insufficientEvidenceWarning);
  assert.ok(probeDRes.uncertainty.metadataGaps.includes('low_aggregate_trade_count_lt_100'), 'P1-1 Probe D: low_aggregate_trade_count_lt_100 must NOT be suppressed by synthetic n=300');
  assert.deepEqual(probeDRes.researchGuidance.excludedFailureArms, ['Arm0_Unguided_Taker_8h'], 'P1-1 Probe D: real excludedFailureArms must be unchanged');
  assert.ok(probeDRes.researchGuidance.syntheticExcludedArms.includes('H10_Synthetic_ProbeD_8h'));
  assert.ok(probeDRes.researchGuidance.recommendedHypothesisConstraints.some((c) => c.includes('33.2015 bps')));
  assert.equal(probeDRes.researchGuidance.recommendedHypothesisConstraints.some((c) => c.includes('40 bps')), false);

  // --- P1-2 Probe B2: Backdated primary timestamp with future sibling timestamp MUST be rejected on ALL 4 exploits!
  const gProbeB2 = mockGraph({
    ...baseEntries,
    // B2-1a: Study with backdated knownAt <= asOf, but createdAt > asOf
    'Study:gov:study:b2-created-future': {
      ...baseEntries['Study:gov:study:p1-unit-r1'],
      studyId: 'gov:study:b2-created-future',
      title: 'Backdated KnownAt Future CreatedAt Study',
      knownAt: '2026-12-21T21:30:00.000Z',
      createdAt: futureIso,
    },
    // B2-1b: Study with backdated knownAt <= asOf, but periodFrom > asOf
    'Study:gov:study:b2-period-future': {
      ...baseEntries['Study:gov:study:p1-unit-r1'],
      studyId: 'gov:study:b2-period-future',
      title: 'Backdated KnownAt Future PeriodFrom Study',
      knownAt: '2026-12-21T21:30:00.000Z',
      periodFrom: futureIso,
      periodTo: '2026-12-25T16:00:00.000Z',
    },
    // B2-2: PlaybookProgram with knownAt <= asOf < createdAt
    'PlaybookProgram:gov:prog:b2-created-future': {
      ...baseEntries['PlaybookProgram:gov:prog:p1-unit-h5'],
      programId: 'gov:prog:b2-created-future',
      title: 'Backdated Program Future CreatedAt',
      knownAt: '2026-12-21T21:30:00.000Z',
      createdAt: futureIso,
    },
    // B2-3: LearningDirective with recordedAt <= asOf < createdAt
    'LearningDirective:gov:dir:b2-created-future': {
      ...baseEntries['LearningDirective:gov:dir:p1-unit-clean'],
      directiveId: 'gov:dir:b2-created-future',
      title: 'Backdated Directive Future CreatedAt',
      recordedAt: '2026-12-21T21:00:00.000Z',
      createdAt: futureIso,
    },
    // B2-4a: DecisionLog with outcome.reviewedAt <= asOf, but verifiedAt > asOf
    'DecisionLog:gov:dec:b2-verified-future': {
      ...baseEntries['DecisionLog:gov:dec:p1-unit-r1'],
      id: 'gov:dec:b2-verified-future',
      name: 'Backdated ReviewedAt Future VerifiedAt Decision',
      verifiedAt: futureIso,
    },
    // B2-4b: DecisionLog with outcome.reviewedAt <= asOf, but knownAt > asOf
    'DecisionLog:gov:dec:b2-known-future': {
      ...baseEntries['DecisionLog:gov:dec:p1-unit-r1'],
      id: 'gov:dec:b2-known-future',
      name: 'Backdated ReviewedAt Future KnownAt Decision',
      knownAt: futureIso,
    },
  });
  const probeB2Res = await queries.QueryResearchKnowledgeNetwork(qParams, researchCtx(gProbeB2));
  assert.equal(
    JSON.stringify(probeB2Res),
    baseRaw,
    'P1-2 Probe B2: ALL 4 backdated-knownAt + future-sibling exploits must be rejected with bit-for-bit ZERO change!',
  );

  // --- P2-1: Bounded BFS with per-edge-type round-robin fairness (dense reports/decisions NEVER starve programs/splits/directives!)
  const denseEntries = { ...baseEntries };
  for (let i = 1; i <= 20; i += 1) {
    const rid = `src:eval:p1-dense-${String(i).padStart(2, '0')}`;
    const oid = `src:obs:p1-dense-${String(i).padStart(2, '0')}`;
    const did = `gov:dec:p1-dense-${String(i).padStart(2, '0')}`;
    denseEntries[`EvaluationReport:${rid}`] = {
      ...baseEntries['EvaluationReport:src:eval:p1-unit-r1-win'],
      reportId: rid,
      title: `Dense Report ${i}`,
      knownAt: '2026-12-21T21:36:00.000Z',
    };
    denseEntries[`DecisionObservation:${oid}`] = {
      ...baseEntries['DecisionObservation:src:obs:p1-unit-r1'],
      id: oid,
      decisionId: did,
      evaluationReportRef: rid,
    };
    denseEntries[`DecisionLog:${did}`] = {
      ...baseEntries['DecisionLog:gov:dec:p1-unit-r1'],
      id: did,
      name: `Dense Decision ${i}`,
      evaluationReportRef: rid,
      observationRef: oid,
    };
  }
  const gDense = mockGraph(denseEntries);
  const denseRes = await queries.QueryResearchKnowledgeNetwork(
    { ...qParams, queryText: 'Funding R1 Unsealed Tier-A Maker H5 Study pre_all_costs', topK: 50 },
    researchCtx(gDense),
  );
  assert.ok(denseRes.evidencePaths.length <= 128, `P2-1: global evidencePaths must be capped <= 128 (got ${denseRes.evidencePaths.length})`);
  const r1StudySeed = denseRes.similarHypotheses.find((h) => h.nodeId === 'gov:study:p1-unit-r1');
  assert.ok(r1StudySeed, 'Study r1 must be recalled');
  const r1Paths = denseRes.evidencePaths.filter((p) => r1StudySeed.evidencePathIds.includes(p.pathId));
  const firstHopEdges = new Set(r1Paths.map((p) => p.hops[0]?.edge));
  assert.ok(firstHopEdges.has('programs'), `P2-1: dense decisions/evaluations must NOT starve programs edge (edges=${[...firstHopEdges].join(',')})`);
  assert.ok(firstHopEdges.has('splits'), `P2-1: dense decisions/evaluations must NOT starve splits edge (edges=${[...firstHopEdges].join(',')})`);
  assert.ok(firstHopEdges.has('addressedDirectives'), `P2-1: dense decisions/evaluations must NOT starve addressedDirectives edge (edges=${[...firstHopEdges].join(',')})`);

  // --- P2-2: Defense-in-depth strict ISO-8601 UTC `knownAt` validation in CanCreateStudy, CanRegisterPlaybookProgram, CreateStudy, RegisterPlaybookProgram
  const gGuard = mockGraph({
    'ValidationSplit:gov:boundary:p1-unit-funding': boundary,
    'Study:gov:study:p1-unit-r1': baseEntries['Study:gov:study:p1-unit-r1'],
    'PlaybookProgram:gov:prog:p1-unit-anchor': baseEntries['PlaybookProgram:gov:prog:p1-unit-anchor'],
  });
  for (const badTs of ['not-a-date', '2026-12-25', '2026-12-25T12:00:00']) {
    assert.equal(
      await guards.CanCreateStudy({
        studyId: 'gov:study:bad-knownat',
        paradigm: 'cross_arb_carry',
        hypothesisAxis: 'cost_decision_rule',
        researchAllocationMode: 'bandit_guided',
        datasetFamily: FAM,
        periodFrom: '2026-12-17T17:09:39.050Z',
        periodTo: '2026-12-20T20:00:00.000Z',
        knownAt: badTs,
      }, { objects: gGuard.objects }),
      false,
      `P2-2: CanCreateStudy must reject malformed knownAt=${badTs}`,
    );
    await assert.rejects(
      async () => edits.CreateStudy({
        studyId: 'gov:study:bad-knownat',
        title: 'Bad KnownAt Study',
        owner: 'research-agent',
        paradigm: 'cross_arb_carry',
        hypothesisAxis: 'cost_decision_rule',
        researchAllocationMode: 'bandit_guided',
        datasetFamily: FAM,
        problem: 'Test bad knownAt',
        targetMetric: 'meanNetBps',
        targetThreshold: 5,
        periodFrom: '2026-12-17T17:09:39.050Z',
        periodTo: '2026-12-20T20:00:00.000Z',
        knownAt: badTs,
      }, gGuard.context('research-agent')),
      /knownAt must be a valid ISO-8601 UTC timestamp/i,
    );
    assert.equal(
      await guards.CanRegisterPlaybookProgram({
        programId: 'gov:prog:bad-knownat',
        studyRef: 'gov:study:p1-unit-r1',
        baselineProgramRef: 'gov:prog:p1-unit-anchor',
        knownAt: badTs,
      }, { objects: gGuard.objects }),
      false,
      `P2-2: CanRegisterPlaybookProgram must reject malformed knownAt=${badTs}`,
    );
    await assert.rejects(
      async () => edits.RegisterPlaybookProgram({
        programId: 'gov:prog:bad-knownat',
        title: 'Bad KnownAt Program',
        archetype: 'SynchronizedMultiLeg',
        paradigm: 'cross_arb_carry',
        objective: 'Test bad knownAt',
        codeDigest: 'a'.repeat(64),
        legFailurePolicy: 'ioc_unwind_immediately',
        studyRef: 'gov:study:p1-unit-r1',
        baselineProgramRef: 'gov:prog:p1-unit-anchor',
        knownAt: badTs,
      }, gGuard.context('research-agent')),
      /knownAt must be a valid ISO-8601 UTC timestamp/i,
    );
  }
  assert.equal(
    await guards.CanCreateStudy({
      studyId: 'gov:study:good-knownat',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: FAM,
      periodFrom: '2026-12-17T17:09:39.050Z',
      periodTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-25T12:00:00.000Z',
    }, { objects: gGuard.objects }),
    true,
    'P2-2: CanCreateStudy must accept valid strict ISO-8601 UTC knownAt',
  );
  assert.equal(
    await guards.CanRegisterPlaybookProgram({
      programId: 'gov:prog:good-knownat',
      studyRef: 'gov:study:p1-unit-r1',
      baselineProgramRef: 'gov:prog:p1-unit-anchor',
      knownAt: '2026-12-25T12:00:00.000Z',
    }, { objects: gGuard.objects }),
    true,
    'P2-2: CanRegisterPlaybookProgram must accept valid strict ISO-8601 UTC knownAt',
  );

  // --- P2-4: Financial domain term "Synthetic Options Parity" MUST NOT be misclassified as synthetic fixture!
  const gSynthWord = mockGraph({
    ...baseEntries,
    'Study:gov:study:p1-real-synthetic-options': {
      studyId: 'gov:study:p1-real-synthetic-options',
      title: 'Real Historical Synthetic Options Parity Study',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      researchAllocationMode: 'bandit_guided',
      datasetFamily: FAM,
      problem: 'Measure put-call parity replication via synthetic forward options on funding carry.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      periodFrom: '2026-12-17T17:09:39.050Z',
      periodTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-21T21:35:00.000Z',
      state: 'Concluded',
    },
    'ValidationSplit:gov:split:p1-real-synth-opt:dev': {
      splitId: 'gov:split:p1-real-synth-opt:dev',
      title: 'Real Synthetic Options Parity Inner-Dev',
      studyRef: 'gov:study:p1-real-synthetic-options',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-21T21:35:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'EvaluationReport:src:eval:p1-real-synth-opt': {
      reportId: 'src:eval:p1-real-synth-opt',
      title: 'Real Historical Synthetic Options Parity Pre-All-Costs Report (+18.0 bps)',
      studyRef: 'gov:study:p1-real-synthetic-options',
      splitRef: 'gov:split:p1-real-synth-opt:dev',
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      knownAt: '2026-12-21T21:38:00.000Z',
      metrics: {
        tradeCount: 25, winRate: 0.64, meanNetBps: 18.0, netReturnBps: 18.0,
        grossReturnBps: 28.0, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 2.0, maxDrawdownPct: 0.4,
      },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      evidenceDigest: '5'.repeat(64),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });
  const synthWordRes = await queries.QueryResearchKnowledgeNetwork(
    { ...qParams, queryText: 'synthetic options parity put call replication funding carry' },
    researchCtx(gSynthWord),
  );
  const realSynthOptStudy = synthWordRes.similarHypotheses.find((h) => h.nodeId === 'gov:study:p1-real-synthetic-options');
  const realSynthOptSupport = synthWordRes.supportingEvidence.find((e) => e.evaluationReportId === 'src:eval:p1-real-synth-opt');
  assert.ok(realSynthOptStudy && realSynthOptSupport, 'Real Synthetic Options Parity study & report must be recalled');
  assert.equal(realSynthOptStudy.provenanceTag, 'historical_verified', 'P2-4: financial term "Synthetic Options Parity" must remain historical_verified');
  assert.equal(realSynthOptSupport.provenanceTag, 'historical_verified', 'P2-4: real report with "Synthetic Options" in title must remain historical_verified');

  // =========================================================================
  // ROUND-2 UNIFIED PIT `asOf` & WALL-CLOCK BOUNDARY ACROSS ALL 3 ENTRYPOINTS
  //   (QueryResearchKnowledgeNetwork + RecommendNextResearchAxis + ListEligibleResearchDirectives)
  // =========================================================================
  const runFullPlannerForRole = async (graph, role, targetAsOf) => {
    const ctx = { objects: graph.objects, principal: { role, actorOwner: role } };
    const client = { async call(fnName, args) { return queries[fnName](args, ctx); } };
    const plannedRes = await selectNextFundingStudyInputWithKnowledgeRecall({
      foundryClient: client,
      paradigm: 'cross_arb_carry',
      asOf: targetAsOf,
      queryText: qParams.queryText,
      datasetFamily: FAM,
      explorationWeight: 1.0,
      controlArmRatio: 0.25,
      studyId: 'gov:study:r2-unified-pit-next',
      cycleStamp: '20261225T120000Z',
      splits: planNonSlidingFundingSplits(),
      snapshotRefId: 'funding-lake-f499cc17caa77b53',
      baselineProgramRef: 'gov:prog:p1-unit-h5',
      knownAt: targetAsOf,
    });
    return {
      plannedRes,
      directRec: await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', datasetFamily: FAM, asOf: targetAsOf }, ctx),
      directDirs: await queries.ListEligibleResearchDirectives({ datasetFamily: FAM, asOf: targetAsOf }, ctx),
      directKn: await queries.QueryResearchKnowledgeNetwork({ ...qParams, asOf: targetAsOf }, ctx),
    };
  };

  // 1. Baseline unified-asOf planner outputs for BOTH research-agent AND operator at `asOf`
  const r2BaseResearch = await runFullPlannerForRole(gBase, 'research-agent', asOf);
  const r2BaseOperator = await runFullPlannerForRole(gBase, 'operator', asOf);
  assert.equal(JSON.stringify(r2BaseOperator.plannedRes), JSON.stringify(r2BaseResearch.plannedRes), 'R2: clean baseline planner must match bit-for-bit between operator and research-agent');
  assert.equal(JSON.stringify(r2BaseOperator.directRec), JSON.stringify(r2BaseResearch.directRec), 'R2: default RecommendNextResearchAxis raw JSON must match between operator and research-agent');
  assert.equal(JSON.stringify(r2BaseOperator.directDirs), JSON.stringify(r2BaseResearch.directDirs), 'R2: default ListEligibleResearchDirectives raw JSON must match between operator and research-agent');

  // Side-channel check: research-agent passing includeContainmentAudit: true receives ZERO audit counts on ALL 3 entrypoints!
  const resAuditRec = await queries.RecommendNextResearchAxis(
    { paradigm: 'cross_arb_carry', datasetFamily: FAM, asOf, includeContainmentAudit: true },
    researchCtx(gBase),
  );
  const resAuditDirs = await queries.ListEligibleResearchDirectives(
    { datasetFamily: FAM, asOf, includeContainmentAudit: true },
    researchCtx(gBase),
  );
  assert.equal(resAuditRec.containmentAudit, undefined, 'R2: research-agent must NEVER receive containmentAudit from RecommendNextResearchAxis');
  assert.equal(resAuditRec.excludedMarkedReportCount, undefined, 'R2: research-agent must NEVER receive excludedMarkedReportCount from RecommendNextResearchAxis');
  assert.equal(resAuditDirs.quarantinedCount, undefined, 'R2: research-agent must NEVER receive quarantinedCount from ListEligibleResearchDirectives');
  assert.equal(resAuditDirs.quarantinedDirectiveIds, undefined, 'R2: research-agent must NEVER receive quarantinedDirectiveIds from ListEligibleResearchDirectives');

  // 2. Inject ALL 6 future-dated (> asOf) 100% VALID, CLEAN, UNMARKED, PERMITTED-SPLIT records!
  const futureAfterAsOf = '2026-12-25T14:00:00.000Z';
  const futureAfterAsOf2 = '2026-12-25T14:15:00.000Z';
  const gAll6Future = mockGraph({
    ...baseEntries,
    // (1) Future clean LearningDirective (createdAt > asOf)
    'LearningDirective:gov:dir:r2-future-clean': {
      directiveId: 'gov:dir:r2-future-clean',
      title: 'Future Clean Maker Rule Recorded After asOf',
      status: 'active',
      scope: 'cross_arb_carry, funding_lake_outerloop',
      summary: 'Future valid discipline created strictly after asOf.',
      falsifiedClaim: 'Future falsified claim.',
      recordedBy: 'operator',
      recordedAt: futureAfterAsOf,
      createdAt: futureAfterAsOf,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    // (2) Future clean Study (knownAt/createdAt > asOf) + permitted split
    'Study:gov:study:r2-future-clean-horizon': {
      studyId: 'gov:study:r2-future-clean-horizon',
      title: 'Future Clean Horizon Study Known After asOf',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'horizon',
      researchAllocationMode: 'unguided_control',
      datasetFamily: FAM,
      problem: 'Future clean funding carry maker horizon calibration study.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      periodFrom: '2026-12-17T17:09:39.050Z',
      periodTo: '2026-12-20T20:00:00.000Z',
      knownAt: futureAfterAsOf,
      createdAt: futureAfterAsOf,
      state: 'Concluded',
    },
    'ValidationSplit:gov:split:r2-future-clean:dev': {
      splitId: 'gov:split:r2-future-clean:dev',
      title: 'Future Clean Horizon Inner-Dev',
      studyRef: 'gov:study:r2-future-clean-horizon',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      knownAt: futureAfterAsOf,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    // (3) Future clean EvaluationReport (evaluatedAt/knownAt > asOf, valid pre_all_costs, meets_objectives)
    'EvaluationReport:src:eval:r2-future-clean-horizon': {
      reportId: 'src:eval:r2-future-clean-horizon',
      title: 'Future Clean Horizon Winner (+65 bps)',
      studyRef: 'gov:study:r2-future-clean-horizon',
      splitRef: 'gov:split:r2-future-clean:dev',
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      knownAt: futureAfterAsOf,
      evaluatedAt: futureAfterAsOf,
      metrics: {
        tradeCount: 40, winRate: 0.75, meanNetBps: 65.0, netReturnBps: 65.0,
        grossReturnBps: 75.0, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 2.0, maxDrawdownPct: 0.2,
      },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      evidenceDigest: '6'.repeat(64),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    // (4) Future clean eligible restatement targeting EXISTING past valid report `src:eval:p1-unit-r1-arm0-fail`
    //     flipping conclusion to `meets_objectives` with knownAt/evaluatedAt > asOf -> MUST NOT supersede past report at `asOf`!
    'EvaluationReport:src:eval:p1-unit-r1-arm0-fail:future-restate': {
      reportId: 'src:eval:p1-unit-r1-arm0-fail:future-restate',
      restatesReportId: 'src:eval:p1-unit-r1-arm0-fail',
      title: 'Future Clean Restatement of Past R2 Arm0 Report',
      studyRef: 'gov:study:p1-unit-r1',
      programRef: 'gov:prog:p1-unit-anchor',
      splitRef: 'gov:split:p1-unit-r1:dev',
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6-restated',
      knownAt: futureAfterAsOf,
      evaluatedAt: futureAfterAsOf,
      metrics: {
        tradeCount: 54, winRate: 0.8, meanNetBps: 30.0, netReturnBps: 30.0,
        grossReturnBps: 40.0, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 2.0, maxDrawdownPct: 0.3,
      },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      evidenceDigest: '7'.repeat(64),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    // (5) & (6) Future clean DecisionObservation (`observedAt > asOf`) & DecisionLog (`decidedAt`/`verifiedAt` > asOf, `supported`)
    'DecisionObservation:src:obs:r2-future-clean-horizon': {
      id: 'src:obs:r2-future-clean-horizon',
      decisionId: 'gov:dec:r2-future-clean-horizon',
      observationDomain: 'research_evaluation',
      studyRef: 'gov:study:r2-future-clean-horizon',
      evaluationReportRef: 'src:eval:r2-future-clean-horizon',
      splitRef: 'gov:split:r2-future-clean:dev',
      observedAt: futureAfterAsOf,
      evidence: 'live_readonly',
      metrics: { meanNetBps: 65.0, maxDrawdownPct: 0.2, tradeCount: 40 },
    },
    'DecisionLog:gov:dec:r2-future-clean-horizon': {
      id: 'gov:dec:r2-future-clean-horizon',
      name: 'Future Clean Horizon Supported Decision',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r2-future-clean-horizon',
      evaluationReportRef: 'src:eval:r2-future-clean-horizon',
      splitRef: 'gov:split:r2-future-clean:dev',
      observationRef: 'src:obs:r2-future-clean-horizon',
      state: 'verified',
      approvedAt: futureAfterAsOf,
      decidedAt: futureAfterAsOf,
      verifiedAt: futureAfterAsOf2,
      judgment: { reason: 'Future clean horizon win', expectedMetrics: { minMeanNetBps: 5.0 } },
      outcome: {
        assessment: 'supported',
        lesson: 'Future horizon arm delivered +65 bps net.',
        appliesWhen: 'cross_arb_carry funding_lake unsealed inner_dev',
        observationRevision: 1,
        observationDigest: '8'.repeat(64),
        reviewer: 'independent-evaluator',
        reviewedAt: futureAfterAsOf2,
      },
    },
  });

  // Verify BIT-FOR-BIT EQUALITY across ALL planner outputs & ALL 3 endpoints for BOTH research-agent AND operator!
  const r2FutureResearch = await runFullPlannerForRole(gAll6Future, 'research-agent', asOf);
  const r2FutureOperator = await runFullPlannerForRole(gAll6Future, 'operator', asOf);
  for (const [label, after, before] of [
    ['research-agent', r2FutureResearch, r2BaseResearch],
    ['operator', r2FutureOperator, r2BaseOperator],
  ]) {
    assert.equal(JSON.stringify(after.directRec), JSON.stringify(before.directRec), `R2 (${label}): all 6 future clean records must cause ZERO raw JSON change in RecommendNextResearchAxis`);
    assert.equal(JSON.stringify(after.directDirs), JSON.stringify(before.directDirs), `R2 (${label}): all 6 future clean records must cause ZERO raw JSON change in ListEligibleResearchDirectives`);
    assert.equal(JSON.stringify(after.directKn), JSON.stringify(before.directKn), `R2 (${label}): all 6 future clean records must cause ZERO raw JSON change in QueryResearchKnowledgeNetwork`);
    assert.equal(
      JSON.stringify(after.plannedRes.withKnowledgeRecall.studyPayload),
      JSON.stringify(before.plannedRes.withKnowledgeRecall.studyPayload),
      `R2 (${label}): entire next CreateStudy payload must be bit-for-bit identical after injecting all 6 future clean records`,
    );
    assert.equal(
      JSON.stringify(after.plannedRes),
      JSON.stringify(before.plannedRes),
      `R2 (${label}): entire end-to-end planner result must be bit-for-bit identical at fixed asOf`,
    );
  }

  // Verify monotonic time-travel at `asOfLater`: future clean directive, horizon win, AND future restatement ALL activate once asOf >= futureAfterAsOf2!
  const r2LaterResearch = await runFullPlannerForRole(gAll6Future, 'research-agent', asOfLater);
  assert.equal(r2LaterResearch.directRec.reason, 'tied_scores');
  assert.equal(r2LaterResearch.plannedRes.nextInput, null);
  assert.ok(r2LaterResearch.directDirs.eligibleDirectives.some((d) => d.directiveId === 'gov:dir:r2-future-clean'), 'R2 monotonic: future directive admitted after asOf advances');
  assert.equal(r2LaterResearch.directRec.axes.find((a) => a.axis === 'horizon').wins, 1, 'R2 monotonic: future horizon win admitted after asOf advances');
  assert.ok(r2LaterResearch.directRec.recalledFeedbackIds.includes('EvaluationReport:src:eval:p1-unit-r1-arm0-fail:future-restate'), 'R2 monotonic: future valid restatement supersedes original once asOf advances');

  // 3. Cross-3-Entrypoint Boundary Refresh Consistency (boundaryGeneratedAt > histAsOf, valid at wall clock)
  const r2HistClean = await runFullPlannerForRole(gBase, 'research-agent', histAsOf);
  const r2HistWithRefreshedV2 = await runFullPlannerForRole(gRefreshed, 'research-agent', histAsOf);
  assert.equal(JSON.stringify(r2HistWithRefreshedV2.directKn), JSON.stringify(r2HistClean.directKn), 'R2 refresh: QueryResearchKnowledgeNetwork must be identical with refreshed v2 boundary');
  assert.equal(JSON.stringify(r2HistWithRefreshedV2.directRec), JSON.stringify(r2HistClean.directRec), 'R2 refresh: RecommendNextResearchAxis must be identical with refreshed v2 boundary');
  assert.equal(JSON.stringify(r2HistWithRefreshedV2.directDirs), JSON.stringify(r2HistClean.directDirs), 'R2 refresh: ListEligibleResearchDirectives must be identical with refreshed v2 boundary');
  assert.ok(r2HistWithRefreshedV2.directRec.totalScheduledStudies >= 1 && r2HistWithRefreshedV2.directDirs.eligibleCount >= 1);

  // 4. Cross-3-Entrypoint Boundary Expiry Consistency (boundaryExpiresAt < wallNow fails closed at BOTH past & current asOf!)
  for (const expTestAsOf of [histAsOf, asOf]) {
    const expKn = await queries.QueryResearchKnowledgeNetwork({ ...qParams, asOf: expTestAsOf }, researchCtx(gExpiredBoundary));
    const expRec = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', datasetFamily: FAM, asOf: expTestAsOf }, researchCtx(gExpiredBoundary));
    const expDirs = await queries.ListEligibleResearchDirectives({ datasetFamily: FAM, asOf: expTestAsOf }, researchCtx(gExpiredBoundary));
    assert.equal(expKn.similarHypotheses.length, 0, `R2 expiry: QueryResearchKnowledgeNetwork must fail closed at asOf=${expTestAsOf}`);
    assert.deepEqual(expKn.researchGuidance.requiredDirectives, []);
    assert.equal(expRec.totalScheduledStudies, 0, `R2 expiry: RecommendNextResearchAxis must fail closed at asOf=${expTestAsOf}`);
    assert.deepEqual(expRec.recalledFeedbackIds, []);
    assert.deepEqual(expRec.recalledDirectiveIds, []);
    assert.equal(expDirs.eligibleCount, 0, `R2 expiry: ListEligibleResearchDirectives must fail closed at asOf=${expTestAsOf}`);
    assert.deepEqual(expDirs.eligibleDirectives, []);
  }

  // 5. Malformed `asOf` Rejection Across ALL 3 Entrypoints + BOTH funding-outerloop-runner Planners (including explicit `asOf: null` for P2-R3-2)!
  for (const badAsOf of [null, '', 'not-a-date', '2026-12-25', '2026-12-25T12:00:00']) {
    await assert.rejects(() => queries.QueryResearchKnowledgeNetwork({ asOf: badAsOf, queryText: 'funding' }, researchCtx(gBase)));
    await assert.rejects(() => queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', asOf: badAsOf }, researchCtx(gBase)));
    await assert.rejects(() => queries.ListEligibleResearchDirectives({ asOf: badAsOf }, researchCtx(gBase)));
    await assert.rejects(() => queries.ListEligibleResearchFeedback({ paradigm: 'cross_arb_carry', asOf: badAsOf }, researchCtx(gBase)));
    await assert.rejects(() => selectNextFundingStudyInput({
      foundryClient: mockClient, paradigm: 'cross_arb_carry', asOf: badAsOf,
      studyId: 'gov:study:bad-asof', cycleStamp: '20261225T120000Z', splits: planNonSlidingFundingSplits(),
      snapshotRefId: 'snap', baselineProgramRef: 'gov:prog:p1-unit-h5',
    }));
    await assert.rejects(() => selectNextFundingStudyInputWithKnowledgeRecall({
      foundryClient: mockClient, paradigm: 'cross_arb_carry', asOf: badAsOf,
      studyId: 'gov:study:bad-asof', cycleStamp: '20261225T120000Z', splits: planNonSlidingFundingSplits(),
      snapshotRefId: 'snap', baselineProgramRef: 'gov:prog:p1-unit-h5',
    }));
  }
  // P2-R3-2 backward compatibility: omitted `asOf` (`undefined`) STILL succeeds on RecommendNextResearchAxis & ListEligibleResearchDirectives!
  const compatRec = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry' }, researchCtx(gBase));
  const compatDir = await queries.ListEligibleResearchDirectives({}, researchCtx(gBase));
  assert.ok(compatRec.totalScheduledStudies >= 1, 'P2-R3-2: omitted asOf (undefined) must preserve P0 backward compatibility');
  assert.ok(compatDir.eligibleCount >= 1, 'P2-R3-2: omitted asOf (undefined) must preserve P0 backward compatibility');

  // =========================================================================
  // PR #150 PRE-MERGE HARDENING: P2-R3-1 (Pending Decision Isolation & Zero Future-Outcome Leakage)
  //                             + P2-R3-3 (Uniform Cross-Family Corrupted vs Expired Boundary Handling)
  // =========================================================================

  // --- P2-R3-1: Standalone Clean Report Study Invariance + Future-Outcome Mutation Invariance + Legitimate Pending Positive Case ---
  const standaloneEntries = {
    ...baseEntries,
    'Study:gov:study:r3-standalone-hor': {
      studyId: 'gov:study:r3-standalone-hor',
      title: 'Standalone Clean Horizon Study (No DecisionLog Yet)',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'horizon',
      researchAllocationMode: 'unguided_control',
      datasetFamily: FAM,
      problem: 'Standalone clean funding carry horizon evaluation report <= asOf.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      periodFrom: '2026-12-17T17:09:39.050Z',
      periodTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      state: 'Concluded',
    },
    'ValidationSplit:gov:split:r3-standalone-hor:dev': {
      splitId: 'gov:split:r3-standalone-hor:dev',
      title: 'Standalone Horizon Inner-Dev',
      studyRef: 'gov:study:r3-standalone-hor',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'EvaluationReport:src:eval:r3-standalone-hor': {
      reportId: 'src:eval:r3-standalone-hor',
      title: 'Standalone Clean Horizon Pre-All-Costs Winner (+26.0 bps)',
      studyRef: 'gov:study:r3-standalone-hor',
      splitRef: 'gov:split:r3-standalone-hor:dev',
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      knownAt: '2026-12-21T21:35:00.000Z',
      metrics: {
        tradeCount: 25, winRate: 0.68, meanNetBps: 26.0, netReturnBps: 26.0,
        grossReturnBps: 36.0, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 2.0, maxDrawdownPct: 0.3,
      },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      evidenceDigest: '7'.repeat(64),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  };
  const gStandaloneBase = mockGraph(standaloneEntries);
  const stBaseRes = await runFullPlannerForRole(gStandaloneBase, 'research-agent', asOf);
  const stBaseOp = await runFullPlannerForRole(gStandaloneBase, 'operator', asOf);
  assert.equal(stBaseRes.directRec.axes.find((a) => a.axis === 'horizon').wins, 1, 'Standalone clean report must contribute 1 horizon win');
  assert.equal(JSON.stringify(stBaseOp), JSON.stringify(stBaseRes));

  // Inject ALL invalid/restricted/leaking/opaque-digest/bad-timestamp/future-created DecisionLogs targeting the standalone Study!
  const gStandalonePoisonedDecs = mockGraph({
    ...standaloneEntries,
    // 1a. Restricted marking pending_observation DecisionLog
    'DecisionLog:gov:dec:r3-bad-marked-pending': {
      id: 'gov:dec:r3-bad-marked-pending',
      name: 'Marked Pending Decision',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      state: 'pending_observation',
      approvedAt: '2026-12-21T21:31:00.000Z',
      markings: ['SEALED_HOLDOUT'],
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    },
    // 1b. Sealed leakage text pending_observation DecisionLog
    'DecisionLog:gov:dec:r3-bad-leak-pending': {
      id: 'gov:dec:r3-bad-leak-pending',
      name: 'Pending Decision Leaking SEALED_HOLDOUT deltaVsControlBps',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      state: 'pending_observation',
      approvedAt: '2026-12-21T21:31:00.000Z',
    },
    // 1c. Opaque restricted digest reference in judgment of pending_observation DecisionLog
    'DecisionLog:gov:dec:r3-bad-opaque-pending': {
      id: 'gov:dec:r3-bad-opaque-pending',
      name: 'Pending Decision Citing Opaque Restricted Ref',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      state: 'pending_observation',
      approvedAt: '2026-12-21T21:31:00.000Z',
      judgment: { reason: `Derived from ${opaqueRestrictedId}` },
    },
    // 1d. Unpermitted splitRef on pending_observation DecisionLog
    'DecisionLog:gov:dec:r3-bad-split-pending': {
      id: 'gov:dec:r3-bad-split-pending',
      name: 'Pending Decision on Unknown Split',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      splitRef: 'src:split:p1-unit-sealed',
      state: 'pending_observation',
      approvedAt: '2026-12-21T21:31:00.000Z',
    },
    // 2a. Unparseable approvedAt timestamp on pending_observation DecisionLog
    'DecisionLog:gov:dec:r3-bad-ts-pending': {
      id: 'gov:dec:r3-bad-ts-pending',
      name: 'Pending Decision Invalid Timestamp',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      state: 'pending_observation',
      approvedAt: 'not-a-date',
    },
    // 2b. Missing pre-outcome timestamp on pending_observation DecisionLog
    'DecisionLog:gov:dec:r3-missing-ts-pending': {
      id: 'gov:dec:r3-missing-ts-pending',
      name: 'Pending Decision Missing Timestamp',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      state: 'pending_observation',
    },
    // 2c. Verified DecisionLog with valid approvedAt <= asOf but UNPARSEABLE verifiedAt -> must NEVER suppress standalone report!
    'DecisionLog:gov:dec:r3-bad-verify-ts': {
      id: 'gov:dec:r3-bad-verify-ts',
      name: 'Verified Decision Invalid Verify Timestamp',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      state: 'verified',
      approvedAt: '2026-12-21T21:31:00.000Z',
      verifiedAt: 'not-a-date',
      outcome: { assessment: 'supported', reviewedAt: futureAfterAsOf },
    },
    // 3a. Future-created pending_observation DecisionLog (approvedAt > asOf)
    'DecisionLog:gov:dec:r3-future-pending': {
      id: 'gov:dec:r3-future-pending',
      name: 'Future Created Pending Decision',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      state: 'pending_observation',
      approvedAt: futureAfterAsOf,
      decidedAt: futureAfterAsOf,
    },
    // 3b. Future-created verified DecisionLog (approvedAt > asOf, reviewedAt > asOf)
    'DecisionLog:gov:dec:r3-future-verified': {
      id: 'gov:dec:r3-future-verified',
      name: 'Future Created Verified Decision',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:r3-standalone-hor',
      state: 'verified',
      approvedAt: futureAfterAsOf,
      outcome: { assessment: 'refuted', reviewedAt: futureAfterAsOf2 },
    },
  });

  for (const [role, baselineSnap] of [['research-agent', stBaseRes], ['operator', stBaseOp]]) {
    const afterPoison = await runFullPlannerForRole(gStandalonePoisonedDecs, role, asOf);
    assert.equal(
      JSON.stringify(afterPoison.directRec),
      JSON.stringify(baselineSnap.directRec),
      `P2-R3-1 (${role}): restricted/invalid-ts/future-created DecisionLogs must cause ZERO change in RecommendNextResearchAxis`,
    );
    assert.equal(
      JSON.stringify(afterPoison.directDirs),
      JSON.stringify(baselineSnap.directDirs),
      `P2-R3-1 (${role}): restricted/invalid-ts/future-created DecisionLogs must cause ZERO change in ListEligibleResearchDirectives`,
    );
    assert.equal(
      JSON.stringify(afterPoison.directKn),
      JSON.stringify(baselineSnap.directKn),
      `P2-R3-1 (${role}): restricted/invalid-ts/future-created DecisionLogs must cause ZERO change in QueryResearchKnowledgeNetwork`,
    );
    assert.equal(
      JSON.stringify(afterPoison.plannedRes),
      JSON.stringify(baselineSnap.plannedRes),
      `P2-R3-1 (${role}): restricted/invalid-ts/future-created DecisionLogs must cause ZERO change in end-to-end planner`,
    );
  }

  // Legitimate Pending Positive Case (`保留合法 pending 正例`) + Future-Outcome Mutation Invariance!
  const legitPendingDec = {
    id: 'gov:dec:r3-legit-pending',
    name: 'Legitimate Clean Pending Decision Known At asOf',
    decisionDomain: 'research_evaluation',
    decisionKind: 'ResearchDecisionLoop',
    studyRef: 'gov:study:r3-standalone-hor',
    splitRef: 'gov:split:r3-standalone-hor:dev',
    state: 'pending_observation',
    approvedAt: '2026-12-21T21:31:00.000Z',
    judgment: { reason: 'Clean unsealed horizon review pending observation.' },
  };
  const gLegitPending = mockGraph({ ...standaloneEntries, 'DecisionLog:gov:dec:r3-legit-pending': legitPendingDec });
  const pendingRes = await runFullPlannerForRole(gLegitPending, 'research-agent', asOf);
  const pendingOp = await runFullPlannerForRole(gLegitPending, 'operator', asOf);
  assert.equal(
    pendingRes.directRec.axes.find((a) => a.axis === 'horizon').wins,
    0,
    'P2-R3-1 positive case: clean known pending_observation DecisionLog MUST hold back unverified standalone report',
  );
  assert.equal(JSON.stringify(pendingOp), JSON.stringify(pendingRes));

  // Mutating future `outcome` fields on that SAME clean decision (verified strictly AFTER asOf) MUST produce BIT-FOR-BIT IDENTICAL output at `asOf`!
  const gFutureOutcomeSupported = mockGraph({
    ...standaloneEntries,
    'DecisionLog:gov:dec:r3-legit-pending': {
      ...legitPendingDec,
      state: 'verified',
      verifiedAt: futureAfterAsOf,
      outcome: {
        assessment: 'supported',
        lesson: 'Future clean lesson A',
        metrics: { meanNetBps: 500 },
        reviewedAt: futureAfterAsOf,
      },
    },
  });
  const gFutureOutcomeRefutedMutated = mockGraph({
    ...standaloneEntries,
    'DecisionLog:gov:dec:r3-legit-pending': {
      ...legitPendingDec,
      state: 'verified',
      verifiedAt: futureAfterAsOf2,
      outcome: {
        assessment: 'refuted',
        lesson: 'Future clean lesson B with completely different assessment & metrics',
        metrics: { meanNetBps: -999 },
        reviewedAt: futureAfterAsOf2,
      },
    },
  });
  for (const [role, expectedPending] of [['research-agent', pendingRes], ['operator', pendingOp]]) {
    const snapSup = await runFullPlannerForRole(gFutureOutcomeSupported, role, asOf);
    const snapRef = await runFullPlannerForRole(gFutureOutcomeRefutedMutated, role, asOf);
    assert.equal(
      JSON.stringify(snapSup),
      JSON.stringify(expectedPending),
      `P2-R3-1 (${role}): future verification (supported) must be bit-for-bit identical to pre-verification pending state at past asOf`,
    );
    assert.equal(
      JSON.stringify(snapRef),
      JSON.stringify(expectedPending),
      `P2-R3-1 (${role}): mutating future outcome (assessment/metrics/lesson/reviewedAt > asOf) must produce bit-for-bit ZERO change at past asOf`,
    );
  }

  // --- P2-R3-3: Uniform Cross-Family Corrupted vs Expired Boundary Handling Across ALL 3 Entrypoints ---
  const UNRELATED_FAM = 'monday.unrelated_family_b.v1';
  const unrelatedCorruptBoundary = {
    ...buildProtectedWindowBoundaryPayload({
      boundaryId: 'gov:boundary:unrelated-b-corrupt',
      datasetFamily: UNRELATED_FAM,
      boundaryAuthorityProducer: 'independent-evaluator',
      boundaryGeneratedAt: '2026-12-21T20:00:00.000Z',
      boundaryExpiresAt: '2027-01-25T00:00:00.000Z',
      protectedWindows: [],
      restrictedRefIds: [],
    }).validationSplitProperties,
    boundaryCompleteness: 'partial',
  };
  const gCrossFamilyCorrupt = mockGraph({
    ...baseEntries,
    'ValidationSplit:gov:boundary:unrelated-b-corrupt': unrelatedCorruptBoundary,
  });
  // (a) Unrelated Family B structurally corrupted -> ALL 3 entrypoints fail closed uniformly (0 studies, 0 reports, 0 feedback, 0 directives)!
  const cfCorruptKn = await queries.QueryResearchKnowledgeNetwork({ ...qParams, datasetFamily: FAM, asOf }, researchCtx(gCrossFamilyCorrupt));
  const cfCorruptRec = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', datasetFamily: FAM, asOf }, researchCtx(gCrossFamilyCorrupt));
  const cfCorruptDir = await queries.ListEligibleResearchDirectives({ datasetFamily: FAM, asOf }, researchCtx(gCrossFamilyCorrupt));
  assert.equal(cfCorruptKn.similarHypotheses.length, 0, 'P2-R3-3a: cross-family corrupted boundary must fail closed in QueryResearchKnowledgeNetwork');
  assert.deepEqual(cfCorruptKn.researchGuidance.requiredDirectives, []);
  assert.equal(cfCorruptRec.totalScheduledStudies, 0, 'P2-R3-3a: cross-family corrupted boundary must fail closed uniformly in RecommendNextResearchAxis');
  assert.deepEqual(cfCorruptRec.recalledFeedbackIds, []);
  assert.deepEqual(cfCorruptRec.recalledDirectiveIds, []);
  assert.equal(cfCorruptDir.eligibleCount, 0, 'P2-R3-3a: cross-family corrupted boundary must fail closed uniformly in ListEligibleResearchDirectives');

  // (b) Unrelated Family B validly structured EXPIRED boundary (NO structuralError) ->
  //     Querying valid Family A succeeds bit-for-bit identically across ALL 3 entrypoints; querying Family B fails closed identically across ALL 3!
  const unrelatedExpiredBoundary = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:unrelated-b-expired',
    datasetFamily: UNRELATED_FAM,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: '2026-12-21T20:00:00.000Z',
    boundaryExpiresAt: '2026-12-23T00:00:00.000Z',
    protectedWindows: [],
    restrictedRefIds: [],
  }).validationSplitProperties;
  const gCrossFamilyExpired = mockGraph({
    ...baseEntries,
    'ValidationSplit:gov:boundary:unrelated-b-expired': unrelatedExpiredBoundary,
  });
  const cfExpFamAKn = await queries.QueryResearchKnowledgeNetwork({ ...qParams, datasetFamily: FAM, asOf }, researchCtx(gCrossFamilyExpired));
  const cfExpFamARec = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', datasetFamily: FAM, asOf }, researchCtx(gCrossFamilyExpired));
  const cfExpFamADir = await queries.ListEligibleResearchDirectives({ datasetFamily: FAM, asOf }, researchCtx(gCrossFamilyExpired));
  assert.equal(JSON.stringify(cfExpFamAKn), JSON.stringify(r2BaseResearch.directKn), 'P2-R3-3b: unrelated expired Family B must NOT break valid Family A in QueryResearchKnowledgeNetwork');
  assert.equal(JSON.stringify(cfExpFamARec), JSON.stringify(r2BaseResearch.directRec), 'P2-R3-3b: unrelated expired Family B must NOT break valid Family A in RecommendNextResearchAxis');
  assert.equal(JSON.stringify(cfExpFamADir), JSON.stringify(r2BaseResearch.directDirs), 'P2-R3-3b: unrelated expired Family B must NOT break valid Family A in ListEligibleResearchDirectives');

  const cfExpFamBKn = await queries.QueryResearchKnowledgeNetwork({ ...qParams, datasetFamily: UNRELATED_FAM, asOf }, researchCtx(gCrossFamilyExpired));
  const cfExpFamBRec = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', datasetFamily: UNRELATED_FAM, asOf }, researchCtx(gCrossFamilyExpired));
  const cfExpFamBDir = await queries.ListEligibleResearchDirectives({ datasetFamily: UNRELATED_FAM, asOf }, researchCtx(gCrossFamilyExpired));
  assert.equal(cfExpFamBKn.similarHypotheses.length, 0);
  assert.equal(cfExpFamBRec.totalScheduledStudies, 0);
  assert.equal(cfExpFamBDir.eligibleCount, 0);

  // =========================================================================
  // PR #150 CODEX 2-THREAD REGRESSION SUITE
  //   Thread 1 (PRRT_kwDOWE_xWM7I6Zmm): Deduplicate verified decisions referencing the same EvaluationReport
  //   Thread 2 (PRRT_kwDOWE_xWM7I6Zmr): Preserve unsplit-Study eligibility when future splits (`knownAt > asOf`) are added
  // =========================================================================

  // --- Thread 1: Repeated verified DecisionLogs + distinct matching observations on SAME EvaluationReport
  //     MUST NOT inflate historicalVerifiedSampleCount, supportingCount, or clear insufficientEvidenceWarning!
  const gDupDecision = mockGraph({
    ...baseEntries,
    'DecisionObservation:src:obs:p1-unit-r1-dup': {
      id: 'src:obs:p1-unit-r1-dup',
      decisionId: 'gov:dec:p1-unit-r1-dup',
      observationDomain: 'research_evaluation',
      studyRef: 'gov:study:p1-unit-r1',
      evaluationReportRef: 'src:eval:p1-unit-r1-win',
      splitRef: 'gov:split:p1-unit-r1:dev',
      observedAt: '2026-12-21T21:45:00.000Z',
      evidence: 'live_readonly',
      metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464, tradeCount: 15 },
    },
    'DecisionLog:gov:dec:p1-unit-r1-dup': {
      id: 'gov:dec:p1-unit-r1-dup',
      name: 'Funding R1 H5 Maker Duplicate Approval Decision',
      decisionDomain: 'research_evaluation',
      decisionKind: 'ResearchDecisionLoop',
      studyRef: 'gov:study:p1-unit-r1',
      evaluationReportRef: 'src:eval:p1-unit-r1-win',
      splitRef: 'gov:split:p1-unit-r1:dev',
      observationRef: 'src:obs:p1-unit-r1-dup',
      state: 'verified',
      approvedAt: '2026-12-21T21:33:00.000Z',
      judgment: { reason: 'Repeated approval referencing same R1 evaluation report', expectedMetrics: { minMeanNetBps: 5.0 } },
      outcome: {
        assessment: 'supported',
        lesson: 'Duplicate approval of same R1 H5 evaluation report.',
        appliesWhen: 'cross_arb_carry funding_lake unsealed inner_dev',
        observationRevision: 1,
        observationDigest: '9'.repeat(64),
        reviewer: 'independent-evaluator',
        reviewedAt: '2026-12-21T22:08:00.000Z',
      },
    },
  });
  const dupDecRes = await queries.QueryResearchKnowledgeNetwork(qParams, researchCtx(gDupDecision));
  assert.equal(dupDecRes.supportingEvidence.length, baseRes.supportingEvidence.length, 'Codex Thread 1: duplicate decision on same EvaluationReport must NOT emit duplicate supportingEvidence');
  assert.equal(dupDecRes.uncertainty.historicalVerifiedSampleCount, baseRes.uncertainty.historicalVerifiedSampleCount, 'Codex Thread 1: historicalVerifiedSampleCount must NOT inflate from duplicate decisions');
  assert.equal(dupDecRes.uncertainty.supportingCount, baseRes.uncertainty.supportingCount);
  assert.equal(dupDecRes.uncertainty.counterExampleCount, baseRes.uncertainty.counterExampleCount);
  assert.equal(dupDecRes.uncertainty.historicalVerifiedTrades, baseRes.uncertainty.historicalVerifiedTrades);
  assert.equal(dupDecRes.uncertainty.epistemicUncertainty, baseRes.uncertainty.epistemicUncertainty, 'Codex Thread 1: epistemicUncertainty must be bit-for-bit identical');
  assert.equal(dupDecRes.uncertainty.confidenceBand, baseRes.uncertainty.confidenceBand, 'Codex Thread 1: confidenceBand must NOT upgrade from low to moderate');
  assert.equal(dupDecRes.uncertainty.insufficientEvidenceWarning, baseRes.uncertainty.insufficientEvidenceWarning, 'Codex Thread 1: insufficientEvidenceWarning must NOT clear');
  assert.equal(dupDecRes.supportingEvidence[0].decisionLogId, 'gov:dec:p1-unit-r1', 'Codex Thread 1: canonical representative must deterministically stay the earliest verified decision');

  // --- Thread 2: Unsplit eligible Study at `asOf` MUST remain eligible (bit-for-bit identical across ALL 3 entrypoints
  //     and planner for BOTH operator & research-agent) when its first split is added with `knownAt > asOf`!
  const unsplitBaseEntries = {
    ...baseEntries,
    'Study:gov:study:codex-t2-unsplit': {
      studyId: 'gov:study:codex-t2-unsplit',
      title: 'Unsplit Clean Funding Carry Study Known At asOf',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'horizon',
      researchAllocationMode: 'unguided_control',
      datasetFamily: FAM,
      problem: 'Clean unsplit funding carry maker vs taker spread slippage pre_all_costs study before any split is registered.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
      addressedDirectiveRefs: ['gov:dir:p1-unit-clean'],
      periodFrom: '2026-12-17T17:09:39.050Z',
      periodTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      state: 'Planning',
    },
  };
  const gUnsplitBase = mockGraph(unsplitBaseEntries);
  const unsplitBaseResearch = await runFullPlannerForRole(gUnsplitBase, 'research-agent', asOf);
  const unsplitBaseOperator = await runFullPlannerForRole(gUnsplitBase, 'operator', asOf);
  assert.equal(unsplitBaseResearch.directRec.totalScheduledStudies, 3, 'Codex Thread 2 baseline: unsplit Study must be counted in totalScheduledStudies');
  assert.ok(
    unsplitBaseResearch.directKn.similarHypotheses.some((h) => h.nodeId === 'gov:study:codex-t2-unsplit'),
    'Codex Thread 2 baseline: unsplit Study must be recalled in QueryResearchKnowledgeNetwork',
  );

  // Inject first split on that Study with `knownAt > asOf`!
  const gUnsplitWithFutureSplit = mockGraph({
    ...unsplitBaseEntries,
    'ValidationSplit:gov:split:codex-t2-future-first': {
      splitId: 'gov:split:codex-t2-future-first',
      title: 'Future First Split Added Strictly After asOf',
      studyRef: 'gov:study:codex-t2-unsplit',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      knownAt: futureAfterAsOf,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });
  for (const [role, expected] of [['research-agent', unsplitBaseResearch], ['operator', unsplitBaseOperator]]) {
    const afterFutureSplit = await runFullPlannerForRole(gUnsplitWithFutureSplit, role, asOf);
    assert.equal(
      JSON.stringify(afterFutureSplit.directRec),
      JSON.stringify(expected.directRec),
      `Codex Thread 2 (${role}): adding future split (knownAt > asOf) must leave RecommendNextResearchAxis bit-for-bit identical`,
    );
    assert.equal(
      JSON.stringify(afterFutureSplit.directKn),
      JSON.stringify(expected.directKn),
      `Codex Thread 2 (${role}): adding future split (knownAt > asOf) must leave QueryResearchKnowledgeNetwork bit-for-bit identical`,
    );
    assert.equal(
      JSON.stringify(afterFutureSplit.directDirs),
      JSON.stringify(expected.directDirs),
      `Codex Thread 2 (${role}): adding future split (knownAt > asOf) must leave ListEligibleResearchDirectives bit-for-bit identical`,
    );
    assert.equal(
      JSON.stringify(afterFutureSplit.plannedRes),
      JSON.stringify(expected.plannedRes),
      `Codex Thread 2 (${role}): adding future split (knownAt > asOf) must leave end-to-end planner bit-for-bit identical`,
    );
  }

  // Negative cases for Thread 2 & P1-R5-1 (ALL 4 probe cases MUST fail closed for BOTH research-agent AND operator
  // across BOTH RecommendNextResearchAxis AND QueryResearchKnowledgeNetwork!):
  const assertCodexT2StudyRejected = async (graph, studyId, expectedCount, label) => {
    for (const [role, ctxFn] of [['research-agent', researchCtx], ['operator', operatorCtx]]) {
      const rec = await queries.RecommendNextResearchAxis({ paradigm: 'cross_arb_carry', datasetFamily: FAM, asOf }, ctxFn(graph));
      const kn = await queries.QueryResearchKnowledgeNetwork({ ...qParams, datasetFamily: FAM, asOf }, ctxFn(graph));
      assert.equal(rec.totalScheduledStudies, expectedCount, `${label} (${role}): must reject Study from Bandit`);
      assert.equal(
        kn.similarHypotheses.some((h) => h.nodeId === studyId),
        false,
        `${label} (${role}): must reject Study from KnowledgeNetwork`,
      );
    }
  };

  // Case 1: Unsplit Study + already-existing inner_dev split (`knownAt <= asOf < rangeTo` overlapping holdout) -> REJECTED!
  const gP1R5Case1 = mockGraph({
    ...unsplitBaseEntries,
    'ValidationSplit:gov:split:p1-r5-case1-existing-rangeto': {
      splitId: 'gov:split:p1-r5-case1-existing-rangeto',
      title: 'Already-Existing Inner-Dev Split With rangeTo > asOf Overlapping Holdout',
      studyRef: 'gov:study:codex-t2-unsplit',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-21T10:00:00.000Z',
      rangeTo: '2026-12-22T06:00:00.000Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });
  await assertCodexT2StudyRejected(gP1R5Case1, 'gov:study:codex-t2-unsplit', 2, 'P1-R5-1 Case 1 (already-existing inner_dev knownAt <= asOf < rangeTo)');

  // Case 2: Unsplit Study + already-existing unmarked holdout split (`knownAt <= asOf < rangeTo`) -> REJECTED!
  const gP1R5Case2 = mockGraph({
    ...unsplitBaseEntries,
    'ValidationSplit:gov:split:p1-r5-case2-unmarked-holdout': {
      splitId: 'gov:split:p1-r5-case2-unmarked-holdout',
      title: 'Already-Existing Unmarked Holdout Split With rangeTo > asOf',
      studyRef: 'gov:study:codex-t2-unsplit',
      datasetFamily: FAM,
      role: 'holdout',
      frozen: true,
      rangeFrom: '2026-12-22T02:28:47.439Z',
      rangeTo: '2026-12-23T06:28:47.439Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });
  await assertCodexT2StudyRejected(gP1R5Case2, 'gov:study:codex-t2-unsplit', 2, 'P1-R5-1 Case 2 (already-existing unmarked holdout knownAt <= asOf < rangeTo)');

  // Case 3a: Unsplit Study + unmarked contaminated split with malformed `knownAt: 'not-a-date'` -> REJECTED!
  const gP1R5Case3a = mockGraph({
    ...unsplitBaseEntries,
    'ValidationSplit:gov:split:p1-r5-case3a-malformed': {
      splitId: 'gov:split:p1-r5-case3a-malformed',
      title: 'Contaminated Split With Malformed knownAt',
      studyRef: 'gov:study:codex-t2-unsplit',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-22T00:00:00.000Z',
      rangeTo: '2026-12-22T12:00:00.000Z',
      knownAt: 'not-a-date',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });
  await assertCodexT2StudyRejected(gP1R5Case3a, 'gov:study:codex-t2-unsplit', 2, 'P1-R5-1 Case 3a (malformed knownAt)');

  // Case 3b: Unsplit Study + unmarked split missing `knownAt`/`createdAt` -> REJECTED!
  const gP1R5Case3b = mockGraph({
    ...unsplitBaseEntries,
    'ValidationSplit:gov:split:p1-r5-case3b-missing-ts': {
      splitId: 'gov:split:p1-r5-case3b-missing-ts',
      title: 'Unmarked Split Missing knownAt/createdAt',
      studyRef: 'gov:study:codex-t2-unsplit',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-19T20:00:00.000Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });
  await assertCodexT2StudyRejected(gP1R5Case3b, 'gov:study:codex-t2-unsplit', 2, 'P1-R5-1 Case 3b (missing knownAt/createdAt)');

  // Case 4: Split Study with clean `sp1` (`inner_dev`, 2026-12-17..20) AND already-existing contaminated `sp2`
  // (`inner_dev`, `knownAt <= asOf < rangeTo`) -> REJECTED!
  const gP1R5Case4 = mockGraph({
    ...unsplitBaseEntries,
    'ValidationSplit:gov:split:p1-r5-case4-sp1-clean': {
      splitId: 'gov:split:p1-r5-case4-sp1-clean',
      title: 'Clean Inner-Dev Split sp1',
      studyRef: 'gov:study:codex-t2-unsplit',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-17T17:09:39.050Z',
      rangeTo: '2026-12-20T20:00:00.000Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'ValidationSplit:gov:split:p1-r5-case4-sp2-contam': {
      splitId: 'gov:split:p1-r5-case4-sp2-contam',
      title: 'Already-Existing Contaminated Inner-Dev Split sp2 (knownAt <= asOf < rangeTo)',
      studyRef: 'gov:study:codex-t2-unsplit',
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-21T10:00:00.000Z',
      rangeTo: '2026-12-22T06:00:00.000Z',
      knownAt: '2026-12-21T21:30:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });
  await assertCodexT2StudyRejected(gP1R5Case4, 'gov:study:codex-t2-unsplit', 2, 'P1-R5-1 Case 4 (split Study clean sp1 + already-existing contaminated sp2)');
});

test('MondayV3 P2 R28 Factor Assets & Lineage: guards, edits, immutability, deduplication, failure retention, cross-model lineage, PIT/MAC invariance, and zero marked-row scans', async () => {
  const {
    R28_DATASET_FAMILY,
    buildR28FactorPayload,
    buildR28FactorVersionPayload,
    buildR28ModelConsumptionPayload,
    loadR28FactorInventory,
  } = await import('../../research-pipeline/v3-rsi/r28-factor-adapter.mjs');

  const inv = loadR28FactorInventory();
  const rawRet4h = inv.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_4h');
  const rawOiXRet = inv.rawFactors.find((f) => f.canonicalSlug === 'r28_oi_x_ret_24h');
  const rawPremDiff = inv.rawFactors.find((f) => f.canonicalSlug === 'r28_prem_diff_24h');

  const STUDY_ID = 'gov:study:p2-unit-r28';
  const SPLIT_ID = 'gov:split:p2-unit-r28-inner-dev';
  const EVAL_SUP_ID = 'src:eval:p2-unit-r28-supported';
  const EVAL_FAIL_ID = 'src:eval:p2-unit-r28-falsified';
  const DIR_FAIL_ID = 'gov:dir:p2-unit-r28-clip';
  const PROG_LGBM_ID = 'gov:prog:p2-unit-lgbm';
  const PROG_XSTFM_ID = 'gov:prog:p2-unit-xstfm';
  const AS_OF_BASE = '2026-09-05T00:00:00.000Z';
  const FACTOR_KNOWN_BASE = '2026-09-01T00:00:00.000Z';
  const KNOWN_BASE = '2026-09-01T12:00:00.000Z';
  const EVAL_BASE = '2026-09-02T12:00:00.000Z';
  const CONSUME_BASE = '2026-09-03T12:00:00.000Z';

  const g = mockGraph({
    ...Object.fromEntries([
      makeBoundaryEntry(R28_DATASET_FAMILY, [
        { windowId: 'src:split:r28-sealed', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z', purgeGapSeconds: 86_400 },
      ]),
    ]),
    [`Study:${STUDY_ID}`]: {
      studyId: STUDY_ID,
      title: 'R28 Unit Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'manual',
      targetMetric: 'net_sharpe_6bp',
      targetThreshold: 0.25,
      problem: 'R28 XS factor modeling',
      datasetFamily: R28_DATASET_FAMILY,
      periodFrom: '2026-06-08T00:00:00.000Z',
      periodTo: '2026-08-31T00:00:00.000Z',
      knownAt: '2026-08-31T23:00:00.000Z',
      state: 'Executing',
    },
    [`ValidationSplit:${SPLIT_ID}`]: {
      splitId: SPLIT_ID,
      title: 'R28 Inner-Dev Split',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-08-11T00:00:00.000Z',
      rangeTo: '2026-08-31T00:00:00.000Z',
      knownAt: '2026-08-31T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    // Marked SEALED_HOLDOUT split & report present in the store to verify zero marked-row scans in write guards!
    'ValidationSplit:src:split:p2-unit-sealed': {
      splitId: 'src:split:p2-unit-sealed',
      title: 'Synthetic Sealed Holdout',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'sealed_holdout',
      frozen: true,
      rangeFrom: '2026-12-08T00:00:00.000Z',
      rangeTo: '2026-12-15T00:00:00.000Z',
      knownAt: '2026-08-31T00:00:00.000Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
    'EvaluationReport:src:eval:p2-unit-sealed': {
      reportId: 'src:eval:p2-unit-sealed',
      title: 'Synthetic Sealed Report',
      studyRef: STUDY_ID,
      splitRef: 'src:split:p2-unit-sealed',
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'p2-unit',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 30, netReturnBps: 24, meanNetBps: 24, realizedSlippageBps: 2, sharpe: 3.1, maxDrawdownPct: 2, winRate: 0.6, tradeCount: 100 },
      costBreakdown: { venueFeeBps: 4, slippageBps: 2, totalCostBps: 6, coverage: 'complete' },
      evidenceDigest: SHA_A,
      knownAt: EVAL_BASE,
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
    [`EvaluationReport:${EVAL_SUP_ID}`]: {
      reportId: EVAL_SUP_ID,
      title: 'Supported R28 Factor Report',
      studyRef: STUDY_ID,
      splitRef: SPLIT_ID,
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'p2-unit',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 14, netReturnBps: 8, meanNetBps: 8, realizedSlippageBps: 2, sharpe: 1.2, maxDrawdownPct: 4.1, winRate: 0.55, tradeCount: 100 },
      costBreakdown: { venueFeeBps: 4, slippageBps: 2, totalCostBps: 6, coverage: 'complete' },
      evidenceDigest: SHA_A,
      knownAt: EVAL_BASE,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`EvaluationReport:${EVAL_FAIL_ID}`]: {
      reportId: EVAL_FAIL_ID,
      title: 'Falsified R28 Factor Report',
      studyRef: STUDY_ID,
      splitRef: SPLIT_ID,
      conclusion: 'does_not_meet',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'p2-unit',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 2, netReturnBps: -4, meanNetBps: -4, realizedSlippageBps: 2, sharpe: -0.5, maxDrawdownPct: 12, winRate: 0.43, tradeCount: 100 },
      costBreakdown: { venueFeeBps: 4, slippageBps: 2, totalCostBps: 6, coverage: 'complete' },
      evidenceDigest: SHA_B,
      knownAt: EVAL_BASE,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`LearningDirective:${DIR_FAIL_ID}`]: {
      directiveId: DIR_FAIL_ID,
      title: 'Require MAD clipping',
      status: 'active',
      scope: 'trend_alpha:r28_xs_perp',
      summary: 'Clip robust z-scores to [-4, 4].',
      falsifiedClaim: 'Unclipped z-scores beat 6bp cost.',
      recordedBy: 'independent-evaluator',
      recordedAt: EVAL_BASE,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`PlaybookProgram:${PROG_LGBM_ID}`]: {
      programId: PROG_LGBM_ID,
      title: 'R28 LGBM Program',
      studyRef: STUDY_ID,
      paradigm: 'trend_alpha',
      knownAt: CONSUME_BASE,
    },
    [`PlaybookProgram:${PROG_XSTFM_ID}`]: {
      programId: PROG_XSTFM_ID,
      title: 'R28 XS Transformer Program',
      studyRef: STUDY_ID,
      paradigm: 'trend_alpha',
      knownAt: CONSUME_BASE,
    },
  });

  const researchCtx = { ...g.context('research-agent'), principal: { role: 'research-agent', owner: 'research-agent' } };
  const evalCtx = { ...g.context('independent-evaluator'), principal: { role: 'independent-evaluator', owner: 'independent-evaluator' } };
  const opCtx = { ...g.context('operator'), principal: { role: 'operator', owner: 'operator', markings: ['SEALED_HOLDOUT', 'FOLD_VALIDATION'] } };
  const opsUnauthCtx = { ...g.context('trading-operations-agent'), principal: { role: 'trading-operations-agent', owner: 'trading-operations-agent' } };

  const fRet4h = buildR28FactorPayload(rawRet4h, { knownAt: FACTOR_KNOWN_BASE });
  const fvRet4hV1 = buildR28FactorVersionPayload(rawRet4h, {
    version: '1.0.0',
    splitRef: SPLIT_ID,
    studyRef: STUDY_ID,
    codeDigest: SHA_A,
    featureMatrixRef: 'foundry://artifacts/r28/unit/r28_matrix_tab_52_v1.npz',
    featureMatrixDigest: SHA_B,
    knownAt: KNOWN_BASE,
  });
  const fvRet4hFail = buildR28FactorVersionPayload(rawRet4h, {
    version: '0.9.0-falsified',
    splitRef: SPLIT_ID,
    studyRef: STUDY_ID,
    codeDigest: SHA_A,
    featureMatrixRef: 'foundry://artifacts/r28/unit/r28_matrix_tab_52_unclipped.npz',
    featureMatrixDigest: 'c'.repeat(64),
    transformConfigOverride: { featureVersion: 'v0', transforms: [{ kind: 'unclipped' }] },
    knownAt: '2026-09-01T06:00:00.000Z',
  });

  // 1. Positive RegisterFactor + RegisterFactorVersion + Replay Idempotency + Zero marked-row scans
  assert.equal(await guards.CanRegisterFactor(fRet4h, researchCtx), true);
  assert.equal(await guards.CanRegisterFactor(fRet4h, opsUnauthCtx), false, 'Unauthorized trading-operations-agent rejected');
  await edits.RegisterFactor(fRet4h, researchCtx);
  assert.equal(await guards.CanRegisterFactor(fRet4h, researchCtx), true, 'Exact replay is idempotent');
  assert.equal(await guards.CanRegisterFactor({ ...fRet4h, factorId: 'gov:factor:r28_xs_perp:alias_dup' }, researchCtx), false, 'Duplicate definition under different factorId rejected');

  assert.equal(await guards.CanRegisterFactorVersion(fvRet4hV1, researchCtx), true);
  const { computeFactorVersionImmutabilityDigest } = await import('../handlers/factor-assets-validator.mjs');
  for (const [before, after] of [['"close"', '"open_interest"'], ['"Constant":"4"', '"Constant":"161"']]) {
    const changed = { ...fvRet4hV1, expressionAstJson: fvRet4hV1.expressionAstJson.replaceAll(before, after) };
    assert.notEqual(changed.expressionAstJson, fvRet4hV1.expressionAstJson);
    changed.immutabilityDigest = computeFactorVersionImmutabilityDigest(changed);
    assert.equal(await guards.CanRegisterFactorVersion(changed, researchCtx), false);
    delete changed.immutabilityDigest;
    assert.equal(await guards.CanRegisterFactorVersion(changed, researchCtx), false);
  }
  // Recompute the outer hashes to test semantic validation independently of tamper detection.
  const withContract = (change, v = fvRet4hV1) => {
    const horizonMapping = JSON.parse(v.horizonMappingJson);
    const transformConfig = JSON.parse(v.transformConfigJson);
    change(horizonMapping.productionContract, horizonMapping, transformConfig);
    return {
      ...v, horizonMappingJson: JSON.stringify(horizonMapping), transformConfigJson: JSON.stringify(transformConfig),
      paramsDigest: sha256Canonical({ horizonMapping, transformConfig }), immutabilityDigest: undefined,
    };
  };
  const clocked = withContract((c, h, t) => {
    c.availability = 'bar_close';
    t.sourceShardMaxOpenUtc = '2026-08-30T23:00:00Z';
    t.sourceShardMaxAvailableAtUtc = '2026-08-31T00:00:00Z';
    t.sourceShardSha256 = SHA_A;
  });
  assert.equal(await guards.CanRegisterFactorVersion(clocked, researchCtx), true);
  for (const change of [
    (_, h) => delete h.productionContract,
    c => { c.inputs[0].name = 'open_interest'; },
    c => { c.inputs[0].unit = 'ratio'; },
    c => { c.inputs[0].dtype = 'float32'; },
    c => { c.inputs.push(c.inputs[0]); },
    c => { c.label.costBasis = 'after_all_costs'; },
    c => { c.outputPrecision = 'float64'; },
    c => { c.parityEvidence = { verified: true }; },
    (_, h) => { h.purgeGapHours = 12; },
    (_, h) => { h.purgeGapHours = 24 * 120; },
    (_, h, t) => {
      t.sourceShardMaxOpenUtc = '2026-08-31T00:00:00Z';
      t.sourceShardMaxAvailableAtUtc = '2026-08-31T01:00:00Z';
    },
    (_, h) => { h.lookbackHours = [1]; },
    (_, h) => { h.targetHorizons = ['4h']; },
    (_, h, t) => { t.sourceShardMaxAvailableAtUtc = t.sourceShardMaxOpenUtc; },
    (_, h, t) => {
      t.sourceShardMaxOpenUtc = '2026-09-01T12:00:00Z';
      t.sourceShardMaxAvailableAtUtc = '2026-09-01T13:00:00Z';
    },
  ]) {
    assert.equal(await guards.CanRegisterFactorVersion(withContract(change, clocked), researchCtx), false, String(change));
  }
  const withEvidence = withContract(c => {
    c.parityEvidence = { rustBuildSha256: SHA_A, comparisonSha256: SHA_B };
  });
  assert.equal(await guards.CanRegisterFactorVersion(withEvidence, researchCtx), true);
  assert.equal(await guards.CanRegisterFactorVersion({ ...withEvidence, paramsDigest: fvRet4hV1.paramsDigest }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({ ...withEvidence, immutabilityDigest: fvRet4hV1.immutabilityDigest }, researchCtx), false);
  await edits.RegisterFactorVersion(fvRet4hV1, researchCtx);
  assert.equal(await guards.CanRegisterFactorVersion(fvRet4hV1, researchCtx), true, 'Exact immutable replay is idempotent');
  assert.equal(await guards.CanRegisterFactorVersion({ ...fvRet4hV1, featureMatrixDigest: 'd'.repeat(64), immutabilityDigest: undefined }, researchCtx), false, 'Mutating immutable FactorVersion rejected');
  assert.equal(await guards.CanRegisterFactorVersion({ ...fvRet4hV1, factorVersionId: 'gov:factor-version:r28_ret_4h:alias_dup' }, researchCtx), false, 'Duplicate immutabilityDigest under different factorVersionId rejected');

  assert.equal(await guards.CanRegisterFactorVersion(withEvidence, researchCtx), false);
  const versionProps = g.records.get(`FactorVersion:${fvRet4hV1.factorVersionId}`).properties;
  assert.deepEqual(versionProps.inputColumns, ['close']);
  assert.deepEqual(versionProps.labelHorizons, ['4h', '12h', '24h']);
  assert.equal(versionProps.outputPrecision, 'float32');
  assert.equal(versionProps.availabilityBasis, 'unknown');
  assert.equal(versionProps.labelCostBasis, 'funding_only_before_fees_and_slippage');
  assert.equal(versionProps.purgeGapHours, 24);

  // Register falsified version candidate + governed evaluation + failure retention
  assert.equal(await guards.CanRegisterFactorVersion(fvRet4hFail, researchCtx), true);
  await edits.RegisterFactorVersion(fvRet4hFail, researchCtx);

  const evalSupInput = {
    factorVersion: { type: 'FactorVersion', id: fvRet4hV1.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: EVAL_SUP_ID },
    lifecycleState: 'evaluated_supported',
    evaluatedAt: EVAL_BASE,
  };
  assert.equal(await guards.CanRecordFactorEvaluation(evalSupInput, researchCtx), false, 'research-agent rejected on evaluator-only RecordFactorEvaluation');
  assert.equal(await guards.CanRecordFactorEvaluation(evalSupInput, evalCtx), true);
  await edits.RecordFactorEvaluation(evalSupInput, evalCtx);

  const evalFailInput = {
    factorVersion: { type: 'FactorVersion', id: fvRet4hFail.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: EVAL_FAIL_ID },
    lifecycleState: 'falsified_retained',
    failureDirective: { type: 'LearningDirective', id: DIR_FAIL_ID },
    failureRationale: 'Unclipped transform failed 6bp net return.',
    evaluatedAt: EVAL_BASE,
  };
  assert.equal(await guards.CanRecordFactorEvaluation(evalFailInput, evalCtx), true);
  await edits.RecordFactorEvaluation(evalFailInput, evalCtx);

  // Reject sealed evaluation report on RecordFactorEvaluation
  assert.equal(await guards.CanRecordFactorEvaluation({
    ...evalSupInput,
    evaluationReport: { type: 'EvaluationReport', id: 'src:eval:p2-unit-sealed' },
  }, evalCtx), false);

  // 2. Broken lineage & raw payload negatives
  assert.equal(await guards.CanRegisterFactorVersion({ ...fvRet4hV1, factorVersionId: 'gov:factor-version:bad:1', factorRef: 'gov:factor:missing' }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({ ...fvRet4hV1, factorVersionId: 'gov:factor-version:bad:2', splitRef: 'src:split:p2-unit-sealed', knownAt: '2026-12-20T00:00:00.000Z', immutabilityDigest: undefined }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({ ...fvRet4hV1, factorVersionId: 'gov:factor-version:bad:3', expressionAstJson: JSON.stringify({ archetype: 'TargetExposure', leverage: 2 }), immutabilityDigest: undefined }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({ ...fvRet4hV1, factorVersionId: 'gov:factor-version:bad:4', transformConfigJson: JSON.stringify({ rawMatrix: [[1, 2], [3, 4]] }), immutabilityDigest: undefined }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactor(buildR28FactorPayload(rawPremDiff, { datasetFamily: 'monday.no_boundary.v1', knownAt: KNOWN_BASE }), researchCtx), false);

  // 3. Cross-model consumption across 2 distinct R28 model families
  const cLgbm = buildR28ModelConsumptionPayload({
    factorVersionId: fvRet4hV1.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: 'res:model:unit-lgbm',
    modelFamily: 'lightgbm_3seed',
    armName: 'arm1_lgbm_xs_3seed',
    artifactUri: 'foundry://artifacts/r28/unit/lgbm.json',
    artifactDigest: 'e'.repeat(64),
    playbookProgramId: PROG_LGBM_ID,
    studyRef: STUDY_ID,
    consumedFeatureNames: rawRet4h.derivedFeatures,
    recordedAt: CONSUME_BASE,
  });
  const cXstfm = buildR28ModelConsumptionPayload({
    factorVersionId: fvRet4hV1.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: 'res:model:unit-xstfm',
    modelFamily: 'xs_asset_transformer_3seed',
    armName: 'arm3_xs_asset_transformer_3seed',
    artifactUri: 'foundry://artifacts/r28/unit/xstfm.npz',
    artifactDigest: 'f'.repeat(64),
    playbookProgramId: PROG_XSTFM_ID,
    studyRef: STUDY_ID,
    consumedFeatureNames: rawRet4h.derivedFeatures,
    recordedAt: CONSUME_BASE,
  });
  const sourceKey = `ValidationSplit:${SPLIT_ID}`;
  const originalSource = g.records.get(sourceKey);
  for (const patch of [
    { frozen: false }, { frozen: undefined }, { knownAt: undefined }, { knownAt: 'invalid' },
    // Known before the evaluation and query, but too late for either registered version.
    { knownAt: '2026-09-01T12:00:00.001Z' },
    { createdAt: '2026-09-01T12:00:00.001Z' },
  ]) {
    g.records.set(sourceKey, { ...originalSource, ...patch });
    assert.equal(await guards.CanRegisterFactorVersion(fvRet4hV1, researchCtx), false);
    assert.equal(await guards.CanRecordModelFactorConsumption(cLgbm, researchCtx), false);
    assert.equal(await guards.CanRecordFactorEvaluation(evalSupInput, evalCtx), false);
    const view = mockGraph(Object.fromEntries(g.records));
    const hidden = await queries.QueryFactorAssets({ asOf: AS_OF_BASE, factorId: fRet4h.factorId }, {
      ...view.context('research-agent'), principal: researchCtx.principal,
    });
    assert.equal(hidden.summary.versionCount, 0);
  }
  g.records.set(sourceKey, originalSource);
  assert.equal(await guards.CanRegisterFactorVersion(fvRet4hV1, researchCtx), true);

  const [boundaryKey, revisedBoundary] = makeBoundaryEntry(R28_DATASET_FAMILY, [lateFactorWindow]);
  const oldBoundary = g.records.get(boundaryKey);
  assert.ok(oldBoundary);
  g.records.set(boundaryKey, revisedBoundary);
  assert.equal(await guards.CanRegisterFactorVersion(fvRet4hV1, researchCtx), false);
  assert.equal(await guards.CanRecordModelFactorConsumption(cLgbm, researchCtx), false);
  assert.equal(await guards.CanRecordFactorEvaluation(evalSupInput, evalCtx), false);
  // Keep the read-side query separate from the write-only MAC scan counter below.
  const readView = mockGraph(Object.fromEntries(g.records));
  const unavailable = await queries.QueryFactorAssets({ asOf: AS_OF_BASE, factorId: fRet4h.factorId }, {
    ...readView.context('research-agent'), principal: researchCtx.principal,
  });
  assert.equal(unavailable.summary.versionCount, 0);

  // Changing the report to another clean split must not evade the original source split check.
  const report = g.records.get(`EvaluationReport:${EVAL_SUP_ID}`);
  const otherId = 'gov:split:p2-alternate-training';
  g.records.set(`ValidationSplit:${otherId}`, {
    ...g.records.get(`ValidationSplit:${SPLIT_ID}`), splitId: otherId, role: 'train',
    rangeFrom: '2026-07-01T00:00:00.000Z', rangeTo: '2026-07-08T00:00:00.000Z',
  });
  g.records.set(`EvaluationReport:${EVAL_SUP_ID}`, { ...report, splitRef: otherId });
  assert.equal(await guards.CanRecordFactorEvaluation(evalSupInput, evalCtx), false);
  g.records.set(boundaryKey, oldBoundary);
  assert.equal(await guards.CanRecordFactorEvaluation(evalSupInput, evalCtx), true);
  const other = g.records.get(`ValidationSplit:${otherId}`);
  for (const patch of [
    { frozen: false }, { knownAt: undefined }, { knownAt: '2026-09-02T12:00:00.001Z' },
  ]) {
    g.records.set(`ValidationSplit:${otherId}`, { ...other, ...patch });
    assert.equal(await guards.CanRecordFactorEvaluation(evalSupInput, evalCtx), false);
  }
  // The report split can become available after registration, up to the evaluation timestamp.
  g.records.set(`ValidationSplit:${otherId}`, { ...other, knownAt: EVAL_BASE });
  assert.equal(await guards.CanRecordFactorEvaluation(evalSupInput, evalCtx), true);
  g.records.set(`EvaluationReport:${EVAL_SUP_ID}`, report);
  g.records.delete(`ValidationSplit:${otherId}`);
  assert.equal(await guards.CanRecordModelFactorConsumption(cLgbm, researchCtx), true);
  assert.equal(await guards.CanRecordModelFactorConsumption(cXstfm, researchCtx), true);
  assert.equal(await guards.CanRecordModelFactorConsumption({ ...cLgbm, consumerId: 'res:model:bad-weights', artifactUri: `data:application/octet-stream;base64,${'A'.repeat(256)}` }, researchCtx), false);
  await edits.RecordModelFactorConsumption(cLgbm, researchCtx);
  await edits.RecordModelFactorConsumption(cXstfm, researchCtx);

  // Assert ZERO marked rows were ever read by ANY write guard!
  assert.equal(g.markedRowsRead.length, 0, `Write guards must read ZERO marked rows, got ${JSON.stringify(g.markedRowsRead)}`);

  // 4. Forward & Reverse Queries + PIT & MAC Bit-for-Bit Invariance (operator == research-agent)
  const fwdResBase = await queries.QueryFactorAssets({ asOf: AS_OF_BASE, factorId: fRet4h.factorId }, researchCtx);
  const fwdOpBase = await queries.QueryFactorAssets({ asOf: AS_OF_BASE, factorId: fRet4h.factorId }, opCtx);
  assert.equal(JSON.stringify(fwdResBase), JSON.stringify(fwdOpBase));
  assert.equal(fwdResBase.summary.versionCount, 2);
  assert.equal(fwdResBase.summary.supportedVersionCount, 1);
  assert.equal(fwdResBase.summary.falsifiedRetainedVersionCount, 1);
  assert.deepEqual(fwdResBase.summary.distinctModelFamilies, ['lightgbm_3seed', 'xs_asset_transformer_3seed']);

  const revLgbm = await queries.QueryModelFactorLineage({ asOf: AS_OF_BASE, modelArtifactId: 'res:model:unit-lgbm' }, researchCtx);
  assert.equal(revLgbm.direction, 'reverse');
  assert.equal(revLgbm.consumers.length, 1);
  assert.equal(revLgbm.consumers[0].consumedFactorVersions[0].factorVersionId, fvRet4hV1.factorVersionId);

  assert.equal(revLgbm.consumers[0].consumedFactorVersions[0].rustParity, 'unknown');
  assert.equal(fwdResBase.factors[0].versions[0].productionContractStatus, 'declared');
  const original = g.records.get(`FactorVersion:${fvRet4hV1.factorVersionId}`);
  const historical = structuredClone(original.properties);
  delete historical.productionSchema;
  const oldMapping = JSON.parse(historical.horizonMappingJson);
  delete oldMapping.productionContract;
  historical.horizonMappingJson = JSON.stringify(oldMapping);
  g.records.set(`FactorVersion:${fvRet4hV1.factorVersionId}`, { ...original, properties: historical });
  const prior = await queries.QueryFactorAssets({ asOf: AS_OF_BASE, factorVersionId: fvRet4hV1.factorVersionId }, researchCtx);
  assert.equal(prior.factors[0].versions[0].productionContractStatus, 'unknown');
  g.records.set(`FactorVersion:${fvRet4hV1.factorVersionId}`, original);

  // Inject future Factor + future consumer on existing v1 -> baseline query remains bit-for-bit identical!
  const fFutureOi = buildR28FactorPayload(rawOiXRet, { knownAt: '2026-09-15T00:00:00.000Z' });
  await edits.RegisterFactor(fFutureOi, researchCtx);
  await edits.RecordModelFactorConsumption(buildR28ModelConsumptionPayload({
    factorVersionId: fvRet4hV1.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: 'res:model:unit-future-ridge',
    modelFamily: 'ridge_purged_inner_cv',
    artifactUri: 'foundry://artifacts/r28/unit/ridge.npz',
    artifactDigest: '1'.repeat(64),
    studyRef: STUDY_ID,
    recordedAt: '2026-09-16T00:00:00.000Z',
  }), researchCtx);

  const fwdResAfter = await queries.QueryFactorAssets({ asOf: AS_OF_BASE, factorId: fRet4h.factorId }, researchCtx);
  const fwdOpAfter = await queries.QueryFactorAssets({ asOf: AS_OF_BASE, factorId: fRet4h.factorId }, opCtx);
  const fwdResAuditDenied = await queries.QueryFactorAssets({ asOf: AS_OF_BASE, factorId: fRet4h.factorId, includeContainmentAudit: true }, researchCtx);
  assert.equal(JSON.stringify(fwdResAfter), JSON.stringify(fwdResBase));
  assert.equal(JSON.stringify(fwdOpAfter), JSON.stringify(fwdOpBase));
  assert.equal(JSON.stringify(fwdResAuditDenied), JSON.stringify(fwdResBase));

  // Malformed / null asOf fail closed
  await assert.rejects(() => queries.QueryFactorAssets({ asOf: null }, researchCtx), /Fail-closed/);
  await assert.rejects(() => queries.QueryModelFactorLineage({ asOf: 'bad-date' }, researchCtx), /Fail-closed/);
});

test('MondayV3 P2 Blind Review Round 1 Regressions: P0-1 statusLedger PIT (4 vectors), P0-2 sealed attestation side-channel, P0-3 containment/leak, P1-1 immutable eval/createdAt/replay, P1-2 recursive config/matrix, P2-2 15 Rust ASTs & principal hardening', async () => {
  const {
    R28_DATASET_FAMILY,
    buildR28FactorPayload,
    buildR28FactorVersionPayload,
    buildR28ModelConsumptionPayload,
    buildRustFactorAstForR28Slug,
    loadR28FactorInventory,
  } = await import('../../research-pipeline/v3-rsi/r28-factor-adapter.mjs');
  const { validateFactorAst } = await import('../handlers/factor-ast-validator.mjs');

  const inv = loadR28FactorInventory();

  // P2-2a: ALL 15 rust_factor_ast-capable R28 raw factors build valid Rust FactorAsts passing validateFactorAst
  const rustCapable = inv.rawFactors.filter((f) => f.expressionKindCapable === 'rust_factor_ast');
  assert.equal(rustCapable.length, 15);
  for (const rf of rustCapable) {
    const astObj = buildRustFactorAstForR28Slug(rf.canonicalSlug);
    assert.ok(astObj, `Missing Rust FactorAst builder for ${rf.canonicalSlug}`);
    const v = validateFactorAst(JSON.stringify(astObj));
    assert.equal(v.ok, true, `Rust FactorAst failed for ${rf.canonicalSlug}: ${v.error}`);
  }

  const rawRet4h = inv.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_4h');
  const rawOiXRet = inv.rawFactors.find((f) => f.canonicalSlug === 'r28_oi_x_ret_24h');
  const rawPremDiff = inv.rawFactors.find((f) => f.canonicalSlug === 'r28_prem_diff_24h');
  const STUDY_ID = 'gov:study:p2-r1-fix';
  const SPLIT_ID = 'gov:split:p2-r1-fix-inner-dev';
  const OVERLAP_SPLIT_ID = 'src:split:p2-r1-overlap-holdout';
  const EVAL_FAIL_T1 = 'src:eval:p2-r1-fail-t1';
  const EVAL_OVERLAP = 'src:eval:p2-r1-overlap';
  const PROG_ID = 'gov:prog:p2-r1-lgbm';
  const OPAQUE_SEALED_ID = 'src:eval:r28-sealed-opaque-999';

  const T1 = '2026-09-01T12:00:00.000Z';
  const T1_EVAL = '2026-09-02T12:00:00.000Z';
  const T2 = '2026-09-05T00:00:00.000Z';
  const T3 = '2026-09-15T00:00:00.000Z';
  const T4 = '2026-09-20T00:00:00.000Z';

  const g = mockGraph({
    ...Object.fromEntries([
      makeBoundaryEntry(
        R28_DATASET_FAMILY,
        [{ windowId: 'src:split:r28-sealed', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z', purgeGapSeconds: 86_400 }],
        { restrictedRefIds: [OPAQUE_SEALED_ID] },
      ),
    ]),
    [`Study:${STUDY_ID}`]: {
      studyId: STUDY_ID,
      title: 'R28 Round 1 Fix Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'manual',
      targetMetric: 'net_sharpe_6bp',
      targetThreshold: 0.25,
      problem: 'Round 1 adversarial regression tests',
      datasetFamily: R28_DATASET_FAMILY,
      periodFrom: '2026-06-08T00:00:00.000Z',
      periodTo: '2026-08-31T00:00:00.000Z',
      knownAt: '2026-08-31T23:00:00.000Z',
      state: 'Executing',
    },
    [`ValidationSplit:${SPLIT_ID}`]: {
      splitId: SPLIT_ID,
      title: 'Clean Inner-Dev Split',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-08-11T00:00:00.000Z',
      rangeTo: '2026-08-31T00:00:00.000Z',
      knownAt: '2026-08-31T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`ValidationSplit:${OVERLAP_SPLIT_ID}`]: {
      splitId: OVERLAP_SPLIT_ID,
      title: 'Unmarked Split Overlapping Sealed Holdout',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-12-10T00:00:00.000Z',
      rangeTo: '2026-12-12T00:00:00.000Z',
      knownAt: '2026-12-12T01:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`EvaluationReport:${EVAL_FAIL_T1}`]: {
      reportId: EVAL_FAIL_T1,
      title: 'Clean Failing Pre-All-Costs Eval at T1',
      studyRef: STUDY_ID,
      splitRef: SPLIT_ID,
      conclusion: 'does_not_meet',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'p2-r1',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 1, netReturnBps: -5, meanNetBps: -5, realizedSlippageBps: 2, sharpe: -0.4, maxDrawdownPct: 10, winRate: 0.4, tradeCount: 50 },
      costBreakdown: { venueFeeBps: 4, slippageBps: 2, totalCostBps: 6, coverage: 'complete' },
      evidenceDigest: SHA_A,
      knownAt: T1_EVAL,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`EvaluationReport:${EVAL_OVERLAP}`]: {
      reportId: EVAL_OVERLAP,
      title: 'Holdout-Overlapping Eval Report',
      studyRef: STUDY_ID,
      splitRef: OVERLAP_SPLIT_ID,
      conclusion: 'does_not_meet',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'p2-r1',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 1, netReturnBps: -5, meanNetBps: -5, realizedSlippageBps: 2, sharpe: -0.4, maxDrawdownPct: 10, winRate: 0.4, tradeCount: 50 },
      costBreakdown: { venueFeeBps: 4, slippageBps: 2, totalCostBps: 6, coverage: 'complete' },
      evidenceDigest: SHA_B,
      knownAt: '2026-12-12T02:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`PlaybookProgram:${PROG_ID}`]: {
      programId: PROG_ID,
      title: 'R28 LGBM Baseline Program',
      studyRef: STUDY_ID,
      paradigm: 'trend_alpha',
      knownAt: T1,
    },
  });

  const researchCtx = { ...g.context('research-agent'), principal: { role: 'research-agent', owner: 'research-agent' } };
  const evalCtx = { ...g.context('independent-evaluator'), principal: { role: 'independent-evaluator', owner: 'independent-evaluator' } };
  const spoofHexRoleCtx = { ...g.context('spoof'), principal: { role: 'a'.repeat(64), owner: 'a'.repeat(64) } };

  // P2-2c: 64-hex in principal.role must be rejected
  const f1 = buildR28FactorPayload(rawRet4h, { knownAt: T1, createdAt: T1 });
  const f2 = buildR28FactorPayload(rawOiXRet, { knownAt: T1, createdAt: T1 });
  const f3 = buildR28FactorPayload(rawPremDiff, { knownAt: T1, createdAt: T1 });
  assert.equal(await guards.CanRegisterFactor(f1, spoofHexRoleCtx), false, 'P2-2c: arbitrary 64-hex principal.role rejected');

  // P1-1: invalid createdAt fails guard (409) instead of throwing 500 in edit
  assert.equal(await guards.CanRegisterFactor({ ...f1, createdAt: 'not-a-valid-date' }, researchCtx), false);
  await edits.RegisterFactor(f1, researchCtx);
  await edits.RegisterFactor(f2, researchCtx);
  await edits.RegisterFactor(f3, researchCtx);
  // Conflicting createdAt on replay rejected
  assert.equal(await guards.CanRegisterFactor({ ...f1, createdAt: T2 }, researchCtx), false);

  // P1-1: FactorVersion.knownAt < parentFactor.knownAt rejected
  const fv1 = buildR28FactorVersionPayload(rawRet4h, {
    version: '1.0.0', splitRef: SPLIT_ID, studyRef: STUDY_ID, codeDigest: SHA_A, featureMatrixRef: 'foundry://artifacts/r28/unit/r28_matrix_tab_52_r1.npz', featureMatrixDigest: SHA_B, knownAt: T1, createdAt: T1,
  });
  const fv2 = buildR28FactorVersionPayload(rawOiXRet, {
    version: '1.0.0', splitRef: SPLIT_ID, studyRef: STUDY_ID, codeDigest: SHA_A, featureMatrixRef: 'foundry://artifacts/r28/unit/r28_matrix_tab_52_r1.npz', featureMatrixDigest: SHA_B, knownAt: T1, createdAt: T1,
  });
  assert.equal(await guards.CanRegisterFactorVersion({
    ...fv1, factorVersionId: 'gov:factor-version:r28_ret_4h:before-parent', knownAt: '2026-09-01T00:00:00.000Z', createdAt: '2026-09-01T00:00:00.000Z', immutabilityDigest: undefined,
  }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({ ...fv1, createdAt: 'bad-created-at' }, researchCtx), false);
  await edits.RegisterFactorVersion(fv1, researchCtx);
  await edits.RegisterFactorVersion(fv2, researchCtx);
  assert.equal(await guards.CanRegisterFactorVersion({ ...fv1, createdAt: T2 }, researchCtx), false);

  // P1-2: recursive config separation & mixed-type matrix/vector detection
  assert.equal(await guards.CanRegisterFactor({
    ...buildR28FactorPayload(rawRet4h, { factorId: 'gov:factor:r28_xs_perp:nested_bad', knownAt: T1 }),
    definitionSpecJson: JSON.stringify({ inputs: ['close'], formula: 'r4', extra: { hyperparameters: { lr: 0.01 }, leverage: 5 } }),
    canonicalDefinitionDigest: undefined,
  }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({
    ...fv2,
    factorVersionId: 'gov:factor-version:r28_oi:nested-expr-bad',
    expressionKind: 'python_panel_transform',
    expressionAstJson: JSON.stringify({ kind: 'python_panel_transform', nested: { hyperparameters: { epochs: 18 }, arms: ['arm1'] } }),
    immutabilityDigest: undefined,
  }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({
    ...fv2,
    factorVersionId: 'gov:factor-version:r28_oi:nested-matrix-bad',
    transformConfigJson: JSON.stringify({ nestedModel: { leverage: 3 }, matrix: [[1.1, 2.2, 3.3], [4.4, 5.5, null]] }),
    immutabilityDigest: undefined,
  }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({
    ...fv2,
    factorVersionId: 'gov:factor-version:r28_oi:mixed-vec-bad',
    transformConfigJson: JSON.stringify({ vec: [...Array.from({ length: 40 }, (_, i) => i * 0.1), null] }),
    immutabilityDigest: undefined,
  }, researchCtx), false);

  // P0-3: CanUpdateFactorStatus blocks holdout-overlapping split & SEALED_HOLDOUT / opaque restricted ref leaks
  assert.equal(await guards.CanUpdateFactorStatus({
    factor: { type: 'Factor', id: f1.factorId },
    toStatus: 'falsified_retained',
    falsifiedReason: 'Holdout overlap test',
    falsifyingEvaluation: { type: 'EvaluationReport', id: EVAL_OVERLAP },
    updatedAt: '2026-12-13T00:00:00.000Z',
  }, evalCtx), false, 'P0-3: UpdateFactorStatus must reject holdout-overlapping evaluation report');
  assert.equal(await guards.CanUpdateFactorStatus({
    factor: { type: 'Factor', id: f1.factorId },
    toStatus: 'falsified_retained',
    falsifiedReason: `Leaks ${OPAQUE_SEALED_ID} Sharpe=3.1`,
    updatedAt: T3,
  }, evalCtx), false, 'P0-3: UpdateFactorStatus must reject opaque restricted ref ID in falsifiedReason');
  assert.equal(await guards.CanRecordFactorEvaluation({
    factorVersion: { type: 'FactorVersion', id: fv1.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: EVAL_FAIL_T1 },
    lifecycleState: 'falsified_retained',
    failureRationale: `Leaks SEALED_HOLDOUT ${OPAQUE_SEALED_ID}`,
    evaluatedAt: T3,
  }, evalCtx), false, 'P0-3: RecordFactorEvaluation must reject sealed/opaque leak in failureRationale');

  // P0-1 Vector 1: UpdateFactorStatus(deprecated) at T3 > T2 leaves asOf=T2 active
  await edits.UpdateFactorStatus({ factor: { type: 'Factor', id: f1.factorId }, toStatus: 'deprecated', updatedAt: T3 }, evalCtx);
  assert.equal((await queries.QueryFactorAssets({ asOf: T2, factorId: f1.factorId }, researchCtx)).factors[0].status, 'active');
  assert.equal((await queries.QueryFactorAssets({ asOf: T4, factorId: f1.factorId }, researchCtx)).factors[0].status, 'deprecated');

  // P0-1 Vector 2: Manual UpdateFactorStatus(falsified_retained) at T3 > T2 leaves asOf=T2 active with no reason
  await edits.UpdateFactorStatus({
    factor: { type: 'Factor', id: f2.factorId }, toStatus: 'falsified_retained', falsifiedReason: 'Manual falsification at T3', updatedAt: T3,
  }, evalCtx);
  const f2AtT2 = (await queries.QueryFactorAssets({ asOf: T2, factorId: f2.factorId }, researchCtx)).factors[0];
  assert.equal(f2AtT2.status, 'active');
  assert.equal(f2AtT2.falsifiedReason, undefined);
  assert.equal((await queries.QueryFactorAssets({ asOf: T4, factorId: f2.factorId }, researchCtx)).factors[0].status, 'falsified_retained');

  // P0-1 Vector 3: RecordFactorEvaluation(evaluatedAt: T3 > T2, updateFactorStatus: true) with T1 report leaves asOf=T2 Factor=active & Version=registered
  await edits.RecordFactorEvaluation({
    factorVersion: { type: 'FactorVersion', id: fv1.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: EVAL_FAIL_T1 },
    lifecycleState: 'falsified_retained',
    failureRationale: 'Recorded at T3 using T1 report',
    updateFactorStatus: true,
    evaluatedAt: T3,
  }, evalCtx);
  const f1AtT2AfterEval = (await queries.QueryFactorAssets({ asOf: T2, factorId: f1.factorId }, researchCtx)).factors[0];
  assert.equal(f1AtT2AfterEval.status, 'active');
  assert.equal(f1AtT2AfterEval.versions[0].lifecycleState, 'registered');

  // P1-1: Overwriting existing reportId in RecordFactorEvaluation rejected; exact replay permitted
  assert.equal(await guards.CanRecordFactorEvaluation({
    factorVersion: { type: 'FactorVersion', id: fv1.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: EVAL_FAIL_T1 },
    lifecycleState: 'superseded',
    evaluatedAt: T4,
  }, evalCtx), false, 'P1-1: mutating existing evaluation ledger entry must be rejected');
  assert.equal(await guards.CanRecordFactorEvaluation({
    factorVersion: { type: 'FactorVersion', id: fv1.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: EVAL_FAIL_T1 },
    lifecycleState: 'falsified_retained',
    failureRationale: 'Recorded at T3 using T1 report',
    updateFactorStatus: true,
    evaluatedAt: T3,
  }, evalCtx), true, 'P1-1: exact idempotent evaluation replay allowed');

  // P0-1 Vector 4: Factor falsified at T1 then reverted to active at T3 preserves falsified_retained at T2!
  await edits.UpdateFactorStatus({
    factor: { type: 'Factor', id: f3.factorId }, toStatus: 'falsified_retained', falsifiedReason: 'Falsified at T1', updatedAt: T1_EVAL,
  }, evalCtx);
  await edits.UpdateFactorStatus({
    factor: { type: 'Factor', id: f3.factorId }, toStatus: 'active', updatedAt: T3,
  }, evalCtx);
  assert.equal((await queries.QueryFactorAssets({ asOf: T2, factorId: f3.factorId }, researchCtx)).factors[0].status, 'falsified_retained');
  assert.equal((await queries.QueryFactorAssets({ asOf: T4, factorId: f3.factorId }, researchCtx)).factors[0].status, 'active');

  // P0-2 + P1-1 consumption replay equality: future sealedEvaluationAttestedAt on PlaybookProgram does NOT erase T2 consumption!
  const cPayload = buildR28ModelConsumptionPayload({
    factorVersionId: fv1.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: 'res:model:p2-r1-lgbm',
    modelFamily: 'lightgbm_3seed',
    armName: 'arm1_lgbm_xs_3seed',
    artifactUri: 'foundry://artifacts/r28/r1/lgbm.json',
    artifactDigest: SHA_A,
    playbookProgramId: PROG_ID,
    studyRef: STUDY_ID,
    consumedFeatureNames: ['cs_r28_ret_4h', 'ts_r28_ret_4h'],
    recordedAt: T1_EVAL,
  });
  await edits.RecordModelFactorConsumption(cPayload, researchCtx);
  assert.deepEqual(g.records.get(`FactorVersion:${fv1.factorVersionId}`).properties.consumedByProgramRefs, [PROG_ID]);
  assert.equal(g.createdLinks.some(edge => edge.from.type === 'FactorVersion'), false);
  // Mutated armName / omitted studyRef / mutated consumedFeatureNames rejected on replay!
  assert.equal(await guards.CanRecordModelFactorConsumption({ ...cPayload, armName: 'MUTATED' }, researchCtx), false);
  assert.equal(await guards.CanRecordModelFactorConsumption({ ...cPayload, studyRef: undefined }, researchCtx), false);
  assert.equal(await guards.CanRecordModelFactorConsumption({ ...cPayload, consumedFeatureNames: ['ts_r28_ret_168h'] }, researchCtx), false);
  assert.equal(await guards.CanRecordModelFactorConsumption(cPayload, researchCtx), true);

  const fwdBeforeAttest = JSON.stringify(await queries.QueryFactorAssets({ asOf: T2, factorId: f1.factorId }, researchCtx));
  const revBeforeAttest = JSON.stringify(await queries.QueryModelFactorLineage({ asOf: T2, playbookProgramId: PROG_ID }, researchCtx));
  // Mutate PlaybookProgram.sealedEvaluationAttestedAt to T3 > T2
  g.records.get(`PlaybookProgram:${PROG_ID}`).sealedEvaluationAttestedAt = T3;
  const fwdAfterAttest = JSON.stringify(await queries.QueryFactorAssets({ asOf: T2, factorId: f1.factorId }, researchCtx));
  const revAfterAttest = JSON.stringify(await queries.QueryModelFactorLineage({ asOf: T2, playbookProgramId: PROG_ID }, researchCtx));
  assert.equal(fwdAfterAttest, fwdBeforeAttest, 'P0-2: future sealedEvaluationAttestedAt must NOT alter T2 QueryFactorAssets');
  assert.equal(revAfterAttest, revBeforeAttest, 'P0-2: future sealedEvaluationAttestedAt must NOT alter T2 QueryModelFactorLineage');
  assert.equal(g.markedRowsRead.length, 0, 'All Round 1 guards must keep 0 marked-row reads');
});

test('MondayV3 P2 Coordinator Round 2 Regressions: Blocker 3 recursion depth 17..24 + 25 fail-closed & Blocker 1 adapter/verifier guards', async () => {
  const {
    MAX_FACTOR_JSON_NESTING_DEPTH,
    validateFactorDefinitionSpecJson,
    validateFactorExpressionAstJson,
    validateFactorTransformConfigJson,
    validateFactorHorizonMappingJson,
  } = await import('../handlers/factor-assets-validator.mjs');
  const {
    R28_DATASET_FAMILY,
    buildR28FactorPayload,
    buildR28FactorVersionPayload,
    loadR28FactorInventory,
    verifyR28ExecutionManifest,
  } = await import('../../research-pipeline/v3-rsi/r28-factor-adapter.mjs');

  assert.equal(MAX_FACTOR_JSON_NESTING_DEPTH, 24);

  const nestAtDepth = (levels, leafObj) => {
    let cur = leafObj;
    for (let i = levels; i >= 1; i -= 1) {
      cur = { [`lvl_${i}`]: cur };
    }
    return cur;
  };

  // Blocker 3: 17, 18, 20, and 24 levels of nesting MUST catch forbidden keys across all 3 config JSON fields!
  for (const depth of [17, 18, 20, 24]) {
    const defBad = validateFactorDefinitionSpecJson(JSON.stringify({
      inputs: ['close'],
      formula: 'ret_4h',
      ...nestAtDepth(depth, { hyperparameters: { lr: 0.01 } }),
    }));
    assert.equal(defBad.ok, false, `definitionSpecJson must reject forbidden key at depth ${depth}`);
    assert.equal(defBad.code, 'transform_or_model_config_in_definition');

    const exprBad = validateFactorExpressionAstJson(
      'python_panel_transform',
      JSON.stringify({
        kind: 'python_panel_transform',
        ...nestAtDepth(depth, { leverage: 5 }),
      }),
    );
    assert.equal(exprBad.ok, false, `expressionAstJson must reject forbidden key at depth ${depth}`);
    assert.equal(exprBad.code, 'strategy_config_in_expression_ast');

    const transformBad = validateFactorTransformConfigJson(JSON.stringify({
      featureVersion: 'v1',
      ...nestAtDepth(depth, { arms: ['arm1'] }),
    }));
    assert.equal(transformBad.ok, false, `transformConfigJson must reject forbidden key at depth ${depth}`);
    assert.equal(transformBad.code, 'model_or_strategy_config_in_transform_config');
  }

  // Depth 24 benign object without forbidden keys is permitted
  const benign24Def = validateFactorDefinitionSpecJson(JSON.stringify({
    inputs: ['close'],
    formula: 'ret_4h',
    ...nestAtDepth(24, { benignNote: 'ok' }),
  }));
  assert.equal(benign24Def.ok, true, 'Benign object at exact depth 24 must pass');

  // Depth 25 benign object (overflow > 24, ZERO forbidden keys) MUST fail closed with `nesting_depth_exceeded`!
  const benign25Def = validateFactorDefinitionSpecJson(JSON.stringify({
    inputs: ['close'],
    formula: 'ret_4h',
    ...nestAtDepth(25, { benignNote: 'overflow' }),
  }));
  assert.equal(benign25Def.ok, false);
  assert.equal(benign25Def.code, 'nesting_depth_exceeded');

  const benign25Expr = validateFactorExpressionAstJson(
    'python_panel_transform',
    JSON.stringify({
      kind: 'python_panel_transform',
      ...nestAtDepth(25, { benignNote: 'overflow' }),
    }),
  );
  assert.equal(benign25Expr.ok, false);
  assert.equal(benign25Expr.code, 'nesting_depth_exceeded');

  const benign25Transform = validateFactorTransformConfigJson(JSON.stringify({
    featureVersion: 'v1',
    ...nestAtDepth(25, { benignNote: 'overflow' }),
  }));
  assert.equal(benign25Transform.ok, false);
  assert.equal(benign25Transform.code, 'nesting_depth_exceeded');

  const benign25Horizon = validateFactorHorizonMappingJson(JSON.stringify({
    barInterval: '1h',
    targetHorizons: ['4h'],
    ...nestAtDepth(25, { benignNote: 'overflow' }),
  }));
  assert.equal(benign25Horizon.ok, false);
  assert.equal(benign25Horizon.code, 'nesting_depth_exceeded');

  // Also verify CanRegisterFactor & CanRegisterFactorVersion guards reject depth 20 forbidden & depth 25 benign overflow!
  const inv = loadR28FactorInventory();
  const rawRet4h = inv.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_4h');
  const rawOiXRet = inv.rawFactors.find((f) => f.canonicalSlug === 'r28_oi_x_ret_24h');
  const STUDY_ID = 'gov:study:p2-r2-depth';
  const SPLIT_ID = 'gov:split:p2-r2-depth-inner';
  const T1 = '2026-09-01T12:00:00.000Z';
  const g = mockGraph({
    ...Object.fromEntries([
      makeBoundaryEntry(R28_DATASET_FAMILY, [
        { windowId: 'src:split:r28-sealed', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z', purgeGapSeconds: 86_400 },
      ]),
    ]),
    [`Study:${STUDY_ID}`]: {
      studyId: STUDY_ID, title: 'Depth Study', owner: 'research-agent', paradigm: 'trend_alpha',
      hypothesisAxis: 'representation', researchAllocationMode: 'manual', targetMetric: 'net_sharpe_6bp',
      targetThreshold: 0.25, problem: 'Depth guard test', datasetFamily: R28_DATASET_FAMILY,
      periodFrom: '2026-06-08T00:00:00.000Z', periodTo: '2026-08-31T00:00:00.000Z', knownAt: '2026-08-31T23:00:00.000Z', state: 'Executing',
    },
    [`ValidationSplit:${SPLIT_ID}`]: {
      splitId: SPLIT_ID, title: 'Depth Split', studyRef: STUDY_ID, datasetFamily: R28_DATASET_FAMILY,
      role: 'inner_dev', frozen: true, rangeFrom: '2026-08-11T00:00:00.000Z', rangeTo: '2026-08-31T00:00:00.000Z',
      knownAt: '2026-08-31T00:00:00.000Z', dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
  });
  const researchCtx = { ...g.context('research-agent'), principal: { role: 'research-agent', owner: 'research-agent' } };
  const fParent = buildR28FactorPayload(rawOiXRet, { knownAt: T1, createdAt: T1 });
  await edits.RegisterFactor(fParent, researchCtx);

  assert.equal(await guards.CanRegisterFactor({
    ...buildR28FactorPayload(rawRet4h, { factorId: 'gov:factor:r28_xs_perp:depth20_bad', knownAt: T1 }),
    definitionSpecJson: JSON.stringify({ inputs: ['close'], formula: 'r4', ...nestAtDepth(20, { hyperparameters: { lr: 0.05 } }) }),
    canonicalDefinitionDigest: undefined,
  }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactor({
    ...buildR28FactorPayload(rawRet4h, { factorId: 'gov:factor:r28_xs_perp:depth25_overflow', knownAt: T1 }),
    definitionSpecJson: JSON.stringify({ inputs: ['close'], formula: 'r4', ...nestAtDepth(25, { benign: true }) }),
    canonicalDefinitionDigest: undefined,
  }, researchCtx), false);

  const fvBase = buildR28FactorVersionPayload(rawOiXRet, {
    version: '1.0.0', splitRef: SPLIT_ID, studyRef: STUDY_ID, codeDigest: SHA_A,
    featureMatrixRef: 'foundry://artifacts/r28/unit/r28_matrix_tab_52_depth.npz', featureMatrixDigest: SHA_B, knownAt: T1, createdAt: T1,
  });
  assert.equal(await guards.CanRegisterFactorVersion({
    ...fvBase,
    factorVersionId: 'gov:factor-version:r28_oi:depth24-bad',
    expressionKind: 'python_panel_transform',
    expressionAstJson: JSON.stringify({ kind: 'python_panel_transform', ...nestAtDepth(24, { arms: ['arm1'] }) }),
    immutabilityDigest: undefined,
  }, researchCtx), false);
  assert.equal(await guards.CanRegisterFactorVersion({
    ...fvBase,
    factorVersionId: 'gov:factor-version:r28_oi:depth25-overflow',
    transformConfigJson: JSON.stringify({ featureVersion: 'v1', ...nestAtDepth(25, { benign: true }) }),
    immutabilityDigest: undefined,
  }, researchCtx), false);

  // Blocker 1 JS adapter guards: reject omitted featureMatrixRef and fabricated #tab_52 fragment
  assert.throws(() => buildR28FactorVersionPayload(rawRet4h, {
    version: '1.0.0', splitRef: SPLIT_ID, studyRef: STUDY_ID, codeDigest: SHA_A, featureMatrixDigest: SHA_B, knownAt: T1,
  }), /featureMatrixRef is required/);
  assert.throws(() => buildR28FactorVersionPayload(rawRet4h, {
    version: '1.0.0', splitRef: SPLIT_ID, studyRef: STUDY_ID, codeDigest: SHA_A,
    featureMatrixRef: 'gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz#tab_52',
    featureMatrixDigest: SHA_B, knownAt: T1,
  }), /Fabricated raw-dataset fragment URI is forbidden/);

  // Blocker 1 JS manifest verifier fails closed on unverified/fabricated manifest
  const badVerdict = verifyR28ExecutionManifest({
    schema: 'monday.r28_factor_lineage_manifest.v2',
    codeProvenance: { codePath: 'nonexistent.py', codeDigest: SHA_A },
    executionEvidence: {
      materializedMatrices: { tab_52: { uri: 'gs://bucket/raw.npz#tab_52', sha256: SHA_B, byteSize: 100 } },
      executedArms: [{ armName: 'arm2_temporal_tcn_3seed', executed: true, consumedMatrixKeys: ['tab_52'], consumedFeatureNames: ['ts_x'], consumedMatrixRefs: [{ matrixKey: 'tab_52' }], artifacts: [] }],
    },
  });
  assert.equal(badVerdict.ok, false);
  assert.ok(badVerdict.errors.some((e) => e.includes('matrix_fabricated_fragment_uri')));
  assert.ok(badVerdict.errors.some((e) => e.includes('tcn_arm_must_bind_cs_z_26_only')));

  // Round-3 JS verifier unit regressions: P1-R3-1 (mixed-case codepoint sort + arms/executedArms consistency),
  // P2-R3-1 (verified_files_unverified_commit), P2-R3-2 (directory file:// URI -> no EISDIR throw)
  const { mkdtempSync, writeFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { pathToFileURL } = await import('node:url');
  const { createHash } = await import('node:crypto');
  const { canonicalJsonBoundary, sha256HexBoundary } = await import('../handlers/protected-window-boundary.mjs');

  const tmpDir = mkdtempSync(join(tmpdir(), 'p2-r3-js-verifier-'));
  try {
    const shaFile = (p) => createHash('sha256').update(Buffer.from(p)).digest('hex');
    const workerBuf = '# isolated worker\n';
    const workerPath = join(tmpDir, 'worker.py');
    const matBuf = 'tab52-bytes';
    const matPath = join(tmpDir, 'r28_matrix_tab_52.npz');
    const upperBuf = '{"model":"lgbm"}\n';
    const upperPath = join(tmpDir, 'Model_LGBM.json');
    const lowerBuf = '{"ic":0.05}\n';
    const lowerPath = join(tmpDir, 'eval_metrics.json');
    writeFileSync(workerPath, workerBuf);
    writeFileSync(matPath, matBuf);
    writeFileSync(upperPath, upperBuf);
    writeFileSync(lowerPath, lowerBuf);

    const upperArt = { uri: pathToFileURL(upperPath).href, filename: 'Model_LGBM.json', role: 'model_weights', sha256: shaFile(upperBuf), byteSize: Buffer.byteLength(upperBuf), verified: true };
    const lowerArt = { uri: pathToFileURL(lowerPath).href, filename: 'eval_metrics.json', role: 'metadata', sha256: shaFile(lowerBuf), byteSize: Buffer.byteLength(lowerBuf), verified: true };
    // ASCII codepoint order puts 'Model_LGBM.json' BEFORE 'eval_metrics.json' (matching Python's sort)
    const bundleDigest = sha256HexBoundary(canonicalJsonBoundary([
      { byteSize: upperArt.byteSize, filename: upperArt.filename, role: upperArt.role, sha256: upperArt.sha256, uri: upperArt.uri },
      { byteSize: lowerArt.byteSize, filename: lowerArt.filename, role: lowerArt.role, sha256: lowerArt.sha256, uri: lowerArt.uri },
    ]));
    const matUri = pathToFileURL(matPath).href;
    const matSha = shaFile(matBuf);
    const baseManifest = {
      schema: 'monday.r28_factor_lineage_manifest.v2',
      codeProvenance: {
        codePath: workerPath,
        resolvedCodePath: workerPath,
        codeDigest: shaFile(workerBuf),
        codeCommitSha: null,
        codeProvenanceStatus: 'unverified',
        unverifiedReasons: ['git_commit_unavailable_or_not_a_repo'],
      },
      executionEvidence: {
        materializedMatrices: {
          tab_52: { matrixKey: 'tab_52', uri: matUri, sha256: matSha, byteSize: Buffer.byteLength(matBuf), verified: true },
        },
        executedArms: [{
          armName: 'arm1_lgbm_xs_3seed',
          executed: true,
          artifactsExported: true,
          exportScope: 'exported_arm',
          eligibleForModelArtifactConsumption: true,
          consumedMatrixKeys: ['tab_52'],
          consumedMatrixRefs: [{ matrixKey: 'tab_52', uri: matUri, sha256: matSha }],
          consumedFeatureNames: Array.from({ length: 52 }, (_, i) => `f_${i}`),
          artifacts: [lowerArt, upperArt],
          artifactBundleDigest: bundleDigest,
        }],
        exportedArtifactArms: [{
          armName: 'arm1_lgbm_xs_3seed',
          executed: true,
          artifactsExported: true,
          exportScope: 'exported_arm',
          eligibleForModelArtifactConsumption: true,
          consumedMatrixKeys: ['tab_52'],
          consumedMatrixRefs: [{ matrixKey: 'tab_52', uri: matUri, sha256: matSha }],
          consumedFeatureNames: Array.from({ length: 52 }, (_, i) => `f_${i}`),
          artifacts: [lowerArt, upperArt],
          artifactBundleDigest: bundleDigest,
        }],
        arms: [
          { armName: 'arm1_lgbm_xs_3seed', executed: true, artifactsExported: true, exportScope: 'exported_arm', eligibleForModelArtifactConsumption: true, artifacts: [lowerArt, upperArt], artifactBundleDigest: bundleDigest },
          { armName: 'arm0_zerofit_xs_ridge', executed: false, artifactsExported: false, exportScope: 'not_executed', eligibleForModelArtifactConsumption: false, artifacts: [], artifactBundleDigest: null },
        ],
      },
    };
    const signed = { ...baseManifest, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(baseManifest)) };

    // P1-R3-1 + P2-R3-1: mixed-case bundle passes AND reports honest verified_files_unverified_commit
    const okUnv = verifyR28ExecutionManifest(signed, { requireVerifiedCodeCommit: false });
    assert.equal(okUnv.ok, true, JSON.stringify(okUnv.errors));
    assert.equal(okUnv.verificationStatus, 'verified_files_unverified_commit');
    const failReq = verifyR28ExecutionManifest(signed, { requireVerifiedCodeCommit: true });
    assert.equal(failReq.ok, false);
    assert.equal(failReq.verificationStatus, 'failed');

    // Workstream A1: forged `verified` claim outside git repo is REJECTED by JS verifier!
    const forgedNoGit = structuredClone(baseManifest);
    forgedNoGit.codeProvenance.codeProvenanceStatus = 'verified';
    forgedNoGit.codeProvenance.codeCommitSha = 'a'.repeat(40);
    const signedForgedNoGit = { ...forgedNoGit, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(forgedNoGit)) };
    const forgedNoGitRes = verifyR28ExecutionManifest(signedForgedNoGit);
    assert.equal(forgedNoGitRes.ok, false);
    assert.ok(forgedNoGitRes.errors.some((e) => e.includes('code_provenance_claim_invalid:git_unavailable_or_not_a_repo')));

    // Workstream A1+A3 in JS: isolated clean temp git repo genuine positive + dirty source file + wrong SHA + path mismatch
    const { execFileSync } = await import('node:child_process');
    const { mkdirSync } = await import('node:fs');
    const gitRepoDir = join(tmpDir, 'clean_git_repo');
    const relWorker = 'research-pipeline/pipeline_worker_r28_xs_dl_foundry.py';
    mkdirSync(join(gitRepoDir, 'research-pipeline'), { recursive: true });
    const gitRun = (args) => execFileSync('git', args, { cwd: gitRepoDir, encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
    gitRun(['init', '-q']);
    gitRun(['config', 'user.email', 'test@monday.local']);
    gitRun(['config', 'user.name', 'Monday Test']);
    const trackedWorker = join(gitRepoDir, relWorker);
    writeFileSync(trackedWorker, '# v1\n');
    gitRun(['add', relWorker]);
    gitRun(['commit', '-q', '-m', 'v1']);
    const v1Sha = gitRun(['rev-parse', 'HEAD']);
    const v2Content = '# v2 clean\n';
    writeFileSync(trackedWorker, v2Content);
    gitRun(['add', relWorker]);
    gitRun(['commit', '-q', '-m', 'v2']);
    const v2Sha = gitRun(['rev-parse', 'HEAD']);
    const v2Digest = shaFile(v2Content);

    const mkSignedGitManifest = (cpOverride) => {
      const m = structuredClone(baseManifest);
      m.codeProvenance = {
        codePath: relWorker,
        resolvedCodePath: trackedWorker,
        trackedRepoRelativePath: relWorker,
        codeDigest: v2Digest,
        verifiedCommitBlobSha256: v2Digest,
        codeCommitSha: v2Sha,
        declaredCodeCommitSha: v2Sha,
        codeProvenanceStatus: 'verified',
        unverifiedReasons: [],
        ...cpOverride,
      };
      return { ...m, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(m)) };
    };

    // Genuine clean positive passes requireVerifiedCodeCommit=true with verificationStatus='verified'
    const cleanPos = verifyR28ExecutionManifest(mkSignedGitManifest({}), { requireVerifiedCodeCommit: true });
    assert.equal(cleanPos.ok, true, JSON.stringify(cleanPos.errors));
    assert.equal(cleanPos.verificationStatus, 'verified');

    // Wrong older commit (v1Sha) whose blob differs -> rejected
    const wrongOld = verifyR28ExecutionManifest(mkSignedGitManifest({ codeCommitSha: v1Sha, declaredCodeCommitSha: v1Sha }));
    assert.equal(wrongOld.ok, false);
    assert.ok(wrongOld.errors.some((e) => e.includes('commit_blob_digest_mismatch')));

    // Path mismatch -> rejected
    const wrongPath = verifyR28ExecutionManifest(mkSignedGitManifest({ trackedRepoRelativePath: 'research-pipeline/WRONG.py' }));
    assert.equal(wrongPath.ok, false);
    assert.ok(wrongPath.errors.some((e) => e.includes('tracked_path_mismatch')));

    // Dirty source file on disk -> rejected even when claiming HEAD!
    const dirtyContent = '# v2 DIRTY\n';
    writeFileSync(trackedWorker, dirtyContent);
    const dirtyRes = verifyR28ExecutionManifest(mkSignedGitManifest({ codeDigest: shaFile(dirtyContent), verifiedCommitBlobSha256: shaFile(dirtyContent) }));
    assert.equal(dirtyRes.ok, false);
    assert.ok(dirtyRes.errors.some((e) => e.includes('dirty_source_file')));
    writeFileSync(trackedWorker, v2Content);

    // Workstream A2: executed_in_memory_only arm allowed in executedArms, rejected if smuggled into exportedArtifactArms or marked eligible!
    const inMemManifest = structuredClone(baseManifest);
    inMemManifest.executionEvidence.arms[1] = {
      armName: 'arm0_zerofit_xs_ridge',
      executed: true,
      artifactsExported: false,
      exportScope: 'executed_in_memory_only',
      eligibleForModelArtifactConsumption: false,
      consumedMatrixKeys: ['tab_52'],
      consumedMatrixRefs: [{ matrixKey: 'tab_52', uri: matUri, sha256: matSha }],
      consumedFeatureNames: Array.from({ length: 52 }, (_, i) => `f_${i}`),
      artifacts: [],
      artifactBundleDigest: null,
    };
    inMemManifest.executionEvidence.executedArms.push(inMemManifest.executionEvidence.arms[1]);
    const signedInMem = { ...inMemManifest, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(inMemManifest)) };
    const inMemOk = verifyR28ExecutionManifest(signedInMem, { requireVerifiedCodeCommit: false });
    assert.equal(inMemOk.ok, true, JSON.stringify(inMemOk.errors));
    assert.equal(inMemOk.checkedExecutedArms.length, 2);
    assert.deepEqual(inMemOk.checkedExportedArtifactArms, ['arm1_lgbm_xs_3seed']);

    const badInMemExported = structuredClone(inMemManifest);
    badInMemExported.executionEvidence.exportedArtifactArms.push(badInMemExported.executionEvidence.arms[1]);
    const signedBadInMem = { ...badInMemExported, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(badInMemExported)) };
    const badInMemRes = verifyR28ExecutionManifest(signedBadInMem);
    assert.equal(badInMemRes.ok, false);
    assert.ok(badInMemRes.errors.includes('in_memory_arm_in_exported_list:arm0_zerofit_xs_ridge'));

    // Round-5 JS regressions: P1-R5-1, P1-R5-2, P2-R5-1
    // 1. Explicit exportedArtifactArms: null
    const r5Null = structuredClone(baseManifest);
    r5Null.executionEvidence.exportedArtifactArms = null;
    const r5NullRes = verifyR28ExecutionManifest({ ...r5Null, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(r5Null)) });
    assert.equal(r5NullRes.ok, false);
    assert.ok(r5NullRes.errors.includes('invalid_exportedArtifactArms_type'));

    // 2. Split-brain executed_in_memory_only in executedArms vs exported_winner_only in exportedArtifactArms
    const r5Split = structuredClone(baseManifest);
    r5Split.executionEvidence.executedArms[0] = {
      ...r5Split.executionEvidence.executedArms[0],
      artifactsExported: false,
      exportScope: 'executed_in_memory_only',
      eligibleForModelArtifactConsumption: false,
      artifacts: [],
      artifactBundleDigest: null,
    };
    r5Split.executionEvidence.exportedArtifactArms[0].exportScope = 'exported_winner_only';
    const r5SplitRes = verifyR28ExecutionManifest({ ...r5Split, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(r5Split)) });
    assert.equal(r5SplitRes.ok, false);
    assert.ok(r5SplitRes.errors.includes('exported_arm_contradicts_executed_arm:arm1_lgbm_xs_3seed'));

    // 3. Empty ev.arms=[] + exportedArtifactArms=[] while executedArms has artifactsExported: true
    const r5Empty = structuredClone(baseManifest);
    r5Empty.executionEvidence.arms = [];
    r5Empty.executionEvidence.exportedArtifactArms = [];
    const r5EmptyRes = verifyR28ExecutionManifest({ ...r5Empty, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(r5Empty)) });
    assert.equal(r5EmptyRes.ok, false);
    assert.ok(r5EmptyRes.errors.includes('inconsistent_exported_arm_missing_from_exportedArtifactArms:arm1_lgbm_xs_3seed'));

    // 4. Exported arm marked eligibleForModelArtifactConsumption: false + duplicate armName
    const r5Inelig = structuredClone(baseManifest);
    r5Inelig.executionEvidence.executedArms[0].eligibleForModelArtifactConsumption = false;
    r5Inelig.executionEvidence.exportedArtifactArms[0].eligibleForModelArtifactConsumption = false;
    r5Inelig.executionEvidence.exportedArtifactArms.push(structuredClone(r5Inelig.executionEvidence.exportedArtifactArms[0]));
    const r5IneligRes = verifyR28ExecutionManifest({ ...r5Inelig, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(r5Inelig)) });
    assert.equal(r5IneligRes.ok, false);
    assert.ok(r5IneligRes.errors.includes('exported_arm_marked_ineligible:arm1_lgbm_xs_3seed'));
    assert.ok(r5IneligRes.errors.includes('duplicate_arm_name:exportedArtifactArms:arm1_lgbm_xs_3seed'));

    // 5. Bogus codeProvenanceStatus rejected
    const r5Bogus = structuredClone(baseManifest);
    r5Bogus.codeProvenance.codeProvenanceStatus = 'bogus_status';
    const r5BogusRes = verifyR28ExecutionManifest({ ...r5Bogus, manifestDigest: sha256HexBoundary(canonicalJsonBoundary(r5Bogus)) });
    assert.equal(r5BogusRes.ok, false);
    assert.ok(r5BogusRes.errors.includes('invalid_code_provenance_status'));

    // 6. P2-R5-1: buildR28ModelConsumptionPayload refuses executed_in_memory_only armRecord!
    const { buildR28ModelConsumptionPayload } = await import('../../research-pipeline/v3-rsi/r28-factor-adapter.mjs');
    assert.throws(() => buildR28ModelConsumptionPayload({
      factorVersionId: 'gov:factor-version:r28_ret_4h:1.0.0',
      consumerKind: 'ModelArtifact',
      consumerId: 'res:model:inmem-bad',
      modelFamily: 'ridge_fixed_l2',
      armName: 'arm0_zerofit_xs_ridge',
      armRecord: inMemManifest.executionEvidence.arms[1],
      recordedAt: T1,
    }), /Refusing RecordModelFactorConsumption for ineligible arm/);

    // P1-R3-1: smuggled unexecuted arm with artifacts/bundleDigest & inconsistent executed arm rejected
    const smuggled = structuredClone(signed);
    smuggled.executionEvidence.arms[1].artifacts = [upperArt];
    smuggled.executionEvidence.arms[1].artifactBundleDigest = bundleDigest;
    const smugRes = verifyR28ExecutionManifest(smuggled);
    assert.equal(smugRes.ok, false);
    assert.ok(smugRes.errors.includes('unexecuted_arm_has_artifacts:arm0_zerofit_xs_ridge'));

    const inconsistent = structuredClone(signed);
    inconsistent.executionEvidence.arms[1].executed = true;
    const incRes = verifyR28ExecutionManifest(inconsistent);
    assert.equal(incRes.ok, false);
    assert.ok(incRes.errors.includes('inconsistent_executed_arm_missing_from_executedArms:arm0_zerofit_xs_ridge'));

    // P2-R3-2: directory file:// URI rejected cleanly without throwing EISDIR
    const dirUri = pathToFileURL(tmpDir).href;
    const dirBad = structuredClone(signed);
    dirBad.codeProvenance.resolvedCodePath = dirUri;
    dirBad.codeProvenance.codePath = dirUri;
    dirBad.executionEvidence.materializedMatrices.tab_52.uri = dirUri;
    dirBad.executionEvidence.executedArms[0].artifacts[0].uri = dirUri;
    const dirRes = verifyR28ExecutionManifest(dirBad);
    assert.equal(dirRes.ok, false);
    assert.ok(dirRes.errors.some((e) => e.includes('code_path_unresolvable')));
    assert.ok(dirRes.errors.some((e) => e.includes('matrix_uri_unresolvable:tab_52')));
    assert.ok(dirRes.errors.some((e) => e.includes('artifact_uri_unresolvable:arm1_lgbm_xs_3seed')));
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('PR #151 Codex Threads 2-5 unit regressions: bounded FactorLatestVersion, atomic falsification link replacement, deterministic out-of-order & same-timestamp evaluations, and unscoped studyId lineage filtering', async () => {
  const { readFileSync } = await import('node:fs');
  const { R28_DATASET_FAMILY, buildR28FactorPayload, buildR28FactorVersionPayload, buildR28ModelConsumptionPayload } = await import('../../research-pipeline/v3-rsi/r28-factor-adapter.mjs');
  const rawInv = JSON.parse(readFileSync(new URL('../../research-pipeline/v3-rsi/r28-factor-inventory.json', import.meta.url), 'utf8'));
  const rawRet4h = rawInv.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_4h');
  const rawOi = rawInv.rawFactors.find((f) => f.canonicalSlug === 'r28_oi_ret_4h');

  const FAM = R28_DATASET_FAMILY;
  const STUDY_A = 'gov:study:pr151-study-a';
  const STUDY_B = 'gov:study:pr151-study-b';
  const SPLIT_ID = 'src:split:pr151-inner-dev';
  const DIR_1 = 'gov:dir:pr151-dir-1';
  const DIR_2 = 'gov:dir:pr151-dir-2';
  const REP_FAIL_1 = 'gov:eval:pr151-fail-1';
  const REP_FAIL_2 = 'gov:eval:pr151-fail-2';
  const REP_SUP_OLD = 'gov:eval:pr151-sup-old';
  const T_KNOWN = '2026-08-30T00:00:00.000Z';
  const T_SEP2 = '2026-09-02T00:00:00.000Z';
  const T_SEP3 = '2026-09-03T00:00:00.000Z';
  const T_SEP4 = '2026-09-04T00:00:00.000Z';
  const T_SEP5 = '2026-09-05T00:00:00.000Z';
  const SHA_A = 'a'.repeat(64);
  const SHA_B = 'b'.repeat(64);
  const SHA_C = 'c'.repeat(64);

  const [boundaryKey, boundaryProps] = makeBoundaryEntry(FAM, [
    { windowId: 'src:split:pr151-holdout', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z', purgeGapSeconds: 86_400 },
  ], { boundaryId: 'gov:boundary:pr151-r28-test' });

  const makeSeedRecords = () => ({
    [boundaryKey]: boundaryProps,
    [`ValidationSplit:${SPLIT_ID}`]: {
      splitId: SPLIT_ID, title: 'PR151 Inner Dev', role: 'inner_dev', datasetFamily: FAM, frozen: true,
      rangeFrom: '2026-08-01T00:00:00.000Z', rangeTo: '2026-08-29T00:00:00.000Z',
      knownAt: T_KNOWN, createdAt: T_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    [`Study:${STUDY_A}`]: { studyId: STUDY_A, title: 'Study A', datasetFamily: FAM, knownAt: T_KNOWN, createdAt: T_KNOWN },
    [`Study:${STUDY_B}`]: { studyId: STUDY_B, title: 'Study B', datasetFamily: FAM, knownAt: T_KNOWN, createdAt: T_KNOWN },
    [`LearningDirective:${DIR_1}`]: {
      directiveId: DIR_1, title: 'Dir 1', scope: FAM, summary: 'Lesson 1', falsifiedClaim: 'Claim 1',
      recordedAt: T_KNOWN, knownAt: T_KNOWN, createdAt: T_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    [`LearningDirective:${DIR_2}`]: {
      directiveId: DIR_2, title: 'Dir 2', scope: FAM, summary: 'Lesson 2', falsifiedClaim: 'Claim 2',
      recordedAt: T_KNOWN, knownAt: T_KNOWN, createdAt: T_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    [`EvaluationReport:${REP_FAIL_1}`]: {
      reportId: REP_FAIL_1, title: 'Fail 1', splitRef: SPLIT_ID, conclusion: 'does_not_meet',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 5, netReturnBps: -2, meanNetBps: -2, realizedSlippageBps: 3, sharpe: -0.2 },
      costBreakdown: { venueFeeBps: 4, slippageBps: 3, totalCostBps: 7, coverage: 'complete' },
      knownAt: T_KNOWN, createdAt: T_KNOWN, evaluatedAt: T_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    [`EvaluationReport:${REP_FAIL_2}`]: {
      reportId: REP_FAIL_2, title: 'Fail 2', splitRef: SPLIT_ID, conclusion: 'does_not_meet',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 4, netReturnBps: -3, meanNetBps: -3, realizedSlippageBps: 3, sharpe: -0.3 },
      costBreakdown: { venueFeeBps: 4, slippageBps: 3, totalCostBps: 7, coverage: 'complete' },
      knownAt: T_KNOWN, createdAt: T_KNOWN, evaluatedAt: T_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
    [`EvaluationReport:${REP_SUP_OLD}`]: {
      reportId: REP_SUP_OLD, title: 'Supported Old', splitRef: SPLIT_ID, conclusion: 'meets_objectives',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 18, netReturnBps: 11, meanNetBps: 11, realizedSlippageBps: 3, sharpe: 1.4 },
      costBreakdown: { venueFeeBps: 4, slippageBps: 3, totalCostBps: 7, coverage: 'complete' },
      knownAt: T_KNOWN, createdAt: T_KNOWN, evaluatedAt: T_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
    },
  });

  const store = mockGraph(makeSeedRecords());
  const resCtx = { ...store.context('research-agent'), principal: { role: 'research-agent', subject: 'research-agent' } };
  const evalCtx = { ...store.context('independent-evaluator'), principal: { role: 'independent-evaluator', subject: 'independent-evaluator' } };

  // Thread 2: RegisterFactorVersion creates bounded FactorLatestVersion and ZERO FactorVersionFactor links
  const f1 = buildR28FactorPayload(rawRet4h, { factorId: 'gov:factor:r28_xs_perp:pr151_t34', knownAt: T_KNOWN });
  const fv1 = buildR28FactorVersionPayload(rawRet4h, {
    factorId: f1.factorId,
    factorVersionId: 'gov:factor-version:pr151_t34:1.0.0',
    version: '1.0.0',
    splitRef: SPLIT_ID,
    codeDigest: SHA_A,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/tab_52.npz',
    featureMatrixDigest: SHA_B,
    knownAt: T_KNOWN,
  });
  await edits.RegisterFactor(f1, resCtx);
  await edits.RegisterFactorVersion(fv1, resCtx);
  assert.equal(store.createdLinks.some((l) => l.type === 'FactorVersionFactor'), false, 'Thread 2: must NEVER create FactorVersionFactor link');
  assert.equal(store.createdLinks.some((l) => l.type === 'FactorLatestVersion'), true, 'Thread 2: must maintain bounded FactorLatestVersion pointer');

  // Thread 3: Repeated falsification via RecordFactorEvaluation(updateFactorStatus=true) atomically replaces single links
  const eval1Payload = {
    factorVersion: { type: 'FactorVersion', id: fv1.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: REP_FAIL_1 },
    lifecycleState: 'falsified_retained',
    failureDirective: { type: 'LearningDirective', id: DIR_1 },
    failureRationale: 'First falsification at Sep 2',
    updateFactorStatus: true,
    evaluatedAt: T_SEP2,
  };
  const eval2Payload = {
    factorVersion: { type: 'FactorVersion', id: fv1.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: REP_FAIL_2 },
    lifecycleState: 'falsified_retained',
    failureDirective: { type: 'LearningDirective', id: DIR_2 },
    failureRationale: 'Second falsification at Sep 4',
    updateFactorStatus: true,
    evaluatedAt: T_SEP4,
  };
  assert.equal(await guards.CanRecordFactorEvaluation(eval1Payload, evalCtx), true);
  await edits.RecordFactorEvaluation(eval1Payload, evalCtx);
  assert.equal(await guards.CanRecordFactorEvaluation(eval2Payload, evalCtx), true);
  await edits.RecordFactorEvaluation(eval2Payload, evalCtx);

  const version = store.records.get(`FactorVersion:${fv1.factorVersionId}`).properties;
  assert.deepEqual(version.evaluationReportRefs, [REP_FAIL_1, REP_FAIL_2]);
  assert.equal(version.failureDirectiveRef, DIR_2);
  assert.equal(store.createdLinks.some(edge => edge.from.type === 'FactorVersion'), false);
  const curEvalLinks = store.links.get(`Factor:${f1.factorId}:falsifyingEvaluation`) ?? [];
  const curDirLinks = store.links.get(`Factor:${f1.factorId}:falsifyingDirective`) ?? [];
  assert.equal(curEvalLinks.length, 1, 'Thread 3: single-cardinality FactorFalsifyingEvaluation must hold exactly 1 link');
  assert.equal(curEvalLinks[0].ref.id, REP_FAIL_2);
  assert.equal(curDirLinks.length, 1, 'Thread 3: single-cardinality FactorFalsifyingDirective must hold exactly 1 link');
  assert.equal(curDirLinks[0].ref.id, DIR_2);
  assert.equal(store.removedLinks.some((l) => l.type === 'FactorFalsifyingEvaluation' && l.to.id === REP_FAIL_1), true, 'Thread 3: must unlink prior FactorFalsifyingEvaluation before linking new one');
  assert.equal(store.removedLinks.some((l) => l.type === 'FactorFalsifyingDirective' && l.to.id === DIR_1), true, 'Thread 3: must unlink prior FactorFalsifyingDirective before linking new one');
  const f1Stored = store.records.get(`Factor:${f1.factorId}`).properties;
  assert.equal(JSON.parse(f1Stored.statusLedgerJson).length, 2, 'Thread 3: statusLedgerJson retains both historical falsifications');
  assert.equal((await queries.QueryFactorAssets({ asOf: T_SEP3, factorId: f1.factorId }, resCtx)).factors[0].falsifyingEvaluationRef, REP_FAIL_1);
  assert.equal((await queries.QueryFactorAssets({ asOf: T_SEP5, factorId: f1.factorId }, resCtx)).factors[0].falsifyingEvaluationRef, REP_FAIL_2);

  // Thread 4a: Out-of-order older evaluation (Sep 4 falsified first, then Sep 2 supported) NEVER regresses stored state!
  const fOoo = buildR28FactorPayload(rawOi, { factorId: 'gov:factor:r28_xs_perp:pr151_ooo', knownAt: T_KNOWN });
  const fvOoo = buildR28FactorVersionPayload(rawOi, {
    factorId: fOoo.factorId,
    factorVersionId: 'gov:factor-version:pr151_ooo:1.0.0',
    version: '1.0.0',
    splitRef: SPLIT_ID,
    codeDigest: SHA_A,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/tab_52_ooo.npz',
    featureMatrixDigest: SHA_C,
    knownAt: T_KNOWN,
  });
  await edits.RegisterFactor(fOoo, resCtx);
  await edits.RegisterFactorVersion(fvOoo, resCtx);
  const oooNewer = {
    factorVersion: { type: 'FactorVersion', id: fvOoo.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: REP_FAIL_2 },
    lifecycleState: 'falsified_retained',
    failureDirective: { type: 'LearningDirective', id: DIR_2 },
    failureRationale: 'Sep 4 falsification',
    updateFactorStatus: true,
    evaluatedAt: T_SEP4,
  };
  const oooOlder = {
    factorVersion: { type: 'FactorVersion', id: fvOoo.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: REP_SUP_OLD },
    lifecycleState: 'evaluated_supported',
    evaluatedAt: T_SEP2,
  };
  await edits.RecordFactorEvaluation(oooNewer, evalCtx);
  assert.equal(await guards.CanRecordFactorEvaluation(oooOlder, evalCtx), true);
  await edits.RecordFactorEvaluation(oooOlder, evalCtx);
  const fvOooStored = store.records.get(`FactorVersion:${fvOoo.factorVersionId}`);
  const fOooStored = store.records.get(`Factor:${fOoo.factorId}`);
  assert.equal(fvOooStored.properties.lifecycleState, 'falsified_retained', 'Thread 4: out-of-order Sep 2 eval must NOT regress stored FactorVersion.lifecycleState');
  assert.equal(fOooStored.properties.status, 'falsified_retained', 'Thread 4: out-of-order Sep 2 eval must NOT regress stored Factor.status');
  assert.equal((await queries.QueryFactorAssets({ asOf: T_SEP3, factorId: fOoo.factorId }, resCtx)).factors[0].versions[0].lifecycleState, 'evaluated_supported', 'Thread 4: PIT asOf=Sep 3 returns Sep 2 evaluation');
  assert.equal((await queries.QueryFactorAssets({ asOf: T_SEP5, factorId: fOoo.factorId }, resCtx)).factors[0].versions[0].lifecycleState, 'falsified_retained', 'Thread 4: PIT asOf=Sep 5 returns Sep 4 evaluation');
  // Out-of-order replay is a strict no-op (zero revision bump, zero duplicate entries)
  const revBeforeReplay = fvOooStored.revision;
  assert.equal(await guards.CanRecordFactorEvaluation(oooOlder, evalCtx), true);
  await edits.RecordFactorEvaluation(oooOlder, evalCtx);
  assert.equal(store.records.get(`FactorVersion:${fvOoo.factorVersionId}`).revision, revBeforeReplay, 'Thread 4: replay of out-of-order eval must not bump revision');
  assert.equal(JSON.parse(store.records.get(`FactorVersion:${fvOoo.factorVersionId}`).properties.evaluationLedgerJson).length, 2);

  // Thread 4b: Same-timestamp determinism — [A, B] vs [B, A] yield bit-for-bit identical stored state & query output!
  const runSameTsOrder = async (order) => {
    const st = mockGraph(makeSeedRecords());
    const rCtx = { ...st.context('research-agent'), principal: { role: 'research-agent', subject: 'research-agent' } };
    const eCtx = { ...st.context('independent-evaluator'), principal: { role: 'independent-evaluator', subject: 'independent-evaluator' } };
    await edits.RegisterFactor(f1, rCtx);
    await edits.RegisterFactorVersion(fv1, rCtx);
    const evA = {
      factorVersion: { type: 'FactorVersion', id: fv1.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: REP_FAIL_1 },
      lifecycleState: 'falsified_retained',
      failureDirective: { type: 'LearningDirective', id: DIR_1 },
      failureRationale: 'Same-ts fail 1',
      updateFactorStatus: true,
      evaluatedAt: T_SEP4,
    };
    const evB = {
      factorVersion: { type: 'FactorVersion', id: fv1.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: REP_FAIL_2 },
      lifecycleState: 'falsified_retained',
      failureDirective: { type: 'LearningDirective', id: DIR_2 },
      failureRationale: 'Same-ts fail 2',
      updateFactorStatus: true,
      evaluatedAt: T_SEP4,
    };
    for (const item of order === 'AB' ? [evA, evB] : [evB, evA]) {
      assert.equal(await guards.CanRecordFactorEvaluation(item, eCtx), true);
      await edits.RecordFactorEvaluation(item, eCtx);
    }
    const qOut = await queries.QueryFactorAssets({ asOf: T_SEP5, factorId: f1.factorId }, rCtx);
    return {
      factor: st.records.get(`Factor:${f1.factorId}`).properties,
      version: st.records.get(`FactorVersion:${fv1.factorVersionId}`).properties,
      query: qOut,
    };
  };
  const sameTsAB = await runSameTsOrder('AB');
  const sameTsBA = await runSameTsOrder('BA');
  assert.deepEqual(sameTsAB.version, sameTsBA.version, 'Thread 4: same-timestamp [A,B] vs [B,A] FactorVersion stored state must be identical');
  assert.deepEqual(sameTsAB.factor, sameTsBA.factor, 'Thread 4: same-timestamp [A,B] vs [B,A] Factor stored state must be identical');
  assert.equal(JSON.stringify(sameTsAB.query), JSON.stringify(sameTsBA.query), 'Thread 4: same-timestamp [A,B] vs [B,A] query JSON must be bit-for-bit identical');

  // Thread 5: Unscoped FactorVersion (studyRef: null) must NEVER leak into unrelated studyId lineage queries!
  const st5 = mockGraph(makeSeedRecords());
  const r5 = { ...st5.context('research-agent'), principal: { role: 'research-agent', subject: 'research-agent' } };
  await edits.RegisterFactor(f1, r5);
  await edits.RegisterFactorVersion(fv1, r5); // note: studyRef omitted (unscoped)
  const emptyUnrelated = await queries.QueryModelFactorLineage({ studyId: 'gov:study:unrelated', asOf: T_SEP5 }, r5);
  assert.equal(emptyUnrelated.summary.matchedFactorCount, 0, 'Thread 5 Neg 1: unscoped version with empty consumers must return 0 for studyId');
  assert.equal(emptyUnrelated.summary.matchedVersionCount, 0);
  assert.equal(emptyUnrelated.summary.matchedConsumerCount, 0);

  await edits.RecordModelFactorConsumption(buildR28ModelConsumptionPayload({
    factorVersionId: fv1.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: 'res:model:pr151-study-a',
    modelFamily: 'lightgbm_3seed',
    armName: 'arm1_lgbm_xs_3seed',
    artifactUri: 'foundry://artifacts/r28/pr151/study_a.json',
    artifactDigest: SHA_A,
    studyRef: STUDY_A,
    consumedFeatureNames: ['cs_r28_ret_4h', 'ts_r28_ret_4h'],
    recordedAt: T_SEP2,
  }), r5);
  const wrongStudy = await queries.QueryModelFactorLineage({ studyId: STUDY_B, asOf: T_SEP5 }, r5);
  assert.equal(wrongStudy.summary.matchedFactorCount, 0, 'Thread 5 Neg 2: unscoped version consumed only by studyA must return 0 for studyB');
  assert.equal(wrongStudy.summary.matchedVersionCount, 0);
  assert.equal(wrongStudy.summary.matchedConsumerCount, 0);

  const rightStudy = await queries.QueryModelFactorLineage({ studyId: STUDY_A, asOf: T_SEP5 }, r5);
  assert.equal(rightStudy.summary.matchedFactorCount, 1, 'Thread 5 Pos: unscoped version consumed by studyA must return exact 1 match for studyA');
  assert.equal(rightStudy.summary.matchedVersionCount, 1);
  assert.equal(rightStudy.summary.matchedConsumerCount, 1);
  assert.equal(rightStudy.consumers[0].studyRef, STUDY_A);

  // PR #151 Final Polish: Deterministic FactorLatestVersion & Factor.latestVersionRef chronology
  // (a) Newer-first then older: register v2 @ T_SEP4 first, then v1 @ T_SEP2 -> Factor.latestVersionRef & FactorLatestVersion stay v2!
  const fChron = buildR28FactorPayload(rawRet4h, { factorId: 'gov:factor:r28_xs_perp:pr151_latest_chron', knownAt: T_KNOWN });
  const fvChronV2 = buildR28FactorVersionPayload(rawRet4h, {
    factorId: fChron.factorId,
    factorVersionId: 'gov:factor-version:pr151_latest_chron:2.0.0',
    version: '2.0.0',
    splitRef: SPLIT_ID,
    codeDigest: SHA_A,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/chron_v2.npz',
    featureMatrixDigest: SHA_B,
    knownAt: T_SEP4,
    createdAt: T_SEP4,
  });
  const fvChronV1 = buildR28FactorVersionPayload(rawRet4h, {
    factorId: fChron.factorId,
    factorVersionId: 'gov:factor-version:pr151_latest_chron:1.0.0',
    version: '1.0.0',
    splitRef: SPLIT_ID,
    codeDigest: SHA_A,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/chron_v1.npz',
    featureMatrixDigest: SHA_C,
    knownAt: T_SEP2,
    createdAt: T_SEP2,
  });
  const stChron = mockGraph(makeSeedRecords());
  const rChron = { ...stChron.context('research-agent'), principal: { role: 'research-agent', subject: 'research-agent' } };
  await edits.RegisterFactor(fChron, rChron);
  await edits.RegisterFactorVersion(fvChronV2, rChron);
  const fRevAfterV2 = stChron.records.get(`Factor:${fChron.factorId}`).revision;
  await edits.RegisterFactorVersion(fvChronV1, rChron);
  assert.equal(stChron.records.get(`Factor:${fChron.factorId}`).properties.latestVersionRef, fvChronV2.factorVersionId, 'Out-of-order older v1 must NOT regress Factor.latestVersionRef');
  assert.equal(stChron.records.get(`Factor:${fChron.factorId}`).revision, fRevAfterV2, 'Out-of-order older v1 must NOT bump Factor revision');
  const latestEdgeChron = stChron.links.get(`Factor:${fChron.factorId}:latestVersion`) ?? [];
  assert.deepEqual(latestEdgeChron.map((x) => x.ref.id), [fvChronV2.factorVersionId], 'FactorLatestVersion edge must link ONLY [v2]');
  const qChronT3 = await queries.QueryFactorAssets({ asOf: T_SEP3, factorId: fChron.factorId }, rChron);
  const qChronT5 = await queries.QueryFactorAssets({ asOf: T_SEP5, factorId: fChron.factorId }, rChron);
  assert.equal(qChronT3.factors[0].latestVersionRef, fvChronV1.factorVersionId, 'PIT asOf=T_SEP3 returns v1 as latestVersionRef');
  assert.equal(qChronT3.factors[0].versions.length, 1);
  assert.equal(qChronT5.factors[0].latestVersionRef, fvChronV2.factorVersionId, 'PIT asOf=T_SEP5 returns v2 as latestVersionRef matching direct read');
  assert.equal(qChronT5.factors[0].versions.length, 2);

  // (b) Idempotent replay of BOTH v2 (latest) and v1 (older): 0 revision bump on BOTH FactorVersion & Factor!
  const v2RevBefore = stChron.records.get(`FactorVersion:${fvChronV2.factorVersionId}`).revision;
  const v1RevBefore = stChron.records.get(`FactorVersion:${fvChronV1.factorVersionId}`).revision;
  const fRevBeforeReplay = stChron.records.get(`Factor:${fChron.factorId}`).revision;
  await edits.RegisterFactorVersion(fvChronV2, rChron);
  await edits.RegisterFactorVersion(fvChronV1, rChron);
  assert.equal(stChron.records.get(`FactorVersion:${fvChronV2.factorVersionId}`).revision, v2RevBefore);
  assert.equal(stChron.records.get(`FactorVersion:${fvChronV1.factorVersionId}`).revision, v1RevBefore);
  assert.equal(stChron.records.get(`Factor:${fChron.factorId}`).revision, fRevBeforeReplay);

  // (c) Same-timestamp both orders ([vA, vB] vs [vB, vA]): identical latestVersionRef, FactorLatestVersion edge, and QueryFactorAssets!
  const runLatestSameTsOrder = async (order) => {
    const st = mockGraph(makeSeedRecords());
    const rc = { ...st.context('research-agent'), principal: { role: 'research-agent', subject: 'research-agent' } };
    const fBase = buildR28FactorPayload(rawRet4h, { factorId: 'gov:factor:r28_xs_perp:pr151_latest_samets', knownAt: T_KNOWN });
    const vA = buildR28FactorVersionPayload(rawRet4h, {
      factorId: fBase.factorId, factorVersionId: 'gov:factor-version:pr151_latest_samets:1.0.0-a', version: '1.0.0-a',
      splitRef: SPLIT_ID, codeDigest: SHA_A, featureMatrixRef: 'foundry://artifacts/r28/pr151/st_a.npz', featureMatrixDigest: SHA_B,
      knownAt: T_SEP4, createdAt: T_SEP4,
    });
    const vB = buildR28FactorVersionPayload(rawRet4h, {
      factorId: fBase.factorId, factorVersionId: 'gov:factor-version:pr151_latest_samets:1.0.0-b', version: '1.0.0-b',
      splitRef: SPLIT_ID, codeDigest: SHA_A, featureMatrixRef: 'foundry://artifacts/r28/pr151/st_b.npz', featureMatrixDigest: SHA_C,
      knownAt: T_SEP4, createdAt: T_SEP4,
    });
    await edits.RegisterFactor(fBase, rc);
    for (const item of order === 'AB' ? [vA, vB] : [vB, vA]) {
      await edits.RegisterFactorVersion(item, rc);
    }
    return {
      latestVersionRef: st.records.get(`Factor:${fBase.factorId}`).properties.latestVersionRef,
      latestEdgeIds: (st.links.get(`Factor:${fBase.factorId}:latestVersion`) ?? []).map((x) => x.ref.id),
      queryJson: JSON.stringify(await queries.QueryFactorAssets({ asOf: T_SEP5, factorId: fBase.factorId }, rc)),
    };
  };
  const latestAB = await runLatestSameTsOrder('AB');
  const latestBA = await runLatestSameTsOrder('BA');
  assert.equal(latestAB.latestVersionRef, 'gov:factor-version:pr151_latest_samets:1.0.0-b');
  assert.equal(latestAB.latestVersionRef, latestBA.latestVersionRef, 'Same-timestamp [vA,vB] vs [vB,vA] must converge to identical latestVersionRef');
  assert.deepEqual(latestAB.latestEdgeIds, ['gov:factor-version:pr151_latest_samets:1.0.0-b']);
  assert.deepEqual(latestAB.latestEdgeIds, latestBA.latestEdgeIds, 'Same-timestamp [vA,vB] vs [vB,vA] must converge to identical FactorLatestVersion edge');
  assert.equal(latestAB.queryJson, latestBA.queryJson, 'Same-timestamp [vA,vB] vs [vB,vA] QueryFactorAssets JSON must be bit-for-bit identical');
});

test('P3 isolated driver submits two internally consistent FactorVersion contracts', async () => {
  const { runIsolatedP3FactorFactoryContractProof } = await import('../../research-pipeline/v3-rsi/p3-r28-factor-factory-driver.mjs');
  const g = mockGraph();
  const versions = [];
  const registered = new Error('stop before evaluation ingestion');
  const client = role => ({
    async apply(action, input) {
      const ctx = { ...g.context(role), principal: { role, owner: role } };
      if (action === 'RegisterFactor' || action === 'RegisterFactorVersion') {
        assert.equal(await guards['Can' + action](input, ctx), true, input.factorVersionId ?? input.factorId);
      }
      await edits[action](input, ctx);
      if (action === 'RegisterFactorVersion') {
        versions.push(g.records.get(`FactorVersion:${input.factorVersionId}`).properties);
        if (versions.length === 2) throw registered;
      }
    },
  });
  await assert.rejects(runIsolatedP3FactorFactoryContractProof({
    evaluator: client('independent-evaluator'), research: client('research-agent'),
  }), error => {
    if (error !== registered) throw error;
    return true;
  });
  assert.deepEqual(versions.map(v => v.inputColumns), [['premium'], ['funding_bar']]);
  assert.deepEqual(versions.map(v => JSON.parse(v.horizonMappingJson).lookbackHours[0]), [48, 64]);
});

test('P3 Automated Factor Factory: CanRecordFactorFactoryRun, CanReviewFactorCandidateAdmission, hard no-auto-promotion, budget caps, monotonic denominator, PIT asOf, and UNMARKED_SQL_FILTER_GUARD zero-taint', async () => {
  const {
    R28_DATASET_FAMILY,
    R28_FACTOR_FAMILY,
    buildR28BoundaryProjection,
    buildR28FactorPayload,
    buildR28FactorVersionPayload,
    loadR28FactorInventory,
  } = await import('../../research-pipeline/v3-rsi/r28-factor-adapter.mjs');

  const inv = loadR28FactorInventory();
  const rawPremDiff = inv.rawFactors.find((x) => x.canonicalSlug === 'r28_prem_diff_24h');
  const rawRet4h = inv.rawFactors.find((x) => x.canonicalSlug === 'r28_ret_4h');

  const STUDY_ID = 'gov:study:p3-unit-r28-factory';
  const TRAIN_SPLIT_ID = 'gov:split:p3-unit-train';
  const INNER_DEV_SPLIT_ID = 'gov:split:p3-unit-inner-dev';
  const EVAL_PASS_ID = 'src:eval:p3-unit-cand-pass';
  const EVAL_FAIL_ID = 'src:eval:p3-unit-cand-fail';
  const DIR_FAIL_ID = 'gov:dir:p3-unit-factory-discipline';

  const RULES_DIGEST = 'e22037f158cd6fde1741b22c7b72088dd342d18d70988cb991d3b9481181c892';
  const SHARD_DIGEST = 'ab8290ad87b251ad3ad3adec840b4511794772938a7376db4c6be8fa9efb3ba1';
  const MONOLITHIC_FORBIDDEN_DIGEST = '955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03';
  const SHA_CODE = '1'.repeat(64);
  const SHA_MAT_A = '2'.repeat(64);
  const SHA_MAT_B = '3'.repeat(64);

  const T_AUG_END = '2026-08-31T23:59:59.000Z';
  const T_STUDY = '2026-12-26T05:00:00.000Z';
  const T_FACTOR = '2026-12-26T05:00:01.000Z';
  const T_VERSION = '2026-12-26T05:00:02.000Z';
  const T_RUN1_START = '2026-12-26T05:00:03.000Z';
  const T_RUN1_END = '2026-12-26T05:00:05.000Z';
  const T_RUN1_KNOWN = '2026-12-26T05:00:06.000Z';
  const T_REVIEW = '2026-12-26T05:00:08.000Z';
  const T_POST = '2026-12-26T05:00:10.000Z';

  const boundary = buildR28BoundaryProjection({
    boundaryId: 'gov:boundary:p3-unit-r28',
    restrictedRefIds: ['src:split:p3-sealed-holdout-secret', 'src:eval:p3-sealed-report-secret'],
  });

  const g = mockGraph({
    [`ValidationSplit:${boundary.validationSplitProperties.splitId}`]: boundary.validationSplitProperties,
    [`Study:${STUDY_ID}`]: {
      studyId: STUDY_ID,
      title: 'P3 Unit Automated Factor Factory Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      datasetFamily: R28_DATASET_FAMILY,
      periodFrom: '2026-06-08T00:00:00.000Z',
      periodTo: '2026-08-31T00:00:00.000Z',
      knownAt: T_STUDY,
    },
    [`ValidationSplit:${TRAIN_SPLIT_ID}`]: {
      splitId: TRAIN_SPLIT_ID,
      title: 'P3 Unit Train Split',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'train',
      frozen: true,
      rangeFrom: '2026-06-08T00:00:00.000Z',
      rangeTo: '2026-07-31T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: T_STUDY,
    },
    [`ValidationSplit:${INNER_DEV_SPLIT_ID}`]: {
      splitId: INNER_DEV_SPLIT_ID,
      title: 'P3 Unit Inner-Dev Split',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-08-01T00:00:00.000Z',
      rangeTo: '2026-08-31T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: T_STUDY,
    },
    // Inject marked SEALED_HOLDOUT split & report to verify UNMARKED_SQL_FILTER_GUARD zero-taint & query parity!
    'ValidationSplit:src:split:p3-sealed-holdout-secret': {
      splitId: 'src:split:p3-sealed-holdout-secret',
      title: 'Secret Sealed Holdout Split',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'sealed_holdout',
      frozen: true,
      rangeFrom: '2026-12-08T00:00:00.000Z',
      rangeTo: '2026-12-25T00:00:00.000Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
      knownAt: T_STUDY,
    },
    'EvaluationReport:src:eval:p3-sealed-report-secret': {
      reportId: 'src:eval:p3-sealed-report-secret',
      title: 'Secret Sealed Holdout Report',
      studyRef: STUDY_ID,
      splitRef: 'src:split:p3-sealed-holdout-secret',
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'p3-sealed',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 500, netReturnBps: 450, meanNetBps: 450, realizedSlippageBps: 15, sharpe: 4.5, maxDrawdownPct: 3, tradeCount: 87 },
      costBreakdown: { venueFeeBps: 35, slippageBps: 15, totalCostBps: 50, coverage: 'complete' },
      evidenceDigest: '9'.repeat(64),
      knownAt: T_RUN1_KNOWN,
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
    [`EvaluationReport:${EVAL_PASS_ID}`]: {
      reportId: EVAL_PASS_ID,
      title: 'P3 Unit Inner-Dev Candidate Passing Pre-All-Costs & Incremental Gates',
      studyRef: STUDY_ID,
      splitRef: INNER_DEV_SPLIT_ID,
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'p3-r28-factory-v1',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 210, netReturnBps: 148, meanNetBps: 148, realizedSlippageBps: 21, sharpe: 2.85, maxDrawdownPct: 4.2, tradeCount: 87 },
      costBreakdown: { venueFeeBps: 41, slippageBps: 21, totalCostBps: 62, coverage: 'complete' },
      evidenceDigest: SHA_MAT_A,
      knownAt: T_RUN1_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`EvaluationReport:${EVAL_FAIL_ID}`]: {
      reportId: EVAL_FAIL_ID,
      title: 'P3 Unit Inner-Dev Candidate Failing Incremental/DSR Gate',
      studyRef: STUDY_ID,
      splitRef: INNER_DEV_SPLIT_ID,
      conclusion: 'does_not_meet',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'p3-r28-factory-v1',
      metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 30, netReturnBps: -32, meanNetBps: -32, realizedSlippageBps: 21, sharpe: -0.65, maxDrawdownPct: 7.8, tradeCount: 87 },
      costBreakdown: { venueFeeBps: 41, slippageBps: 21, totalCostBps: 62, coverage: 'complete' },
      evidenceDigest: SHA_MAT_B,
      knownAt: T_RUN1_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`LearningDirective:${DIR_FAIL_ID}`]: {
      directiveId: DIR_FAIL_ID,
      title: 'Retain factory failures and reject sub-cost/collinear candidates',
      status: 'active',
      scope: 'trend_alpha:r28_xs_perp',
      summary: 'Do not repeat failed 6bp net or train-collinear R28 candidate formulas.',
      falsifiedClaim: 'Gross positive IC guarantees 6bp net incremental value.',
      recordedBy: 'independent-evaluator',
      recordedAt: T_RUN1_KNOWN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
  });

  const researchCtx = { ...g.context('research-agent'), principal: { role: 'research-agent', owner: 'research-agent' } };
  const evalCtx = { ...g.context('independent-evaluator'), principal: { role: 'independent-evaluator', owner: 'independent-evaluator' } };
  const opCtx = { ...g.context('operator'), principal: { role: 'operator', owner: 'operator', markings: ['SEALED_HOLDOUT', 'FOLD_VALIDATION'] } };
  const opsUnauthCtx = { ...g.context('trading-operations-agent'), principal: { role: 'trading-operations-agent', owner: 'trading-operations-agent' } };

  // Register 2 candidate Factors & FactorVersions
  const fCandPass = {
    ...buildR28FactorPayload(rawPremDiff, {
      factorId: 'gov:factor:r28_xs_perp:p3_cand_pass',
      knownAt: T_FACTOR,
    }),
    canonicalSlug: 'p3_cand_pass',
  };
  const fvCandPass = buildR28FactorVersionPayload(rawPremDiff, {
    factorId: fCandPass.factorId,
    factorVersionId: 'gov:factor-version:p3_cand_pass:1.0.0',
    version: '1.0.0',
    splitRef: INNER_DEV_SPLIT_ID,
    studyRef: STUDY_ID,
    codeDigest: SHA_CODE,
    featureMatrixRef: 'foundry://artifacts/r28/p3/cand_pass.npz',
    featureMatrixDigest: SHA_MAT_A,
    knownAt: T_VERSION,
  });
  const fCandFail = {
    ...buildR28FactorPayload(rawRet4h, {
      factorId: 'gov:factor:r28_xs_perp:p3_cand_fail',
      knownAt: T_FACTOR,
    }),
    canonicalSlug: 'p3_cand_fail',
  };
  const fvCandFail = buildR28FactorVersionPayload(rawRet4h, {
    factorId: fCandFail.factorId,
    factorVersionId: 'gov:factor-version:p3_cand_fail:1.0.0',
    version: '1.0.0',
    splitRef: INNER_DEV_SPLIT_ID,
    studyRef: STUDY_ID,
    codeDigest: SHA_CODE,
    featureMatrixRef: 'foundry://artifacts/r28/p3/cand_fail.npz',
    featureMatrixDigest: SHA_MAT_B,
    knownAt: T_VERSION,
  });
  await edits.RegisterFactor(fCandPass, researchCtx);
  await edits.RegisterFactorVersion(fvCandPass, researchCtx);
  await edits.RegisterFactor(fCandFail, researchCtx);
  await edits.RegisterFactorVersion(fvCandFail, researchCtx);

  const candidateLedger = [
    { candidateId: 'c1_pit_lookahead', canonicalSlug: 'p3_probe_lookahead', eliminationStage: 'pit_causality_or_coverage', outcome: 'eliminated_pre_eval', eliminationReason: 'Failed causal prefix invariance' },
    { candidateId: 'c2_expr_dup', canonicalSlug: 'p3_probe_expr_dup', eliminationStage: 'stage1_expression_dedup', outcome: 'eliminated_pre_eval', eliminationReason: 'Exact canonicalDefinitionDigest collision' },
    { candidateId: 'c3_corr_dup', canonicalSlug: 'p3_probe_corr_dup', eliminationStage: 'stage2_train_rank_corr_dedup', outcome: 'eliminated_pre_eval', correlatedWithSlug: 'r28_ret_24h', maxAbsTrainSpearmanCorr: 0.94, eliminationReason: 'Train rank corr 0.94 >= 0.85' },
    { factorId: fCandPass.factorId, factorVersionId: fvCandPass.factorVersionId, canonicalDefinitionDigest: fCandPass.canonicalDefinitionDigest, immutabilityDigest: fvCandPass.immutabilityDigest, reportId: EVAL_PASS_ID,
      candidateId: 'c4_pass', canonicalSlug: 'p3_cand_pass', eliminationStage: 'none', outcome: 'pending_independent_review', innerDevEvaluated: true },
    { factorId: fCandFail.factorId, factorVersionId: fvCandFail.factorVersionId, canonicalDefinitionDigest: fCandFail.canonicalDefinitionDigest, immutabilityDigest: fvCandFail.immutabilityDigest, reportId: EVAL_FAIL_ID,
      candidateId: 'c5_fail', canonicalSlug: 'p3_cand_fail', eliminationStage: 'inner_dev_full_cost_gate', outcome: 'falsified_retained', innerDevEvaluated: true, eliminationReason: 'Net return -32 bps <= 0' },
  ];
  const baselineContext = {
    existingR28FactorCount: 26,
    preservedNegativeModelBaselines: [
      { armName: 'arm0_zerofit_xs_ridge', modelFamily: 'ridge_fixed_l2', innerDevNetReturnBps6bp: -860.7, innerDevSharpeNet6bp: -8.69 },
      { armName: 'arm2_temporal_tcn_3seed', modelFamily: 'temporal_tcn_3seed', innerDevNetReturnBps6bp: -548.7, innerDevSharpeNet6bp: -4.345 },
    ],
  };

  const run1Input = {
    factoryRunId: 'gov:factor-factory-run:p3-unit-run-1',
    title: 'P3 Unit R28 Budgeted Factor Factory Run #1',
    studyRef: STUDY_ID,
    datasetFamily: R28_DATASET_FAMILY,
    factorFamily: R28_FACTOR_FAMILY,
    trainSplitRef: TRAIN_SPLIT_ID,
    innerDevSplitRef: INNER_DEV_SPLIT_ID,
    frozenRulesDigest: RULES_DIGEST,
    sourceShardDigest: SHARD_DIGEST,
    stopReason: 'completed_queue',
    maxCandidatesGenerated: 10,
    maxInnerDevEvaluations: 5,
    maxCpuSeconds: 60,
    maxWallSeconds: 120,
    consumedCpuSeconds: 4.25,
    consumedWallSeconds: 4.5,
    generatedCount: 5,
    pitCoverageRejectedCount: 1,
    exprDedupRejectedCount: 1,
    corrDedupRejectedCount: 1,
    innerDevEvaluatedCount: 2,
    budgetSkippedCount: 0,
    pendingIndependentReviewCount: 1,
    falsifiedRetainedCount: 1,
    priorCumulativeTrials: 32,
    newEvaluatedTrials: 2,
    cumulativeTrialsDenominator: 34,
    candidateLedgerJson: JSON.stringify(candidateLedger),
    baselineContextJson: JSON.stringify(baselineContext),
    startedAt: T_RUN1_START,
    completedAt: T_RUN1_END,
    knownAt: T_RUN1_KNOWN,
  };

  // 1. Guard negative checks (every guard branch fails when violated!)
  assert.equal(await guards.CanRecordFactorFactoryRun(run1Input, opsUnauthCtx), false, 'trading-operations-agent denied on RecordFactorFactoryRun');
  assert.equal(await guards.CanRecordFactorFactoryRun(run1Input, evalCtx), false, 'independent-evaluator denied on RecordFactorFactoryRun');
  assert.equal(await guards.CanRecordFactorFactoryRun({ ...run1Input, sourceShardDigest: MONOLITHIC_FORBIDDEN_DIGEST }, researchCtx), false, 'Monolithic 183d mixed bundle SHA-256 rejected');
  assert.equal(await guards.CanRecordFactorFactoryRun({ ...run1Input, consumedCpuSeconds: 60.01 }, researchCtx), false, 'CPU over-budget rejected');
  assert.equal(await guards.CanRecordFactorFactoryRun({ ...run1Input, innerDevEvaluatedCount: 6 }, researchCtx), false, 'Inner-dev eval over-budget rejected');
  assert.equal(await guards.CanRecordFactorFactoryRun({ ...run1Input, newEvaluatedTrials: 1, cumulativeTrialsDenominator: 33 }, researchCtx), false, 'Omitting failed candidate from newEvaluatedTrials rejected');
  assert.equal(await guards.CanRecordFactorFactoryRun({ ...run1Input, startedAt: '2026-08-30T00:00:00.000Z' }, researchCtx), false, 'Backdating factory run into August market window rejected');
  assert.equal(await guards.CanRecordFactorFactoryRun({
    ...run1Input,
    candidateLedgerJson: JSON.stringify(candidateLedger.map((c, idx) => (idx === 3 ? { ...c, outcome: 'approved_for_production' } : c))),
  }, researchCtx), false, 'Auto-promoted candidate outcome in ledger rejected');

  for (const override of [
    { maxCandidatesGenerated: 13 }, { maxInnerDevEvaluations: 9 }, { maxCpuSeconds: 121 },
    { maxWallSeconds: 181 }, { maxWallSeconds: null }, { consumedWallSeconds: undefined },
    { consumedWallSeconds: 121 },
  ]) {
    assert.equal(await guards.CanRecordFactorFactoryRun({ ...run1Input, ...override }, researchCtx), false, Object.keys(override)[0]);
  }
  for (const patch of [{ factorVersionId: undefined }, { reportId: EVAL_FAIL_ID }, { immutabilityDigest: 'bad' }]) {
    const rows = candidateLedger.map((row, i) => i === 3 ? { ...row, ...patch } : row);
    assert.equal(await guards.CanRecordFactorFactoryRun({ ...run1Input, candidateLedgerJson: JSON.stringify(rows) }, researchCtx), false);
  }

  // Positive RecordFactorFactoryRun + exact replay idempotency
  assert.equal(await guards.CanRecordFactorFactoryRun(run1Input, researchCtx), true);
  await edits.RecordFactorFactoryRun(run1Input, researchCtx);
  const run1Rev = g.records.get(`FactorFactoryRun:${run1Input.factoryRunId}`).revision;
  assert.equal(await guards.CanRecordFactorFactoryRun(run1Input, researchCtx), true, 'Exact replay passes guard');
  await edits.RecordFactorFactoryRun(run1Input, researchCtx);
  assert.equal(g.records.get(`FactorFactoryRun:${run1Input.factoryRunId}`).revision, run1Rev, 'Exact replay has 0 revision bump');
  assert.equal(await guards.CanRecordFactorFactoryRun({ ...run1Input, consumedCpuSeconds: 5.0 }, researchCtx), false, 'Conflicting replay rejected');

  // 2. Second run attempting denominator reset/decrease rejected; monotonic budget-exhausted zero-admitted run accepted!
  const budgetExhaustedLedger = [
    { ...candidateLedger[4], candidateId: 'b1_eval_fail', canonicalSlug: 'p3_cand_fail', eliminationStage: 'cumulative_multiple_testing_gate', outcome: 'falsified_retained', innerDevEvaluated: true, eliminationReason: 'DSR 0.41 < 0.95 at N=35' },
    { candidateId: 'b2_skipped', canonicalSlug: 'p3_cand_skipped', eliminationStage: 'budget_exhausted', outcome: 'skipped_budget_exhausted', eliminationReason: 'maxInnerDevEvaluations=1 reached' },
  ];
  const run2Input = {
    ...run1Input,
    factoryRunId: 'gov:factor-factory-run:p3-unit-run-2-budget-zero',
    title: 'P3 Unit Tight-Budget 0-Valid-Candidate Factory Run #2',
    stopReason: 'budget_exhausted',
    maxCandidatesGenerated: 2,
    maxInnerDevEvaluations: 1,
    generatedCount: 2,
    pitCoverageRejectedCount: 0,
    exprDedupRejectedCount: 0,
    corrDedupRejectedCount: 0,
    innerDevEvaluatedCount: 1,
    budgetSkippedCount: 1,
    pendingIndependentReviewCount: 0,
    falsifiedRetainedCount: 1,
    priorCumulativeTrials: 34,
    newEvaluatedTrials: 1,
    cumulativeTrialsDenominator: 35,
    candidateLedgerJson: JSON.stringify(budgetExhaustedLedger),
    startedAt: '2026-12-26T05:00:06.100Z',
    completedAt: '2026-12-26T05:00:06.500Z',
    knownAt: '2026-12-26T05:00:07.000Z',
  };
  assert.equal(await guards.CanRecordFactorFactoryRun({
    ...run2Input,
    priorCumulativeTrials: 32,
    cumulativeTrialsDenominator: 33,
  }, researchCtx), false, 'Resetting/decreasing cumulativeTrialsDenominator below prior run (34) rejected');
  assert.equal(await guards.CanRecordFactorFactoryRun(run2Input, opCtx), true, 'Privileged operator write passes alongside marked rows (zero MAC taint)');
  await edits.RecordFactorFactoryRun(run2Input, opCtx);

  // 3. Governed Candidate Admission Review Gate: RBAC + HARD NO-AUTO-PROMOTION INVARIANT!
  const incValueJson = JSON.stringify({
    fitSplit: 'train',
    evaluateSplit: 'inner_dev',
    baselineFactorCount: 26,
    incrementalRankIc24h: 0.0185,
    incrementalNetReturnBps6bp: 92.4,
  });
  const reviewPassInput = {
    factorVersion: { type: 'FactorVersion', id: fvCandPass.factorVersionId },
    factoryRun: { type: 'FactorFactoryRun', id: run1Input.factoryRunId },
    evaluationReport: { type: 'EvaluationReport', id: EVAL_PASS_ID },
    outcome: 'pending_independent_review',
    cumulativeTrialsDenominator: 34,
    deflatedSharpeRatio: 0.982,
    bhFdrQValue: 0.031,
    incrementalValueJson: incValueJson,
    eliminationStage: 'none',
    reviewedAt: T_REVIEW,
  };
  const runProps = g.records.get(`FactorFactoryRun:${run1Input.factoryRunId}`).properties;
  const originalLedger = runProps.candidateLedgerJson;
  for (const patch of [
    { factorVersionId: 'gov:factor-version:p3_cand_pass:2.0.0' },
    { factorId: fCandFail.factorId }, { reportId: EVAL_FAIL_ID },
    { canonicalDefinitionDigest: '0'.repeat(64) }, { immutabilityDigest: '0'.repeat(64) },
    { outcome: 'falsified_retained', eliminationStage: 'inner_dev_full_cost_gate' },
  ]) {
    runProps.candidateLedgerJson = JSON.stringify(candidateLedger.map((row, i) => i === 3 ? { ...row, ...patch } : row));
    assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewPassInput, evalCtx), false, Object.keys(patch)[0]);
  }
  runProps.candidateLedgerJson = originalLedger;
  assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewPassInput, researchCtx), false, 'research-agent denied on ReviewFactorCandidateAdmission');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({ ...reviewPassInput, outcome: 'approved_for_production' }, evalCtx), false, 'Direct auto-promotion without independent holdout attestation blocked');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({ ...reviewPassInput, outcome: 'promoted' }, opCtx), false, 'Direct promotion by operator without independent holdout attestation blocked');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewPassInput,
    evaluationReport: { type: 'EvaluationReport', id: 'src:eval:p3-sealed-report-secret' },
  }, opCtx), false, 'Marked SEALED_HOLDOUT report rejected by UNMARKED_SQL_FILTER_GUARD');

  const inputKey = `ValidationSplit:${INNER_DEV_SPLIT_ID}`;
  const factorySplit = g.records.get(inputKey);
  for (const patch of [{ frozen: false }, { knownAt: undefined }, { knownAt: T_RUN1_START }]) {
    g.records.set(inputKey, { ...factorySplit, ...patch });
    assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewPassInput, evalCtx), false);
  }
  g.records.set(inputKey, factorySplit);
  const amended = buildR28BoundaryProjection({
    boundaryId: boundary.validationSplitProperties.splitId, extraProtectedWindows: [lateFactorWindow],
    restrictedRefIds: ['src:split:p3-sealed-holdout-secret', 'src:eval:p3-sealed-report-secret'],
  });
  const boundaryKey = `ValidationSplit:${boundary.validationSplitProperties.splitId}`;
  g.records.set(boundaryKey, amended.validationSplitProperties);
  assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewPassInput, evalCtx), false);
  g.records.set(boundaryKey, boundary.validationSplitProperties);
  assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewPassInput, evalCtx), true);
  await edits.ReviewFactorCandidateAdmission(reviewPassInput, evalCtx);
  assert.equal(g.records.get(`FactorVersion:${fvCandPass.factorVersionId}`).properties.lifecycleState, 'pending_independent_review');

  const reviewFailInput = {
    factorVersion: { type: 'FactorVersion', id: fvCandFail.factorVersionId },
    factoryRun: { type: 'FactorFactoryRun', id: run1Input.factoryRunId },
    evaluationReport: { type: 'EvaluationReport', id: EVAL_FAIL_ID },
    outcome: 'falsified_retained',
    cumulativeTrialsDenominator: 34,
    deflatedSharpeRatio: 0.012,
    bhFdrQValue: 0.89,
    incrementalValueJson: JSON.stringify({
      fitSplit: 'train',
      evaluateSplit: 'inner_dev',
      baselineFactorCount: 26,
      incrementalRankIc24h: -0.008,
      incrementalNetReturnBps6bp: -45.0,
    }),
    eliminationStage: 'inner_dev_full_cost_gate',
    eliminationReason: 'Failed 6bp net return gate (-32 bps <= 0 bps); retained as falsified_retained.',
    failureDirective: { type: 'LearningDirective', id: DIR_FAIL_ID },
    updateFactorStatus: true,
    reviewedAt: T_REVIEW,
  };
  assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewFailInput, evalCtx), true);
  await edits.ReviewFactorCandidateAdmission(reviewFailInput, evalCtx);
  assert.equal(g.records.get(`FactorVersion:${fvCandFail.factorVersionId}`).properties.lifecycleState, 'falsified_retained');
  assert.equal(g.records.get(`Factor:${fCandFail.factorId}`).properties.status, 'falsified_retained');

  // Exact replay idempotency on ReviewFactorCandidateAdmission + ZERO marked-row scans across ALL P3 write guards & edits!
  const passRevBefore = g.records.get(`FactorVersion:${fvCandPass.factorVersionId}`).revision;
  assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewPassInput, evalCtx), true);
  await edits.ReviewFactorCandidateAdmission(reviewPassInput, evalCtx);
  assert.equal(g.records.get(`FactorVersion:${fvCandPass.factorVersionId}`).revision, passRevBefore);
  assert.deepEqual(g.markedRowsRead, [], 'UNMARKED_SQL_FILTER_GUARD: zero marked SEALED_HOLDOUT/FOLD_VALIDATION rows read during any P3 write guard or edit');

  // 4. QueryFactorFactoryStatus: fail-closed on missing/malformed asOf, Two-Stage PIT asOf, and operator == research-agent parity!
  await assert.rejects(() => queries.QueryFactorFactoryStatus({ asOf: null }, researchCtx), /Fail-closed/);
  await assert.rejects(() => queries.QueryFactorFactoryStatus({ asOf: 'not-a-date' }, researchCtx), /Fail-closed/);

  const qAugRes = await queries.QueryFactorFactoryStatus({ asOf: T_AUG_END, datasetFamily: R28_DATASET_FAMILY }, researchCtx);
  const qAugOp = await queries.QueryFactorFactoryStatus({ asOf: T_AUG_END, datasetFamily: R28_DATASET_FAMILY }, opCtx);
  assert.equal(JSON.stringify(qAugRes), JSON.stringify(qAugOp), 'Historical August asOf raw JSON parity across operator and research-agent');
  assert.equal(qAugRes.factoryRuns.length, 0);
  assert.equal(qAugRes.pendingIndependentReviewQueue.length, 0);
  assert.equal(qAugRes.retainedFalsifiedVersions.length, 0);

  const qPostRes = await queries.QueryFactorFactoryStatus({ asOf: T_POST, datasetFamily: R28_DATASET_FAMILY }, researchCtx);
  const qPostOp = await queries.QueryFactorFactoryStatus({ asOf: T_POST, datasetFamily: R28_DATASET_FAMILY }, opCtx);
  const qPostResAuditDenied = await queries.QueryFactorFactoryStatus({ asOf: T_POST, datasetFamily: R28_DATASET_FAMILY, includeContainmentAudit: true }, researchCtx);
  assert.equal(JSON.stringify(qPostRes), JSON.stringify(qPostOp), 'Post-registration December asOf raw JSON parity across operator and research-agent');
  assert.equal(JSON.stringify(qPostRes), JSON.stringify(qPostResAuditDenied), 'research-agent includeContainmentAudit:true denied cleanly');
  assert.equal(qPostRes.factoryRuns.length, 2);
  assert.equal(qPostRes.cumulativeMultipleTestingSummary.latestCumulativeTrialsDenominator, 35);
  assert.equal(qPostRes.cumulativeMultipleTestingSummary.denominatorMonotonicityVerified, true);
  assert.equal(qPostRes.pendingIndependentReviewQueue.length, 1);
  assert.equal(qPostRes.pendingIndependentReviewQueue[0].factorVersionId, fvCandPass.factorVersionId);
  assert.equal(qPostRes.pendingIndependentReviewQueue[0].eligibleForProductionExecution, false);
  assert.equal(qPostRes.retainedFalsifiedVersions.length, 1);
  assert.equal(qPostRes.retainedFalsifiedVersions[0].factorVersionId, fvCandFail.factorVersionId);
  assert.equal(qPostRes.preservedNegativeModelBaselines.length, 2);
  assert.equal(qPostRes.boundaryProtectionVerified, true);

  // =========================================================================
  // 5. Round-1 Blind Review Regressions: P0-1, P0-2, P0-3, P0-4, P1-1, P1-2, P1-3
  // =========================================================================

  // [P1-1] Omitted principal, arbitrary 64-hex principal without live access, and unauthorized QueryFactorFactoryStatus roles fail closed
  assert.equal(await guards.CanRecordFactorFactoryRun(run1Input, { objects: g.objects }), false, 'P1-1: omitted principal on CanRecordFactorFactoryRun must fail closed');
  assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewPassInput, { objects: g.objects }), false, 'P1-1: omitted principal on CanReviewFactorCandidateAdmission must fail closed');
  assert.equal(await guards.CanRecordFactorFactoryRun(run1Input, { objects: g.objects, principal: { owner: 'a'.repeat(64) } }), false, 'P1-1: arbitrary 64-hex owner without live access must fail closed');
  assert.equal(await guards.CanReviewFactorCandidateAdmission(reviewPassInput, { objects: g.objects, principal: { owner: 'b'.repeat(64) } }), false, 'P1-1: arbitrary 64-hex owner on review guard must fail closed');
  for (const unauthRole of ['trading-operations-agent', 'market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent']) {
    await assert.rejects(
      () => queries.QueryFactorFactoryStatus(
        { asOf: T_POST, datasetFamily: R28_DATASET_FAMILY },
        { objects: g.objects, principal: { role: unauthRole, owner: unauthRole } },
      ),
      (err) => err.status === 403 && err.code === 'FORBIDDEN',
      `P1-1: ${unauthRole} must be denied 403 on QueryFactorFactoryStatus`,
    );
  }
  await assert.rejects(
    () => queries.QueryFactorFactoryStatus({ asOf: T_POST, datasetFamily: R28_DATASET_FAMILY }, { objects: g.objects }),
    (err) => err.status === 403,
    'P1-1: omitted principal on QueryFactorFactoryStatus must fail closed 403',
  );

  // [P1-2] Unauthorized shard digest, arbitrary frozenRulesDigest, and priorCumulativeTrials < 32 floor reset on R28 fail closed
  assert.equal(await guards.CanRecordFactorFactoryRun({ ...run2Input, factoryRunId: 'gov:factor-factory-run:p12-bad-shard', sourceShardDigest: '8'.repeat(64) }, researchCtx), false, 'P1-2: unauthorized R28 shard digest rejected');
  assert.equal(await guards.CanRecordFactorFactoryRun({ ...run2Input, factoryRunId: 'gov:factor-factory-run:p12-bad-rules', frozenRulesDigest: 'e'.repeat(64) }, researchCtx), false, 'P1-2: arbitrary frozenRulesDigest on R28 rejected');
  assert.equal(await guards.CanRecordFactorFactoryRun({
    ...run1Input,
    factoryRunId: 'gov:factor-factory-run:p12-floor-reset',
    priorCumulativeTrials: 0,
    cumulativeTrialsDenominator: 2,
  }, researchCtx), false, 'P1-2: priorCumulativeTrials < 32 floor reset on R28 rejected');

  // [P0-1] Direct promotion bypass via P2 RecordFactorEvaluation(..., { lifecycleState: 'evaluated_supported' }) on factory candidate fails closed!
  assert.equal(
    await guards.CanRecordFactorEvaluation({
      factorVersion: { type: 'FactorVersion', id: fvCandPass.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: EVAL_PASS_ID },
      lifecycleState: 'evaluated_supported',
      evaluatedAt: '2026-12-26T05:00:09.000Z',
    }, evalCtx),
    false,
    'P0-1: evaluator cannot promote pending_independent_review factory candidate via RecordFactorEvaluation',
  );
  assert.equal(
    await guards.CanRecordFactorEvaluation({
      factorVersion: { type: 'FactorVersion', id: fvCandPass.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: EVAL_PASS_ID },
      lifecycleState: 'evaluated_supported',
      evaluatedAt: '2026-12-26T05:00:09.000Z',
    }, opCtx),
    false,
    'P0-1: operator cannot promote factory candidate via RecordFactorEvaluation',
  );

  // [P0-2] Holdout-attestation forgery probes (unrelated study, marked SEALED_HOLDOUT program, future knownAt, retroactive consumption > attestedAt) ALL fail closed,
  // while a genuine unmarked same-study pre-attestation-consumed PlaybookProgram passes!
  const STUDY_OTHER = 'gov:study:p3-unit-unrelated-study-b';
  await g.objects.create({ type: 'Study', id: STUDY_OTHER }, {
    studyId: STUDY_OTHER,
    title: 'Unrelated Study B',
    owner: 'research-agent',
    paradigm: 'trend_alpha',
    hypothesisAxis: 'representation',
    datasetFamily: R28_DATASET_FAMILY,
    knownAt: T_STUDY,
  });
  await g.objects.create({ type: 'PlaybookProgram', id: 'gov:prog:p02-unrelated-study' }, {
    programId: 'gov:prog:p02-unrelated-study',
    title: 'Unrelated Study Attested Program',
    studyRef: STUDY_OTHER,
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    objective: 'Clean objective',
    codeDigest: SHA_CODE,
    sealedEvaluationConclusion: 'meets_objectives',
    sealedEvaluationHash: 'a'.repeat(64),
    sealedEvaluationAttestedAt: '2026-12-26T05:00:07.500Z',
    knownAt: '2026-12-26T05:00:04.000Z',
  });
  await g.objects.create({ type: 'PlaybookProgram', id: 'gov:prog:p02-marked-sealed' }, {
    programId: 'gov:prog:p02-marked-sealed',
    title: 'Marked Forged Program',
    studyRef: STUDY_ID,
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    objective: 'Clean objective',
    codeDigest: SHA_CODE,
    sealedEvaluationConclusion: 'meets_objectives',
    sealedEvaluationHash: 'a'.repeat(64),
    sealedEvaluationAttestedAt: '2026-12-26T05:00:07.500Z',
    knownAt: '2026-12-26T05:00:04.000Z',
    markings: ['SEALED_HOLDOUT'],
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
  });
  await g.objects.create({ type: 'PlaybookProgram', id: 'gov:prog:p02-future-known' }, {
    programId: 'gov:prog:p02-future-known',
    title: 'Future Known Program',
    studyRef: STUDY_ID,
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    objective: 'Clean objective',
    codeDigest: SHA_CODE,
    sealedEvaluationConclusion: 'meets_objectives',
    sealedEvaluationHash: 'a'.repeat(64),
    sealedEvaluationAttestedAt: '2026-12-26T05:00:07.500Z',
    knownAt: '2026-12-26T05:05:00.000Z', // > attestedAt!
  });
  await g.objects.create({ type: 'PlaybookProgram', id: 'gov:prog:p02-retro-consumed' }, {
    programId: 'gov:prog:p02-retro-consumed',
    title: 'Retroactively Consumed Program',
    studyRef: STUDY_ID,
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    objective: 'Clean objective',
    codeDigest: SHA_CODE,
    sealedEvaluationConclusion: 'meets_objectives',
    sealedEvaluationHash: 'a'.repeat(64),
    sealedEvaluationAttestedAt: '2026-12-26T05:00:07.500Z',
    knownAt: '2026-12-26T05:00:04.000Z',
  });
  await g.objects.create({ type: 'PlaybookProgram', id: 'gov:prog:p02-valid-same-study' }, {
    programId: 'gov:prog:p02-valid-same-study',
    title: 'Valid Same-Study Pre-Attestation Consumed Program',
    studyRef: STUDY_ID,
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    objective: 'Valid R28 factor holdout verification program',
    codeDigest: SHA_CODE,
    sealedEvaluationConclusion: 'meets_objectives',
    sealedEvaluationHash: 'f'.repeat(64),
    sealedEvaluationAttestedAt: '2026-12-26T05:00:09.000Z',
    knownAt: '2026-12-26T05:00:04.000Z',
  });

  // Seed consumption ledger entries for fvCandPass to test all 4 forgery vectors + 1 valid promotion on a second run
  const fvPassStored = g.records.get(`FactorVersion:${fvCandPass.factorVersionId}`).properties;
  fvPassStored.consumptionLedgerJson = JSON.stringify([
    { consumerKind: 'PlaybookProgram', consumerId: 'c-unrel', playbookProgramRef: 'gov:prog:p02-unrelated-study', modelFamily: 'ridge', datasetFamily: R28_DATASET_FAMILY, recordedAt: '2026-12-26T05:00:04.500Z' },
    { consumerKind: 'PlaybookProgram', consumerId: 'c-marked', playbookProgramRef: 'gov:prog:p02-marked-sealed', modelFamily: 'ridge', datasetFamily: R28_DATASET_FAMILY, recordedAt: '2026-12-26T05:00:04.500Z' },
    { consumerKind: 'PlaybookProgram', consumerId: 'c-fut', playbookProgramRef: 'gov:prog:p02-future-known', modelFamily: 'ridge', datasetFamily: R28_DATASET_FAMILY, recordedAt: '2026-12-26T05:00:04.500Z' },
    { consumerKind: 'PlaybookProgram', consumerId: 'c-retro', playbookProgramRef: 'gov:prog:p02-retro-consumed', modelFamily: 'ridge', datasetFamily: R28_DATASET_FAMILY, recordedAt: '2026-12-26T05:00:08.500Z' }, // > attestedAt(07.500Z)!
    { consumerKind: 'PlaybookProgram', consumerId: 'c-valid', playbookProgramRef: 'gov:prog:p02-valid-same-study', studyRef: STUDY_ID, modelFamily: 'ridge', datasetFamily: R28_DATASET_FAMILY, recordedAt: '2026-12-26T05:00:04.500Z' },
  ]);

  const run3Input = {
    ...run1Input,
    factoryRunId: 'gov:factor-factory-run:p3-unit-run-3-promo-check',
    priorCumulativeTrials: 35,
    newEvaluatedTrials: 2,
    cumulativeTrialsDenominator: 37,
    startedAt: '2026-12-26T05:00:07.100Z',
    completedAt: '2026-12-26T05:00:07.300Z',
    knownAt: '2026-12-26T05:00:07.400Z',
  };
  await edits.RecordFactorFactoryRun(run3Input, researchCtx);

  const basePromoReview = {
    ...reviewPassInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    outcome: 'approved_for_production',
    cumulativeTrialsDenominator: 37,
    reviewedAt: '2026-12-26T05:00:09.500Z',
  };
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...basePromoReview,
    independentAttestedProgram: { type: 'PlaybookProgram', id: 'gov:prog:p02-unrelated-study' },
  }, evalCtx), false, 'P0-2(b): unrelated-study PlaybookProgram rejected');
  g.markedRowsRead.length = 0;
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...basePromoReview,
    independentAttestedProgram: { type: 'PlaybookProgram', id: 'gov:prog:p02-marked-sealed' },
  }, opCtx), false, 'P0-2(c): marked SEALED_HOLDOUT PlaybookProgram rejected with zero MAC taint');
  assert.deepEqual(g.markedRowsRead, [], 'P0-2(c): marked PlaybookProgram excluded in SQL before read');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...basePromoReview,
    independentAttestedProgram: { type: 'PlaybookProgram', id: 'gov:prog:p02-future-known' },
  }, evalCtx), false, 'P0-2(d): future-known PlaybookProgram rejected');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...basePromoReview,
    independentAttestedProgram: { type: 'PlaybookProgram', id: 'gov:prog:p02-retro-consumed' },
  }, evalCtx), false, 'P0-2(d): retroactively linked consumption (recordedAt > attestedAt) rejected');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...basePromoReview,
    independentAttestedProgram: { type: 'PlaybookProgram', id: 'gov:prog:p02-valid-same-study' },
  }, evalCtx), true, 'P0-2 positive: unmarked same-study pre-attestation-consumed PlaybookProgram passes');

  // A pending review keeps its original timestamp and evidence after the attested decision.
  const pendingReview = {
    ...reviewPassInput,
    factoryRun: basePromoReview.factoryRun,
    cumulativeTrialsDenominator: 37,
    reviewedAt: '2026-12-26T05:00:09.250Z',
  };
  const finalReview = {
    ...basePromoReview,
    independentAttestedProgram: { type: 'PlaybookProgram', id: 'gov:prog:p02-valid-same-study' },
  };
  assert.equal(await guards.CanReviewFactorCandidateAdmission(pendingReview, evalCtx), true);
  await edits.ReviewFactorCandidateAdmission(pendingReview, evalCtx);
  for (const change of [
    { reviewedAt: pendingReview.reviewedAt },
    { reviewedAt: '2026-12-26T05:00:09.100Z' },
    { deflatedSharpeRatio: 0.99 },
    { independentAttestedProgram: undefined },
  ]) {
    assert.equal(await guards.CanReviewFactorCandidateAdmission({ ...finalReview, ...change }, evalCtx), false);
  }
  assert.equal(await guards.CanReviewFactorCandidateAdmission(finalReview, evalCtx), true);
  await edits.ReviewFactorCandidateAdmission(finalReview, evalCtx);
  const finalRevision = g.records.get(`FactorVersion:${fvCandPass.factorVersionId}`).revision;
  for (const replay of [finalReview, pendingReview]) {
    assert.equal(await guards.CanReviewFactorCandidateAdmission(replay, evalCtx), true);
    await edits.ReviewFactorCandidateAdmission(replay, evalCtx);
    assert.equal(g.records.get(`FactorVersion:${fvCandPass.factorVersionId}`).revision, finalRevision);
  }
  for (const change of [{ outcome: 'promoted' }, { reviewedAt: T_POST }]) {
    assert.equal(await guards.CanReviewFactorCandidateAdmission({ ...finalReview, ...change }, evalCtx), false);
  }
  const readAdmissionAt = async (asOf) => {
    const assets = await queries.QueryFactorAssets({ asOf, factorId: fCandPass.factorId }, researchCtx);
    const version = assets.factors[0].versions.find((v) => v.factorVersionId === fvCandPass.factorVersionId);
    return [version.lifecycleState, version.admissionReviews.filter((a) => a.factoryRunId === run3Input.factoryRunId)
      .map((a) => a.outcome)];
  };
  assert.deepEqual(await readAdmissionAt(pendingReview.reviewedAt), ['pending_independent_review', ['pending_independent_review']]);
  assert.deepEqual(await readAdmissionAt(T_POST), ['evaluated_supported', ['pending_independent_review', 'approved_for_production']]);

  // Run 1 still has a pending review. Only a subsequent independent report for this exact decision can reject it.
  const { createHash: hashReport } = await import('node:crypto');
  const rejectionId = (runId) => 'src:eval:p3-rejection-' + hashReport('sha256')
    .update(JSON.stringify([runId, fvCandPass.factorVersionId, EVAL_PASS_ID])).digest('hex');
  const rejectInput = {
    ...reviewFailInput, factorVersion: reviewPassInput.factorVersion, updateFactorStatus: false,
    evaluationReport: { type: 'EvaluationReport', id: rejectionId(run1Input.factoryRunId) }, reviewedAt: T_POST,
  };
  const rejectProps = {
    ...(await g.objects.read(reviewFailInput.evaluationReport)).properties,
    knownAt: '2026-12-26T05:00:09.800Z', evidenceDigest: 'c'.repeat(64),
  };
  for (const id of [rejectionId(run3Input.factoryRunId), rejectInput.evaluationReport.id]) {
    await g.objects.create({ type: 'EvaluationReport', id }, { ...rejectProps, reportId: id });
  }
  for (const id of [EVAL_FAIL_ID, EVAL_PASS_ID, rejectionId(run3Input.factoryRunId)]) {
    assert.equal(await guards.CanReviewFactorCandidateAdmission({
      ...rejectInput, evaluationReport: { type: 'EvaluationReport', id },
    }, evalCtx), false, 'A foreign or original report cannot reject a pending candidate');
  }
  const rejection = g.records.get(`EvaluationReport:${rejectInput.evaluationReport.id}`).properties;
  for (const patch of [{ knownAt: T_REVIEW }, { evaluatedAt: T_REVIEW }, { evaluatorRole: 'research-agent' }]) {
    Object.assign(rejection, patch);
    assert.equal(await guards.CanReviewFactorCandidateAdmission(rejectInput, evalCtx), false);
    for (const key of Object.keys(patch)) rejection[key] = rejectProps[key];
  }
  assert.equal(await guards.CanReviewFactorCandidateAdmission(rejectInput, evalCtx), true);
  await edits.ReviewFactorCandidateAdmission(rejectInput, evalCtx);
  assert.equal(await guards.CanReviewFactorCandidateAdmission(rejectInput, evalCtx), true);
  assert.equal(await guards.CanReviewFactorCandidateAdmission({ ...rejectInput, outcome: 'rejected_retained' }, evalCtx), false);
  for (const [asOf, expected] of [[T_REVIEW, [EVAL_PASS_ID]], [T_POST, [EVAL_PASS_ID, rejectInput.evaluationReport.id]]]) {
    const assets = await queries.QueryFactorAssets({ asOf, factorId: fCandPass.factorId }, researchCtx);
    const version = assets.factors[0].versions.find((v) => v.factorVersionId === fvCandPass.factorVersionId);
    assert.deepEqual(version.admissionReviews.filter((a) => a.factoryRunId === run1Input.factoryRunId)
      .map((a) => a.reportId), expected);
  }

  // [P1-3] Cross-study candidate, unlisted candidate, wrong splitRef, wrong denominator, and sub-threshold metrics ALL fail closed!
  const fUnlisted = {
    ...buildR28FactorPayload(rawRet4h, {
      factorId: 'gov:factor:r28_xs_perp:p3_unlisted_cand',
      knownAt: T_FACTOR,
    }),
    canonicalSlug: 'p3_unlisted_cand',
  };
  const fvUnlisted = buildR28FactorVersionPayload(rawRet4h, {
    factorId: fUnlisted.factorId,
    factorVersionId: 'gov:factor-version:p3_unlisted_cand:1.0.0',
    version: '1.0.0',
    splitRef: INNER_DEV_SPLIT_ID,
    studyRef: STUDY_ID,
    codeDigest: SHA_CODE,
    featureMatrixRef: 'foundry://artifacts/r28/p3/unlisted.npz',
    featureMatrixDigest: '4'.repeat(64),
    knownAt: T_VERSION,
  });
  await edits.RegisterFactor(fUnlisted, researchCtx);
  await edits.RegisterFactorVersion(fvUnlisted, researchCtx);

  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewPassInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    factorVersion: { type: 'FactorVersion', id: fvUnlisted.factorVersionId },
    cumulativeTrialsDenominator: 37,
  }, evalCtx), false, 'P1-3: unlisted candidate not in factoryRun.candidateLedgerJson rejected');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewPassInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    cumulativeTrialsDenominator: 38,
  }, evalCtx), false, 'P1-3: denominator !== factoryRun.cumulativeTrialsDenominator rejected');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewPassInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    cumulativeTrialsDenominator: 37,
    deflatedSharpeRatio: 0.94,
  }, evalCtx), false, 'P1-3: DSR < 0.95 rejected');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewPassInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    cumulativeTrialsDenominator: 37,
    bhFdrQValue: 0.11,
  }, evalCtx), false, 'P1-3: BH q-value > 0.10 rejected');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewPassInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    cumulativeTrialsDenominator: 37,
    incrementalValueJson: JSON.stringify({ fitSplit: 'train', evaluateSplit: 'inner_dev', baselineFactorCount: 26, incrementalRankIc24h: 0.005, incrementalNetReturnBps6bp: 90 }),
  }, evalCtx), false, 'P1-3: incrementalRankIc24h <= 0.005 rejected');
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewPassInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    cumulativeTrialsDenominator: 37,
    incrementalValueJson: JSON.stringify({ fitSplit: 'train', evaluateSplit: 'inner_dev', baselineFactorCount: 26, incrementalRankIc24h: 0.02, incrementalNetReturnBps6bp: 0 }),
  }, evalCtx), false, 'P1-3: incrementalNetReturnBps6bp <= 0 rejected');

  const passEvalProps = (await g.objects.read({ type: 'EvaluationReport', id: EVAL_PASS_ID })).properties;
  await g.objects.create({ type: 'EvaluationReport', id: 'src:eval:p13-low-sharpe' }, {
    ...passEvalProps,
    reportId: 'src:eval:p13-low-sharpe',
    metrics: { ...passEvalProps.metrics, sharpe: 1.49 },
  });
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewPassInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    evaluationReport: { type: 'EvaluationReport', id: 'src:eval:p13-low-sharpe' },
    cumulativeTrialsDenominator: 37,
  }, evalCtx), false, 'P1-3: sharpe < 1.5 rejected');

  // [P0-3] Write-side & Read-side PIT time-travel prevention:
  // (a) Write-side rejects reviewedAt < factoryRun.knownAt, < report.knownAt, and < directive.recordedAt
  assert.equal(await guards.CanReviewFactorCandidateAdmission({
    ...reviewFailInput,
    factoryRun: { type: 'FactorFactoryRun', id: run3Input.factoryRunId },
    cumulativeTrialsDenominator: 37,
    reviewedAt: '2026-12-26T05:00:07.350Z', // > completedAt(07.300Z) but < knownAt(07.400Z)!
  }, evalCtx), false, 'P0-3 write-side: reviewedAt < factoryRun.knownAt rejected');
  // (b) Read-side defense-in-depth: even if storage held a statusLedgerJson entry referencing a future-known factoryRunRef,
  //     QueryFactorAssets at t0 < futureRun.knownAt MUST NOT leak falsified_retained!
  const fPitCheck = {
    ...buildR28FactorPayload(rawRet4h, {
      factorId: 'gov:factor:r28_xs_perp:p03_pit_read_guard',
      knownAt: T_FACTOR,
    }),
    canonicalSlug: 'p03_pit_read_guard',
  };
  await edits.RegisterFactor(fPitCheck, researchCtx);
  g.records.get(`Factor:${fPitCheck.factorId}`).properties.statusLedgerJson = JSON.stringify([
    {
      status: 'falsified_retained',
      reason: 'Future factory run must not leak before its knownAt',
      factoryRunRef: 'gov:factor-factory-run:future-unknown-at-t0',
      updatedAt: '2026-12-26T05:00:04.000Z',
    },
  ]);
  const pitAssetsAtT0 = await queries.QueryFactorAssets({
    asOf: '2026-12-26T05:00:04.500Z',
    factorId: fPitCheck.factorId,
  }, researchCtx);
  assert.equal(pitAssetsAtT0.factors[0].status, 'active', 'P0-3 read-side: statusLedgerJson entry with non-PIT-permitted factoryRunRef excluded');
  assert.equal(pitAssetsAtT0.factors[0].falsifiedReason, undefined);

  // [P0-4] Expired or missing ProtectedWindowBoundary in QueryFactorFactoryStatus MUST fail closed with 409 Conflict (never 200 zeroed floor!)
  await assert.rejects(
    () => queries.QueryFactorFactoryStatus({ asOf: T_POST, datasetFamily: 'monday.missing_boundary_family.v1' }, researchCtx),
    (err) => err.status === 409 && err.code === 'CONFLICT',
    'P0-4: missing ProtectedWindowBoundary family throws 409 Conflict',
  );
  // Expire the R28 boundary against wall clock and verify 409 Conflict!
  const boundaryStored = g.records.get(`ValidationSplit:${boundary.validationSplitProperties.splitId}`);
  const boundaryProps = boundaryStored.properties ?? boundaryStored;
  const origExpires = boundaryProps.boundaryExpiresAt;
  boundaryProps.boundaryExpiresAt = '2026-01-01T00:00:00.000Z';
  await assert.rejects(
    () => queries.QueryFactorFactoryStatus({ asOf: T_POST, datasetFamily: R28_DATASET_FAMILY }, researchCtx),
    (err) => err.status === 409 && err.code === 'CONFLICT',
    'P0-4: expired ProtectedWindowBoundary throws 409 Conflict instead of returning 200 with zeroed N_cumulative',
  );
  boundaryProps.boundaryExpiresAt = origExpires;
});

test('HistoricalDataSource catalog & backfill receipts: single-writer RBAC, zero Bybit substitution, partition-level ProtectedWindowBoundary gate, MAC zero-taint, idempotency, and PIT bit-for-bit invariance', async () => {
  const FAM = 'monday.alphapilot_historical.v1';
  const INDEX_SHA = '1e18e8ddfa34ab42b69e54af46bfda0520421c2cd6e0ebf9fbdfac66536cb377';
  const PART_SHA_2026_07 = '3c082ee435e89fc293d5f4a48759f9877cb87162c2b0b857363adaa4674b864b';
  const STAGED_SHA = 'f'.repeat(64);
  const T_REG = '2026-12-26T03:10:00.000Z';
  const T_RCPT = '2026-12-26T03:20:00.000Z';
  const T_FUTURE = '2026-12-26T03:30:00.000Z';
  const T_UPD = '2026-12-26T03:40:00.000Z';
  const T_DEP = '2026-12-26T03:50:00.000Z';

  const protectedWindows = [
    { windowId: 'src:split:r28-blind-oos-sep-nov', role: 'validation', rangeFrom: '2026-09-01T00:00:00.000Z', rangeTo: '2026-12-01T00:00:00.000Z', purgeGapSeconds: 86400 },
    { windowId: 'src:split:r31-val-30d-oct', role: 'validation', rangeFrom: '2026-09-30T00:00:00.000Z', rangeTo: '2026-10-31T00:00:00.000Z', purgeGapSeconds: 28800 },
    { windowId: 'src:split:r31-sealed-holdout-dec08-15', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T04:00:00.000Z', purgeGapSeconds: 28800 },
  ];
  const [bKey, bProps] = makeBoundaryEntry(FAM, protectedWindows, {
    restrictedRefIds: ['src:split:secret-sealed-01'],
  });

  const validSeries = [
    {
      seriesPath: 'kline/1h/binance',
      seriesKind: 'kline',
      venue: 'binance',
      marketKind: 'PERP',
      quote: 'USDT',
      granularity: '1h',
      partitionUnit: 'month',
      periods: ['2026-06', '2026-07', '2026-08', '2026-09', '2026-10', '2026-11', '2026-12'],
      urlTemplate: 'https://data.alphapilot.tech/kline/1h/binance/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume', 'trade_count', 'vwap', 'taker_buy_volume'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_bar_open',
        coin: 'canonical_base_symbol',
        open: 'quote_usdt_per_contract',
        high: 'quote_usdt_per_contract',
        low: 'quote_usdt_per_contract',
        close: 'quote_usdt_per_contract',
        volume: 'base_contract_qty',
        trade_count: 'count',
        vwap: 'quote_usdt_per_contract',
        taker_buy_volume: 'base_contract_qty',
      },
      symbolCount: 684,
      delistedCount: 169,
      sampleSymbols: ['BTC', 'ETH', 'SOL', '1000PEPE'],
      coverageStartUtc: '2020-01-01T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    },
    {
      seriesPath: 'kline/1h/hyperliquid',
      seriesKind: 'kline',
      venue: 'hyperliquid',
      marketKind: 'PERP',
      quote: 'USDC',
      granularity: '1h',
      partitionUnit: 'month',
      periods: ['2026-06', '2026-07', '2026-08', '2026-09', '2026-12'],
      urlTemplate: 'https://data.alphapilot.tech/kline/1h/hyperliquid/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume', 'trade_count'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_bar_open',
        coin: 'canonical_base_symbol',
        open: 'quote_usdc_per_contract',
        high: 'quote_usdc_per_contract',
        low: 'quote_usdc_per_contract',
        close: 'quote_usdc_per_contract',
        volume: 'base_contract_qty',
        trade_count: 'count',
      },
      symbolCount: 222,
      delistedCount: 58,
      sampleSymbols: ['BTC', 'ETH', 'SOL'],
      coverageStartUtc: '2025-03-23T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    },
    {
      seriesPath: 'kline/1d/binance',
      seriesKind: 'kline',
      venue: 'binance',
      marketKind: 'PERP',
      quote: 'USDT',
      granularity: '1d',
      partitionUnit: 'year',
      periods: ['2024', '2025', '2026'],
      urlTemplate: 'https://data.alphapilot.tech/kline/1d/binance/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume', 'trade_count', 'vwap', 'taker_buy_volume'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_bar_open',
        coin: 'canonical_base_symbol',
        open: 'quote_usdt_per_contract',
        high: 'quote_usdt_per_contract',
        low: 'quote_usdt_per_contract',
        close: 'quote_usdt_per_contract',
        volume: 'base_contract_qty',
        trade_count: 'count',
        vwap: 'quote_usdt_per_contract',
        taker_buy_volume: 'base_contract_qty',
      },
      symbolCount: 684,
      delistedCount: 169,
      sampleSymbols: ['BTC', 'ETH'],
      coverageStartUtc: '2024-01-01T00:00:00.000Z',
      coverageEndUtc: '2026-12-25T00:00:00.000Z',
      syncedUntilUtc: '2026-12-26T00:00:00.000Z',
    },
    {
      seriesPath: 'kline/1h/hyperliquid-spot',
      seriesKind: 'kline',
      venue: 'hyperliquid-spot',
      marketKind: 'SPOT',
      quote: 'USDC',
      granularity: '1h',
      partitionUnit: 'month',
      periods: ['2026-06', '2026-07'],
      urlTemplate: 'https://data.alphapilot.tech/kline/1h/hyperliquid-spot/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume', 'trade_count'],
      physicalUnits: {
        datetime: 'utc_timestamp_us_bar_open',
        coin: 'canonical_base_symbol',
        open: 'quote_usdc_per_unit',
        high: 'quote_usdc_per_unit',
        low: 'quote_usdc_per_unit',
        close: 'quote_usdc_per_unit',
        volume: 'base_asset_qty',
        trade_count: 'count',
      },
      symbolCount: 4,
      delistedCount: 0,
      symbols: ['PURR', 'FEUSD', 'HYPE', 'UBTC'],
      sampleSymbols: ['PURR', 'FEUSD'],
      coverageStartUtc: '2026-06-01T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
      syncedUntilUtc: '2026-12-26T03:00:00.000Z',
    },
  ];
  const validPartSpec = {
    partitionedUrlTemplate: 'https://data.alphapilot.tech/{seriesPath}/{period}.parquet',
    unpartitionedUrlTemplate: 'https://data.alphapilot.tech/{tablePath}.parquet',
    monthBoundsRule: '[YYYY-MM-01T00:00:00.000Z, nextMonth-01T00:00:00.000Z)',
    yearBoundsRule: '[YYYY-01-01T00:00:00.000Z, (YYYY+1)-01-01T00:00:00.000Z)',
    forbidMixedProtectedBundle: true,
    crossMarketSubstitutionAllowed: false,
    minPurgeGapSeconds: 86400,
    minimumProtectedPurgeGapSeconds: 86400,
  };
  const validKnownIssues = [
    {
      issueId: 'APILOT-NO-BYBIT',
      scope: 'global',
      severity: 'high',
      summary: 'AlphaPilot official index contains NO Bybit market series.',
      caveatRule: 'Fail closed on venue=bybit; never substitute Binance, Hyperliquid, or crypto composite series.',
    },
    {
      issueId: 'APILOT-BINANCE-LEVERAGE-5X',
      scope: 'kline/1h/binance,kline/1d/binance',
      severity: 'caveat',
      summary: 'Binance perp max leverage is recorded uniformly as 5x in index.json; prices share composite perp pricing converted to contract units.',
      caveatRule: 'Use strictly for research gap backfill within Binance scope; never override live exchange risk/leverage specs.',
    },
  ];

  const validRegInput = {
    sourceId: 'gov:hist-src:alphapilot',
    title: 'AlphaPilot Official Historical Market Data Catalog',
    sourceSlug: 'alphapilot',
    providerName: 'AlphaPilot (AlphaPilotHQ)',
    status: 'active',
    indexUrl: 'https://data.alphapilot.tech/index.json',
    docsUrl: 'https://www.alphapilot.tech/data',
    repositoryUrl: 'https://github.com/AlphaPilotHQ/apilot',
    indexSha256: INDEX_SHA,
    changelogRevision: '2026-12-26',
    datasetFamily: FAM,
    supportedVenues: ['binance', 'hyperliquid', 'hyperliquid-spot'],
    excludedVenues: ['bybit'],
    supportedGranularities: ['1h', '1d'],
    supportedSeriesJson: JSON.stringify(validSeries),
    partitioningSpecJson: JSON.stringify(validPartSpec),
    coverageStartUtc: '2020-01-01T00:00:00.000Z',
    coverageEndUtc: '2026-12-26T02:00:00.000Z',
    upstreamUpdatedAt: '2026-12-26T03:00:00.000Z',
    licenseSpdx: 'Apache-2.0',
    attributionTerms: 'Apache-2.0 (AlphaPilotHQ/apilot); retain attribution notices and never commit raw parquet data to git.',
    knownIssuesJson: JSON.stringify(validKnownIssues),
    createdAt: T_REG,
    knownAt: T_REG,
    sourceSystem: 'alphapilot:official-index-v1',
  };

  // Seed graph with active boundary projection + a SEALED_HOLDOUT split & FOLD_VALIDATION split to prove MAC zero-taint!
  const graph = mockGraph({
    [bKey]: bProps,
    'ValidationSplit:src:split:secret-sealed-01': {
      splitId: 'src:split:secret-sealed-01',
      title: 'Sealed Holdout Split',
      datasetFamily: FAM,
      role: 'sealed_holdout',
      frozen: true,
      rangeFrom: '2026-12-08T00:00:00.000Z',
      rangeTo: '2026-12-15T04:00:00.000Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
    'ValidationSplit:src:split:secret-fold-01': {
      splitId: 'src:split:secret-fold-01',
      title: 'Fold Validation Split',
      datasetFamily: FAM,
      role: 'validation',
      frozen: true,
      rangeFrom: '2026-09-30T00:00:00.000Z',
      rangeTo: '2026-10-31T00:00:00.000Z',
      dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
      markings: ['FOLD_VALIDATION'],
    },
  });

  // 1. CanRegisterHistoricalDataSource: operator passes with 0 marked rows read; non-operator & bad inputs fail closed!
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(validRegInput, { objects: graph.objects, principal: { role: 'operator', organizationRole: 'admin' } }),
    true,
  );
  assert.deepEqual(graph.markedRowsRead, [], 'CanRegisterHistoricalDataSource must never scan marked rows');

  for (const unauthorized of ['research-agent', 'independent-evaluator', 'market-intelligence-agent', 'trading-operations-agent', 'org:monday']) {
    assert.equal(
      await guards.CanRegisterHistoricalDataSource(validRegInput, { objects: graph.objects, principal: { role: unauthorized } }),
      false,
      `CanRegisterHistoricalDataSource must reject unauthorized principal ${unauthorized}`,
    );
  }
  // P1-4: Omitted principal & arbitrary 64-hex principal.role/actorOwner MUST return false!
  assert.equal(await guards.CanRegisterHistoricalDataSource(validRegInput, { objects: graph.objects }), false, 'Omitted principal must fail closed');
  assert.equal(await guards.CanRegisterHistoricalDataSource(validRegInput, { objects: graph.objects, principal: { role: 'a'.repeat(64) } }), false, 'Arbitrary 64-hex role must fail closed');
  assert.equal(await guards.CanRegisterHistoricalDataSource(validRegInput, { objects: graph.objects, principal: { actorOwner: 'b'.repeat(64) } }), false, 'Arbitrary 64-hex actorOwner without live access must fail closed');

  const opGuardCtx = { objects: graph.objects, principal: { role: 'operator', organizationRole: 'admin' } };
  // Reject src: mirror prefix, non-HTTPS URL, bybit in supportedVenues, raw rows in seriesJson, restricted ref digest leak, P1-5 crossMarketSubstitutionAllowed:true & closed schema
  assert.equal(await guards.CanRegisterHistoricalDataSource({ ...validRegInput, sourceId: 'src:hist:alphapilot' }, opGuardCtx), false);
  assert.equal(await guards.CanRegisterHistoricalDataSource({ ...validRegInput, indexUrl: 'http://data.alphapilot.tech/index.json' }, opGuardCtx), false);
  assert.equal(await guards.CanRegisterHistoricalDataSource({ ...validRegInput, supportedVenues: ['binance', 'bybit'], excludedVenues: [] }, opGuardCtx), false);
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      { ...validRegInput, supportedSeriesJson: JSON.stringify([{ ...validSeries[0], rows: [[1, 2, 3]] }]) },
      opGuardCtx,
    ),
    false,
    'Must reject raw market rows embedded in metadata JSON',
  );
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      { ...validRegInput, partitioningSpecJson: JSON.stringify({ ...validPartSpec, crossMarketSubstitutionAllowed: true }) },
      opGuardCtx,
    ),
    false,
    'P1-5: Must reject crossMarketSubstitutionAllowed: true',
  );
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      { ...validRegInput, partitioningSpecJson: JSON.stringify({ partitionedUrlTemplate: validPartSpec.partitionedUrlTemplate, forbidMixedProtectedBundle: true }) },
      opGuardCtx,
    ),
    false,
    'P1-5: Must reject missing crossMarketSubstitutionAllowed',
  );
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      { ...validRegInput, partitioningSpecJson: JSON.stringify({ ...validPartSpec, bars: [1, 2, 3] }) },
      opGuardCtx,
    ),
    false,
    'P1-5: Must reject inline bars/unknown keys in partitioningSpecJson',
  );
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      { ...validRegInput, knownIssuesJson: JSON.stringify([{ ...validKnownIssues[0], extraSmuggledField: 'x' }]) },
      opGuardCtx,
    ),
    false,
    'P1-5: Must reject unknown keys in knownIssuesJson',
  );
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      { ...validRegInput, createdAt: '2026-12-26T03:10:00.500Z', knownAt: T_REG },
      opGuardCtx,
    ),
    false,
    'P0-1: Must reject createdAt > knownAt with zero 1000ms slack',
  );
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      { ...validRegInput, knownAt: '2026-12-26T02:00:00.000Z' },
      opGuardCtx,
    ),
    false,
    'P0-1: Must reject backdated knownAt < upstreamUpdatedAt / coverageEndUtc',
  );
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      { ...validRegInput, attributionTerms: 'Leaks restricted split src:split:secret-sealed-01 in text' },
      opGuardCtx,
    ),
    false,
    'Must reject restricted split reference via unmarked boundary digest check',
  );

  // 2. RegisterHistoricalDataSource idempotency: first call creates revision 1, identical re-run leaves revision === 1!
  const makeEditCtx = (principalRole = 'operator') => ({
    principal: { role: principalRole, actorOwner: principalRole },
    edit: (_ref, fn) => fn(graph.objects),
  });
  await edits.RegisterHistoricalDataSource(validRegInput, makeEditCtx('operator'));
  const storedAfterCreate = await graph.objects.read({ type: 'HistoricalDataSource', id: 'gov:hist-src:alphapilot' });
  assert.equal(storedAfterCreate.revision, 1);
  await edits.RegisterHistoricalDataSource(validRegInput, makeEditCtx('operator'));
  const storedAfterIdempotentRerun = await graph.objects.read({ type: 'HistoricalDataSource', id: 'gov:hist-src:alphapilot' });
  assert.equal(storedAfterIdempotentRerun.revision, 1, 'Identical RegisterHistoricalDataSource re-run must cause 0 revision drift');

  // 3. CanRecordHistoricalBackfillReceipt: compliant 2026-07 monthly partition passes; Bybit, 2026-08 (purge violation vs 2026-09-01 24h), 2026-09, 2026-12, and overwritten conflicts ALL fail closed!
  const validReceiptInput = {
    source: { type: 'HistoricalDataSource', id: 'gov:hist-src:alphapilot' },
    receiptId: 'gov:bf-rcpt:alphapilot:binance:btc:1h:2026-07:sim1',
    seriesPath: 'kline/1h/binance',
    venue: 'binance',
    symbol: 'BTC',
    granularity: '1h',
    partitionPeriod: '2026-07',
    partitionStartUtc: '2026-07-01T00:00:00.000Z',
    partitionEndUtc: '2026-08-01T00:00:00.000Z',
    purgeGapSeconds: 86400,
    sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-07.parquet',
    partitionSha256: PART_SHA_2026_07,
    indexSha256: INDEX_SHA,
    changelogRevision: '2026-12-26',
    gapStartUtc: '2026-07-10T00:00:00.000Z',
    gapEndUtc: '2026-07-10T06:00:00.000Z',
    filledSlotCount: 5,
    conflictCount: 1,
    preservedAuthoritativeCount: 1,
    quarantinedAnomalyCount: 0,
    conflictTimestampsJson: JSON.stringify(['2026-07-10T02:00:00.000Z']),
    remainingGapsJson: JSON.stringify([]),
    stagedOutputSha256: STAGED_SHA,
    simulatedGap: true,
    recordedAt: T_RCPT,
  };

  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt(validReceiptInput, { objects: graph.objects, principal: { role: 'research-agent' } }),
    true,
  );
  assert.deepEqual(graph.markedRowsRead, [], 'CanRecordHistoricalBackfillReceipt must never scan marked rows');

  // P1-4: Omitted principal & arbitrary 64-hex role on CanRecordHistoricalBackfillReceipt -> false!
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt(validReceiptInput, { objects: graph.objects }), false);
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt(validReceiptInput, { objects: graph.objects, principal: { role: 'c'.repeat(64) } }), false);

  // P1-1: Reject forged sealed 2026-12.parquet URI on 2026-07 receipt, fake monthly 2026-07 on yearly kline/1d/binance, unindexed 1999-01, backdated 2020-01-01 recordedAt, and Dec remainingGaps/conflictTimestamps!
  const resGuardCtx = { objects: graph.objects, principal: { role: 'research-agent' } };
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-12.parquet',
    }, resGuardCtx),
    false,
    'P1-1: Must reject forged 2026-12.parquet URI on 2026-07 receipt',
  );
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      seriesPath: 'kline/1d/binance',
      granularity: '1d',
      partitionPeriod: '2026-07',
      sourceUri: 'https://data.alphapilot.tech/kline/1d/binance/2026-07.parquet',
    }, resGuardCtx),
    false,
    'P1-1: Must reject fake monthly partitionPeriod on yearly kline/1d/binance',
  );
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      partitionPeriod: '1999-01',
      partitionStartUtc: '1999-01-01T00:00:00.000Z',
      partitionEndUtc: '1999-02-01T00:00:00.000Z',
      gapStartUtc: '1999-01-05T00:00:00.000Z',
      gapEndUtc: '1999-01-05T06:00:00.000Z',
      sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/1999-01.parquet',
    }, resGuardCtx),
    false,
    'P1-1: Must reject unindexed period 1999-01',
  );
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      recordedAt: '2020-01-01T00:00:00.000Z',
    }, resGuardCtx),
    false,
    'P1-1: Must reject backdated recordedAt < partitionEndUtc / source.createdAt',
  );
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      remainingGapsJson: JSON.stringify([{ startUtc: '2026-12-08T00:00:00.000Z', endUtc: '2026-12-15T00:00:00.000Z', missingSlots: 168 }]),
    }, resGuardCtx),
    false,
    'P1-1: Must reject out-of-gap sealed December remainingGaps inside July receipt',
  );
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      conflictTimestampsJson: JSON.stringify(['2026-12-08T00:00:00.000Z']),
    }, resGuardCtx),
    false,
    'P1-1: Must reject out-of-partition sealed December conflictTimestamps inside July receipt',
  );

  // Reject unauthorized roles on RecordHistoricalBackfillReceipt
  for (const deniedRole of ['independent-evaluator', 'market-intelligence-agent', 'portfolio-risk-agent', 'trading-operations-agent']) {
    assert.equal(
      await guards.CanRecordHistoricalBackfillReceipt(validReceiptInput, { objects: graph.objects, principal: { role: deniedRole } }),
      false,
      `CanRecordHistoricalBackfillReceipt must reject ${deniedRole}`,
    );
  }
  // Reject Bybit cross-market substitution
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({ ...validReceiptInput, venue: 'bybit' }, { objects: graph.objects, principal: { role: 'research-agent' } }),
    false,
    'Must reject venue=bybit fail-closed',
  );
  // Reject 2026-08 monthly partition whose end 2026-09-01T00:00:00.000Z touches 2026-09-01 protected window (<24h purge gap!)
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      partitionPeriod: '2026-08',
      partitionStartUtc: '2026-08-01T00:00:00.000Z',
      partitionEndUtc: '2026-09-01T00:00:00.000Z',
      gapStartUtc: '2026-08-05T00:00:00.000Z',
      gapEndUtc: '2026-08-05T06:00:00.000Z',
      sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-08.parquet',
    }, { objects: graph.objects, principal: { role: 'research-agent' } }),
    false,
    'Must reject 2026-08 whole monthly partition because its end touches 2026-09-01 protected window',
  );
  // Reject 2026-09 & 2026-12 protected partitions
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      partitionPeriod: '2026-09',
      partitionStartUtc: '2026-09-01T00:00:00.000Z',
      partitionEndUtc: '2026-10-01T00:00:00.000Z',
      gapStartUtc: '2026-09-05T00:00:00.000Z',
      gapEndUtc: '2026-09-05T06:00:00.000Z',
      sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-09.parquet',
    }, { objects: graph.objects, principal: { role: 'research-agent' } }),
    false,
  );
  // Reject authoritative overwrite (`preservedAuthoritativeCount !== conflictCount`)
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      conflictCount: 2,
      preservedAuthoritativeCount: 1,
    }, { objects: graph.objects, principal: { role: 'research-agent' } }),
    false,
  );

  // 4. Snapshot QueryHistoricalDataSources at T_REG BEFORE recording receipt at T_RCPT
  const qAtRegBeforeReceipt = await queries.QueryHistoricalDataSources(
    { asOf: T_REG, venue: 'binance', symbol: 'BTCUSDT', granularity: '1h' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qAtRegBeforeReceipt.matchingCount, 1);
  assert.equal(qAtRegBeforeReceipt.sources[0].backfillReceiptCount, 0);
  const rawJsonAtRegBefore = JSON.stringify(qAtRegBeforeReceipt);

  // Record receipt at T_RCPT -> revision becomes 2; idempotent re-run passes guard & keeps revision === 2; conflicting same-id receipt (mutated count OR mutated recordedAt) fails guard (409)!
  await edits.RecordHistoricalBackfillReceipt(validReceiptInput, makeEditCtx('research-agent'));
  const afterRcpt1 = await graph.objects.read({ type: 'HistoricalDataSource', id: 'gov:hist-src:alphapilot' });
  assert.equal(afterRcpt1.revision, 2);
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt(validReceiptInput, resGuardCtx), true, 'P1-2: Exact replay must pass CanRecordHistoricalBackfillReceipt');
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt({ ...validReceiptInput, filledSlotCount: 99 }, resGuardCtx), false, 'P1-2: Mutated filledSlotCount replay must fail guard (409, never 500)');
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt({ ...validReceiptInput, recordedAt: T_FUTURE }, resGuardCtx), false, 'P1-2: Mutated recordedAt replay must fail guard (409, never 200)');
  await edits.RecordHistoricalBackfillReceipt(validReceiptInput, makeEditCtx('research-agent'));
  const afterRcptIdem = await graph.objects.read({ type: 'HistoricalDataSource', id: 'gov:hist-src:alphapilot' });
  assert.equal(afterRcptIdem.revision, 2, 'Idempotent RecordHistoricalBackfillReceipt re-run must cause 0 revision drift');
  await assert.rejects(
    edits.RecordHistoricalBackfillReceipt({ ...validReceiptInput, filledSlotCount: 99 }, makeEditCtx('research-agent')),
    /conflicting backfill receipt/i,
  );

  // 5. QueryHistoricalDataSources at T_FUTURE sees the receipt, while PIT time-travel at T_REG + restricted/future injections is BIT-FOR-BIT IDENTICAL!
  const qAtFuture = await queries.QueryHistoricalDataSources(
    { asOf: T_FUTURE, venue: 'binance', symbol: 'BTC-USDT-PERP', granularity: '1h' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qAtFuture.matchingCount, 1);
  assert.equal(qAtFuture.sources[0].backfillReceiptCount, 1);
  assert.equal(qAtFuture.sources[0].backfillReceipts[0].partitionSha256, PART_SHA_2026_07);

  // Inject a future HistoricalDataSource (createdAt > T_REG) AND extra SEALED_HOLDOUT split
  await edits.RegisterHistoricalDataSource({
    ...validRegInput,
    sourceId: 'gov:hist-src:future-vendor',
    sourceSlug: 'future-vendor',
    createdAt: T_FUTURE,
    knownAt: T_FUTURE,
  }, makeEditCtx('operator'));
  await graph.objects.create({ type: 'ValidationSplit', id: 'src:split:injected-sealed-99' }, {
    splitId: 'src:split:injected-sealed-99',
    title: 'Injected Sealed Split',
    datasetFamily: FAM,
    role: 'sealed_holdout',
    frozen: true,
    rangeFrom: '2026-12-20T00:00:00.000Z',
    rangeTo: '2026-12-25T00:00:00.000Z',
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });

  const qAtRegAfterInjectionsResearch = await queries.QueryHistoricalDataSources(
    { asOf: T_REG, venue: 'binance', symbol: 'BTCUSDT', granularity: '1h' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  const qAtRegAfterInjectionsOperator = await queries.QueryHistoricalDataSources(
    { asOf: T_REG, venue: 'binance', symbol: 'BTCUSDT', granularity: '1h' },
    { objects: graph.objects, principal: { role: 'operator' } },
  );
  assert.equal(JSON.stringify(qAtRegAfterInjectionsResearch), rawJsonAtRegBefore, 'PIT asOf raw JSON must be bit-for-bit invariant under future & SEALED_HOLDOUT injections');
  assert.equal(JSON.stringify(qAtRegAfterInjectionsOperator), rawJsonAtRegBefore, 'Operator and research-agent raw JSON must be bit-for-bit identical');
  assert.deepEqual(graph.markedRowsRead, [], 'QueryHistoricalDataSources must scan 0 marked rows');

  // 6. Querying venue='bybit' returns 0 matching sources + explicit unsupportedVenueRejections with crossMarketSubstitutionAllowed=false
  const qBybit = await queries.QueryHistoricalDataSources(
    { asOf: T_FUTURE, sourceSlug: 'alphapilot', venue: 'bybit', symbol: 'BTCUSDT', granularity: '1h' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qBybit.matchingCount, 0);
  assert.equal(qBybit.unsupportedVenueRejections.length, 1);
  assert.equal(qBybit.unsupportedVenueRejections[0].requestedVenue, 'bybit');
  assert.equal(qBybit.unsupportedVenueRejections[0].explicitlyExcluded, true);
  assert.equal(qBybit.unsupportedVenueRejections[0].crossMarketSubstitutionAllowed, false);
  assert.equal(qBybit.unsupportedVenueRejections[0].reason, 'unsupported_venue_no_cross_market_substitution');

  // 7. Strict PIT asOf rejection on null / missing / malformed
  for (const badAsOf of [undefined, null, '', '2026-12-26', 'not-a-timestamp']) {
    await assert.rejects(
      queries.QueryHistoricalDataSources({ asOf: badAsOf }, { objects: graph.objects }),
      /requires a valid ISO-8601 UTC asOf/i,
    );
  }

  // 8. Missing/expired boundary projection fails closed with matchingCount === 0
  const emptyBoundaryGraph = mockGraph({
    'HistoricalDataSource:gov:hist-src:alphapilot': storedAfterCreate.properties,
  });
  const qNoBoundary = await queries.QueryHistoricalDataSources(
    { asOf: T_FUTURE, venue: 'binance' },
    { objects: emptyBoundaryGraph.objects },
  );
  assert.equal(qNoBoundary.boundaryGate.ok, false);
  assert.equal(qNoBoundary.boundaryGate.failClosed, true);
  assert.equal(qNoBoundary.matchingCount, 0);

  // 9. P1-4 Reader RBAC on QueryHistoricalDataSources (`portfolio-risk-agent` & `strategy-deployment-agent` rejected 403!)
  for (const deniedReader of ['portfolio-risk-agent', 'strategy-deployment-agent', 'market-intelligence-agent', 'trading-operations-agent']) {
    await assert.rejects(
      queries.QueryHistoricalDataSources({ asOf: T_FUTURE, venue: 'binance' }, { objects: graph.objects, principal: { role: deniedReader } }),
      (err) => err.status === 403,
      `QueryHistoricalDataSources must reject ${deniedReader} with 403`,
    );
  }

  // 10. P1-3 Non-sample symbols (`LINKUSDT` when only `sampleSymbols` exists) & `FEUSD` / `BTCUSDT-PERP` / `BTC_USDT`
  for (const [vCheck, symCheck] of [
    ['binance', 'LINKUSDT'],
    ['binance', 'BTCUSDT-PERP'],
    ['binance', 'BTC_USDT'],
    ['hyperliquid-spot', 'FEUSD'],
  ]) {
    const qSym = await queries.QueryHistoricalDataSources(
      { asOf: T_FUTURE, sourceSlug: 'alphapilot', venue: vCheck, symbol: symCheck, granularity: '1h' },
      { objects: graph.objects, principal: { role: 'research-agent' } },
    );
    assert.equal(qSym.matchingCount, 1, `P1-3: ${symCheck} on ${vCheck} must resolve cleanly`);
  }

  // 11. P0-1 Catalog update PIT time-travel invariance (Subcase 1/2/3: same-ts conflict rejected, T_UPD refresh preserves T_REG H1 bit-for-bit, T_DEP deprecation preserves T_REG/T_UPD active)
  const INDEX_SHA_H2 = '2'.repeat(64);
  assert.equal(
    await guards.CanRegisterHistoricalDataSource({ ...validRegInput, indexSha256: INDEX_SHA_H2, knownAt: T_REG }, opGuardCtx),
    false,
    'P0-1: Conflicting catalog update at same knownAt must fail guard (409)',
  );
  assert.equal(
    await guards.CanRegisterHistoricalDataSource({ ...validRegInput, indexSha256: INDEX_SHA_H2, knownAt: '2026-12-26T03:05:00.000Z' }, opGuardCtx),
    false,
    'P0-1: Regressing knownAt < existing.knownAt must fail guard (409)',
  );
  const updInput = { ...validRegInput, indexSha256: INDEX_SHA_H2, changelogRevision: '2026-12-26-r2', knownAt: T_UPD };
  assert.equal(await guards.CanRegisterHistoricalDataSource(updInput, opGuardCtx), true);
  await edits.RegisterHistoricalDataSource(updInput, makeEditCtx('operator'));

  // At T_REG (< T_UPD), output MUST still return H1 bit-for-bit identical to baseline!
  const qAtRegAfterTUpd = await queries.QueryHistoricalDataSources(
    { asOf: T_REG, venue: 'binance', symbol: 'BTCUSDT', granularity: '1h' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(JSON.stringify(qAtRegAfterTUpd), rawJsonAtRegBefore, 'P0-1 Subcase 2: Honest T_UPD refresh must leave historical asOf=T_REG bit-for-bit identical');
  const qAtUpd = await queries.QueryHistoricalDataSources(
    { asOf: T_UPD, sourceId: 'gov:hist-src:alphapilot', venue: 'binance', symbol: 'BTCUSDT', granularity: '1h' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qAtUpd.matchingCount, 1);
  assert.equal(qAtUpd.sources[0].indexSha256, INDEX_SHA_H2);

  // P1-R2-2: After routine catalog refresh (H1 -> H2 at T_UPD, HEAD active), a historical-asOf backfill receipt stamped with verified active H1 succeeds (200),
  // while an unknown/forged indexSha256 ('9'.repeat(64)) fails closed (false / 409)!
  const histH1Receipt = {
    ...validReceiptInput,
    receiptId: 'gov:bf-rcpt:hist-asof-h1-after-refresh',
    indexSha256: validRegInput.indexSha256, // H1
    changelogRevision: validRegInput.changelogRevision,
    recordedAt: T_UPD,
  };
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt(histH1Receipt, resGuardCtx),
    true,
    'P1-R2-2: Receipt citing verified active historical snapshot H1 must pass guard after HEAD advances to H2',
  );
  await edits.RecordHistoricalBackfillReceipt(histH1Receipt, makeEditCtx('research-agent'));
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...histH1Receipt,
      receiptId: 'gov:bf-rcpt:forged-unknown-index-sha',
      indexSha256: '9'.repeat(64),
    }, resGuardCtx),
    false,
    'P1-R2-2: Unknown/forged indexSha256 not matching any active snapshot must fail closed (409)',
  );

  // Subcase 3: Deprecate at T_DEP -> asOf=T_REG & T_UPD remain active, while asOf=T_DEP returns status='deprecated' (and status='active' returns 0)!
  const depInput = { ...updInput, status: 'deprecated', knownAt: T_DEP };
  assert.equal(await guards.CanRegisterHistoricalDataSource(depInput, opGuardCtx), true);
  await edits.RegisterHistoricalDataSource(depInput, makeEditCtx('operator'));
  // Once HEAD is deprecated, ALL new receipt writes (citing H1 or H2) fail closed!
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...histH1Receipt,
      receiptId: 'gov:bf-rcpt:blocked-after-head-deprecated',
      recordedAt: T_DEP,
    }, resGuardCtx),
    false,
    'Wall-clock HEAD deprecated kill-switch must block new receipts even when citing historical H1',
  );
  const qAtRegAfterDep = await queries.QueryHistoricalDataSources(
    { asOf: T_REG, venue: 'binance', symbol: 'BTCUSDT', granularity: '1h' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(JSON.stringify(qAtRegAfterDep), rawJsonAtRegBefore, 'P0-1 Subcase 3: Future deprecation at T_DEP must keep asOf=T_REG active & bit-for-bit identical');
  const qAtDepAll = await queries.QueryHistoricalDataSources(
    { asOf: T_DEP, sourceId: 'gov:hist-src:alphapilot' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qAtDepAll.matchingCount, 1);
  assert.equal(qAtDepAll.sources[0].status, 'deprecated');
  const qAtDepActiveOnly = await queries.QueryHistoricalDataSources(
    { asOf: T_DEP, sourceId: 'gov:hist-src:alphapilot', status: 'active' },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qAtDepActiveOnly.matchingCount, 0);

  // 11b. P1-R2-2 quarantined-snapshot subcase & P2-R2-1 receipt symbol canonicalization ('BTCUSDT' <-> 'BTC')
  const quarSnapSourceId = 'gov:hist-src:quar-snap-test';
  const INDEX_SHA_QUAR = '7'.repeat(64);
  const INDEX_SHA_REACTIVATED = '8'.repeat(64);
  await edits.RegisterHistoricalDataSource({
    ...validRegInput,
    sourceId: quarSnapSourceId,
    sourceSlug: 'quar-snap-test',
    status: 'quarantined',
    indexSha256: INDEX_SHA_QUAR,
    changelogRevision: '2026-12-26-quar',
    knownAt: T_REG,
  }, makeEditCtx('operator'));
  await edits.RegisterHistoricalDataSource({
    ...validRegInput,
    sourceId: quarSnapSourceId,
    sourceSlug: 'quar-snap-test',
    status: 'active',
    indexSha256: INDEX_SHA_REACTIVATED,
    changelogRevision: '2026-12-26-reactivated',
    knownAt: T_UPD,
  }, makeEditCtx('operator'));
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: quarSnapSourceId },
      receiptId: 'gov:bf-rcpt:quar-snap-cited',
      indexSha256: INDEX_SHA_QUAR,
      changelogRevision: '2026-12-26-quar',
      recordedAt: T_UPD,
    }, resGuardCtx),
    false,
    'P1-R2-2: Receipt citing a quarantined historical snapshot digest must fail closed (409)',
  );
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: quarSnapSourceId },
      receiptId: 'gov:bf-rcpt:reactivated-snap-cited',
      indexSha256: INDEX_SHA_REACTIVATED,
      changelogRevision: '2026-12-26-reactivated',
      recordedAt: T_UPD,
    }, resGuardCtx),
    true,
    'P1-R2-2: Receipt citing the active reactivated snapshot digest must succeed',
  );

  const symCanonSourceId = 'gov:hist-src:sym-canon-test';
  await edits.RegisterHistoricalDataSource({
    ...validRegInput,
    sourceId: symCanonSourceId,
    sourceSlug: 'sym-canon-test',
  }, makeEditCtx('operator'));
  const directBtcusdtRcpt = {
    ...validReceiptInput,
    source: { type: 'HistoricalDataSource', id: symCanonSourceId },
    receiptId: 'gov:bf-rcpt:direct-btcusdt-sym',
    symbol: 'BTCUSDT',
    recordedAt: T_RCPT,
  };
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt(directBtcusdtRcpt, resGuardCtx), true);
  await edits.RecordHistoricalBackfillReceipt(directBtcusdtRcpt, makeEditCtx('research-agent'));
  assert.equal((await graph.objects.read({ type: 'HistoricalDataSource', id: symCanonSourceId })).revision, 2);
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt({ ...directBtcusdtRcpt, symbol: 'BTC' }, resGuardCtx), true);
  await edits.RecordHistoricalBackfillReceipt({ ...directBtcusdtRcpt, symbol: 'BTC' }, makeEditCtx('research-agent'));
  assert.equal((await graph.objects.read({ type: 'HistoricalDataSource', id: symCanonSourceId })).revision, 2);
  const qByBtc = await queries.QueryHistoricalDataSources(
    { asOf: T_FUTURE, sourceId: symCanonSourceId, venue: 'binance', symbol: 'BTC', granularity: '1h', includeBackfillReceipts: true },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  const qByBtcusdt = await queries.QueryHistoricalDataSources(
    { asOf: T_FUTURE, sourceId: symCanonSourceId, venue: 'binance', symbol: 'BTCUSDT', granularity: '1h', includeBackfillReceipts: true },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qByBtc.sources[0].backfillReceiptCount, 1);
  assert.equal(qByBtcusdt.sources[0].backfillReceiptCount, 1);
  assert.deepEqual(qByBtc.sources[0].backfillReceipts, qByBtcusdt.sources[0].backfillReceipts, 'P2-R2-1: Querying symbol=BTC vs BTCUSDT must return identical receipts');

  // 12. P1-2 Capacity bound (64 receipts max, 65th rejected 409 without evicting receipt #1!)
  const capSourceId = 'gov:hist-src:cap-test';
  await edits.RegisterHistoricalDataSource({ ...validRegInput, sourceId: capSourceId, sourceSlug: 'cap-test' }, makeEditCtx('operator'));
  for (let i = 1; i <= 64; i += 1) {
    const rTs = new Date(Date.parse(T_RCPT) + i * 1000).toISOString();
    const rIn = {
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: capSourceId },
      receiptId: `gov:bf-rcpt:cap-${String(i).padStart(3, '0')}`,
      recordedAt: rTs,
    };
    assert.equal(await guards.CanRecordHistoricalBackfillReceipt(rIn, resGuardCtx), true);
    await edits.RecordHistoricalBackfillReceipt(rIn, makeEditCtx('research-agent'));
  }
  const rcpt1Ts = new Date(Date.parse(T_RCPT) + 1000).toISOString();
  const rcpt65 = {
    ...validReceiptInput,
    source: { type: 'HistoricalDataSource', id: capSourceId },
    receiptId: 'gov:bf-rcpt:cap-065',
    recordedAt: new Date(Date.parse(T_RCPT) + 65_000).toISOString(),
  };
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt(rcpt65, resGuardCtx), false, 'P1-2: 65th distinct receipt must fail closed (409) without evicting receipt #1');
  const qCapEarly = await queries.QueryHistoricalDataSources(
    { asOf: rcpt1Ts, sourceId: capSourceId },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qCapEarly.sources[0].backfillReceiptCount, 1, 'P1-2: Receipt #1 must remain intact at early PIT asOf');

  // 13. Round-3 Fix #3 Unit Regressions: Non-downgradeable 24h (86,400s) purge floor in CanRegisterHistoricalDataSource & CanRecordHistoricalBackfillReceipt
  for (const badMinPurge of [0, 3600, 28800, 86399, -1, null, '86400']) {
    assert.equal(
      await guards.CanRegisterHistoricalDataSource(
        {
          ...validRegInput,
          sourceId: 'gov:hist-src:bad-min-purge',
          sourceSlug: 'bad-min-purge',
          partitioningSpecJson: JSON.stringify({ ...validPartSpec, minPurgeGapSeconds: badMinPurge }),
        },
        opGuardCtx,
      ),
      false,
      `Round-3 Fix #3: CanRegisterHistoricalDataSource must reject minPurgeGapSeconds=${badMinPurge}`,
    );
  }
  const { minPurgeGapSeconds: _drop1, minimumProtectedPurgeGapSeconds: _drop2, ...partSpecWithoutPurge } = validPartSpec;
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(
      {
        ...validRegInput,
        sourceId: 'gov:hist-src:missing-min-purge',
        sourceSlug: 'missing-min-purge',
        partitioningSpecJson: JSON.stringify(partSpecWithoutPurge),
      },
      opGuardCtx,
    ),
    false,
    'Round-3 Fix #3: CanRegisterHistoricalDataSource must reject omitted minPurgeGapSeconds',
  );

  // CanRecordHistoricalBackfillReceipt rejects downgraded caller purgeGapSeconds (< 86400) AND short-window boundary projections (purgeGapSeconds=0 or 3600 within <24h of 2026-07 end!)
  for (const badRcptPurge of [0, 3600, 28800, 86399, -1, null]) {
    assert.equal(
      await guards.CanRecordHistoricalBackfillReceipt(
        {
          ...validReceiptInput,
          source: { type: 'HistoricalDataSource', id: symCanonSourceId },
          receiptId: `gov:bf-rcpt:bad-purge-${String(badRcptPurge)}`,
          purgeGapSeconds: badRcptPurge,
        },
        resGuardCtx,
      ),
      false,
      `Round-3 Fix #3: CanRecordHistoricalBackfillReceipt must reject purgeGapSeconds=${badRcptPurge}`,
    );
  }

  for (const shortWinPurge of [0, 3600]) {
    const shortFam = `monday.alphapilot_short_win_${shortWinPurge}.v1`;
    const [sbKey, sbProps] = makeBoundaryEntry(shortFam, [
      {
        windowId: `src:split:aug1-noon-short-${shortWinPurge}`,
        role: 'validation',
        rangeFrom: '2026-08-01T12:00:00.000Z', // Only 12h (< 24h floor!) after 2026-07 partitionEndUtc (2026-08-01T00:00:00.000Z)
        rangeTo: '2026-08-15T00:00:00.000Z',
        purgeGapSeconds: shortWinPurge,
      },
    ]);
    const shortGraph = mockGraph({ [sbKey]: sbProps });
    const shortEditCtx = { principal: { role: 'operator', actorOwner: 'operator' }, edit: (_ref, fn) => fn(shortGraph.objects) };
    await edits.RegisterHistoricalDataSource({
      ...validRegInput,
      sourceId: 'gov:hist-src:short-win-src',
      datasetFamily: shortFam,
    }, shortEditCtx);
    const { purgeGapSeconds: _omittedPurge, ...rcptWithoutExplicitPurge } = validReceiptInput;
    for (const candidateRcpt of [
      { ...validReceiptInput, source: { type: 'HistoricalDataSource', id: 'gov:hist-src:short-win-src' }, purgeGapSeconds: 86400 },
      { ...rcptWithoutExplicitPurge, source: { type: 'HistoricalDataSource', id: 'gov:hist-src:short-win-src' } },
    ]) {
      assert.equal(
        await guards.CanRecordHistoricalBackfillReceipt(
          candidateRcpt,
          { objects: shortGraph.objects, principal: { role: 'research-agent' } },
        ),
        false,
        `Round-3 Fix #3: Short boundary window purgeGapSeconds=${shortWinPurge} at +12h must still enforce 24h floor and reject 2026-07`,
      );
    }
  }

  // 14. Round-3 Fix #1 Unit Regressions: Fail-closed boundary pagination in consumeHistoricalSeriesWithBackfill (0 HTTP / 0 Python calls!)
  const { consumeHistoricalSeriesWithBackfill } = await import('../../research-pipeline/v3-rsi/alphapilot-catalog.mjs');
  const validBoundaryItem = { id: 'gov:boundary:ap-page-1', properties: bProps };
  const makeMockPaginationClient = (splitPageFn) => {
    let splitQueryCalls = 0;
    return {
      getSplitQueryCalls: () => splitQueryCalls,
      async call(fnName) {
        assert.equal(fnName, 'QueryHistoricalDataSources');
        return {
          boundaryGate: { ok: true },
          matchingCount: 1,
          sources: [{
            sourceId: 'gov:hist-src:alphapilot',
            sourceSlug: 'alphapilot',
            status: 'active',
            datasetFamily: FAM,
            supportedVenues: ['binance'],
            excludedVenues: ['bybit'],
          }],
        };
      },
      async query(q) {
        if (q.type === 'HistoricalDataSource') {
          return {
            items: [{
              properties: {
                sourceId: 'gov:hist-src:alphapilot',
                status: 'active',
                supportedVenues: ['binance'],
                excludedVenues: ['bybit'],
              },
            }],
          };
        }
        splitQueryCalls += 1;
        return splitPageFn(splitQueryCalls, q.cursor);
      },
    };
  };

  // 14a. Truncated page cap (`maxBoundaryPages: 2` reached while `cursor` is still present)
  const capClient = makeMockPaginationClient((callIdx) => ({
    items: [validBoundaryItem],
    cursor: `cursor_page_${callIdx + 1}`,
  }));
  const capRes = await consumeHistoricalSeriesWithBackfill({
    researchClient: capClient,
    venue: 'binance',
    symbol: 'BTCUSDT',
    granularity: '1h',
    rangeStartUtc: '2026-07-10T00:00:00.000Z',
    rangeEndUtc: '2026-07-10T02:00:00.000Z',
    asOf: T_REG,
    stagingDir: '/tmp/monday-v3-never-created-page-cap',
    maxBoundaryPages: 2,
    offlineOnly: true,
  });
  assert.equal(capRes.ok, false);
  assert.equal(capRes.errorCode, 'incomplete_boundary_projection_pagination');
  assert.equal(capRes.httpRequestsSent, 0);
  assert.equal(capRes.rawFileWritten, false);
  assert.equal(capClient.getSplitQueryCalls(), 2);

  // 14b. Cyclic/duplicate cursor (`c1` -> `c1`)
  const cycleClient = makeMockPaginationClient(() => ({
    items: [validBoundaryItem],
    cursor: 'dup_cursor_c1',
  }));
  const cycleRes = await consumeHistoricalSeriesWithBackfill({
    researchClient: cycleClient,
    venue: 'binance',
    symbol: 'BTCUSDT',
    granularity: '1h',
    rangeStartUtc: '2026-07-10T00:00:00.000Z',
    rangeEndUtc: '2026-07-10T02:00:00.000Z',
    asOf: T_REG,
    stagingDir: '/tmp/monday-v3-never-created-cycle',
    offlineOnly: true,
  });
  assert.equal(cycleRes.ok, false);
  assert.equal(cycleRes.errorCode, 'incomplete_boundary_projection_pagination');
  assert.equal(cycleRes.httpRequestsSent, 0);
  assert.equal(cycleRes.rawFileWritten, false);
  assert.equal(cycleClient.getSplitQueryCalls(), 2, 'Cyclic cursor must halt immediately on repeat');

  // 14c. Malformed page responses (null, non-array items, non-string/empty cursor) & invalid maxBoundaryPages
  for (const malformedPage of [
    null,
    'not-an-object',
    { items: 'not-an-array' },
    { items: null },
    { items: [validBoundaryItem], cursor: 12345 },
    { items: [validBoundaryItem], cursor: '   ' },
  ]) {
    const malClient = makeMockPaginationClient(() => malformedPage);
    const malRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: malClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      rangeStartUtc: '2026-07-10T00:00:00.000Z',
      rangeEndUtc: '2026-07-10T02:00:00.000Z',
      asOf: T_REG,
      stagingDir: '/tmp/monday-v3-never-created-malformed',
      offlineOnly: true,
    });
    assert.equal(malRes.ok, false);
    assert.equal(malRes.errorCode, 'incomplete_boundary_projection_pagination');
    assert.equal(malRes.httpRequestsSent, 0);
    assert.equal(malRes.rawFileWritten, false);
  }
  const invalidMaxPagesRes = await consumeHistoricalSeriesWithBackfill({
    researchClient: capClient,
    venue: 'binance',
    symbol: 'BTCUSDT',
    granularity: '1h',
    rangeStartUtc: '2026-07-10T00:00:00.000Z',
    rangeEndUtc: '2026-07-10T02:00:00.000Z',
    asOf: T_REG,
    stagingDir: '/tmp/monday-v3-never-created-bad-maxpages',
    maxBoundaryPages: 0,
    offlineOnly: true,
  });
  assert.equal(invalidMaxPagesRes.ok, false);
  assert.equal(invalidMaxPagesRes.errorCode, 'incomplete_boundary_projection_pagination');
  assert.equal(invalidMaxPagesRes.httpRequestsSent, 0);

  // 14d. Caller purgeGapSeconds / purgeMarginSeconds < 86400 rejected pre-flight with 0 HTTP requests
  for (const badCallerOpt of [
    { purgeGapSeconds: 0 },
    { purgeGapSeconds: 3600 },
    { purgeMarginSeconds: 0 },
    { purgeMarginSeconds: 3600 },
  ]) {
    const floorRes = await consumeHistoricalSeriesWithBackfill({
      researchClient: capClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      rangeStartUtc: '2026-07-10T00:00:00.000Z',
      rangeEndUtc: '2026-07-10T02:00:00.000Z',
      asOf: T_REG,
      stagingDir: '/tmp/monday-v3-never-created-bad-purge',
      ...badCallerOpt,
      offlineOnly: true,
    });
    assert.equal(floorRes.ok, false);
    assert.equal(floorRes.errorCode, 'purge_margin_below_minimum_floor');
    assert.equal(floorRes.httpRequestsSent, 0);
    assert.equal(floorRes.rawFileWritten, false);
  }

  // 15. PR #157 Codex Review Threads 1..5 Unit Regressions
  // 15a. Thread 1 (`5061562842`): Engine-managed history with ZERO `catalogHistoryJson` and >32 catalog updates + 36th quarantine!
  assert.equal(
    model.object('HistoricalDataSource').properties.catalogHistoryJson,
    undefined,
    'Thread 1: catalogHistoryJson must be completely removed from HistoricalDataSource schema (delegated to Foundry engine history)',
  );
  const manyUpdatesSourceId = 'gov:hist-src:many-updates-36';
  const baseMs36 = Date.parse('2026-12-26T04:00:00.000Z');
  const stepTimestamps36 = [];
  for (let i = 1; i <= 35; i += 1) {
    const tsIso = new Date(baseMs36 + i * 1000).toISOString();
    stepTimestamps36.push(tsIso);
    const stepHash = i.toString(16).padStart(2, '0').repeat(32);
    const stepIn = {
      ...validRegInput,
      sourceId: manyUpdatesSourceId,
      sourceSlug: 'many-updates-36',
      indexSha256: stepHash,
      changelogRevision: `rev-${i}`,
      createdAt: new Date(baseMs36 + 1000).toISOString(),
      knownAt: tsIso,
      status: 'active',
    };
    assert.equal(
      await guards.CanRegisterHistoricalDataSource(stepIn, opGuardCtx),
      true,
      `Thread 1: Catalog update #${i} (>32 lifetime test) must succeed without finite snapshot cap`,
    );
    await edits.RegisterHistoricalDataSource(stepIn, makeEditCtx('operator'));
  }
  const ts36Quar = new Date(baseMs36 + 36 * 1000).toISOString();
  const hash36Quar = (36).toString(16).padStart(2, '0').repeat(32);
  const quar36In = {
    ...validRegInput,
    sourceId: manyUpdatesSourceId,
    sourceSlug: 'many-updates-36',
    indexSha256: hash36Quar,
    changelogRevision: 'rev-36-quarantined',
    createdAt: new Date(baseMs36 + 1000).toISOString(),
    knownAt: ts36Quar,
    status: 'quarantined',
  };
  assert.equal(
    await guards.CanRegisterHistoricalDataSource(quar36In, opGuardCtx),
    true,
    'Thread 1: Update #36 quarantining active source after 35 updates must succeed',
  );
  await edits.RegisterHistoricalDataSource(quar36In, makeEditCtx('operator'));
  const headAfter36 = await graph.objects.read({ type: 'HistoricalDataSource', id: manyUpdatesSourceId });
  assert.equal(headAfter36.properties.catalogHistoryJson, undefined);
  assert.equal(headAfter36.properties.status, 'quarantined');
  assert.equal(headAfter36.revision, 36);

  // Verify PIT asOf queries at update #1, #18, #35 (all active with exact historical hash!) and #36 (quarantined)
  for (const [checkIdx, expectedStatus] of [[1, 'active'], [18, 'active'], [35, 'active'], [36, 'quarantined']]) {
    const checkTs = new Date(baseMs36 + checkIdx * 1000).toISOString();
    const expectedHash = checkIdx.toString(16).padStart(2, '0').repeat(32);
    const pitCheck = await queries.QueryHistoricalDataSources(
      { asOf: checkTs, sourceId: manyUpdatesSourceId },
      { objects: graph.objects, principal: { role: 'research-agent' } },
    );
    assert.equal(pitCheck.matchingCount, 1, `Thread 1: PIT query at update #${checkIdx} must return 1 source`);
    assert.equal(pitCheck.sources[0].indexSha256, expectedHash);
    assert.equal(pitCheck.sources[0].status, expectedStatus);
    assert.equal(pitCheck.sources[0].changelogRevision, checkIdx === 36 ? 'rev-36-quarantined' : `rev-${checkIdx}`);
  }

  // Reactivate at update #37 -> verify historical active snapshot #1 and #35 pass CanRecordHistoricalBackfillReceipt, while #36 (quarantined) rejects!
  const ts37Active = new Date(baseMs36 + 37 * 1000).toISOString();
  const hash37Active = (37).toString(16).padStart(2, '0').repeat(32);
  await edits.RegisterHistoricalDataSource({
    ...quar36In,
    indexSha256: hash37Active,
    changelogRevision: 'rev-37-reactivated',
    knownAt: ts37Active,
    status: 'active',
  }, makeEditCtx('operator'));
  const hash1Active = (1).toString(16).padStart(2, '0').repeat(32);
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: manyUpdatesSourceId },
      receiptId: 'gov:bf-rcpt:update-1-still-verifiable-at-37',
      indexSha256: hash1Active,
      changelogRevision: 'rev-1',
      recordedAt: ts37Active,
    }, resGuardCtx),
    true,
    'Thread 1 + P1-R2-2: Historical active snapshot #1 must remain verifiable via engine history after 37 updates',
  );
  assert.equal(
    await guards.CanRecordHistoricalBackfillReceipt({
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: manyUpdatesSourceId },
      receiptId: 'gov:bf-rcpt:update-36-quarantined-rejected',
      indexSha256: hash36Quar,
      changelogRevision: 'rev-36-quarantined',
      recordedAt: ts37Active,
    }, resGuardCtx),
    false,
    'Thread 1 + P1-R2-2: Quarantined historical snapshot #36 must reject 409 via engine history',
  );

  // 15b. Thread 2 (`5061562846`): Cross-month & cross-year clipped remainingGaps pass CanRecordHistoricalBackfillReceipt & RecordHistoricalBackfillReceipt
  const crossGapSourceId = 'gov:hist-src:cross-gap-test';
  const crossGapSeries = [
    ...JSON.parse(validRegInput.supportedSeriesJson),
    {
      seriesPath: 'kline/1d/binance-yearly',
      seriesKind: 'kline',
      venue: 'binance',
      marketKind: 'PERP',
      quote: 'USDT',
      granularity: '1d',
      partitionUnit: 'year',
      periods: ['2024', '2025'],
      urlTemplate: 'https://data.alphapilot.tech/kline/1d/binance-yearly/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume'],
      physicalUnits: {
        datetime: 'utc_ts', coin: 'sym', open: 'usdt', high: 'usdt', low: 'usdt', close: 'usdt', volume: 'qty',
      },
      symbols: ['BTC', 'ETH'],
      coverageStartUtc: '2024-01-01T00:00:00.000Z',
      coverageEndUtc: '2025-12-31T00:00:00.000Z',
    },
  ];
  await edits.RegisterHistoricalDataSource({
    ...validRegInput,
    sourceId: crossGapSourceId,
    sourceSlug: 'cross-gap-test',
    supportedGranularities: ['1h', '1d'],
    supportedSeriesJson: JSON.stringify(crossGapSeries),
  }, makeEditCtx('operator'));
  for (const clippedRcpt of [
    {
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: crossGapSourceId },
      receiptId: 'gov:bf-rcpt:cross-month-2026-06',
      partitionPeriod: '2026-06',
      partitionStartUtc: '2026-06-01T00:00:00.000Z',
      partitionEndUtc: '2026-07-01T00:00:00.000Z',
      sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-06.parquet',
      gapStartUtc: '2026-06-30T23:00:00.000Z',
      gapEndUtc: '2026-07-01T00:00:00.000Z',
      filledSlotCount: 0,
      conflictCount: 0,
      preservedAuthoritativeCount: 0,
      conflictTimestampsJson: '[]',
      remainingGapsJson: JSON.stringify([{
        startUtc: '2026-06-30T23:00:00.000Z',
        endUtc: '2026-07-01T00:00:00.000Z',
        missingSlots: 1,
      }]),
    },
    {
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: crossGapSourceId },
      receiptId: 'gov:bf-rcpt:cross-month-2026-07',
      partitionPeriod: '2026-07',
      partitionStartUtc: '2026-07-01T00:00:00.000Z',
      partitionEndUtc: '2026-08-01T00:00:00.000Z',
      sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-07.parquet',
      gapStartUtc: '2026-07-01T00:00:00.000Z',
      gapEndUtc: '2026-07-01T01:00:00.000Z',
      filledSlotCount: 0,
      conflictCount: 0,
      preservedAuthoritativeCount: 0,
      conflictTimestampsJson: '[]',
      remainingGapsJson: JSON.stringify([{
        startUtc: '2026-07-01T00:00:00.000Z',
        endUtc: '2026-07-01T01:00:00.000Z',
        missingSlots: 1,
      }]),
    },
    {
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: crossGapSourceId },
      receiptId: 'gov:bf-rcpt:cross-year-2024',
      seriesPath: 'kline/1d/binance-yearly',
      granularity: '1d',
      partitionPeriod: '2024',
      partitionStartUtc: '2024-01-01T00:00:00.000Z',
      partitionEndUtc: '2025-01-01T00:00:00.000Z',
      sourceUri: 'https://data.alphapilot.tech/kline/1d/binance-yearly/2024.parquet',
      gapStartUtc: '2024-12-30T00:00:00.000Z',
      gapEndUtc: '2025-01-01T00:00:00.000Z',
      filledSlotCount: 0,
      conflictCount: 0,
      preservedAuthoritativeCount: 0,
      conflictTimestampsJson: '[]',
      remainingGapsJson: JSON.stringify([{
        startUtc: '2024-12-30T00:00:00.000Z',
        endUtc: '2025-01-01T00:00:00.000Z',
        missingSlots: 2,
      }]),
    },
    {
      ...validReceiptInput,
      source: { type: 'HistoricalDataSource', id: crossGapSourceId },
      receiptId: 'gov:bf-rcpt:cross-year-2025',
      seriesPath: 'kline/1d/binance-yearly',
      granularity: '1d',
      partitionPeriod: '2025',
      partitionStartUtc: '2025-01-01T00:00:00.000Z',
      partitionEndUtc: '2026-01-01T00:00:00.000Z',
      sourceUri: 'https://data.alphapilot.tech/kline/1d/binance-yearly/2025.parquet',
      gapStartUtc: '2025-01-01T00:00:00.000Z',
      gapEndUtc: '2025-01-02T00:00:00.000Z',
      filledSlotCount: 0,
      conflictCount: 0,
      preservedAuthoritativeCount: 0,
      conflictTimestampsJson: '[]',
      remainingGapsJson: JSON.stringify([{
        startUtc: '2025-01-01T00:00:00.000Z',
        endUtc: '2025-01-02T00:00:00.000Z',
        missingSlots: 1,
      }]),
    },
  ]) {
    assert.equal(await guards.CanRecordHistoricalBackfillReceipt(clippedRcpt, resGuardCtx), true, `Thread 2: ${clippedRcpt.receiptId} must pass guard`);
    await edits.RecordHistoricalBackfillReceipt(clippedRcpt, makeEditCtx('research-agent'));
  }

  // 15c. Thread 4 (`5061562855`) + Thread 5 (`5061562857`): Explicit quote mismatch rejection (0 HTTP / 409) & seriesKind receipt scoping!
  const quoteAndKindSourceId = 'gov:hist-src:quote-and-kind-test';
  const quoteAndKindSeries = [
    {
      ...JSON.parse(validRegInput.supportedSeriesJson)[0],
      seriesPath: 'kline/1h/binance',
      seriesKind: 'kline',
      venue: 'binance',
      quote: 'USDT',
      symbols: ['BTC', 'ETH', '1000PEPE', 'USDC', 'FDUSD'],
    },
    {
      seriesPath: 'funding/1h/binance',
      seriesKind: 'funding',
      venue: 'binance',
      marketKind: 'PERP',
      quote: 'USDT',
      granularity: '1h',
      settlementIntervalHours: 8,
      partitionUnit: 'month',
      periods: ['2026-06', '2026-07'],
      urlTemplate: 'https://data.alphapilot.tech/funding/1h/binance/{period}.parquet',
      columns: ['datetime', 'coin', 'funding_rate', 'interval_hours'],
      physicalUnits: { datetime: 'utc_ts', coin: 'sym', funding_rate: 'ratio', interval_hours: 'hours' },
      symbols: ['BTC', 'ETH'],
      coverageStartUtc: '2020-01-01T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
    },
    {
      seriesPath: 'kline/1h/hyperliquid',
      seriesKind: 'kline',
      venue: 'hyperliquid',
      marketKind: 'PERP',
      quote: 'USDC',
      granularity: '1h',
      partitionUnit: 'month',
      periods: ['2026-06', '2026-07'],
      urlTemplate: 'https://data.alphapilot.tech/kline/1h/hyperliquid/{period}.parquet',
      columns: ['datetime', 'coin', 'open', 'high', 'low', 'close', 'volume'],
      physicalUnits: { datetime: 'utc_ts', coin: 'sym', open: 'usdc', high: 'usdc', low: 'usdc', close: 'usdc', volume: 'qty' },
      symbols: ['BTC', 'ETH', 'FEUSD', 'USDC', 'USDE'],
      coverageStartUtc: '2023-05-12T00:00:00.000Z',
      coverageEndUtc: '2026-12-26T02:00:00.000Z',
    },
  ];
  await edits.RegisterHistoricalDataSource({
    ...validRegInput,
    sourceId: quoteAndKindSourceId,
    sourceSlug: 'alphapilot',
    supportedVenues: ['binance', 'hyperliquid'],
    supportedSeriesJson: JSON.stringify(quoteAndKindSeries),
  }, makeEditCtx('operator'));

  // Build an in-process MondayV3 client adapter backed by `queries`, `guards`, and `edits` on a fresh isolated graph
  const makeInProcessResearchClient = (backingGraph, targetSourceId) => ({
    async call(fnName, fnInput) {
      assert.equal(fnName, 'QueryHistoricalDataSources');
      return queries.QueryHistoricalDataSources(
        { ...fnInput, sourceId: targetSourceId },
        { objects: backingGraph.objects, principal: { role: 'research-agent' } },
      );
    },
    async query(q) {
      return backingGraph.objects.query(q);
    },
    async apply(actName, actInput) {
      assert.equal(actName, 'RecordHistoricalBackfillReceipt');
      const ok = await guards.CanRecordHistoricalBackfillReceipt(
        actInput,
        { objects: backingGraph.objects, principal: { role: 'research-agent' } },
      );
      if (!ok) {
        throw Object.assign(new Error(`Guard rejected ${actName}`), { status: 409 });
      }
      await edits.RecordHistoricalBackfillReceipt(actInput, {
        principal: { role: 'research-agent', actorOwner: 'research-agent' },
        edit: (_ref, fn) => fn(backingGraph.objects),
      });
    },
  });
  const quoteClient = makeInProcessResearchClient(graph, quoteAndKindSourceId);

  // Thread 4: Mismatched explicit quotes against Binance (`USDT`) -> rejected across Query, Guard, Edit, & Consumer (0 HTTP!)
  for (const badBinanceSym of ['BTC/USDC', 'BTC-USDC-PERP', 'BTC_USDC', 'BTC:USDC', 'BTCUSDC', 'BTC-USD-PERP', 'BTCUSD']) {
    const qMismatch = await queries.QueryHistoricalDataSources(
      { asOf: T_REG, sourceId: quoteAndKindSourceId, venue: 'binance', symbol: badBinanceSym, granularity: '1h' },
      { objects: graph.objects, principal: { role: 'research-agent' } },
    );
    assert.equal(qMismatch.matchingCount, 0, `Thread 4: QueryHistoricalDataSources must reject ${badBinanceSym} on Binance USDT series`);

    assert.equal(
      await guards.CanRecordHistoricalBackfillReceipt({
        ...validReceiptInput,
        source: { type: 'HistoricalDataSource', id: quoteAndKindSourceId },
        receiptId: `gov:bf-rcpt:bad-bin-quote-${badBinanceSym.replace(/[^A-Za-z0-9]/g, '-')}`,
        symbol: badBinanceSym,
      }, resGuardCtx),
      false,
      `Thread 4: CanRecordHistoricalBackfillReceipt must reject ${badBinanceSym} on Binance USDT series`,
    );

    const consMismatch = await consumeHistoricalSeriesWithBackfill({
      researchClient: quoteClient,
      venue: 'binance',
      symbol: badBinanceSym,
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-07-10T00:00:00.000Z',
      rangeEndUtc: '2026-07-10T02:00:00.000Z',
      asOf: T_REG,
      stagingDir: '/tmp/monday-v3-never-created-quote-mismatch',
      offlineOnly: true,
    });
    assert.equal(consMismatch.ok, false);
    assert.equal(consMismatch.errorCode, 'symbol_quote_mismatch', `Thread 4: Consumer must reject ${badBinanceSym} with symbol_quote_mismatch`);
    assert.equal(consMismatch.httpRequestsSent, 0);
  }

  // Thread 4: Mismatched explicit quotes against Hyperliquid (`USDC`) -> rejected across Query, Guard, Edit, & Consumer (0 HTTP!)
  for (const badHlSym of ['BTC/USDT', 'BTCUSDT', 'BTC-USDT-PERP', 'FEUSD/USDT']) {
    const qHlMis = await queries.QueryHistoricalDataSources(
      { asOf: T_REG, sourceId: quoteAndKindSourceId, venue: 'hyperliquid', symbol: badHlSym, granularity: '1h' },
      { objects: graph.objects, principal: { role: 'research-agent' } },
    );
    assert.equal(qHlMis.matchingCount, 0, `Thread 4: QueryHistoricalDataSources must reject ${badHlSym} on Hyperliquid USDC series`);

    assert.equal(
      await guards.CanRecordHistoricalBackfillReceipt({
        ...validReceiptInput,
        source: { type: 'HistoricalDataSource', id: quoteAndKindSourceId },
        receiptId: `gov:bf-rcpt:bad-hl-quote-${badHlSym.replace(/[^A-Za-z0-9]/g, '-')}`,
        seriesPath: 'kline/1h/hyperliquid',
        venue: 'hyperliquid',
        sourceUri: 'https://data.alphapilot.tech/kline/1h/hyperliquid/2026-07.parquet',
        symbol: badHlSym,
      }, resGuardCtx),
      false,
      `Thread 4: CanRecordHistoricalBackfillReceipt must reject ${badHlSym} on Hyperliquid USDC series`,
    );

    const consHlMis = await consumeHistoricalSeriesWithBackfill({
      researchClient: quoteClient,
      venue: 'hyperliquid',
      symbol: badHlSym,
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-07-10T00:00:00.000Z',
      rangeEndUtc: '2026-07-10T02:00:00.000Z',
      asOf: T_REG,
      stagingDir: '/tmp/monday-v3-never-created-hl-quote-mismatch',
      offlineOnly: true,
    });
    assert.equal(consHlMis.ok, false);
    assert.equal(consHlMis.errorCode, 'symbol_quote_mismatch', `Thread 4: Consumer must reject ${badHlSym} on Hyperliquid with symbol_quote_mismatch`);
    assert.equal(consHlMis.httpRequestsSent, 0);
  }

  // Thread 4 positive controls: valid quotes & verbatim USD-suffixed coins (`FEUSD`, `BTC/USDC`, `BTCUSDC` on HL; `BTC`, `BTCUSDT`, `BTC/USDT`, `BTC-USDT-PERP` on Binance)
  for (const goodBinSym of ['BTC', 'BTCUSDT', 'BTC/USDT', 'BTC-USDT-PERP']) {
    const qOk = await queries.QueryHistoricalDataSources(
      { asOf: T_REG, sourceId: quoteAndKindSourceId, venue: 'binance', symbol: goodBinSym, granularity: '1h', seriesKind: 'kline' },
      { objects: graph.objects, principal: { role: 'research-agent' } },
    );
    assert.equal(qOk.matchingCount, 1, `Thread 4: ${goodBinSym} must match Binance USDT series`);
  }
  for (const goodHlSym of ['BTC', 'BTCUSDC', 'BTC/USDC', 'BTC-USDC-PERP', 'FEUSD', 'FEUSD/USDC']) {
    const qHlOk = await queries.QueryHistoricalDataSources(
      { asOf: T_REG, sourceId: quoteAndKindSourceId, venue: 'hyperliquid', symbol: goodHlSym, granularity: '1h', seriesKind: 'kline' },
      { objects: graph.objects, principal: { role: 'research-agent' } },
    );
    assert.equal(qHlOk.matchingCount, 1, `Thread 4: ${goodHlSym} must match Hyperliquid USDC series`);
  }

  // Thread 5: Record BOTH `kline/1h/binance` and `funding/1h/binance` receipts for `binance`/`BTC`/`1h`, verify seriesKind scoping!
  const klineKindRcpt = {
    ...validReceiptInput,
    source: { type: 'HistoricalDataSource', id: quoteAndKindSourceId },
    receiptId: 'gov:bf-rcpt:thread5-kline-btc',
    seriesPath: 'kline/1h/binance',
    venue: 'binance',
    symbol: 'BTC/USDT',
    granularity: '1h',
    sourceUri: 'https://data.alphapilot.tech/kline/1h/binance/2026-07.parquet',
    recordedAt: T_RCPT,
  };
  const fundingKindRcpt = {
    ...validReceiptInput,
    source: { type: 'HistoricalDataSource', id: quoteAndKindSourceId },
    receiptId: 'gov:bf-rcpt:thread5-funding-btc',
    seriesPath: 'funding/1h/binance',
    venue: 'binance',
    symbol: 'BTC-USDT-PERP',
    granularity: '1h',
    sourceUri: 'https://data.alphapilot.tech/funding/1h/binance/2026-07.parquet',
    recordedAt: T_RCPT,
  };
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt(klineKindRcpt, resGuardCtx), true);
  await edits.RecordHistoricalBackfillReceipt(klineKindRcpt, makeEditCtx('research-agent'));
  assert.equal(await guards.CanRecordHistoricalBackfillReceipt(fundingKindRcpt, resGuardCtx), true);
  await edits.RecordHistoricalBackfillReceipt(fundingKindRcpt, makeEditCtx('research-agent'));

  const qFundingOnly = await queries.QueryHistoricalDataSources(
    { asOf: T_FUTURE, sourceId: quoteAndKindSourceId, venue: 'binance', symbol: 'BTC', granularity: '1h', seriesKind: 'funding', includeBackfillReceipts: true },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qFundingOnly.sources[0].matchingSeriesCount, 1);
  assert.equal(qFundingOnly.sources[0].backfillReceiptCount, 1, 'Thread 5: seriesKind=funding must count ONLY funding receipts');
  assert.deepEqual(qFundingOnly.sources[0].backfillReceipts.map((r) => r.seriesPath), ['funding/1h/binance']);

  const qKlineOnly = await queries.QueryHistoricalDataSources(
    { asOf: T_FUTURE, sourceId: quoteAndKindSourceId, venue: 'binance', symbol: 'BTC', granularity: '1h', seriesKind: 'kline', includeBackfillReceipts: true },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qKlineOnly.sources[0].matchingSeriesCount, 1);
  assert.equal(qKlineOnly.sources[0].backfillReceiptCount, 1, 'Thread 5: seriesKind=kline must count ONLY kline receipts');
  assert.deepEqual(qKlineOnly.sources[0].backfillReceipts.map((r) => r.seriesPath), ['kline/1h/binance']);

  const qBothKinds = await queries.QueryHistoricalDataSources(
    { asOf: T_FUTURE, sourceId: quoteAndKindSourceId, venue: 'binance', symbol: 'BTC', granularity: '1h', includeBackfillReceipts: true },
    { objects: graph.objects, principal: { role: 'research-agent' } },
  );
  assert.equal(qBothKinds.sources[0].matchingSeriesCount, 2);
  assert.equal(qBothKinds.sources[0].backfillReceiptCount, 2, 'Thread 5: Omitting seriesKind must return both kline and funding receipts');

  // 15d. Thread 3 (`5061562852`): Preserve receipt timestamps across retries (lost-response retry, partial-success 2-partition retry, & 409 conflict rejection!)
  const { mkdtempSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { execFileSync } = await import('node:child_process');
  const retryTmpDir = mkdtempSync(join(tmpdir(), 'monday-v3-thread3-unit-'));
  try {
    const juneParquet = join(retryTmpDir, '2026-06.parquet');
    const julyParquet = join(retryTmpDir, '2026-07.parquet');
    const julyTamperedParquet = join(retryTmpDir, '2026-07-tampered.parquet');
    const pyBin = process.env.ALPHAPILOT_PYTHON_BIN || process.env.PYTHON_BIN || 'python3';
    execFileSync(pyBin, ['-B', '-c', `
import datetime as dt, sys, pyarrow as pa, pyarrow.parquet as pq
schema = pa.schema([
  ("datetime", pa.timestamp("us")), ("coin", pa.large_string()),
  ("open", pa.float64()), ("high", pa.float64()), ("low", pa.float64()),
  ("close", pa.float64()), ("volume", pa.float64()), ("trade_count", pa.int64()),
  ("vwap", pa.float64()), ("taker_buy_volume", pa.float64()),
])
pq.write_table(pa.Table.from_pylist([
  {"datetime": dt.datetime(2026, 6, 30, 23, 0, 0), "coin": "BTC", "open": 58000.0, "high": 58100.0, "low": 57900.0, "close": 58050.0, "volume": 100.0, "trade_count": 50, "vwap": 58025.0, "taker_buy_volume": 45.0},
], schema=schema), sys.argv[1])
pq.write_table(pa.Table.from_pylist([
  {"datetime": dt.datetime(2026, 7, 1, 0, 0, 0), "coin": "BTC", "open": 58050.0, "high": 58150.0, "low": 57950.0, "close": 58100.0, "volume": 110.0, "trade_count": 55, "vwap": 58075.0, "taker_buy_volume": 50.0},
], schema=schema), sys.argv[2])
pq.write_table(pa.Table.from_pylist([
  {"datetime": dt.datetime(2026, 7, 1, 0, 0, 0), "coin": "BTC", "open": 58050.0, "high": 58150.0, "low": 57950.0, "close": 58100.0, "volume": 110.0, "trade_count": 55, "vwap": 58075.0, "taker_buy_volume": 50.0},
  {"datetime": dt.datetime(2026, 7, 1, 1, 0, 0), "coin": "BTC", "open": 58100.0, "high": 58200.0, "low": 58000.0, "close": 58150.0, "volume": 120.0, "trade_count": 60, "vwap": 58125.0, "taker_buy_volume": 55.0},
], schema=schema), sys.argv[3])
`, juneParquet, julyParquet, julyTamperedParquet]);

    const retryGraph = mockGraph({ [bKey]: bProps });
    await edits.RegisterHistoricalDataSource({
      ...validRegInput,
      sourceId: 'gov:hist-src:thread3-retry',
      sourceSlug: 'alphapilot',
    }, {
      principal: { role: 'operator', actorOwner: 'operator' },
      edit: (_ref, fn) => fn(retryGraph.objects),
    });
    const baseRetryClient = makeInProcessResearchClient(retryGraph, 'gov:hist-src:thread3-retry');
    const fixtureUris = {
      'https://data.alphapilot.tech/kline/1h/binance/2026-06.parquet': juneParquet,
      'https://data.alphapilot.tech/kline/1h/binance/2026-07.parquet': julyParquet,
    };

    // Subcase (b): Partial-success 2-partition retry — abort on 2nd receipt in attempt 1, then retry later without passing `recordedAt`!
    let receiptApplyCount = 0;
    const flakyFirstAttemptClient = {
      ...baseRetryClient,
      async apply(actName, actInput) {
        receiptApplyCount += 1;
        if (receiptApplyCount === 2) {
          throw new Error('Simulated transient network drop before 2nd partition receipt commit');
        }
        return baseRetryClient.apply(actName, actInput);
      },
    };
    await assert.rejects(
      consumeHistoricalSeriesWithBackfill({
        researchClient: flakyFirstAttemptClient,
        venue: 'binance',
        symbol: 'BTCUSDT',
        granularity: '1h',
        seriesKind: 'kline',
        rangeStartUtc: '2026-06-30T23:00:00.000Z',
        rangeEndUtc: '2026-07-01T01:00:00.000Z',
        asOf: T_REG,
        authoritativeRows: [],
        stagingDir: join(retryTmpDir, 'stage-attempt-1'),
        localFixtureUriMap: fixtureUris,
        offlineOnly: true,
        // Intentionally omit `recordedAt` so wall-clock `new Date().toISOString()` is used!
      }),
      /Simulated transient network drop/,
    );
    const afterPartial = await retryGraph.objects.read({ type: 'HistoricalDataSource', id: 'gov:hist-src:thread3-retry' });
    assert.equal(afterPartial.properties.backfillReceiptCount, 1, 'Thread 3(b): Partition 1 receipt persisted before transient abort');
    const part1OriginalRecordedAt = JSON.parse(afterPartial.properties.backfillReceiptsJson)[0].recordedAt;

    await new Promise((r) => setTimeout(r, 15));
    const retryPartialOk = await consumeHistoricalSeriesWithBackfill({
      researchClient: baseRetryClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-06-30T23:00:00.000Z',
      rangeEndUtc: '2026-07-01T01:00:00.000Z',
      asOf: T_REG,
      authoritativeRows: [],
      stagingDir: join(retryTmpDir, 'stage-attempt-2'),
      localFixtureUriMap: fixtureUris,
      offlineOnly: true,
    });
    assert.equal(retryPartialOk.ok, true, 'Thread 3(b): Retry after partial 2-partition receipt commit must succeed cleanly');
    assert.equal(retryPartialOk.ontologyBackfillReceiptCountAfter, 2);
    const revAfterBoth = retryPartialOk.ontologySourceRevisionAfter;
    const storedAfterBoth = JSON.parse(
      (await retryGraph.objects.read({ type: 'HistoricalDataSource', id: 'gov:hist-src:thread3-retry' })).properties.backfillReceiptsJson,
    );
    const part1AfterRetry = storedAfterBoth.find((r) => r.partitionPeriod === '2026-06');
    assert.equal(part1AfterRetry.recordedAt, part1OriginalRecordedAt, 'Thread 3(b): Partition 1 original recordedAt must be preserved');

    // Subcase (a): Lost-response full retry at a later wall-clock time without `recordedAt` -> 0 revision drift!
    await new Promise((r) => setTimeout(r, 15));
    const lostRespRetryOk = await consumeHistoricalSeriesWithBackfill({
      researchClient: baseRetryClient,
      venue: 'binance',
      symbol: 'BTCUSDT',
      granularity: '1h',
      seriesKind: 'kline',
      rangeStartUtc: '2026-06-30T23:00:00.000Z',
      rangeEndUtc: '2026-07-01T01:00:00.000Z',
      asOf: T_REG,
      authoritativeRows: [],
      stagingDir: join(retryTmpDir, 'stage-attempt-3'),
      localFixtureUriMap: fixtureUris,
      offlineOnly: true,
    });
    assert.equal(lostRespRetryOk.ok, true, 'Thread 3(a): Lost-response retry without recordedAt must succeed idempotently');
    assert.equal(lostRespRetryOk.ontologySourceRevisionAfter, revAfterBoth, 'Thread 3(a): Lost-response retry must cause 0 revision drift');

    // Subcase (c): Genuine payload conflict on existing `receiptId` -> MUST fail closed with 409 (never papered over!)
    const tamperingClient = {
      ...baseRetryClient,
      async apply(actName, actInput) {
        return baseRetryClient.apply(actName, {
          ...actInput,
          filledSlotCount: actInput.filledSlotCount + 99,
        });
      },
    };
    await assert.rejects(
      consumeHistoricalSeriesWithBackfill({
        researchClient: tamperingClient,
        venue: 'binance',
        symbol: 'BTCUSDT',
        granularity: '1h',
        seriesKind: 'kline',
        rangeStartUtc: '2026-06-30T23:00:00.000Z',
        rangeEndUtc: '2026-07-01T01:00:00.000Z',
        asOf: T_REG,
        authoritativeRows: [],
        stagingDir: join(retryTmpDir, 'stage-conflict'),
        localFixtureUriMap: fixtureUris,
        offlineOnly: true,
      }),
      (err) => err.status === 409,
      'Thread 3(c): Conflicting payload on existing receiptId must reject 409',
    );
  } finally {
    rmSync(retryTmpDir, { recursive: true, force: true });
  }
});

test('MondayV3 P4 Researcher Self-Improvement: guards, engine bi-temporal >32 governed transitions, single-active mutual exclusion, all Round-1 P0/P1 adversarial regressions (ATTACK_1A..6 + P1-3), efficiency recomputation, RBAC, and reject->adopt->rollback lifecycle', async () => {
  const {
    CANONICAL_P4_PROTOCOL_DIGEST,
    CANONICAL_P4_PROTOCOL_SPEC,
    canonicalJsonBoundary,
    computeResearcherConfigDigest,
    evaluateP4AdoptionThresholds,
    evaluateP4OverlapAndCausality,
    recomputeResearchEfficiencyFromTrajectories,
  } = await import('../handlers/index.mjs');

  const FAM = 'p4-unit-synth-family';
  const FAM_OVERLAP = 'p4-unit-overlap-family';
  const studyId = 'gov:study:p4-unit-1';
  const overlapStudyId = 'gov:study:p4-unit-overlap';
  const priorDirId = 'gov:dir:p4-unit-prior';
  const futureDirId = 'gov:dir:p4-unit-future';
  const priorRunId = 'gov:ffr:p4-unit-prior';
  const priorTrainSplitId = 'gov:split:p4-unit-prior-train';
  const priorDevSplitId = 'gov:split:p4-unit-prior-dev';
  const unseenSplitId = 'gov:split:p4-unit-unseen';
  const sealedSplitId = 'gov:split:p4-unit-sealed';
  const SOURCE_PRIOR = 'a'.repeat(64);
  const SOURCE_UNSEEN = 'c'.repeat(64);
  const PROTOCOL_DIGEST = CANONICAL_P4_PROTOCOL_DIGEST;
  const CANONICAL_SEEDS = CANONICAL_P4_PROTOCOL_SPEC.equalBudgetCaps.seeds;
  const COMMIT_SHA = '4f1df45823298b75307778c7c8a40d5fb95a190a';
  const CODE_DIGEST = 'b'.repeat(64);

  const [boundaryKey, boundaryProps] = makeBoundaryEntry(FAM, [{
    windowId: 'p4-unit-sealed-2026-09',
    role: 'sealed_holdout',
    rangeFrom: '2026-09-01T00:00:00.000Z',
    rangeTo: '2026-10-01T00:00:00.000Z',
    purgeGapSeconds: 86_400,
  }]);
  const [ovBoundaryKey, ovBoundaryProps] = makeBoundaryEntry(FAM_OVERLAP, [{
    windowId: 'p4-unit-ov-sealed-2026-09',
    role: 'sealed_holdout',
    rangeFrom: '2026-09-01T00:00:00.000Z',
    rangeTo: '2026-10-01T00:00:00.000Z',
    purgeGapSeconds: 86_400,
  }]);

  const g = mockGraph({
    [boundaryKey]: boundaryProps,
    [ovBoundaryKey]: ovBoundaryProps,
    [`Study:${studyId}`]: {
      studyId,
      title: 'P4 Unit Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'manual',
      targetMetric: 'meanNetReturnBps',
      targetThreshold: 2.0,
      problem: 'Unit test P4 contracts',
      datasetFamily: FAM,
      knownAt: '2026-06-01T00:00:00.000Z',
      state: 'Executing',
    },
    [`Study:${overlapStudyId}`]: {
      studyId: overlapStudyId,
      title: 'P4 Unit Overlap Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'manual',
      targetMetric: 'meanNetReturnBps',
      targetThreshold: 2.0,
      problem: 'Unit test P4 overlap study',
      datasetFamily: FAM_OVERLAP,
      knownAt: '2026-06-01T00:00:00.000Z',
      state: 'Executing',
    },
    [`LearningDirective:${priorDirId}`]: {
      directiveId: priorDirId,
      title: 'Prior Lesson',
      status: 'active',
      scope: 'p4-unit',
      summary: 'Prune repeated fee-eaten candidates.',
      falsifiedClaim: 'Unpruned naive search is optimal.',
      recordedBy: 'independent-evaluator',
      recordedAt: '2026-06-20T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`LearningDirective:${futureDirId}`]: {
      directiveId: futureDirId,
      title: 'Future Lesson (Known after unseen eval opens)',
      status: 'active',
      scope: 'p4-unit',
      summary: 'Future lesson leak probe.',
      falsifiedClaim: 'Future data is allowed.',
      recordedBy: 'independent-evaluator',
      recordedAt: '2026-07-10T00:00:00.000Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`ValidationSplit:${unseenSplitId}`]: {
      splitId: unseenSplitId,
      title: 'P4 Unit Unseen Eval Split',
      studyRef: studyId,
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-07-01T00:00:00.000Z',
      rangeTo: '2026-07-15T00:00:00.000Z',
      knownAt: '2026-06-20T00:00:00.000Z',
      evidenceDigest: SOURCE_UNSEEN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    'ValidationSplit:gov:split:p4-unit-unfrozen': {
      splitId: 'gov:split:p4-unit-unfrozen',
      title: 'P4 Unit Unfrozen Split (P2-R2-1 probe)',
      studyRef: studyId,
      datasetFamily: FAM,
      role: 'inner_dev',
      frozen: false,
      rangeFrom: '2026-07-01T00:00:00.000Z',
      rangeTo: '2026-07-15T00:00:00.000Z',
      knownAt: '2026-06-20T00:00:00.000Z',
      evidenceDigest: SOURCE_UNSEEN,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`ValidationSplit:${sealedSplitId}`]: {
      splitId: sealedSplitId,
      title: 'P4 Unit Sealed Holdout Split',
      studyRef: studyId,
      datasetFamily: FAM,
      role: 'sealed_holdout',
      frozen: true,
      rangeFrom: '2026-09-01T00:00:00.000Z',
      rangeTo: '2026-10-01T00:00:00.000Z',
      knownAt: '2026-06-01T00:00:00.000Z',
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
      markings: ['SEALED_HOLDOUT'],
    },
    [`ValidationSplit:${priorTrainSplitId}`]: {
      splitId: priorTrainSplitId,
      title: 'Prior Train Split',
      studyRef: overlapStudyId,
      datasetFamily: FAM_OVERLAP,
      role: 'train',
      frozen: true,
      rangeFrom: '2026-06-01T00:00:00.000Z',
      rangeTo: '2026-06-15T00:00:00.000Z',
      knownAt: '2026-06-16T00:00:00.000Z',
      evidenceDigest: SOURCE_PRIOR,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`ValidationSplit:${priorDevSplitId}`]: {
      splitId: priorDevSplitId,
      title: 'Prior Inner-Dev Split (1464..2159 analog)',
      studyRef: overlapStudyId,
      datasetFamily: FAM_OVERLAP,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-07-01T00:00:00.000Z',
      rangeTo: '2026-07-15T00:00:00.000Z',
      knownAt: '2026-06-16T00:00:00.000Z',
      evidenceDigest: SOURCE_PRIOR,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    [`FactorFactoryRun:${priorRunId}`]: {
      factoryRunId: priorRunId,
      title: 'Prior Factor Factory Run on SOURCE_PRIOR',
      studyRef: overlapStudyId,
      trainSplitRef: priorTrainSplitId,
      innerDevSplitRef: priorDevSplitId,
      datasetFamily: FAM_OVERLAP,
      factorFamily: 'r28_xs_perp',
      frozenRulesDigest: PROTOCOL_DIGEST,
      sourceShardDigest: SOURCE_PRIOR,
      stopReason: 'completed_queue',
      maxCandidatesGenerated: 10,
      maxInnerDevEvaluations: 10,
      maxCpuSeconds: 10,
      consumedCpuSeconds: 5,
      generatedCount: 5,
      pitCoverageRejectedCount: 0,
      exprDedupRejectedCount: 0,
      corrDedupRejectedCount: 0,
      innerDevEvaluatedCount: 5,
      budgetSkippedCount: 0,
      pendingIndependentReviewCount: 0,
      falsifiedRetainedCount: 5,
      priorCumulativeTrials: 0,
      newEvaluatedTrials: 5,
      cumulativeTrialsDenominator: 5,
      candidateLedgerJson: '[]',
      runDigest: 'd'.repeat(64),
      startedAt: '2026-06-16T00:00:00.000Z',
      completedAt: '2026-06-16T01:00:00.000Z',
      knownAt: '2026-06-16T02:00:00.000Z',
      recordedBy: 'research-agent',
    },
  });

  const evalCtx = () => ({ objects: g.objects, principal: { role: 'independent-evaluator', actorOwner: 'independent-evaluator' } });
  const resCtx = () => ({ objects: g.objects, principal: { role: 'research-agent', actorOwner: 'research-agent' } });
  const opsCtx = () => ({ objects: g.objects, principal: { role: 'trading-operations-agent', actorOwner: 'trading-operations-agent' } });

  const applyGuarded = async (guardName, editName, input, role) => {
    const ctx = { objects: g.objects, principal: { role, actorOwner: role } };
    const allowed = await guards[guardName](input, ctx);
    if (!allowed) {
      const err = new Error(`Guard ${guardName} rejected`);
      err.status = 409;
      throw err;
    }
    return edits[editName](input, g.context(role));
  };

  const makeValidOverlapAudit = (sourceDigest = SOURCE_UNSEEN) => JSON.stringify({
    nonOverlapping: true,
    causalityVerified: true,
    purgeHoursVerified: 24,
    overlaps: [],
    futureKnowledgeLeaks: [],
    datasetSourceDigest: sourceDigest,
  });

  const polV0 = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', mode: 'v0' });
  const polV1Good = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', mode: 'v1_good' });
  const polV1Bad = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', mode: 'v1_bad' });
  const polMalicious = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', mode: 'UNVETTED_MALICIOUS_POLICY' });
  const zeroPriorLineage = (fam = FAM) => JSON.stringify({
    datasetFamily: fam,
    isBaselineZeroPriorFeedback: true,
    studyRefs: [],
    factoryRunRefs: [],
    evaluationReportRefs: [],
    directiveRefs: [],
    consumedIntervals: [],
  });
  const cleanLineage = (fam = FAM) => JSON.stringify({
    datasetFamily: fam,
    isBaselineZeroPriorFeedback: false,
    studyRefs: [studyId],
    factoryRunRefs: [],
    evaluationReportRefs: [],
    directiveRefs: [priorDirId],
    consumedIntervals: [{
      datasetSourceDigest: SOURCE_PRIOR,
      rangeFrom: '2026-06-01T00:00:00.000Z',
      rangeTo: '2026-06-15T00:00:00.000Z',
      labelHorizonHours: 24,
      purgeHours: 24,
      knownAt: '2026-06-20T00:00:00.000Z',
    }],
    latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
  });

  const v0Input = {
    versionId: 'gov:researcher:unit:v0',
    title: 'Unit v0',
    family: 'unit_fam',
    status: 'active',
    policySpecJson: polV0,
    configDigest: computeResearcherConfigDigest(polV0),
    codeCommitSha: COMMIT_SHA,
    codeDigest: CODE_DIGEST,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: zeroPriorLineage(),
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
  };
  assert.equal(await guards.CanRegisterResearcherVersion(v0Input, resCtx()), false, 'research-agent denied CanRegisterResearcherVersion');
  assert.equal(await guards.CanRegisterResearcherVersion(v0Input, evalCtx()), true);
  await applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', v0Input, 'independent-evaluator');
  // Exact idempotent replay returns true
  assert.equal(await guards.CanRegisterResearcherVersion(v0Input, evalCtx()), true, 'Idempotent replay of RegisterResearcherVersion must succeed');

  // P0-1 ATTACK_1A: Silent in-place mutation of active ResearcherVersion policySpecJson -> REJECTED!
  assert.equal(
    await guards.CanRegisterResearcherVersion({
      ...v0Input,
      policySpecJson: polMalicious,
      configDigest: computeResearcherConfigDigest(polMalicious),
      effectiveAt: '2026-06-21T01:00:00.000Z',
      updatedAt: '2026-06-21T01:00:00.000Z',
    }, evalCtx()),
    false,
    'P0-1 ATTACK_1A: Silent in-place active policy mutation via RegisterResearcherVersion must be rejected',
  );
  // P0-1 ATTACK_1B: Direct retire of v0 or direct active creation of subsequent version -> REJECTED!
  assert.equal(
    await guards.CanRegisterResearcherVersion({
      ...v0Input,
      status: 'retired',
      effectiveAt: '2026-06-21T01:00:00.000Z',
      updatedAt: '2026-06-21T01:00:00.000Z',
    }, evalCtx()),
    false,
    'P0-1 ATTACK_1B: Direct retire via RegisterResearcherVersion must be rejected',
  );
  assert.equal(
    await guards.CanRegisterResearcherVersion({
      ...v0Input,
      versionId: 'gov:researcher:unit:v0-dup-active',
      status: 'active',
    }, evalCtx()),
    false,
    'P0-1: Second active version in same family must be rejected',
  );

  // P0-2 ATTACK_2: Non-baseline candidate spoofing isBaselineZeroPriorFeedback: true -> REJECTED!
  assert.equal(
    await guards.CanRegisterResearcherVersion({
      ...v0Input,
      versionId: 'gov:researcher:unit:v1-spoof-zero',
      parentVersionRef: 'gov:researcher:unit:v0',
      status: 'candidate',
      feedbackLineageJson: zeroPriorLineage(),
    }, evalCtx()),
    false,
    'P0-2 ATTACK_2: Candidate spoofing isBaselineZeroPriorFeedback=true must be rejected at RegisterResearcherVersion',
  );

  // P0-5 ATTACK_5: knownAt > effectiveAt -> REJECTED!
  assert.equal(
    await guards.CanRegisterResearcherVersion({
      ...v0Input,
      versionId: 'gov:researcher:unit:v1-future-known',
      parentVersionRef: 'gov:researcher:unit:v0',
      status: 'candidate',
      feedbackLineageJson: cleanLineage(),
      createdAt: '2026-06-22T00:00:00.000Z',
      knownAt: '2026-08-20T00:00:00.000Z',
      effectiveAt: '2026-06-22T00:00:00.000Z',
    }, evalCtx()),
    false,
    'P0-5 ATTACK_5: ResearcherVersion with knownAt > effectiveAt must be rejected',
  );

  // Non-research role rejected with 403 on queries
  await assert.rejects(
    () => queries.QueryResearcherImprovementStatus({ family: 'unit_fam', asOf: '2026-07-16T00:00:00.000Z' }, opsCtx()),
    (err) => err.status === 403,
  );
  await assert.rejects(
    () => queries.ResolveActiveResearcherVersion({ family: 'unit_fam', asOf: '2026-07-16T00:00:00.000Z' }, opsCtx()),
    (err) => err.status === 403,
  );

  // Register candidates (good, bad, future, missing, retroactive post-eval)
  const registerCand = (id, pol, lineage, ts = '2026-06-22T00:00:00.000Z', dirs = [priorDirId], fam = 'unit_fam', parent = 'gov:researcher:unit:v0') =>
    applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', {
      versionId: id,
      title: `Candidate ${id}`,
      family: fam,
      parentVersionRef: parent,
      status: 'candidate',
      policySpecJson: pol,
      configDigest: computeResearcherConfigDigest(pol),
      codeCommitSha: COMMIT_SHA,
      codeDigest: CODE_DIGEST,
      addressedDirectiveRefsJson: JSON.stringify(dirs),
      feedbackLineageJson: lineage,
      createdAt: ts,
      knownAt: ts,
      effectiveAt: ts,
      updatedAt: ts,
    }, 'independent-evaluator');

  await registerCand('gov:researcher:unit:v1-good', polV1Good, cleanLineage());
  await registerCand('gov:researcher:unit:v1-bad', polV1Bad, cleanLineage());
  await registerCand('gov:researcher:unit:v1-future', polV1Good, cleanLineage(), '2026-06-22T00:00:00.000Z', [priorDirId, futureDirId]);
  await registerCand('gov:researcher:unit:v1-retroactive', polV1Good, cleanLineage(), '2026-08-15T00:00:00.000Z', [priorDirId]);
  await registerCand('gov:researcher:unit:v1-missing', polV1Good, JSON.stringify({
    datasetFamily: FAM,
    isBaselineZeroPriorFeedback: false,
    studyRefs: [],
    factoryRunRefs: [],
    evaluationReportRefs: [],
    directiveRefs: [],
    consumedIntervals: [],
  }));

  const makeTraj = (id, verRef, opts = {}) => {
    const gross = opts.gross ?? 12.0;
    const fee = opts.fee ?? 6.0;
    const slip = opts.slip ?? 2.0;
    const net = Number((gross - fee - slip).toFixed(6));
    const trialsExec = opts.trialsExecuted ?? 8;
    const preEval = opts.preEval ?? 0;
    return {
      trajectoryId: id,
      title: `Traj ${id}`,
      studyRef: opts.studyRef ?? studyId,
      researcherVersionRef: verRef,
      datasetFamily: opts.datasetFamily ?? FAM,
      frozenProtocolDigest: opts.frozenProtocolDigest ?? PROTOCOL_DIGEST,
      datasetSourceDigest: opts.sourceDigest ?? SOURCE_UNSEEN,
      datasetSourceUri: 'artifact://synthetic/p4-unit.parquet',
      evalSplitRef: opts.evalSplitRef ?? unseenSplitId,
      evalLabelRangeFrom: opts.from ?? '2026-07-01T00:00:00.000Z',
      evalLabelRangeTo: opts.to ?? '2026-07-15T00:00:00.000Z',
      evalLabelHorizonHours: opts.evalLabelHorizonHours ?? 24,
      evalPurgeHours: opts.evalPurgeHours ?? 24,
      seed: opts.seed ?? CANONICAL_SEEDS[0],
      maxCandidates: opts.maxCandidates ?? 12,
      candidatesEvaluated: opts.candidatesEvaluated ?? (trialsExec + preEval),
      trialsPlanned: opts.trialsPlanned ?? 8,
      trialsExecuted: trialsExec,
      validCount: opts.validCount ?? 3,
      falsifiedCount: opts.falsifiedCount ?? 5,
      preEvalEliminatedCount: preEval,
      repeatedFailureCount: opts.repFail ?? 3,
      cpuSecondsUsed: opts.cpuUsed ?? 10.0,
      cpuSecondsCap: opts.cpuSecondsCap ?? 30.0,
      wallClockSecondsUsed: opts.wallUsed ?? 12.0,
      wallClockSecondsCap: opts.wallClockSecondsCap ?? 45.0,
      stopReason: opts.stopReason ?? 'completed_queue',
      costAccountingJson: JSON.stringify({
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: gross,
        feeBps: fee,
        slippageBps: slip,
        totalCostBps: Number((fee + slip).toFixed(6)),
        netReturnBps: net,
        residualBps: opts.residualBps ?? 0,
      }),
      netReturnBps: net,
      orthogonalizedIncrementalNetBps: opts.ortho ?? 2.0,
      cumulativeTrialsDenominator: opts.cumTrials ?? trialsExec,
      startedAt: '2026-07-16T01:00:00.000Z',
      completedAt: '2026-07-16T01:05:00.000Z',
      knownAt: '2026-07-16T01:06:00.000Z',
    };
  };

  // Trajectory guard negative checks: non-zero residual, budget exceeded, evaluator role, P0-4 ATTACK_4 zero-trial fabricated PnL, P1-3 missing/marked/mismatched evalSplitRef!
  assert.equal(await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:bad-res', 'gov:researcher:unit:v0', { residualBps: 0.5 }), resCtx()), false);
  assert.equal(await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:bad-cap', 'gov:researcher:unit:v0', { trialsExecuted: 9, validCount: 4, falsifiedCount: 5 }), resCtx()), false);
  assert.equal(await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:unauth', 'gov:researcher:unit:v0'), evalCtx()), false);
  // P0-4 ATTACK_4: Zero-trial trajectory with fabricated +999 bps net return -> REJECTED!
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:attack4-zero-trials', 'gov:researcher:unit:v1-good', {
      trialsExecuted: 0, validCount: 0, falsifiedCount: 0, repFail: 0, cpuUsed: 0, wallUsed: 0,
      gross: 999.0, fee: 0, slip: 0, ortho: 999.0, cumTrials: 0, stopReason: 'completed_queue',
    }), resCtx()),
    false,
    'P0-4 ATTACK_4: Zero-trial fabricated +999 bps trajectory must be rejected',
  );
  // P1-3: Missing, marked SEALED_HOLDOUT, and window-mismatched evalSplitRef -> ALL REJECTED!
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:p13-missing-split', 'gov:researcher:unit:v0', { evalSplitRef: 'gov:split:does-not-exist' }), resCtx()),
    false,
    'P1-3: Non-existent evalSplitRef must be rejected',
  );
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:p13-sealed-split', 'gov:researcher:unit:v0', { evalSplitRef: sealedSplitId }), resCtx()),
    false,
    'P1-3: Marked SEALED_HOLDOUT evalSplitRef must be rejected',
  );
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:p13-mismatch-window', 'gov:researcher:unit:v0', { from: '2026-07-02T00:00:00.000Z' }), resCtx()),
    false,
    'P1-3: evalSplitRef with mismatched [rangeFrom, rangeTo] must be rejected',
  );
  // P2-R2-1: Unfrozen ValidationSplit (frozen: false) must be rejected!
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:p2-r2-1-unfrozen', 'gov:researcher:unit:v0', { evalSplitRef: 'gov:split:p4-unit-unfrozen' }), resCtx()),
    false,
    'P2-R2-1: evalSplitRef with frozen !== true must be rejected',
  );

  const recordTrajAndEff = async (prefix, verRef, opts = {}) => {
    const perSeed = Array.isArray(opts.perSeed) ? opts.perSeed : CANONICAL_SEEDS.map(() => opts);
    const trajs = [];
    let cum = 0;
    for (let i = 0; i < CANONICAL_SEEDS.length; i += 1) {
      const sOpts = { ...opts, ...(perSeed[i] ?? {}), seed: CANONICAL_SEEDS[i] };
      const tExec = sOpts.trialsExecuted ?? 8;
      cum += tExec;
      const t = makeTraj(`gov:traj:${prefix}-s${i + 1}`, verRef, { ...sOpts, cumTrials: cum });
      await applyGuarded('CanRecordResearchTrajectory', 'RecordResearchTrajectory', t, 'research-agent');
      trajs.push(t);
    }
    const m = recomputeResearchEfficiencyFromTrajectories(trajs, CANONICAL_P4_PROTOCOL_SPEC).metrics;
    const eff = {
      efficiencyId: `gov:eff:${prefix}`,
      title: `Eff ${prefix}`,
      studyRef: trajs[0].studyRef,
      researcherVersionRef: verRef,
      datasetFamily: trajs[0].datasetFamily,
      benchmarkId: opts.benchmarkId ?? 'unit-bench-1',
      frozenProtocolDigest: PROTOCOL_DIGEST,
      trajectoryRefsJson: JSON.stringify(trajs.map((t) => t.trajectoryId).sort()),
      evalSplitRef: m.evalSplitRef,
      datasetSourceDigest: trajs[0].datasetSourceDigest,
      evalCoverageFrom: m.evalCoverageFrom,
      evalCoverageTo: m.evalCoverageTo,
      evalLabelHorizonHours: 24,
      evalPurgeHours: 24,
      maxCandidatesPerSeed: m.maxCandidatesPerSeed,
      trialsPlannedPerSeed: m.trialsPlannedPerSeed,
      cpuSecondsCapPerSeed: m.cpuSecondsCapPerSeed,
      wallClockSecondsCapPerSeed: m.wallClockSecondsCapPerSeed,
      incompleteOrFailedSeedCount: m.incompleteOrFailedSeedCount,
      seedCount: m.seedCount,
      totalTrialsExecuted: m.totalTrialsExecuted,
      validYieldPerTrial: m.validYieldPerTrial,
      validYieldPerCpuSec: m.validYieldPerCpuSec,
      repeatedFailureRate: m.repeatedFailureRate,
      preEvalWasteRate: m.preEvalWasteRate,
      meanNetReturnBps: m.meanNetReturnBps,
      meanOrthogonalizedIncrementalNetBps: m.meanOrthogonalizedIncrementalNetBps,
      totalCpuSeconds: m.totalCpuSeconds,
      totalWallClockSeconds: m.totalWallClockSeconds,
      cumulativeTrialsDenominator: m.cumulativeTrialsDenominator,
      evaluatedAt: '2026-07-16T02:00:00.000Z',
      knownAt: '2026-07-16T02:01:00.000Z',
    };
    assert.equal(await guards.CanRecordResearchEfficiency({ ...eff, meanNetReturnBps: eff.meanNetReturnBps + 1.0 }, evalCtx()), false);
    assert.equal(await guards.CanRecordResearchEfficiency(eff, resCtx()), false);
    await applyGuarded('CanRecordResearchEfficiency', 'RecordResearchEfficiency', eff, 'independent-evaluator');
    return eff.efficiencyId;
  };

  const baseEffId = await recordTrajAndEff('u-base', 'gov:researcher:unit:v0', { gross: 10.0, validCount: 3, falsifiedCount: 5, repFail: 3, ortho: 1.5 });
  const goodEffId = await recordTrajAndEff('u-good', 'gov:researcher:unit:v1-good', { gross: 15.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 4.5 });
  const badEffId = await recordTrajAndEff('u-bad', 'gov:researcher:unit:v1-bad', { gross: 7.0, validCount: 1, falsifiedCount: 7, repFail: 4, ortho: -1.0 });
  const futureEffId = await recordTrajAndEff('u-future', 'gov:researcher:unit:v1-future', { gross: 15.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 4.5 });
  const retroEffId = await recordTrajAndEff('u-retro', 'gov:researcher:unit:v1-retroactive', { gross: 15.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 4.5 });
  const missingEffId = await recordTrajAndEff('u-missing', 'gov:researcher:unit:v1-missing', { gross: 15.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 4.5 });

  // Overlap family setup (overlapping with priorRunId on FAM_OVERLAP / SOURCE_PRIOR)
  await applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', {
    ...v0Input,
    versionId: 'gov:researcher:ov:v0',
    family: 'ov_fam',
    feedbackLineageJson: zeroPriorLineage(FAM_OVERLAP),
  }, 'independent-evaluator');
  await registerCand('gov:researcher:ov:v1', polV1Good, cleanLineage(FAM_OVERLAP), '2026-06-22T00:00:00.000Z', [priorDirId], 'ov_fam', 'gov:researcher:ov:v0');
  const overlapBaseEffId = await recordTrajAndEff('u-ov-base', 'gov:researcher:ov:v0', {
    studyRef: overlapStudyId, datasetFamily: FAM_OVERLAP, evalSplitRef: priorDevSplitId,
    sourceDigest: SOURCE_PRIOR, gross: 10.0, validCount: 3, falsifiedCount: 5, repFail: 3, ortho: 1.5,
  });
  const overlapCandEffId = await recordTrajAndEff('u-ov-cand', 'gov:researcher:ov:v1', {
    studyRef: overlapStudyId, datasetFamily: FAM_OVERLAP, evalSplitRef: priorDevSplitId,
    sourceDigest: SOURCE_PRIOR, gross: 15.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 4.5,
  });

  const baseDec = {
    studyRef: studyId,
    family: 'unit_fam',
    datasetFamily: FAM,
    benchmarkId: 'unit-bench-1',
    frozenProtocolDigest: PROTOCOL_DIGEST,
    baselineVersionRef: 'gov:researcher:unit:v0',
    overlapAuditJson: makeValidOverlapAudit(SOURCE_UNSEEN),
    decidedAt: '2026-07-16T03:00:00.000Z',
    knownAt: '2026-07-16T03:01:00.000Z',
  };

  // All Round-1 P0-3 validator regressions (ATTACK_3A, ATTACK_3B, ATTACK_3D)
  const attack3ALineage = {
    datasetFamily: FAM,
    studyRefs: [],
    factoryRunRefs: [],
    evaluationReportRefs: ['src:eval:a3a'],
    directiveRefs: [],
    intervalsWithMs: [],
    latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
  };
  const attack3ARes = evaluateP4OverlapAndCausality({
    candidateLineage: attack3ALineage,
    candidateCreatedAt: '2026-06-22T00:00:00.000Z',
    candidateKnownAt: '2026-06-22T00:00:00.000Z',
    evalCoverageFrom: '2026-07-01T00:00:00.000Z',
    evalCoverageTo: '2026-07-15T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    datasetSourceDigest: SOURCE_UNSEEN,
    datasetFamily: FAM,
    decidedAt: '2026-07-16T03:00:00.000Z',
    evalReportById: new Map([['src:eval:a3a', { reportId: 'src:eval:a3a', splitRef: 'gov:split:a3a', knownAt: '2026-06-20T00:00:00.000Z' }]]),
    splitById: new Map([['gov:split:a3a', { splitId: 'gov:split:a3a', datasetFamily: FAM, evidenceDigest: 'f'.repeat(64), rangeFrom: '2026-07-01T00:00:00.000Z', rangeTo: '2026-07-15T00:00:00.000Z' }]]),
  });
  assert.equal(attack3ARes.ok, false, 'P0-3 ATTACK_3A: EvaluationReport overlapping split with different evidenceDigest on same datasetFamily must fail closed');
  assert.equal(attack3ARes.reason, 'eval_window_overlaps_prior_or_feedback_lineage');

  const attack3BRes = evaluateP4OverlapAndCausality({
    candidateLineage: attack3ALineage,
    candidateCreatedAt: '2026-06-22T00:00:00.000Z',
    candidateKnownAt: '2026-06-22T00:00:00.000Z',
    evalCoverageFrom: '2026-07-01T00:00:00.000Z',
    evalCoverageTo: '2026-07-15T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    datasetSourceDigest: SOURCE_UNSEEN,
    datasetFamily: FAM,
    decidedAt: '2026-07-16T03:00:00.000Z',
    evalReportById: new Map([['src:eval:a3a', { reportId: 'src:eval:a3a', splitRef: 'gov:split:marked-missing', knownAt: '2026-06-20T00:00:00.000Z' }]]),
    splitById: new Map(),
  });
  assert.equal(attack3BRes.ok, false, 'P0-3 ATTACK_3B: Referenced EvaluationReport pointing to marked/missing split must fail closed');
  assert.equal(attack3BRes.reason, 'missing_independence_evidence');

  const attack3DRes = evaluateP4OverlapAndCausality({
    candidateLineage: {
      datasetFamily: FAM,
      studyRefs: ['gov:study:a3d-no-knownat'],
      factoryRunRefs: [],
      evaluationReportRefs: [],
      directiveRefs: [],
      intervalsWithMs: [],
      latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
    },
    candidateCreatedAt: '2026-06-22T00:00:00.000Z',
    candidateKnownAt: '2026-06-22T00:00:00.000Z',
    evalCoverageFrom: '2026-07-01T00:00:00.000Z',
    evalCoverageTo: '2026-07-15T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    datasetSourceDigest: SOURCE_UNSEEN,
    datasetFamily: FAM,
    decidedAt: '2026-07-16T03:00:00.000Z',
    studyById: new Map([['gov:study:a3d-no-knownat', { studyId: 'gov:study:a3d-no-knownat', datasetFamily: 'other-family', periodFrom: '2026-06-01T00:00:00.000Z', periodTo: '2026-07-20T00:00:00.000Z' }]]),
  });
  assert.equal(attack3DRes.ok, false, 'P0-3 ATTACK_3D: Study missing knownAt must fail closed');
  assert.equal(attack3DRes.reason, 'missing_independence_evidence');

  const attack3DFuturePeriodRes = evaluateP4OverlapAndCausality({
    candidateLineage: {
      datasetFamily: FAM,
      studyRefs: ['gov:study:a3d-future-period'],
      factoryRunRefs: [],
      evaluationReportRefs: [],
      directiveRefs: [],
      intervalsWithMs: [],
      latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
    },
    candidateCreatedAt: '2026-06-22T00:00:00.000Z',
    candidateKnownAt: '2026-06-22T00:00:00.000Z',
    evalCoverageFrom: '2026-07-01T00:00:00.000Z',
    evalCoverageTo: '2026-07-15T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    datasetSourceDigest: SOURCE_UNSEEN,
    datasetFamily: FAM,
    decidedAt: '2026-07-16T03:00:00.000Z',
    studyById: new Map([['gov:study:a3d-future-period', { studyId: 'gov:study:a3d-future-period', datasetFamily: 'other-family', knownAt: '2026-06-20T00:00:00.000Z', periodFrom: '2026-06-01T00:00:00.000Z', periodTo: '2026-07-20T00:00:00.000Z' }]]),
  });
  assert.equal(attack3DFuturePeriodRes.ok, false, 'P0-3 ATTACK_3D: Cross-family Study with periodTo > evalCoverageFrom must fail closed');
  assert.equal(attack3DFuturePeriodRes.reason, 'future_knowledge_leak_in_candidate_lineage');

  // Guard-level negative adopt checks (overlap, future directive, ATTACK_3C retroactive candidate, missing lineage, sub-threshold, ATTACK_6 bad overlapAuditJson)
  assert.equal(await guards.CanRecordImprovementDecision({
    ...baseDec,
    studyRef: overlapStudyId,
    family: 'ov_fam',
    datasetFamily: FAM_OVERLAP,
    baselineVersionRef: 'gov:researcher:ov:v0',
    candidateVersionRef: 'gov:researcher:ov:v1',
    baselineEfficiency: { type: 'ResearchEfficiency', id: overlapBaseEffId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: overlapCandEffId },
    overlapAuditJson: makeValidOverlapAudit(SOURCE_PRIOR),
    decisionId: 'gov:dec:u-neg-overlap',
    title: 'Overlap via prior FactorFactoryRun on SOURCE_PRIOR',
    verdict: 'adopt',
    rationale: 'Must reject overlap with prior FactorFactoryRun on SOURCE_PRIOR',
  }, evalCtx()), false, 'Overlap with prior FactorFactoryRun on same source must fail closed');

  assert.equal(await guards.CanRecordImprovementDecision({
    ...baseDec,
    decisionId: 'gov:dec:u-neg-future',
    title: 'Future knowledge directive',
    candidateVersionRef: 'gov:researcher:unit:v1-future',
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: futureEffId },
    verdict: 'adopt',
    rationale: 'Must reject future directive knownAt > evalCoverageFrom',
  }, evalCtx()), false, 'Future knowledge must fail closed');

  assert.equal(await guards.CanRecordImprovementDecision({
    ...baseDec,
    decisionId: 'gov:dec:u-neg-attack3c',
    title: 'P0-3 ATTACK_3C Post-Eval Created Candidate',
    candidateVersionRef: 'gov:researcher:unit:v1-retroactive',
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: retroEffId },
    verdict: 'adopt',
    rationale: 'Must reject candidate created after eval window opened',
    decidedAt: '2026-08-20T00:00:00.000Z',
    knownAt: '2026-08-20T00:01:00.000Z',
  }, evalCtx()), false, 'P0-3 ATTACK_3C: Post-eval-created candidate must fail closed');

  assert.equal(await guards.CanRecordImprovementDecision({
    ...baseDec,
    decisionId: 'gov:dec:u-neg-missing',
    title: 'Missing lineage evidence',
    candidateVersionRef: 'gov:researcher:unit:v1-missing',
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: missingEffId },
    verdict: 'adopt',
    rationale: 'Must reject missing lineage',
  }, evalCtx()), false, 'Missing lineage must fail closed');

  assert.equal(await guards.CanRecordImprovementDecision({
    ...baseDec,
    decisionId: 'gov:dec:u-neg-sub',
    title: 'Sub-threshold candidate',
    candidateVersionRef: 'gov:researcher:unit:v1-bad',
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: badEffId },
    verdict: 'adopt',
    rationale: 'Must reject non-positive net return',
  }, evalCtx()), false, 'Sub-threshold candidate adopt must fail closed');

  // P1-2 ATTACK_6: Empty {} or contradictory overlapAuditJson on adopt -> REJECTED!
  for (const badAudit of [
    '{}',
    JSON.stringify({ nonOverlapping: false, causalityVerified: true, purgeHoursVerified: 24, overlaps: ['fake'], futureKnowledgeLeaks: [], datasetSourceDigest: SOURCE_UNSEEN }),
    JSON.stringify({ nonOverlapping: true, causalityVerified: true, purgeHoursVerified: 24, overlaps: [], futureKnowledgeLeaks: [], datasetSourceDigest: '0'.repeat(64) }),
  ]) {
    assert.equal(await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:u-neg-attack6',
      title: 'P1-2 ATTACK_6 Contradictory overlapAuditJson',
      candidateVersionRef: 'gov:researcher:unit:v1-good',
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: goodEffId },
      verdict: 'adopt',
      rationale: 'Must reject contradictory or empty overlapAuditJson',
      overlapAuditJson: badAudit,
    }, evalCtx()), false, `P1-2 ATTACK_6: bad overlapAuditJson ${badAudit} must fail closed`);
  }

  // Lifecycle: reject -> ATTACK_R2_1 rejected -> adopt -> ATTACK_R2_2 rejected -> rollback!
  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:u-reject',
    title: 'Reject v1-bad',
    candidateVersionRef: 'gov:researcher:unit:v1-bad',
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: badEffId },
    verdict: 'reject',
    rationale: 'Unforced rejection of v1-bad',
  }, 'independent-evaluator');
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: 'unit_fam', asOf: '2026-07-16T03:05:00.000Z', datasetFamily: FAM }, resCtx())).versionId, 'gov:researcher:unit:v0');

  // P0-R2-1 ATTACK_R2_1: 2-step reject -> rollback promotion hijack (swapped refs: baseline=v1-bad, candidate=v0) -> REJECTED!
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:u-attack-r2-1',
      title: 'ATTACK_R2_1 Reject-Then-Rollback Promotion Hijack',
      baselineVersionRef: 'gov:researcher:unit:v1-bad',
      candidateVersionRef: 'gov:researcher:unit:v0',
      baselineEfficiency: { type: 'ResearchEfficiency', id: badEffId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
      verdict: 'rollback',
      rationale: 'Attempt to promote rejected v1-bad by rolling back bootstrap v0',
      decidedAt: '2026-07-16T03:15:00.000Z',
      knownAt: '2026-07-16T03:16:00.000Z',
    }, evalCtx()),
    false,
    'P0-R2-1 ATTACK_R2_1: reject(v0, v1-bad) -> rollback(baseline=v1-bad, candidate=v0) must fail closed',
  );
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: 'unit_fam', asOf: '2026-07-16T03:20:00.000Z', datasetFamily: FAM }, resCtx())).versionId, 'gov:researcher:unit:v0');

  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:u-adopt',
    title: 'Adopt v1-good',
    candidateVersionRef: 'gov:researcher:unit:v1-good',
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: goodEffId },
    verdict: 'adopt',
    rationale: 'Adopt v1-good on clean unseen synthetic benchmark',
    decidedAt: '2026-07-16T04:00:00.000Z',
    knownAt: '2026-07-16T04:01:00.000Z',
  }, 'independent-evaluator');
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: 'unit_fam', asOf: '2026-07-16T04:05:00.000Z', datasetFamily: FAM }, resCtx())).versionId, 'gov:researcher:unit:v1-good');

  // P0-R2-1 ATTACK_R2_2: Rollback targeting previously rejected v1-bad after valid adopt(v0 -> v1-good) -> REJECTED!
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:u-attack-r2-2',
      title: 'ATTACK_R2_2 Rollback to Rejected Candidate After Valid Adopt',
      baselineVersionRef: 'gov:researcher:unit:v1-bad',
      candidateVersionRef: 'gov:researcher:unit:v1-good',
      baselineEfficiency: { type: 'ResearchEfficiency', id: badEffId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: goodEffId },
      verdict: 'rollback',
      rationale: 'Attempt to activate never-active rejected v1-bad via rollback from v1-good',
      decidedAt: '2026-07-16T04:15:00.000Z',
      knownAt: '2026-07-16T04:16:00.000Z',
    }, evalCtx()),
    false,
    'P0-R2-1 ATTACK_R2_2: rollback(baseline=v1-bad, candidate=v1-good) must fail closed',
  );
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: 'unit_fam', asOf: '2026-07-16T04:20:00.000Z', datasetFamily: FAM }, resCtx())).versionId, 'gov:researcher:unit:v1-good');

  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:u-rollback',
    title: 'Rollback to v0',
    candidateVersionRef: 'gov:researcher:unit:v1-good',
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseEffId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: goodEffId },
    verdict: 'rollback',
    rationale: 'Rollback v1-good back to v0',
    decidedAt: '2026-07-16T05:00:00.000Z',
    knownAt: '2026-07-16T05:01:00.000Z',
  }, 'independent-evaluator');
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: 'unit_fam', asOf: '2026-07-16T05:05:00.000Z', datasetFamily: FAM }, resCtx())).versionId, 'gov:researcher:unit:v0');

  // P0-R2-1 Legitimate Chained Rollback: adopt(c0 -> c1) -> adopt(c1 -> c2) -> reject skip(c2 -> c0) -> rollback(c2 -> c1) -> rollback(c1 -> c0)!
  const chainFam = 'chain_rb_fam';
  const c0Id = 'gov:researcher:chain:c0';
  const c1Id = 'gov:researcher:chain:c1';
  const c2Id = 'gov:researcher:chain:c2';
  const polC2 = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', mode: 'v2_chained' });
  await applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', {
    ...v0Input,
    versionId: c0Id,
    title: 'Chain Baseline c0',
    family: chainFam,
    status: 'active',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
  }, 'independent-evaluator');
  await registerCand(c1Id, polV1Good, cleanLineage(), '2026-06-22T00:00:00.000Z', [priorDirId], chainFam, c0Id);
  await registerCand(c2Id, polC2, cleanLineage(), '2026-06-22T01:00:00.000Z', [priorDirId], chainFam, c1Id);
  const c0Eff = await recordTrajAndEff('ch-c0', c0Id, {
    gross: 10.0, ortho: 1.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 2 },
    ], // net=2.0, repFail = 6/20 = 0.30
  });
  const c1Eff = await recordTrajAndEff('ch-c1', c1Id, {
    gross: 15.0, ortho: 3.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
    ], // net=7.0 (+5.0), repFail = 2/20 = 0.10 (<= 0.15 and <= 0.10)
  });
  const c2Eff = await recordTrajAndEff('ch-c2', c2Id, {
    gross: 20.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 5.0,
  }); // net=12.0 (+5.0), repFail = 0.0 (<= 0.05 and <= 0.10)
  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:ch-adopt-c1',
    title: 'Chain Adopt c0 -> c1',
    family: chainFam,
    baselineVersionRef: c0Id,
    candidateVersionRef: c1Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: c0Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: c1Eff },
    verdict: 'adopt',
    rationale: 'Chained adopt step 1',
    decidedAt: '2026-07-16T06:00:00.000Z',
    knownAt: '2026-07-16T06:01:00.000Z',
  }, 'independent-evaluator');
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: chainFam, asOf: '2026-07-16T06:05:00.000Z', datasetFamily: FAM }, resCtx())).versionId, c1Id);
  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:ch-adopt-c2',
    title: 'Chain Adopt c1 -> c2',
    family: chainFam,
    baselineVersionRef: c1Id,
    candidateVersionRef: c2Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: c1Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: c2Eff },
    verdict: 'adopt',
    rationale: 'Chained adopt step 2',
    decidedAt: '2026-07-16T06:10:00.000Z',
    knownAt: '2026-07-16T06:11:00.000Z',
  }, 'independent-evaluator');
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: chainFam, asOf: '2026-07-16T06:15:00.000Z', datasetFamily: FAM }, resCtx())).versionId, c2Id);
  // Skipping intermediate baseline (c2 -> c0 directly) must fail closed
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:ch-skip-c0',
      title: 'Invalid Skip Rollback c2 -> c0',
      family: chainFam,
      baselineVersionRef: c0Id,
      candidateVersionRef: c2Id,
      baselineEfficiency: { type: 'ResearchEfficiency', id: c0Eff },
      candidateEfficiency: { type: 'ResearchEfficiency', id: c2Eff },
      verdict: 'rollback',
      rationale: 'Must unwind to exact replaced baseline c1 first',
      decidedAt: '2026-07-16T06:20:00.000Z',
      knownAt: '2026-07-16T06:21:00.000Z',
    }, evalCtx()),
    false,
    'Skipping intermediate baseline in chained rollback (c2 -> c0) must fail closed',
  );
  // Unwind c2 -> c1 -> c0 cleanly!
  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:ch-rb-c2-c1',
    title: 'Chain Rollback c2 -> c1',
    family: chainFam,
    baselineVersionRef: c1Id,
    candidateVersionRef: c2Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: c1Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: c2Eff },
    verdict: 'rollback',
    rationale: 'Chained rollback step 1 (c2 -> c1)',
    decidedAt: '2026-07-16T06:25:00.000Z',
    knownAt: '2026-07-16T06:26:00.000Z',
  }, 'independent-evaluator');
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: chainFam, asOf: '2026-07-16T06:30:00.000Z', datasetFamily: FAM }, resCtx())).versionId, c1Id);
  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:ch-rb-c1-c0',
    title: 'Chain Rollback c1 -> c0',
    family: chainFam,
    baselineVersionRef: c0Id,
    candidateVersionRef: c1Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: c0Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: c1Eff },
    verdict: 'rollback',
    rationale: 'Chained rollback step 2 (c1 -> c0)',
    decidedAt: '2026-07-16T06:35:00.000Z',
    knownAt: '2026-07-16T06:36:00.000Z',
  }, 'independent-evaluator');
  assert.equal((await queries.ResolveActiveResearcherVersion({ family: chainFam, asOf: '2026-07-16T06:40:00.000Z', datasetFamily: FAM }, resCtx())).versionId, c0Id);

  // P0-1 Bi-temporal > 32 GOVERNED transitions (36 transitions = 18 adopt + 18 rollback cycles via RecordImprovementDecision, ZERO statusLedgerJson!)
  const histFam = 'hist36_gov_fam';
  const histV0Id = 'gov:researcher:hist36:v0';
  await applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', {
    ...v0Input,
    versionId: histV0Id,
    title: 'Hist36 Baseline v0',
    family: histFam,
    status: 'active',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
  }, 'independent-evaluator');
  const histBaseEff = await recordTrajAndEff('h36-v0', histV0Id, { gross: 10.0, validCount: 3, falsifiedCount: 5, repFail: 3, ortho: 1.5 });
  const histDecBaseMs = Date.parse('2026-07-17T00:00:00.000Z');
  for (let k = 1; k <= 18; k += 1) {
    const candId = `gov:researcher:hist36:v${k}`;
    const pJson = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', mode: 'v1_good', cycle: k });
    await registerCand(candId, pJson, cleanLineage(), '2026-06-22T00:00:00.000Z', [priorDirId], histFam, histV0Id);
    const candEff = await recordTrajAndEff(`h36-v${k}`, candId, { gross: 15.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 4.5 });
    const adoptAt = new Date(histDecBaseMs + ((k * 2 - 1) * 60_000)).toISOString();
    const rollbackAt = new Date(histDecBaseMs + ((k * 2) * 60_000)).toISOString();
    await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
      ...baseDec,
      decisionId: `gov:dec:h36-adopt-${k}`,
      title: `Hist36 Adopt ${k}`,
      family: histFam,
      baselineVersionRef: histV0Id,
      candidateVersionRef: candId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: histBaseEff },
      candidateEfficiency: { type: 'ResearchEfficiency', id: candEff },
      verdict: 'adopt',
      rationale: `Governed bi-temporal cycle ${k} adopt`,
      decidedAt: adoptAt,
      knownAt: adoptAt,
    }, 'independent-evaluator');
    await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
      ...baseDec,
      decisionId: `gov:dec:h36-rollback-${k}`,
      title: `Hist36 Rollback ${k}`,
      family: histFam,
      baselineVersionRef: histV0Id,
      candidateVersionRef: candId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: histBaseEff },
      candidateEfficiency: { type: 'ResearchEfficiency', id: candEff },
      verdict: 'rollback',
      rationale: `Governed bi-temporal cycle ${k} rollback`,
      decidedAt: rollbackAt,
      knownAt: rollbackAt,
    }, 'independent-evaluator');
  }
  const pitStep15 = await queries.ResolveActiveResearcherVersion(
    { family: histFam, asOf: new Date(histDecBaseMs + 15 * 60_000 + 5000).toISOString(), datasetFamily: FAM },
    resCtx(),
  );
  assert.equal(pitStep15.versionId, 'gov:researcher:hist36:v8', 'Engine bi-temporal PIT query must reconstruct governed transition #15 (v8 active)');
  assert.equal(pitStep15.statusLedgerJson, undefined, 'Zero embedded statusLedgerJson');
  const pitStep36 = await queries.ResolveActiveResearcherVersion(
    { family: histFam, asOf: new Date(histDecBaseMs + 36 * 60_000 + 5000).toISOString(), datasetFamily: FAM },
    resCtx(),
  );
  assert.equal(pitStep36.versionId, histV0Id, 'Engine bi-temporal PIT query must reconstruct governed transition #36 (v0 restored)');

  // =========================================================================
  // P4 Gate-1 Protocol Binding, Complete 3-Seed, Budget/StopReason & Exact Restored Threshold Boundary Regressions
  // =========================================================================
  const FORGED_PROTO = 'f'.repeat(64);
  const protoBindFam = 'p4_proto_bind_unit_fam';
  const pbBaseId = 'gov:researcher:pb:v0';
  await applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', {
    ...v0Input,
    versionId: pbBaseId,
    title: 'Protocol Binding Unit Baseline v0',
    family: protoBindFam,
    status: 'active',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
  }, 'independent-evaluator');

  // 1. Forged/unregistered frozenProtocolDigest -> REJECTED at Trajectory, Efficiency, AND Decision (even when both arms pass the SAME forged digest!)
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:pb-forged-proto', pbBaseId, { frozenProtocolDigest: FORGED_PROTO }), resCtx()),
    false,
    'Forged frozenProtocolDigest must be rejected at CanRecordResearchTrajectory',
  );
  // Also test unregistered task datasetFamily & unregistered seed!
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:pb-bad-seed', pbBaseId, { seed: 'unregistered-seed-999' }), resCtx()),
    false,
    'Unregistered seedId must be rejected at CanRecordResearchTrajectory',
  );
  // Altered budget caps (maxCandidates != 12, trialsPlanned != 8, cpuSecondsCap != 30, wallClockSecondsCap != 45) -> ALL REJECTED!
  for (const [label, override] of [
    ['maxCandidates=10', { maxCandidates: 10 }],
    ['trialsPlanned=6', { trialsPlanned: 6, trialsExecuted: 6, validCount: 3, falsifiedCount: 3 }],
    ['cpuSecondsCap=20', { cpuSecondsCap: 20 }],
    ['wallClockSecondsCap=40', { wallClockSecondsCap: 40 }],
  ]) {
    assert.equal(
      await guards.CanRecordResearchTrajectory(makeTraj(`gov:traj:pb-cap-${label}`, pbBaseId, override), resCtx()),
      false,
      `Altered budget cap (${label}) must be rejected at CanRecordResearchTrajectory`,
    );
  }
  // Strict stopReason completeness: partial completion falsely reporting completed_queue, spoofed candidatesEvaluated, unsubstantiated budget_exhausted / wall_timeout -> ALL REJECTED!
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:pb-partial-completed', pbBaseId, {
      trialsExecuted: 3, validCount: 2, falsifiedCount: 1, preEval: 2, candidatesEvaluated: 5, repFail: 0, stopReason: 'completed_queue',
    }), resCtx()),
    false,
    'Partial completion falsely claiming stopReason=completed_queue must be rejected',
  );
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:pb-spoofed-candeval', pbBaseId, {
      trialsExecuted: 3, validCount: 2, falsifiedCount: 1, preEval: 2, candidatesEvaluated: 12, repFail: 0, stopReason: 'completed_queue',
    }), resCtx()),
    false,
    'Spoofed candidatesEvaluated != trialsExecuted + preEvalEliminatedCount must be rejected',
  );
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:pb-fake-budget-ex', pbBaseId, {
      trialsExecuted: 3, validCount: 2, falsifiedCount: 1, preEval: 2, candidatesEvaluated: 5, cpuUsed: 5.0, repFail: 0, stopReason: 'budget_exhausted',
    }), resCtx()),
    false,
    'Unsubstantiated budget_exhausted with low CPU and unfinished trials must be rejected',
  );
  assert.equal(
    await guards.CanRecordResearchTrajectory(makeTraj('gov:traj:pb-fake-wall-to', pbBaseId, {
      trialsExecuted: 3, validCount: 2, falsifiedCount: 1, preEval: 2, candidatesEvaluated: 5, wallUsed: 10.0, repFail: 0, stopReason: 'wall_timeout',
    }), resCtx()),
    false,
    'Unsubstantiated wall_timeout with wallClockUsed < cap - 0.25 must be rejected',
  );

  // 2. Missing seeds (1/3 seeds, 2/3 seeds, duplicate seed) -> REJECTED at CanRecordResearchEfficiency!
  const pbBaseEffId = await recordTrajAndEff('pb-base', pbBaseId, {
    gross: 10.0, ortho: 1.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 2 },
    ], // net=2.0, repFail=6/20=0.30, wall=36.0
  });
  const pbBaseEffDoc = (await g.objects.read({ type: 'ResearchEfficiency', id: pbBaseEffId })).properties;
  const pbBaseTrajs = JSON.parse(pbBaseEffDoc.trajectoryRefsJson);
  assert.equal(
    await guards.CanRecordResearchEfficiency({
      ...pbBaseEffDoc,
      efficiencyId: 'gov:eff:pb-1seed',
      trajectoryRefsJson: JSON.stringify([pbBaseTrajs[0]]),
      seedCount: 1,
      totalTrialsExecuted: 8,
    }, evalCtx()),
    false,
    '1/3 seeds must be rejected at CanRecordResearchEfficiency',
  );
  assert.equal(
    await guards.CanRecordResearchEfficiency({
      ...pbBaseEffDoc,
      efficiencyId: 'gov:eff:pb-2seeds',
      trajectoryRefsJson: JSON.stringify(pbBaseTrajs.slice(0, 2)),
      seedCount: 2,
      totalTrialsExecuted: 16,
    }, evalCtx()),
    false,
    '2/3 seeds must be rejected at CanRecordResearchEfficiency',
  );
  assert.equal(
    await guards.CanRecordResearchEfficiency({
      ...pbBaseEffDoc,
      efficiencyId: 'gov:eff:pb-dup-seed',
      trajectoryRefsJson: JSON.stringify([pbBaseTrajs[0], pbBaseTrajs[0], pbBaseTrajs[1]]),
      seedCount: 3,
    }, evalCtx()),
    false,
    'Duplicate seed trajectoryRefs must be rejected at CanRecordResearchEfficiency',
  );
  assert.equal(
    await guards.CanRecordResearchEfficiency({
      ...pbBaseEffDoc,
      efficiencyId: 'gov:eff:pb-forged-proto-eff',
      frozenProtocolDigest: FORGED_PROTO,
    }, evalCtx()),
    false,
    'Forged frozenProtocolDigest must be rejected at CanRecordResearchEfficiency',
  );

  // Defense-in-depth at CanRecordImprovementDecision: even if two arms spoofed the SAME forged protocol digest OR SAME altered budget cap directly in storage -> REJECTED!
  const pbCandSpoofId = 'gov:researcher:pb:v1-spoof';
  await registerCand(pbCandSpoofId, polV1Good, cleanLineage(), '2026-06-22T00:00:00.000Z', [priorDirId], protoBindFam, pbBaseId);
  const pbCandGoodEffId = await recordTrajAndEff('pb-cand-good', pbCandSpoofId, {
    gross: 15.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 3.0,
  });
  const pbCandGoodEffDoc = (await g.objects.read({ type: 'ResearchEfficiency', id: pbCandGoodEffId })).properties;
  await g.objects.create({ type: 'ResearchEfficiency', id: 'gov:eff:pb-forged-base' }, { ...pbBaseEffDoc, efficiencyId: 'gov:eff:pb-forged-base', frozenProtocolDigest: FORGED_PROTO });
  await g.objects.create({ type: 'ResearchEfficiency', id: 'gov:eff:pb-forged-cand' }, { ...pbCandGoodEffDoc, efficiencyId: 'gov:eff:pb-forged-cand', frozenProtocolDigest: FORGED_PROTO });
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:pb-both-forged-proto',
      title: 'Both Arms Same Forged Protocol Digest',
      family: protoBindFam,
      frozenProtocolDigest: FORGED_PROTO,
      baselineVersionRef: pbBaseId,
      candidateVersionRef: pbCandSpoofId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: 'gov:eff:pb-forged-base' },
      candidateEfficiency: { type: 'ResearchEfficiency', id: 'gov:eff:pb-forged-cand' },
      verdict: 'adopt',
      rationale: 'Must fail closed even when both arms submit identical forged protocol digest',
    }, evalCtx()),
    false,
    'Both arms passing SAME forged frozenProtocolDigest must fail closed at CanRecordImprovementDecision',
  );
  await g.objects.create({ type: 'ResearchEfficiency', id: 'gov:eff:pb-altcap-base' }, { ...pbBaseEffDoc, efficiencyId: 'gov:eff:pb-altcap-base', maxCandidatesPerSeed: 10 });
  await g.objects.create({ type: 'ResearchEfficiency', id: 'gov:eff:pb-altcap-cand' }, { ...pbCandGoodEffDoc, efficiencyId: 'gov:eff:pb-altcap-cand', maxCandidatesPerSeed: 10 });
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:pb-both-alt-cap',
      title: 'Both Arms Same Altered Budget Cap',
      family: protoBindFam,
      baselineVersionRef: pbBaseId,
      candidateVersionRef: pbCandSpoofId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: 'gov:eff:pb-altcap-base' },
      candidateEfficiency: { type: 'ResearchEfficiency', id: 'gov:eff:pb-altcap-cand' },
      verdict: 'adopt',
      rationale: 'Must fail closed even when both arms alter maxCandidatesPerSeed identically',
    }, evalCtx()),
    false,
    'Both arms changing SAME budget cap must fail closed at CanRecordImprovementDecision',
  );

  // 3. Failed trajectory (stopReason='fail_closed_gate_error') honestly recorded in 3-seed efficiency (incompleteOrFailedSeedCount=1) -> REJECTED on adopt, ALLOWED on reject!
  const pbCandFailSampleId = 'gov:researcher:pb:v1-fail-sample';
  await registerCand(pbCandFailSampleId, polV1Good, cleanLineage(), '2026-06-22T00:05:00.000Z', [priorDirId], protoBindFam, pbBaseId);
  const pbFailSampleEffId = await recordTrajAndEff('pb-fail-sample', pbCandFailSampleId, {
    perSeed: [
      { gross: 20.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 5.0, stopReason: 'completed_queue' },
      { gross: 20.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 5.0, stopReason: 'completed_queue' },
      { gross: 0.0, fee: 0.0, slip: 0.0, trialsExecuted: 0, validCount: 0, falsifiedCount: 0, preEval: 0, candidatesEvaluated: 0, repFail: 0, cpuUsed: 0.0, wallUsed: 0.0, ortho: 0.0, stopReason: 'fail_closed_gate_error' },
    ],
  });
  const pbFailEffStored = (await g.objects.read({ type: 'ResearchEfficiency', id: pbFailSampleEffId })).properties;
  assert.equal(pbFailEffStored.incompleteOrFailedSeedCount, 1, 'Efficiency must accurately track incompleteOrFailedSeedCount=1');
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:pb-adopt-fail-sample',
      title: 'Adopt Candidate With Failed Seed Sample',
      family: protoBindFam,
      baselineVersionRef: pbBaseId,
      candidateVersionRef: pbCandFailSampleId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: pbBaseEffId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: pbFailSampleEffId },
      verdict: 'adopt',
      rationale: 'Must reject adopt when any seed ended in fail_closed_gate_error',
    }, evalCtx()),
    false,
    'Candidate with fail_closed_gate_error seed must fail closed on adopt',
  );
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:pb-reject-fail-sample',
      title: 'Reject Candidate With Failed Seed Sample',
      family: protoBindFam,
      baselineVersionRef: pbBaseId,
      candidateVersionRef: pbCandFailSampleId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: pbBaseEffId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: pbFailSampleEffId },
      verdict: 'reject',
      rationale: 'Honestly reject candidate containing a failed seed',
    }, evalCtx()),
    true,
    'Candidate with fail_closed_gate_error seed may still be honestly rejected',
  );

  // 4. Exact Restored Unrelaxed Threshold Boundary Tests (direct evaluator AND full guarded CanRecordImprovementDecision!)
  const mkEffRow = (net, rep, wall, ortho = 2.0, yieldV = 0.5, seeds = 3, trials = 18, inc = 0) => ({
    seedCount: seeds,
    totalTrialsExecuted: trials,
    incompleteOrFailedSeedCount: inc,
    validYieldPerTrial: yieldV,
    meanNetReturnBps: net,
    meanOrthogonalizedIncrementalNetBps: ortho,
    repeatedFailureRate: rep,
    totalWallClockSeconds: wall,
  });
  // Direct exact decimal boundary matrix:
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(-5.0, 0.20, 30.0), mkEffRow(0.0, 0.10, 30.0)).ok, false, 'candNet === 0.0 must FAIL');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(-5.0, 0.20, 30.0), mkEffRow(0.01, 0.10, 30.0)).ok, true, 'candNet === 0.01 must PASS');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.20, 30.0), mkEffRow(5.99, 0.10, 30.0)).ok, false, 'netLift === 4.99 must FAIL');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.20, 30.0), mkEffRow(6.00, 0.10, 30.0)).ok, true, 'netLift === 5.00 must PASS');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.30, 30.0), mkEffRow(7.0, 0.15, 30.0)).ok, false, 'base=0.30, cand=0.15 (>0.10) must FAIL');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.30, 30.0), mkEffRow(7.0, 0.10, 30.0)).ok, true, 'base=0.30, cand=0.10 must PASS');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.16, 30.0), mkEffRow(7.0, 0.09, 30.0)).ok, false, 'base=0.16, cand=0.09 (>0.08) must FAIL');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.16, 30.0), mkEffRow(7.0, 0.08, 30.0)).ok, true, 'base=0.16, cand=0.08 must PASS');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.20, 30.0), mkEffRow(7.0, 0.1001, 30.0)).ok, false, 'base=0.20, cand=0.1001 must FAIL');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.20, 30.0), mkEffRow(7.0, 0.10, 30.0)).ok, true, 'base=0.20, cand=0.10 must PASS');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.0, 30.0), mkEffRow(7.0, 0.0, 30.0)).ok, true, 'base=0.0, cand=0.0 must PASS');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.20, 30.0), mkEffRow(7.0, 0.10, 33.003)).ok, false, 'wallClockRatio === 1.1001 must FAIL');
  assert.equal(evaluateP4AdoptionThresholds(mkEffRow(1.0, 0.20, 30.0), mkEffRow(7.0, 0.10, 33.0)).ok, true, 'wallClockRatio === 1.10 must PASS');

  // Guard-level CanRecordImprovementDecision boundary proofs with real 3-seed trajectories!
  const bndCandId = 'gov:researcher:pb:v1-bnd';
  await registerCand(bndCandId, polV1Good, cleanLineage(), '2026-06-22T00:10:00.000Z', [priorDirId], protoBindFam, pbBaseId);
  const bndNegBaseEff = await recordTrajAndEff('pb-bnd-negbase', pbBaseId, {
    gross: 3.0, ortho: 0.0, wallUsed: 10.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 1 },
    ], // net=-5.0, repFail=4/20=0.20, wall=30.0
  });
  const bndZeroNetEff = await recordTrajAndEff('pb-bnd-zeronet', bndCandId, {
    gross: 8.0, ortho: 0.0, wallUsed: 10.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
    ], // net=0.0, lift=+5.0, repFail=2/20=0.10, wall=30.0
  });
  const bndPos001Eff = await recordTrajAndEff('pb-bnd-pos001', bndCandId, {
    gross: 8.01, ortho: 0.0, wallUsed: 10.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
    ], // net=0.01, lift=+5.01, repFail=2/20=0.10, wall=30.0
  });
  const bndLiftBaseEff = await recordTrajAndEff('pb-bnd-liftbase', pbBaseId, {
    gross: 9.0, ortho: 1.0, wallUsed: 10.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 2 },
    ], // net=1.0, repFail=6/20=0.30, wall=30.0
  });
  const bndLift499Eff = await recordTrajAndEff('pb-bnd-lift499', bndCandId, {
    gross: 13.99, ortho: 1.0, wallUsed: 10.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
    ], // net=5.99, lift=4.99 -> FAIL
  });
  const bndLift500Eff = await recordTrajAndEff('pb-bnd-lift500', bndCandId, {
    gross: 14.0, ortho: 1.0, wallUsed: 10.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
    ], // net=6.00, lift=5.00 -> PASS
  });
  const bndRep015Eff = await recordTrajAndEff('pb-bnd-rep015', bndCandId, {
    gross: 14.0, ortho: 1.0, wallUsed: 10.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 1 },
    ], // repFail=3/20=0.15 (halved vs 0.30, but > 0.10) -> FAIL
  });
  const bndWall11001Eff = await recordTrajAndEff('pb-bnd-wall11001', bndCandId, {
    gross: 14.0, ortho: 1.0, wallUsed: 11.001,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
    ], // wall=33.003/30.0=1.1001 -> FAIL
  });
  const bndWall11000Eff = await recordTrajAndEff('pb-bnd-wall11000', bndCandId, {
    gross: 14.0, ortho: 1.0, wallUsed: 11.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
    ], // wall=33.0/30.0=1.10 -> PASS
  });
  for (const [label, bEff, cEff, expectedOk] of [
    ['candNet=0.0 FAIL', bndNegBaseEff, bndZeroNetEff, false],
    ['candNet=0.01 PASS', bndNegBaseEff, bndPos001Eff, true],
    ['netLift=4.99 FAIL', bndLiftBaseEff, bndLift499Eff, false],
    ['netLift=5.00 PASS', bndLiftBaseEff, bndLift500Eff, true],
    ['baseRep=0.30 candRep=0.15 FAIL', bndLiftBaseEff, bndRep015Eff, false],
    ['wallRatio=1.1001 FAIL', bndLiftBaseEff, bndWall11001Eff, false],
    ['wallRatio=1.10 PASS', bndLiftBaseEff, bndWall11000Eff, true],
  ]) {
    assert.equal(
      await guards.CanRecordImprovementDecision({
        ...baseDec,
        decisionId: `gov:dec:pb-bnd-${label.replace(/[^a-z0-9]/gi, '-')}`,
        title: `Boundary ${label}`,
        family: protoBindFam,
        baselineVersionRef: pbBaseId,
        candidateVersionRef: bndCandId,
        baselineEfficiency: { type: 'ResearchEfficiency', id: bEff },
        candidateEfficiency: { type: 'ResearchEfficiency', id: cEff },
        verdict: 'adopt',
        rationale: `Boundary check: ${label}`,
      }, evalCtx()),
      expectedOk,
      `CanRecordImprovementDecision boundary ${label}`,
    );
  }

  // =========================================================================
  // PR #192 Codex 4-Thread Regressions (Threads 1, 2, 3 — Thread 4 in Python)
  // =========================================================================

  // Codex Thread 1 (5077799783): Bi-temporal version transition timestamp synchronized with decision knowledge time
  const t1Fam = 'codex_t1_bitemp_fam';
  const t1V0Id = 'gov:researcher:codex-t1:v0';
  const t1V1Id = 'gov:researcher:codex-t1:v1';
  await applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', {
    ...v0Input,
    versionId: t1V0Id,
    title: 'Codex T1 Base v0',
    family: t1Fam,
    status: 'active',
  }, 'independent-evaluator');
  await registerCand(t1V1Id, polV1Good, cleanLineage(), '2026-06-22T00:00:00.000Z', [priorDirId], t1Fam, t1V0Id);
  const t1BaseEff = await recordTrajAndEff('codex-t1-base', t1V0Id, { gross: 10.0, validCount: 3, falsifiedCount: 5, repFail: 3, ortho: 1.5 });
  const t1CandEff = await recordTrajAndEff('codex-t1-cand', t1V1Id, { gross: 15.0, validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0, ortho: 4.5 });

  // knownAt < decidedAt must fail closed
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:codex-t1-known-before-decided',
      title: 'Codex T1 knownAt < decidedAt',
      family: t1Fam,
      baselineVersionRef: t1V0Id,
      candidateVersionRef: t1V1Id,
      baselineEfficiency: { type: 'ResearchEfficiency', id: t1BaseEff },
      candidateEfficiency: { type: 'ResearchEfficiency', id: t1CandEff },
      verdict: 'adopt',
      rationale: 'Must reject knownAt < decidedAt',
      decidedAt: '2026-07-16T04:01:00.000Z',
      knownAt: '2026-07-16T04:00:00.000Z',
    }, evalCtx()),
    false,
    'Codex Thread 1: knownAt < decidedAt must fail closed',
  );

  // Adopt with decidedAt = 04:00, knownAt = 04:01 -> transition must become visible at 04:01, NOT 04:00!
  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:codex-t1-adopt',
    title: 'Codex T1 Adopt (decidedAt < knownAt)',
    family: t1Fam,
    baselineVersionRef: t1V0Id,
    candidateVersionRef: t1V1Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: t1BaseEff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: t1CandEff },
    verdict: 'adopt',
    rationale: 'Adopt with decidedAt=04:00 and knownAt=04:01',
    decidedAt: '2026-07-16T04:00:00.000Z',
    knownAt: '2026-07-16T04:01:00.000Z',
  }, 'independent-evaluator');

  for (const [label, asOf, expectVer, expectHasAdopt] of [
    ['adopt asOf < decidedAt', '2026-07-16T03:59:59.000Z', t1V0Id, false],
    ['adopt asOf === decidedAt', '2026-07-16T04:00:00.000Z', t1V0Id, false],
    ['adopt decidedAt < asOf < knownAt', '2026-07-16T04:00:30.000Z', t1V0Id, false],
    ['adopt asOf === knownAt', '2026-07-16T04:01:00.000Z', t1V1Id, true],
    ['adopt asOf > knownAt', '2026-07-16T04:02:00.000Z', t1V1Id, true],
  ]) {
    const resolved = await queries.ResolveActiveResearcherVersion({ family: t1Fam, asOf, datasetFamily: FAM }, resCtx());
    const st = await queries.QueryResearcherImprovementStatus({ family: t1Fam, asOf, datasetFamily: FAM }, resCtx());
    assert.equal(resolved.versionId, expectVer, `Codex Thread 1 ResolveActive (${label})`);
    assert.equal(st.activeVersion?.versionId, expectVer, `Codex Thread 1 Status.activeVersion (${label})`);
    assert.equal(st.decisions.some((d) => d.decisionId === 'gov:dec:codex-t1-adopt'), expectHasAdopt, `Codex Thread 1 Status.decisions (${label})`);
  }

  // Backdating rollback decidedAt before prior adopt knownAt (04:00:30 <= 04:01:00) must fail closed!
  assert.equal(
    await guards.CanRecordImprovementDecision({
      ...baseDec,
      decisionId: 'gov:dec:codex-t1-backdate-rb',
      title: 'Codex T1 Backdated Rollback Before Adopt knownAt',
      family: t1Fam,
      baselineVersionRef: t1V0Id,
      candidateVersionRef: t1V1Id,
      baselineEfficiency: { type: 'ResearchEfficiency', id: t1BaseEff },
      candidateEfficiency: { type: 'ResearchEfficiency', id: t1CandEff },
      verdict: 'rollback',
      rationale: 'Must reject rollback backdated before prior adopt knownAt',
      decidedAt: '2026-07-16T04:00:30.000Z',
      knownAt: '2026-07-16T04:02:00.000Z',
    }, evalCtx()),
    false,
    'Codex Thread 1: rollback backdated before prior adopt knownAt must fail closed',
  );

  // Rollback with decidedAt = 05:00, knownAt = 05:01 -> verify all 5 boundary points!
  await applyGuarded('CanRecordImprovementDecision', 'RecordImprovementDecision', {
    ...baseDec,
    decisionId: 'gov:dec:codex-t1-rollback',
    title: 'Codex T1 Rollback (decidedAt < knownAt)',
    family: t1Fam,
    baselineVersionRef: t1V0Id,
    candidateVersionRef: t1V1Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: t1BaseEff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: t1CandEff },
    verdict: 'rollback',
    rationale: 'Rollback with decidedAt=05:00 and knownAt=05:01',
    decidedAt: '2026-07-16T05:00:00.000Z',
    knownAt: '2026-07-16T05:01:00.000Z',
  }, 'independent-evaluator');

  for (const [label, asOf, expectVer, expectHasRb] of [
    ['rollback asOf < decidedAt', '2026-07-16T04:59:59.000Z', t1V1Id, false],
    ['rollback asOf === decidedAt', '2026-07-16T05:00:00.000Z', t1V1Id, false],
    ['rollback decidedAt < asOf < knownAt', '2026-07-16T05:00:30.000Z', t1V1Id, false],
    ['rollback asOf === knownAt', '2026-07-16T05:01:00.000Z', t1V0Id, true],
    ['rollback asOf > knownAt', '2026-07-16T05:02:00.000Z', t1V0Id, true],
  ]) {
    const resolved = await queries.ResolveActiveResearcherVersion({ family: t1Fam, asOf, datasetFamily: FAM }, resCtx());
    const st = await queries.QueryResearcherImprovementStatus({ family: t1Fam, asOf, datasetFamily: FAM }, resCtx());
    assert.equal(resolved.versionId, expectVer, `Codex Thread 1 ResolveActive (${label})`);
    assert.equal(st.activeVersion?.versionId, expectVer, `Codex Thread 1 Status.activeVersion (${label})`);
    assert.equal(st.decisions.some((d) => d.decisionId === 'gov:dec:codex-t1-rollback'), expectHasRb, `Codex Thread 1 Status.decisions (${label})`);
  }

  // Codex Thread 2 (5077799794): Cross-seed cumulativeTrialsDenominator accounting
  const mkCumTrajs = (prefix, cums, timings = null) => CANONICAL_SEEDS.map((seed, idx) => {
    const base = makeTraj(`gov:traj:${prefix}-s${idx + 1}`, t1V1Id, {
      seed,
      gross: 15.0,
      validCount: 6,
      falsifiedCount: 2,
      preEval: 4,
      repFail: 0,
      ortho: 4.5,
      cumTrials: cums[idx],
    });
    if (timings) {
      base.startedAt = timings[idx].startedAt;
      base.completedAt = timings[idx].completedAt;
      base.knownAt = timings[idx].knownAt;
    }
    return base;
  });

  // Valid prior=0 (8, 16, 24) and valid non-zero prior=16 (24, 32, 40)
  const t2ZeroPrior = recomputeResearchEfficiencyFromTrajectories(mkCumTrajs('t2-z', [8, 16, 24]), CANONICAL_P4_PROTOCOL_SPEC);
  assert.equal(t2ZeroPrior.ok, true);
  assert.equal(t2ZeroPrior.metrics.totalTrialsExecuted, 24);
  assert.equal(t2ZeroPrior.metrics.cumulativeTrialsDenominator, 24);

  const t2NonZeroTrajs = mkCumTrajs('t2-nz', [24, 32, 40]);
  for (const t of t2NonZeroTrajs) {
    await applyGuarded('CanRecordResearchTrajectory', 'RecordResearchTrajectory', t, 'research-agent');
  }
  const t2NonZeroRecomp = recomputeResearchEfficiencyFromTrajectories(t2NonZeroTrajs, CANONICAL_P4_PROTOCOL_SPEC);
  assert.equal(t2NonZeroRecomp.ok, true);
  assert.equal(t2NonZeroRecomp.metrics.totalTrialsExecuted, 24);
  assert.equal(t2NonZeroRecomp.metrics.cumulativeTrialsDenominator, 40);
  await applyGuarded('CanRecordResearchEfficiency', 'RecordResearchEfficiency', {
    efficiencyId: 'gov:eff:codex-t2-nonzero-prior',
    title: 'Codex T2 Non-Zero Prior (24, 32, 40)',
    studyRef: studyId,
    researcherVersionRef: t1V1Id,
    datasetFamily: FAM,
    benchmarkId: 'unit-bench-1',
    frozenProtocolDigest: PROTOCOL_DIGEST,
    trajectoryRefsJson: JSON.stringify(t2NonZeroTrajs.map((t) => t.trajectoryId).sort()),
    evalSplitRef: unseenSplitId,
    datasetSourceDigest: SOURCE_UNSEEN,
    evalCoverageFrom: t2NonZeroRecomp.metrics.evalCoverageFrom,
    evalCoverageTo: t2NonZeroRecomp.metrics.evalCoverageTo,
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    maxCandidatesPerSeed: t2NonZeroRecomp.metrics.maxCandidatesPerSeed,
    trialsPlannedPerSeed: t2NonZeroRecomp.metrics.trialsPlannedPerSeed,
    cpuSecondsCapPerSeed: t2NonZeroRecomp.metrics.cpuSecondsCapPerSeed,
    wallClockSecondsCapPerSeed: t2NonZeroRecomp.metrics.wallClockSecondsCapPerSeed,
    incompleteOrFailedSeedCount: 0,
    seedCount: 3,
    totalTrialsExecuted: 24,
    validYieldPerTrial: t2NonZeroRecomp.metrics.validYieldPerTrial,
    validYieldPerCpuSec: t2NonZeroRecomp.metrics.validYieldPerCpuSec,
    repeatedFailureRate: t2NonZeroRecomp.metrics.repeatedFailureRate,
    preEvalWasteRate: t2NonZeroRecomp.metrics.preEvalWasteRate,
    meanNetReturnBps: t2NonZeroRecomp.metrics.meanNetReturnBps,
    meanOrthogonalizedIncrementalNetBps: t2NonZeroRecomp.metrics.meanOrthogonalizedIncrementalNetBps,
    totalCpuSeconds: t2NonZeroRecomp.metrics.totalCpuSeconds,
    totalWallClockSeconds: t2NonZeroRecomp.metrics.totalWallClockSeconds,
    cumulativeTrialsDenominator: 40,
    evaluatedAt: '2026-07-16T02:00:00.000Z',
    knownAt: '2026-07-16T02:01:00.000Z',
  }, 'independent-evaluator');

  // Invalid cross-seed cumulativeTrialsDenominator cases: reset (8,8,8), regression (8,16,12), partial overlap (8,14,22), chronological backwards!
  for (const [caseTag, badCums, timings, expectedReason] of [
    ['reset-8-8-8', [8, 8, 8], null, 'cumulative_trials_overlap_or_reset'],
    ['regression-8-16-12', [8, 16, 12], null, 'cumulative_trials_overlap_or_reset'],
    ['partial-overlap-8-14-22', [8, 14, 22], null, 'cumulative_trials_overlap_or_reset'],
    ['chrono-backwards-24-16-8', [24, 16, 8], [
      { startedAt: '2026-07-16T01:00:00.000Z', completedAt: '2026-07-16T01:05:00.000Z', knownAt: '2026-07-16T01:06:00.000Z' },
      { startedAt: '2026-07-16T01:06:00.000Z', completedAt: '2026-07-16T01:10:00.000Z', knownAt: '2026-07-16T01:11:00.000Z' },
      { startedAt: '2026-07-16T01:11:00.000Z', completedAt: '2026-07-16T01:15:00.000Z', knownAt: '2026-07-16T01:16:00.000Z' },
    ], 'cumulative_trials_chronological_regression'],
  ]) {
    const badTrajs = mkCumTrajs(`t2-${caseTag}`, badCums, timings);
    const r = recomputeResearchEfficiencyFromTrajectories(badTrajs, CANONICAL_P4_PROTOCOL_SPEC);
    assert.equal(r.ok, false, `Codex Thread 2 (${caseTag}) must fail recompute`);
    assert.equal(r.reason, expectedReason, `Codex Thread 2 (${caseTag}) reason`);
    for (const bt of badTrajs) {
      await applyGuarded('CanRecordResearchTrajectory', 'RecordResearchTrajectory', bt, 'research-agent');
    }
    assert.equal(
      await guards.CanRecordResearchEfficiency({
        efficiencyId: `gov:eff:codex-t2-${caseTag}`,
        title: `Codex T2 Reject ${caseTag}`,
        studyRef: studyId,
        researcherVersionRef: t1V1Id,
        datasetFamily: FAM,
        benchmarkId: 'unit-bench-1',
        frozenProtocolDigest: PROTOCOL_DIGEST,
        trajectoryRefsJson: JSON.stringify(badTrajs.map((t) => t.trajectoryId).sort()),
        evalSplitRef: unseenSplitId,
        datasetSourceDigest: SOURCE_UNSEEN,
        evalCoverageFrom: '2026-07-01T00:00:00.000Z',
        evalCoverageTo: '2026-07-15T00:00:00.000Z',
        evalLabelHorizonHours: 24,
        evalPurgeHours: 24,
        maxCandidatesPerSeed: 12,
        trialsPlannedPerSeed: 8,
        cpuSecondsCapPerSeed: 30,
        wallClockSecondsCapPerSeed: 45,
        incompleteOrFailedSeedCount: 0,
        seedCount: 3,
        totalTrialsExecuted: 24,
        validYieldPerTrial: 0.75,
        validYieldPerCpuSec: 0.6,
        repeatedFailureRate: 0,
        preEvalWasteRate: 0.333333,
        meanNetReturnBps: 7,
        meanOrthogonalizedIncrementalNetBps: 4.5,
        totalCpuSeconds: 30,
        totalWallClockSeconds: 36,
        cumulativeTrialsDenominator: Math.max(...badCums),
        evaluatedAt: '2026-07-16T02:00:00.000Z',
        knownAt: '2026-07-16T02:01:00.000Z',
      }, evalCtx()),
      false,
      `Codex Thread 2: CanRecordResearchEfficiency must reject ${caseTag}`,
    );
  }

  // Codex Thread 3 (5077799803): Empty family must reject candidate-first (prevents bricking family)
  const t3Fam = 'codex_t3_empty_fam';
  const t3CandFirst = {
    versionId: 'gov:researcher:codex-t3:cand-first',
    title: 'Codex T3 Candidate First In Empty Family',
    family: t3Fam,
    status: 'candidate',
    policySpecJson: polV1Good,
    configDigest: computeResearcherConfigDigest(polV1Good),
    codeCommitSha: v0Input.codeCommitSha,
    codeDigest: v0Input.codeDigest,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: cleanLineage(),
    createdAt: '2026-06-21T00:00:00.000Z',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
    updatedAt: '2026-06-21T00:00:00.000Z',
  };
  assert.equal(await guards.CanRegisterResearcherVersion(t3CandFirst, evalCtx()), false, 'Codex Thread 3: candidate-first in empty family must be rejected');
  assert.equal(await guards.CanRegisterResearcherVersion({ ...t3CandFirst, versionId: 'gov:researcher:codex-t3:ret-first', status: 'retired' }, evalCtx()), false, 'Codex Thread 3: retired-first in empty family must be rejected');
  assert.equal(await guards.CanRegisterResearcherVersion({ ...t3CandFirst, versionId: 'gov:researcher:codex-t3:act-nz', status: 'active' }, evalCtx()), false, 'Codex Thread 3: non-zero-prior active in empty family must be rejected');

  // Family remains unbricked: valid zero-prior active baseline succeeds, idempotent replay succeeds, mutated replay fails!
  const t3V0 = {
    ...v0Input,
    versionId: 'gov:researcher:codex-t3:v0',
    title: 'Codex T3 Active Zero-Prior Baseline',
    family: t3Fam,
    status: 'active',
  };
  await applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', t3V0, 'independent-evaluator');
  assert.equal(await guards.CanRegisterResearcherVersion(t3V0, evalCtx()), true, 'Codex Thread 3: exact idempotent replay of baseline v0 must succeed');
  assert.equal(await guards.CanRegisterResearcherVersion({ ...t3V0, title: 'Mutated Title' }, evalCtx()), false, 'Codex Thread 3: mutated replay of baseline v0 must fail');
  assert.equal(await guards.CanRegisterResearcherVersion({ ...t3V0, versionId: 'gov:researcher:codex-t3:v0-second' }, evalCtx()), false, 'Codex Thread 3: second active version in family must fail');
  await applyGuarded('CanRegisterResearcherVersion', 'RegisterResearcherVersion', {
    ...t3CandFirst,
    versionId: 'gov:researcher:codex-t3:v1',
    parentVersionRef: t3V0.versionId,
  }, 'independent-evaluator');
});

test('Historical verification survives a rejected paper recheck, missing references and mismatched observations', async () => {
  const { handlers } = register();
  const inspect = handlers.get('InspectResearchDecision');
  const d = {
    id: 'dec:old', decisionKind: 'ResearchDecisionLoop', state: 'verified',
    release: 'f'.repeat(64), observationRef: 'obs:paper',
  };
  const o = { decisionId: d.id, id: d.observationRef, mandateRef: 'paper', metrics: { netPnl: 12 } };
  const run = (decision, observation) => inspect({ decisionId: d.id }, mockGraph({
    'DecisionLog:dec:old': decision,
    ...(observation ? { 'DecisionObservation:obs:paper': observation } : {}),
  }));
  assert.deepEqual(await run(d, o), {
    status: 'available', recordedState: 'verified', approvalRelease: d.release, currentVerified: false,
    feedbackEligible: false, assessment: 'insufficient', reason: 'unlinked_paper_or_trading_pnl_rejected',
  });
  assert.equal((await run({ ...d, observationRef: undefined }, o)).reason, 'missing_observation_ref');
  assert.equal((await run(d)).reason, 'observation_unavailable');
  assert.equal((await run(d, { ...o, decisionId: 'dec:other' })).reason, 'observation_decision_mismatch');
  assert.equal((await run(d, { decisionId: d.id, observationDomain: 'research_evaluation' })).reason,
    'study_linkage_missing_or_mismatch');
  assert.equal((await inspect({ decisionId: 'missing' }, mockGraph())).status, 'unavailable');
});

test('Evaluation purpose never derives independence from a conclusion or a role and never reads marked rows', async () => {
  const inspect = register().handlers.get('InspectEvaluationReport');
  const info = { dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [], studyRef: 's' };
  const base = {
    ...info, reportId: 'e', evaluatorRole: 'independent-evaluator', conclusion: 'meets_objectives',
    metrics: { grossReturnBps: 500 }, title: 'do not echo',
  };
  const run = async (changes = {}, split = {}) => {
    const g = mockGraph({
      'EvaluationReport:e': { ...base, ...changes },
      'ValidationSplit:v': { ...info, splitId: 'v', frozen: true, role: 'validation', ...split },
    });
    const result = await inspect({ reportId: 'e' }, g);
    assert.equal(result.feedbackEligible, false);
    assert.doesNotMatch(JSON.stringify(result), /500|do not echo|SEALED_HOLDOUT/);
    assert.deepEqual(g.markedRowsRead, []);
    return result;
  };
  assert.equal((await run()).kind, 'unclassified');
  assert.equal((await run({ splitRef: 'v' })).kind, 'validation');
  assert.equal((await run({ splitRef: 'v' }, { studyRef: 't' })).reason, 'split_study_mismatch');
  assert.equal((await run({ splitRef: 'v' }, { role: 'train', frozen: false })).reason, 'split_not_frozen');
  assert.equal((await run({ splitRef: 'v' }, { role: 'train' })).kind, 'train');
  assert.equal((await run({ protocolVersion: 'monday.nba_shock_oag_summary.v1' })).kind, 'diagnostic');
  const attestation = { programRef: 'p', sealedEvaluationHash: 'a'.repeat(64) };
  assert.equal((await run(attestation)).kind, 'sealed_attestation');
  assert.equal((await run({ ...attestation, evaluatorRole: 'research-agent' })).kind, 'unclassified');
  assert.equal((await run({ ...attestation, splitRef: 'v' })).kind, 'unclassified');
  assert.equal((await run({ markings: ['SEALED_HOLDOUT'] })).status, 'unavailable');
  assert.equal((await run({ splitRef: 'v' }, { markings: ['FOLD_VALIDATION'] })).reason, 'split_unavailable');
});

test('P4 upgrade baseline extractor auto-fetches pinned baseline inside a depth=1 shallow clone, preserves all 6 unmodified files, and fails closed on unreachable SHA', async () => {
  const { execFileSync, spawnSync } = await import('node:child_process');
  const { createHash } = await import('node:crypto');
  const { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const {
    EXPECTED_V3_PACKAGE_FILES,
    extractUnmodifiedBaselinePackage,
  } = await import('../../research-pipeline/v3-rsi/p4-researcher-v3-client.mjs');

  const scratch = mkdtempSync(join(tmpdir(), 'p4-shallow-unit-'));
  const originRepo = join(scratch, 'origin-repo');
  const shallowRepo = join(scratch, 'shallow-depth1');
  const outDir = join(scratch, 'extracted-baseline');
  const git = (cwd, args) => execFileSync('git', ['-C', cwd, ...args], {
    encoding: 'utf8',
    env: {
      ...process.env,
      GIT_AUTHOR_NAME: 'Test',
      GIT_AUTHOR_EMAIL: 'test@example.invalid',
      GIT_COMMITTER_NAME: 'Test',
      GIT_COMMITTER_EMAIL: 'test@example.invalid',
    },
  }).trim();

  try {
    mkdirSync(join(originRepo, 'solution-v3', 'package'), { recursive: true });
    git(originRepo, ['init', '-b', 'main']);
    const baseImplBytes = Buffer.from('// baseline 3.19.0 unmodified implementation bytes\nexport function register() { return { handlers: new Map() }; }\n');
    const baseImplSha = createHash('sha256').update(baseImplBytes).digest('hex');
    const baseDefDigest = '1'.repeat(64);
    const baseManifestStr = JSON.stringify({
      format: 'ontology-installation-v1',
      definition: 'mondayv3.package.json',
      definitionDigest: baseDefDigest,
      implementation: { file: 'implementation.mjs', sha256: baseImplSha },
    }, null, 2) + '\n';
    const baseFiles = {
      'automate.json': '[]\n',
      'implementation.mjs': baseImplBytes,
      'manifest.json': baseManifestStr,
      'mondayv3.package.json': JSON.stringify({ version: '3.19.0', digest: baseDefDigest }) + '\n',
      'operations.json': '{}\n',
      'roles.json': '{"principals":{},"restrictedFunctions":{}}\n',
    };
    for (const [k, v] of Object.entries(baseFiles)) {
      writeFileSync(join(originRepo, 'solution-v3', 'package', k), v);
    }
    git(originRepo, ['add', '.']);
    git(originRepo, ['commit', '-m', 'baseline 3.19.0 unmodified']);
    const baselineSha = git(originRepo, ['rev-parse', 'HEAD']);

    // Commit 2 modifies implementation.mjs & manifest.json so HEAD differs from baseline
    const headImplBytes = Buffer.from('// head P4 implementation bytes (distinct from baseline)\nexport function register() { return { handlers: new Map() }; }\n');
    const headImplSha = createHash('sha256').update(headImplBytes).digest('hex');
    const headDefDigest = '2'.repeat(64);
    writeFileSync(join(originRepo, 'solution-v3', 'package', 'implementation.mjs'), headImplBytes);
    writeFileSync(join(originRepo, 'solution-v3', 'package', 'mondayv3.package.json'), JSON.stringify({ version: '3.20.3', digest: headDefDigest }) + '\n');
    writeFileSync(join(originRepo, 'solution-v3', 'package', 'manifest.json'), JSON.stringify({
      format: 'ontology-installation-v1',
      definition: 'mondayv3.package.json',
      definitionDigest: headDefDigest,
      implementation: { file: 'implementation.mjs', sha256: headImplSha },
    }, null, 2) + '\n');
    git(originRepo, ['add', '.']);
    git(originRepo, ['commit', '-m', 'head P4']);

    // Clone with --depth=1 --no-local (reproducing CI shallow clone where baselineSha is absent!)
    execFileSync('git', ['clone', '--quiet', '--depth=1', '--no-local', `file://${originRepo}`, shallowRepo]);
    assert.equal(Number(git(shallowRepo, ['rev-list', '--count', 'HEAD'])), 1, 'Shallow clone must start with depth=1');
    assert.notEqual(
      spawnSync('git', ['-C', shallowRepo, 'cat-file', '-e', `${baselineSha}^{commit}`], { stdio: 'ignore' }).status,
      0,
      'Baseline commit must initially be absent from depth=1 shallow clone',
    );

    const extracted = extractUnmodifiedBaselinePackage({
      repoRoot: shallowRepo,
      baselineCommit: baselineSha,
      destDir: outDir,
      expectedVersion: '3.19.0',
      expectedDefinitionDigest: baseDefDigest,
      expectedImplSha256: baseImplSha,
    });
    assert.equal(extracted.fetchedFromShallowClone, true);
    assert.equal(extracted.definitionDigest, baseDefDigest);
    assert.equal(extracted.implementationSha256, baseImplSha);
    assert.notEqual(extracted.implementationSha256, headImplSha);
    assert.deepEqual(Object.keys(extracted.fileDigests).sort(), [...EXPECTED_V3_PACKAGE_FILES]);
    assert.equal(readFileSync(join(outDir, 'manifest.json'), 'utf8'), baseManifestStr, 'manifest.json must be extracted byte-for-byte unmodified');
    assert.deepEqual(readFileSync(join(outDir, 'implementation.mjs')), baseImplBytes, 'implementation.mjs must be extracted byte-for-byte unmodified');

    // Fail-closed: unreachable 40-hex commit SHA MUST throw loudly (never skip, never fall back to HEAD!)
    assert.throws(
      () => extractUnmodifiedBaselinePackage({
        repoRoot: shallowRepo,
        baselineCommit: '0'.repeat(40),
        destDir: join(scratch, 'unreachable'),
      }),
      /Fail-closed: unable to fetch pinned baseline commit/,
    );
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
});

test('All editable risk fields reach the guard. Only a Scenario can expand risk', async () => {
  const riskPolicy = { type: 'RiskPolicy', id: 'gov:risk:guard' };
  const caps = ['maxOrderNotionalUsd', 'maxSlippageBps', 'maxAbsDeltaUsd', 'maxAbsGammaUsd',
    'maxSingleLegUnhedgedMs', 'maxInventorySkewRatio', 'maxEventJumpLossUsd', 'maxPromotionsPerWindow'];
  const floors = ['minMarginBufferRatio', 'promotionWindowDays', 'dailyKillSwitchPct'];
  const prior = {
    ...Object.fromEntries([...caps, ...floors].map(k => [k, k === 'maxInventorySkewRatio' ? 0.5 : 10])),
    dailyKillSwitchPct: -3,
    validFrom: '2026-01-01T00:00:00Z', validUntil: '2027-02-01T00:00:00Z', allowLiveExecution: true,
  };
  const action = model.action('UpdateRiskPolicy');
  const criterion = action.submissionCriteria.find(c => c.function === 'CanUpdateRiskPolicy');
  const fields = Object.keys(action.parameters.properties).filter(k => !['expectedRevision', 'version'].includes(k));
  for (const k of fields) {
    assert.deepEqual(criterion.arguments[k], { parameter: k });
    assert.deepEqual(model.functions.get(criterion.function).parameters.properties[k], action.parameters.properties[k]);
  }
  const g = mockGraph({ 'RiskPolicy:gov:risk:guard': prior });
  const check = (patch, ctx = {}) => guards.CanUpdateRiskPolicy({ riskPolicy, ...patch }, { ...g.context('portfolio-risk-agent'), ...ctx });
  for (const k of [...caps, ...floors]) {
    const delta = (floors.includes(k) ? -1 : 1) * (k === 'maxInventorySkewRatio' ? 0.1 : 1);
    assert.equal(await check({ [k]: prior[k] + delta }), false, k);
    assert.equal(await check({ [k]: prior[k] - delta }), true, k);
  }
  assert.equal(await check({ allowCrossOracleBasis: true }), false);
  assert.equal(await check({ validUntil: '2027-03-01T00:00:00Z' }), false);
  assert.equal(await check({ validFrom: '2025-01-01T00:00:00Z' }), false);
  assert.equal(await check({ validUntil: '2027-01-01T00:00:00Z', allowLiveExecution: false, maxSlippageBps: 0 }), true);
  assert.equal(await check({ maxSlippageBps: 20, allowLiveExecution: false }), false);
  assert.equal(await check({ validUntil: prior.validFrom }, { scenarioEvaluation: {} }), false);
  for (const value of [undefined, false]) {
    g.records.get('RiskPolicy:gov:risk:guard').allowLiveExecution = value;
    assert.equal(await check({ allowLiveExecution: true }), false);
    assert.equal(await check({ allowLiveExecution: true }, { scenarioEvaluation: {} }), true);
    assert.equal(await check({ allowLiveExecution: true }, { objects: { ...g.objects, model: { scenario: 'risk-review' } } }), true);
  }
});

test('Signed daily kill switches tighten toward zero from an explicit or default loss threshold', async () => {
  const riskPolicy = { type: 'RiskPolicy', id: 'gov:risk:daily-loss' };
  const g = mockGraph({ 'RiskPolicy:gov:risk:daily-loss': {} });
  const current = g.records.get('RiskPolicy:gov:risk:daily-loss');
  const ctx = g.context('portfolio-risk-agent');
  const scenario = { ...ctx, scenarioEvaluation: {} };
  const check = (dailyKillSwitchPct, context = ctx) =>
    guards.CanUpdateRiskPolicy({ riskPolicy, dailyKillSwitchPct }, context);
  for (const prior of [undefined, null, -3]) {
    current.dailyKillSwitchPct = prior;
    for (const value of [-1, 0, -3]) assert.equal(await check(value), true, `${prior} -> ${value}`);
    assert.equal(await check(-5), false);
    assert.equal(await check(-5, scenario), true);
  }
  current.dailyKillSwitchPct = 0;
  assert.equal(await check(-1), false, 'an explicit zero must not fall back to -3');
  assert.equal(await check(-99.99, scenario), true);
  for (const invalid of [0.01, -100, -101, NaN, Infinity, -Infinity, null]) {
    assert.equal(await check(invalid), false);
    assert.equal(await check(invalid, scenario), false);
  }
});

test('Risk agents can introduce absent limits while disabling execution, but cannot relax them', async () => {
  const riskPolicy = { type: 'RiskPolicy', id: 'gov:risk:emergency' };
  const g = mockGraph({ 'RiskPolicy:gov:risk:emergency': { allowLiveExecution: true, maxSlippageBps: null } });
  const ctx = g.context('portfolio-risk-agent');
  const check = (patch, context = ctx) => guards.CanUpdateRiskPolicy({ riskPolicy, ...patch }, context);
  const tighten = { allowLiveExecution: false, minMarginBufferRatio: 1.5, maxSlippageBps: 0, promotionWindowDays: 7 };
  assert.equal(await check(tighten), true);
  for (const invalid of [{ maxSlippageBps: -1 }, { maxSlippageBps: Infinity }, { minMarginBufferRatio: 0 },
    { promotionWindowDays: 0 }, { minMarginBufferRatio: NaN }]) {
    assert.equal(await check(invalid), false);
    assert.equal(await check(invalid, { ...ctx, scenarioEvaluation: {} }), false);
  }
  Object.assign(g.records.get('RiskPolicy:gov:risk:emergency'), tighten);
  assert.equal(await check({ minMarginBufferRatio: 1.4 }), false);
  assert.equal(await check({ maxSlippageBps: 1 }), false);
  assert.equal(await check({ allowLiveExecution: true }), false);
  assert.equal(await check({ minMarginBufferRatio: 2 }), true);
});

test('Unset risk limits respect every effective fallback and require review without a finite baseline', async () => {
  const riskPolicy = { type: 'RiskPolicy', id: 'gov:risk:defaults' };
  const g = mockGraph({ 'RiskPolicy:gov:risk:defaults': {} });
  const current = g.records.get('RiskPolicy:gov:risk:defaults');
  const ctx = g.context('portfolio-risk-agent');
  const check = (patch, context = ctx) => guards.CanUpdateRiskPolicy({ riskPolicy, ...patch }, context);
  for (const missing of [undefined, null]) {
    for (const [field, loose, tight] of [
      ['maxSlippageBps', 25, 10], ['maxSlippageBps', 11, 0],
      ['maxPromotionsPerWindow', 2, 1], ['promotionWindowDays', 6, 7],
      ['maxSingleLegUnhedgedMs', 751, 750],
    ]) {
      current[field] = missing;
      assert.equal(await check({ [field]: loose }), false, field);
      assert.equal(await check({ [field]: tight }), true, field);
      assert.equal(await check({ [field]: loose }, { ...ctx, scenarioEvaluation: {} }), true, field);
    }
    current.minMarginBufferRatio = missing;
    assert.equal(await check({ minMarginBufferRatio: 2 }), true);
    for (const field of ['maxOrderNotionalUsd', 'maxAbsDeltaUsd', 'maxAbsGammaUsd',
      'maxInventorySkewRatio', 'maxEventJumpLossUsd']) {
      current[field] = missing;
      assert.equal(await check({ [field]: 1 }), false, field);
      assert.equal(await check({ [field]: 1 }, { ...ctx, scenarioEvaluation: {} }), true, field);
    }
  }
  // The XS compiler falls back to an existing order cap before using mandate capital.
  current.maxOrderNotionalUsd = 500;
  assert.equal(await check({ maxAbsDeltaUsd: 750 }), false);
  assert.equal(await check({ maxAbsDeltaUsd: 500 }), true);
  assert.equal(await check({ maxSingleSymbolNotionalUsd: 750 }), false);
  current.maxSingleLegUnhedgedMs = 250;
  assert.equal(await check({ maxSingleLegUnhedgedMs: 0 }), false, 'zero restores the longer default quote age');
});

test('Study plan approval separates the authenticated creator from the free-text owner', async () => {
  const datasetFamily = 'monday.study_actor_test.v1';
  const g = mockGraph(Object.fromEntries([makeBoundaryEntry(datasetFamily)]));
  const creator = { ...g.context(), principal: { owner: 'org:monday', actorOwner: SHA_A } };
  const other = { ...g.context(), principal: { owner: 'org:monday', actorOwner: SHA_B } };
  const study = await edits.CreateStudy({ studyId: 'gov:study:actors', title: 'Actor separation', owner: 'research-agent',
    paradigm: 'trend_alpha', hypothesisAxis: 'representation', researchAllocationMode: 'manual', datasetFamily }, creator);
  const sp = (await g.objects.read(study)).properties;
  assert.equal(sp.createdByActor, SHA_A);
  sp.state = 'AwaitingPlanApproval';
  for (const toState of ['Executing', 'RunningOnCloud']) {
    assert.equal(await guards.StudyTransitionIsValid({ study, toState }, creator), false);
    assert.equal(await guards.StudyTransitionIsValid({ study, toState }, other), true);
  }
  sp.createdByActor = 'org:monday';
  assert.equal(await guards.StudyTransitionIsValid({ study, toState: 'Executing' }, other), false);
});

test('The last mandate editor cannot approve the edited configuration', async () => {
  const mandate = { type: 'TradingMandate', id: 'gov:m:edited' };
  const g = mockGraph({
    'TradingMandate:gov:m:edited': { state: 'Draft', requestedBy: SHA_A, environment: 'shadow',
      programRef: 'gov:p:ok', riskPolicyRef: 'gov:r:ok', configDigest: SHA_A },
    'PlaybookProgram:gov:p:ok': { upstreamHealth: 'healthy' },
    'RiskPolicy:gov:r:ok': { allowLiveExecution: false },
  });
  const editor = { ...g.context(), principal: { owner: 'org:monday', actorOwner: SHA_B } };
  assert.ok(await guards.CanUpdateTradingMandateConfig({ mandate }, editor));
  await edits.UpdateTradingMandateConfig({ mandate, expectedRevision: 1, configDigest: SHA_B }, editor);
  const mp = (await g.objects.read(mandate)).properties;
  assert.equal(mp.requestedBy, SHA_B);
  mp.state = 'AwaitingApproval';
  assert.equal(await guards.MandateApprovalIsEligible({ mandate }, editor), false);
  assert.equal(await guards.MandateApprovalIsEligible({ mandate }, g.context(SHA_A)), true);
});

test('Even a baseline anchor requires a verified report to meet objectives', async () => {
  const program = { type: 'PlaybookProgram', id: 'gov:anchor' };
  const g = mockGraph({ 'PlaybookProgram:gov:anchor': { isBaselineAnchor: true } });
  const input = { program, conclusion: 'meets_objectives', sealedEvaluationHash: SHA_A };
  assert.equal(await guards.CanRecordProgramEvaluationAttestation(input, g.context()), false);
  assert.equal(await guards.CanRecordProgramEvaluationAttestation({ ...input, conclusion: 'inconclusive' }, g.context()), true);
});

function attestationFixture(metrics = {}) {
  const study = { type: 'Study', id: 'gov:study:gate' };
  const program = { type: 'PlaybookProgram', id: 'gov:prog:gate' };
  const evaluationReport = { type: 'EvaluationReport', id: 'gov:eval:gate' };
  const report = { reportId: evaluationReport.id, studyRef: study.id, programRef: program.id,
    conclusion: 'meets_objectives', metrics: { tradeCount: 100, tStat: 4, ...metrics } };
  const g = mockGraph({
    ['Study:' + study.id]: { studyId: study.id, inputSnapshotResourceIds: ['snap:gate'] },
    ['PlaybookProgram:' + program.id]: { isBaselineAnchor: true },
    ['EvaluationReport:' + evaluationReport.id]: report,
  }, { ['PlaybookProgram:' + program.id + ':evaluations']: [evaluationReport] });
  const context = g.context('independent-evaluator');
  return {
    g, report, study, evaluationReport,
    attest: ref => guards.CanRecordProgramEvaluationAttestation({
      program, evaluationReport: ref, conclusion: 'meets_objectives', sealedEvaluationHash: SHA_A,
    }, context),
    score: overrides => queries.EvaluateMultipleTestingGate({ study, evaluationReport, program, ...overrides }, context),
  };
}

test('Implicit attestation deduplicates linked and queried reports and refuses competing reports', async () => {
  const { g, report, evaluationReport, attest } = attestationFixture();
  assert.equal(await attest(), true, 'one report reachable by both paths');
  g.links.set('PlaybookProgram:' + report.programRef + ':evaluations', [{ properties: report }]);
  assert.equal(await attest(), true, 'property-only report ID matches the queried reference');
  const other = { type: 'EvaluationReport', id: 'gov:eval:other' };
  g.records.set('EvaluationReport:' + other.id, { ...report, reportId: other.id, conclusion: 'does_not_meet' });
  assert.equal(await attest(), false, 'a contradictory report must not be discarded');
  assert.equal(await attest(evaluationReport), true);
  assert.equal(await attest(other), false);
  g.records.get('EvaluationReport:' + other.id).conclusion = 'meets_objectives';
  assert.equal(await attest(), false, 'two positive reports still need an explicit selection');
});

test('Attestation uses the default multiple-testing sample and t-statistic floors regardless of query overrides', async () => {
  for (const [metrics, reason] of [
    [{ tradeCount: 40 }, 'insufficient_trade_count'], [{ tradeCount: 99 }, 'insufficient_trade_count'],
    [{ tradeCount: undefined }, 'insufficient_trade_count'], [{ tStat: undefined }, 'missing_observed_t_stat'],
    [{ tStat: 3 }, 't_stat_below_luck_bar'], [{ deflatedSharpe: 0 }, 'non_positive_deflated_sharpe'],
  ]) {
    const { score, attest, evaluationReport } = attestationFixture(metrics);
    const gate = await score();
    assert.equal(gate.minTrades, 100);
    assert.deepEqual(gate.reasons, [reason]);
    if (metrics.tradeCount === 40) assert.equal((await score({ minTrades: 40 })).pass, true);
    assert.equal(await attest(evaluationReport), false, reason);
  }
  const { attest, score } = attestationFixture({ tStat: 3.01 });
  assert.equal((await score()).pass, true);
  assert.equal(await attest(), true);
});

test('Declared luck bars set the same strict t-statistic floor for scoring and attestation', async () => {
  for (const [luckBarThreshold, tStat, expected] of [[4, 4, false], [4, 4.01, true], [4.00001, 4.00001, false]]) {
    const { score, attest, evaluationReport } = attestationFixture({ tradeCount: 120, luckBarThreshold, tStat });
    const gate = await score();
    assert.equal(gate.requiredTStatFloor, luckBarThreshold);
    assert.equal(gate.pass, expected);
    assert.deepEqual(gate.reasons, expected ? [] : ['t_stat_below_luck_bar']);
    assert.equal(await attest(evaluationReport), expected);
  }
  const metrics = { effectiveTrialCount: 10, tStat: 4 };
  const { luckBarTStat } = await attestationFixture(metrics).score();
  const understated = attestationFixture({ ...metrics, luckBarThreshold: luckBarTStat - 1.1e-6 });
  assert.deepEqual((await understated.score()).reasons, ['reported_luck_bar_understated']);
  assert.equal(await understated.attest(understated.evaluationReport), false);
  const exact = attestationFixture({ ...metrics, luckBarThreshold: luckBarTStat });
  assert.equal((await exact.score()).pass, true);
  assert.equal(await exact.attest(exact.evaluationReport), true);
});

test('Scoring and attestation accept six-decimal factor factory bars and reject genuine understatement', async () => {
  const metrics = { tradeCount: 120, effectiveTrialCount: 123, tStat: 5.5, deflatedSharpe: 0.997582 };
  for (const [luckBarThreshold, expected] of [[2.602599, true], [2.600, false]]) {
    const { score, attest, evaluationReport } = attestationFixture({ ...metrics, luckBarThreshold });
    const gate = await score();
    assert.deepEqual(gate.reasons, expected ? [] : ['reported_luck_bar_understated']);
    assert.equal(gate.pass, expected);
    assert.equal(await attest(evaluationReport), expected);
  }
});

test('Rounding tolerance on the reported bar never lowers the canonical t-statistic floor', async () => {
  // At 2,048 trials the factory rounds the canonical 3.45370044... down to 3.453700.
  for (const [tStat, expected] of [[3.4537001, false], [3.453701, true]]) {
    const { score, attest, evaluationReport } = attestationFixture({
      effectiveTrialCount: 2048, luckBarThreshold: 3.453700, tStat,
    });
    const gate = await score();
    assert.ok(gate.requiredTStatFloor > 3.4537001 && gate.requiredTStatFloor < 3.453701);
    assert.deepEqual(gate.reasons, expected ? [] : ['t_stat_below_luck_bar']);
    assert.equal(gate.pass, expected);
    assert.equal(await attest(evaluationReport), expected);
  }
});

test('Attestation counts same-lineage non-training splits when checking the reported luck bar', async () => {
  const { g, study, score, attest, evaluationReport } = attestationFixture({ luckBarThreshold: 0 });
  g.records.set('Study:related', { studyId: 'related', inputSnapshotResourceIds: ['snap:gate'] });
  g.records.set('ValidationSplit:train', { studyRef: study.id, role: 'train' });
  assert.equal((await score()).effectiveTrialCount, 1);
  assert.equal(await attest(evaluationReport), true);
  g.records.set('ValidationSplit:dev', { studyRef: 'related', role: 'inner_dev' });
  const gate = await score();
  assert.equal(gate.effectiveTrialCount, 2);
  assert.deepEqual(gate.reasons, ['reported_luck_bar_understated']);
  assert.equal(await attest(evaluationReport), false);
});

test('Multiple-testing lineage stays unmarked and requires the reported study to exist', async () => {
  const { g, study, score, attest, evaluationReport } = attestationFixture();
  g.records.set('ValidationSplit:sealed', { studyRef: study.id, role: 'sealed_holdout', markings: ['SEALED_HOLDOUT'] });
  g.records.set('EvaluationReport:fold', { studyRef: study.id, markings: ['FOLD_VALIDATION'] });
  assert.equal((await score()).effectiveTrialCount, 1);
  assert.equal(await attest(evaluationReport), true);
  assert.deepEqual(g.markedRowsRead, []);
  g.records.delete('Study:' + study.id);
  assert.deepEqual((await score()).reasons, ['study_not_found']);
  assert.equal(await attest(evaluationReport), false);
});

test('Cost assumptions reject negative costs, source keys and unilateral coverage upgrades', async () => {
  const opportunity = { type: 'Opportunity', id: 'gov:opp:1' };
  const action = model.action('UpdateOpportunityCostAssumption');
  assert.equal(action.parameters.properties.totalCostBps.minimum, 0);
  assert.equal(action.submissionCriteria[0].function, 'CanUpdateOpportunityCostAssumption');
  const g = mockGraph({ 'Opportunity:gov:opp:1': { costCoverage: 'partial' }, 'Opportunity:src:opp': { costCoverage: 'partial' } });
  const ctx = g.context('market-intelligence-agent');
  const check = (patch, context = ctx) => guards.CanUpdateOpportunityCostAssumption(
    { opportunity, totalCostBps: 0, coverage: 'partial', ...patch }, context);
  assert.equal(await check({}), true);
  assert.equal(await check({ totalCostBps: -1 }), false);
  assert.equal(await check({ opportunity: { ...opportunity, id: 'src:opp' } }), false);
  assert.equal(await check({ opportunity: { ...opportunity, id: 'absent' } }), false);
  for (const coverage of ['partial', 'unknown']) {
    g.records.get('Opportunity:gov:opp:1').costCoverage = coverage;
    assert.equal(await check({ coverage: 'complete' }), false);
    assert.equal(await check({ coverage: 'complete' }, g.context('operator')), true);
    assert.equal(await check({ coverage: 'complete' }, { ...ctx, scenarioEvaluation: {} }), true);
    assert.equal(await check({ coverage: 'complete' }, { ...ctx, principal: { actorOwner: SHA_A, owner: 'org:monday' } }), false);
  }
  await edits.RecordOpportunityTriage({ opportunity, totalCostBps: 3, riskState: 'rejected', rejectionReason: 'stale_quote' }, ctx);
  const after = (await g.objects.read(opportunity)).properties;
  assert.equal(after.costCoverage, 'unknown');
  assert.notEqual(after.costBreakdown.coverage, 'complete');
  g.records.set('Opportunity:gov:opp:1', { costCoverage: 'complete', costBreakdown: { coverage: 'partial' } });
  assert.equal(await check({ coverage: 'complete' }), false);
  assert.equal(await check({ coverage: 'complete' }, {
    principal: { actorOwner: SHA_A, owner: 'org:monday' },
    objects: { ...g.objects, model: { document: { id: 'MondayV3' } },
      access: { allows: () => true, organizationRole: () => 'editor' } },
  }), false);
});
