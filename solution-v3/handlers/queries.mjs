// MondayV3 (v3.1.0) read-only Brain -> Rust Compiler, Multi-Paradigm Risk Aggregator,
// Interface queries, Counterfactual Sensitivity, and DecisionPolicy match/evaluate Functions.
// All functions declare `scenarioEvaluation = true` for native Scenario counterfactual evaluation.

async function tryRead(objects, ref) {
  try {
    return await objects.read(ref);
  } catch {
    return null;
  }
}

async function queryAll(objects, spec, maxPages = 1000) {
  const items = [];
  let cursor;
  for (let page = 0; page < maxPages; page += 1) {
    const res = await objects.query({ ...spec, limit: spec.limit ?? 100, ...(cursor ? { cursor } : {}) });
    if (Array.isArray(res?.items)) items.push(...res.items);
    cursor = res?.cursor;
    if (!cursor) break;
  }
  return items;
}

function scenarioSafe(fn) {
  fn.scenarioEvaluation = true;
  return fn;
}

const RESOLVED_NOTICE_STATES_QUERY = new Set(['mitigated', 'not_applicable', 'verified']);

function isBlockingVenueApiNoticeQuery(props, nowMs = Date.now()) {
  if (!props) return false;
  if (RESOLVED_NOTICE_STATES_QUERY.has(props.mitigationStatus)) return false;
  if (props.severity === 'breaking_live') return true;
  if (props.severity === 'breaking_upcoming' && props.effectiveAt) {
    const effMs = Date.parse(props.effectiveAt);
    if (Number.isFinite(effMs) && effMs <= nowMs) return true;
  }
  return false;
}

function addMarketScopesToSetQuery(scopeSet, mkt, inst, venueDoc) {
  const productKind = inst?.properties?.productKind;
  const mech = mkt?.properties?.marketMechanism;
  if (productKind === 'spot' || productKind === 'tokenized_security') {
    scopeSet.add('spot');
  } else if (productKind === 'perpetual' || productKind === 'future' || productKind === 'option') {
    scopeSet.add('perp_futures');
  } else if (productKind === 'prediction_outcome' || productKind === 'event_contract' || mech === 'ctf_clob') {
    scopeSet.add('prediction_clob');
  } else if (venueDoc?.properties?.kind === 'prediction_clob') {
    scopeSet.add('prediction_clob');
  } else {
    scopeSet.add('*');
  }
}

function impactScopeMatchesQuery(itemScope, allowedScopes) {
  const scope = itemScope || 'all_venue';
  if (!allowedScopes || scope === 'all_venue' || allowedScopes.has('*')) return true;
  return allowedScopes.has(scope);
}

async function collectVenueApiBlockersQuery(objects, venueIds, scopesByVenue = null) {
  const blockingNotices = [];
  const driftedSurfaces = [];
  const seenNotices = new Set();
  const seenSurfaces = new Set();

  for (const venueId of venueIds) {
    const venueRef = { type: 'ExecutionVenue', id: venueId };
    const venueScopes = scopesByVenue ? scopesByVenue.get(venueId) ?? null : null;
    const notices = await objects.follow(venueRef, 'apiChangeNotices');
    for (const notice of notices) {
      if (seenNotices.has(notice.ref.id)) continue;
      if (!impactScopeMatchesQuery(notice.properties?.impactScope, venueScopes)) continue;
      const reviews = await objects.follow(notice.ref, 'reviews');
      const openReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
      if (isBlockingVenueApiNoticeQuery(notice.properties) || openReviewCount > 0) {
        seenNotices.add(notice.ref.id);
        blockingNotices.push({
          noticeId: notice.ref.id,
          venueId,
          surfaceId: notice.properties?.surfaceRef ?? null,
          title: notice.properties?.title ?? notice.ref.id,
          impactScope: notice.properties?.impactScope ?? 'all_venue',
          noticeKind: notice.properties?.noticeKind ?? null,
          severity: notice.properties?.severity ?? null,
          mitigationStatus: notice.properties?.mitigationStatus ?? null,
          effectiveAt: notice.properties?.effectiveAt ?? null,
          sourceUrl: notice.properties?.sourceUrl ?? null,
          affectedCrates: notice.properties?.affectedCrates ?? [],
          affectedServices: notice.properties?.affectedServices ?? [],
          openReviewCount,
        });
      }
    }
    const surfaces = await objects.follow(venueRef, 'apiSurfaces');
    for (const surface of surfaces) {
      if (seenSurfaces.has(surface.ref.id)) continue;
      if (!impactScopeMatchesQuery(surface.properties?.impactScope, venueScopes)) continue;
      const reviews = await objects.follow(surface.ref, 'reviews');
      const openReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
      if (surface.properties?.driftStatus === 'schema_drifted' || openReviewCount > 0) {
        seenSurfaces.add(surface.ref.id);
        driftedSurfaces.push({
          surfaceId: surface.ref.id,
          venueId,
          surfaceKey: surface.properties?.surfaceKey ?? null,
          impactScope: surface.properties?.impactScope ?? 'all_venue',
          driftStatus: surface.properties?.driftStatus ?? null,
          consumerCrates: surface.properties?.consumerCrates ?? [],
          consumerServices: surface.properties?.consumerServices ?? [],
          openReviewCount,
        });
      }
    }
  }
  return { blockingNotices, driftedSurfaces };
}

function latestRegimeByEventAtQuery(regimes) {
  let latest = null;
  let latestTs = Number.NEGATIVE_INFINITY;
  for (const reg of regimes ?? []) {
    const raw = reg?.properties?.eventAt;
    const ts = raw ? Date.parse(raw) : Number.NEGATIVE_INFINITY;
    const score = Number.isFinite(ts) ? ts : Number.NEGATIVE_INFINITY;
    if (!latest || score > latestTs || (score === latestTs && String(reg?.ref?.id ?? '') > String(latest?.ref?.id ?? ''))) {
      latest = reg;
      latestTs = score;
    }
  }
  return latest;
}

function roundFundingNum(value, decimals = 4) {
  if (!Number.isFinite(value)) return null;
  const factor = 10 ** decimals;
  return Math.round(value * factor) / factor;
}

function parsePerpUnitMultiplierQuery(venueSymbol, instrumentProps) {
  const specMult = Number(instrumentProps?.derivativeSpec?.contractMultiplier);
  if (Number.isFinite(specMult) && specMult > 0) return specMult;
  const raw = String(venueSymbol ?? '').trim();
  if (/^k[A-Z0-9]{2,}(?:$|[-_/])/.test(raw)) return 1000;
  const upper = raw.toUpperCase();
  const lead = upper.match(/^(1000000|10000|1000)(?=[A-Z])/);
  if (lead) return Number(lead[1]);
  const trail = upper.match(/^[A-Z]+(1000000|10000|1000)(?:USDT|USDC|USD|PERP|-)/);
  if (trail) return Number(trail[1]);
  return 1;
}

function fnv1aHash32(str, seed = 2166136261) {
  let h = seed >>> 0;
  for (let i = 0; i < str.length; i += 1) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return h;
}

function embedTextLocal64(rawText) {
  const dims = 64;
  const vec = new Float64Array(dims);
  const text = String(rawText ?? '').normalize('NFKC').toLowerCase().trim();
  const addFeature = (token, weight = 1) => {
    if (!token) return;
    const h1 = fnv1aHash32(token, 2166136261);
    const h2 = fnv1aHash32(token, 374761393);
    const idx = h1 % dims;
    const sign = (h2 & 1) === 0 ? 1 : -1;
    vec[idx] += sign * weight;
  };

  // ASCII/alphanumeric words and word bigrams
  const words = text.match(/[a-z0-9_.:/-]{2,}/g) ?? [];
  for (let i = 0; i < words.length; i += 1) {
    addFeature(`w:${words[i]}`, 1.5);
    if (i + 1 < words.length) {
      addFeature(`wb:${words[i]}_${words[i + 1]}`, 1.0);
    }
  }

  // CJK & general non-whitespace character unigrams / bigrams / trigrams for strong Chinese + mixed recall
  const chars = [...text.replace(/\s+/g, '')];
  for (let i = 0; i < chars.length; i += 1) {
    const ch = chars[i];
    if (ch.charCodeAt(0) > 0x2e7f) {
      addFeature(`c1:${ch}`, 1.2);
    }
    if (i + 1 < chars.length) {
      addFeature(`c2:${ch}${chars[i + 1]}`, 1.0);
    }
    if (i + 2 < chars.length) {
      addFeature(`c3:${ch}${chars[i + 1]}${chars[i + 2]}`, 0.7);
    }
  }

  let normSq = 0;
  for (let i = 0; i < dims; i += 1) normSq += vec[i] * vec[i];
  const norm = Math.sqrt(normSq);
  if (!Number.isFinite(norm) || norm === 0) {
    const fallback = new Array(dims).fill(0);
    fallback[0] = 1;
    return fallback;
  }
  const out = new Array(dims);
  for (let i = 0; i < dims; i += 1) {
    out[i] = Number((vec[i] / norm).toFixed(8));
  }
  return out;
}

export const queries = {
  embedTextLocal: async ({ text }) => embedTextLocal64(text),

  ReadV3DomainSource: async () => ({ readOnly: true, channel: 'data-connection-pipeline' }),

  CompileMandateToRustBundle: scenarioSafe(async ({ mandate }, { objects }) => {
    const doc = await objects.read(mandate);
    const mp = doc.properties;
    const program = await tryRead(objects, { type: 'PlaybookProgram', id: mp.programRef });
    if (!program) throw new Error(`Missing PlaybookProgram: ${mp.programRef}`);
    const pp = program.properties;

    const policy = await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef });
    if (!policy) throw new Error(`Missing RiskPolicy: ${mp.riskPolicyRef}`);
    const rp = policy.properties;

    const markets = [];
    const compatibilityIssues = [];
    const unitIds = new Set();
    const compiledVenueIds = new Set();
    const compiledScopesByVenue = new Map();
    for (const mktId of mp.targetMarketRefs ?? []) {
      const mkt = await tryRead(objects, { type: 'Market', id: mktId });
      if (!mkt) {
        compatibilityIssues.push(`missing_market:${mktId}`);
        continue;
      }
      const mkp = mkt.properties;
      if (mkp.baseUnitRef) unitIds.add(mkp.baseUnitRef);
      if (mkp.quoteUnitRef) unitIds.add(mkp.quoteUnitRef);
      if (mkp.venueRef) compiledVenueIds.add(mkp.venueRef);
      const venue = await tryRead(objects, { type: 'ExecutionVenue', id: mkp.venueRef });
      if (!venue) {
        compatibilityIssues.push(`missing_venue:${mkp.venueRef}:${mktId}`);
        continue;
      }
      const inst = mkp.instrumentRef
        ? await tryRead(objects, { type: 'Instrument', id: mkp.instrumentRef })
        : null;
      let vScopes = compiledScopesByVenue.get(mkp.venueRef);
      if (!vScopes) {
        vScopes = new Set(['all_venue']);
        compiledScopesByVenue.set(mkp.venueRef, vScopes);
      }
      addMarketScopesToSetQuery(vScopes, mkt, inst, venue);
      if (pp.paradigm === 'cross_arb_carry') vScopes.add('funding_transfer');
      const vp = venue.properties ?? {};
      const caps = vp.capabilities ?? {};

      // Automatic Ontology-Driven physical capability validation against execution archetype!
      if (pp.archetype === 'ContinuousQuoting' && caps.supportsPostOnly === false) {
        compatibilityIssues.push(`venue_lacks_post_only:${mkp.venueRef}:${mktId}`);
      }
      if (pp.archetype === 'AtomicOnchain' && vp.exchangeModel === 'cex') {
        compatibilityIssues.push(`atomic_onchain_requires_dex_or_chain:${mkp.venueRef}:${mktId}`);
      }

      markets.push({
        marketId: mktId,
        venueId: mkp.venueRef,
        venueCode: vp.venueCode ?? mkp.venueRef,
        venueSymbol: mkp.venueSymbol ?? mkp.title,
        mechanism: mkp.marketMechanism ?? 'order_book',
        timeRegime: mkp.timeRegime ?? vp.timeRegime ?? 'continuous_clob',
        poolAddress: mkp.poolId ?? null,
        feePpm: mkp.feePpm ?? null,
        baseUnitRef: mkp.baseUnitRef ?? null,
        quoteUnitRef: mkp.quoteUnitRef ?? null,
        precision: mkp.precisionSpec ?? null,
        venueCapabilities: caps,
      });
    }

    const pausedCorridorsById = new Map();
    for (const unitId of unitIds) {
      const unitRef = { type: 'SettlementUnit', id: unitId };
      const outbound = await objects.follow(unitRef, 'outboundCorridors');
      const inbound = await objects.follow(unitRef, 'inboundCorridors');
      for (const corridor of [...outbound, ...inbound]) {
        if (corridor.properties?.status === 'paused') {
          pausedCorridorsById.set(corridor.ref.id, {
            corridorId: corridor.ref.id,
            title: corridor.properties.title,
            fromUnitRef: corridor.properties.fromUnitRef,
            toUnitRef: corridor.properties.toUnitRef,
            corridorKind: corridor.properties.corridorKind,
            status: corridor.properties.status,
          });
        }
      }
    }
    const pausedTransferCorridors = [...pausedCorridorsById.values()];
    if (pp.paradigm === 'cross_arb_carry' && pausedTransferCorridors.length > 0) {
      for (const cor of pausedTransferCorridors) {
        compatibilityIssues.push(`transfer_corridor_paused:${cor.corridorId}`);
      }
    }

    const { blockingNotices: blockingVenueApiNotices, driftedSurfaces: driftedVenueApiSurfaces } = await collectVenueApiBlockersQuery(
      objects,
      compiledVenueIds,
      compiledScopesByVenue,
    );
    for (const notice of blockingVenueApiNotices) {
      compatibilityIssues.push(`venue_api_breaking_notice:${notice.venueId}:${notice.noticeId}`);
    }
    for (const surface of driftedVenueApiSurfaces) {
      compatibilityIssues.push(`venue_api_surface_drifted:${surface.venueId}:${surface.surfaceId}`);
    }

    const evals = await queryAll(objects, { type: 'EvaluationReport', where: { programRef: mp.programRef } });
    const passingEval = evals.find((e) => e.properties?.conclusion === 'meets_objectives' && e.properties?.sealedEvaluationHash);
    if (['model_invalidated', 'data_stale', 'evaluation_failed'].includes(pp.upstreamHealth)) {
      compatibilityIssues.push(`upstream_program_invalid:${pp.upstreamHealth}`);
    }
    if (evals.some((e) => e.properties?.conclusion === 'does_not_meet')) {
      compatibilityIssues.push(`failed_evaluation_on_program:${mp.programRef}`);
    }
    if (['state_mismatch', 'digest_mismatch', 'heartbeat_lost'].includes(mp.syncDriftStatus)) {
      compatibilityIssues.push(`mandate_sync_drift:${mp.syncDriftStatus}`);
    }
    if (mp.observedDigest && mp.configDigest && mp.observedDigest !== mp.configDigest) {
      compatibilityIssues.push('mandate_observed_digest_mismatch');
    }

    const USD_STABLE_DENOMINATIONS = new Set(['USD', 'USDT', 'USDC', 'FDUSD', 'DAI', 'USDE']);
    const capAsset = String(mp.allocatedCapital?.assetId ?? mp.allocatedCapital?.asset ?? 'USDT').toUpperCase();
    const allocatedUsdRaw = Number(mp.allocatedCapital?.amount ?? 1000);
    let mevSearcherParams = null;
    if (pp.archetype === 'AtomicOnchain') {
      if (!USD_STABLE_DENOMINATIONS.has(capAsset)) {
        compatibilityIssues.push(`unsupported_mev_capital_denomination:${capAsset}`);
      } else if (!Number.isFinite(allocatedUsdRaw) || allocatedUsdRaw <= 0) {
        compatibilityIssues.push('invalid_mev_allocated_capital_amount');
      } else {
        const maxOrderUsd = Number(rp.maxOrderNotionalUsd ?? allocatedUsdRaw);
        const principalUsd = Number.isFinite(maxOrderUsd) && maxOrderUsd > 0
          ? Math.min(allocatedUsdRaw, maxOrderUsd)
          : allocatedUsdRaw;
        const marketFeeBpsList = markets
          .map((m) => (Number.isFinite(Number(m.feePpm)) && Number(m.feePpm) > 0 ? Number(m.feePpm) / 100 : null))
          .filter((v) => v !== null);
        const derivedCexFeeBps = marketFeeBpsList.length > 0
          ? Number(Math.max(...marketFeeBpsList).toFixed(4))
          : Number(rp.maxSlippageBps ?? 10.0);
        const derivedSlipBps = Math.min(25.0, Number(rp.maxSlippageBps ?? 15.0));
        mevSearcherParams = {
          principalUsd,
          minNetBps: Number(Math.max(1.0, Math.min(derivedSlipBps, 10.0)).toFixed(4)),
          cexFeeBps: derivedCexFeeBps,
          cexSlippageBps: derivedSlipBps,
          maxCexAgeMs: Number(rp.maxSingleLegUnhedgedMs ? Math.max(5_000, Number(rp.maxSingleLegUnhedgedMs) * 20) : 15_000),
          researchOnly: !Boolean(rp.allowLiveExecution),
          executable: false,
        };
      }
    }

    const executionMode = Boolean(rp.allowLiveExecution) && mp.environment === 'live'
      ? 'live_guarded'
      : mp.environment;

    return {
      schemaVersion: 'monday.ontology_compiled_bundle.v3_1',
      runtimeContract: {
        schemaVersion: 'monday.runtime_bundle.v1',
        mandateId: mp.mandateId,
        programId: mp.programRef,
        environment: mp.environment,
        executionMode,
        allowLiveExecution: Boolean(rp.allowLiveExecution),
        maxOrderNotionalUsd: rp.maxOrderNotionalUsd ?? null,
        maxSlippageBps: rp.maxSlippageBps ?? null,
        configDigest: mp.configDigest,
        marketCount: markets.length,
      },
      mandateId: mp.mandateId,
      programId: mp.programRef,
      computeEndpointResourceId: mp.computeEndpointResourceId,
      environment: mp.environment,
      rustExecutionArchetype: pp.archetype,
      paradigm: pp.paradigm,
      compatible: compatibilityIssues.length === 0,
      compatibilityIssues,
      pausedTransferCorridors,
      blockingVenueApiNotices,
      driftedVenueApiSurfaces,
      upstreamHealth: pp.upstreamHealth ?? 'healthy',
      syncDriftStatus: mp.syncDriftStatus ?? 'unknown',
      sealedEvaluationHash: passingEval?.properties?.sealedEvaluationHash ?? null,
      modelArtifactResourceId: pp.modelArtifactResourceId ?? null,
      factorAstJson: pp.factorAstJson ?? null,
      executionRules: pp.executionRules,
      mevSearcherParams,
      applicableRegimes: pp.applicableRegimes ?? [],
      hardRiskEnvelope: {
        allowLiveExecution: Boolean(rp.allowLiveExecution),
        maxOrderNotionalUsd: rp.maxOrderNotionalUsd ?? null,
        maxSlippageBps: rp.maxSlippageBps ?? null,
        maxAbsDeltaUsd: rp.maxAbsDeltaUsd ?? null,
        maxAbsGammaUsd: rp.maxAbsGammaUsd ?? null,
        maxInventorySkewRatio: rp.maxInventorySkewRatio ?? null,
        maxSingleLegUnhedgedMs: rp.maxSingleLegUnhedgedMs ?? null,
        minMarginBufferRatio: rp.minMarginBufferRatio ?? null,
        maxEventJumpLossUsd: rp.maxEventJumpLossUsd ?? null,
        dailyKillSwitchPct: rp.dailyKillSwitchPct ?? null,
        allowCrossOracleBasis: rp.allowCrossOracleBasis ?? null,
      },
      compiledMarkets: markets,
      configDigest: mp.configDigest,
    };
  }),

  InspectVenueApiImpact: scenarioSafe(async ({ venue }, { objects }) => {
    const venueDoc = await objects.read(venue);
    const vp = venueDoc.properties ?? {};
    const surfaces = await objects.follow(venue, 'apiSurfaces');
    const notices = await objects.follow(venue, 'apiChangeNotices');
    const markets = await objects.follow(venue, 'markets');
    const marginAccounts = await objects.follow(venue, 'marginAccounts');

    const { blockingNotices, driftedSurfaces } = await collectVenueApiBlockersQuery(objects, new Set([venue.id]));
    const openNotices = notices.filter((n) => !RESOLVED_NOTICE_STATES_QUERY.has(n.properties?.mitigationStatus));

    const affectedCrates = new Set();
    const affectedServices = new Set();
    for (const notice of openNotices) {
      for (const crate of notice.properties?.affectedCrates ?? []) affectedCrates.add(crate);
      for (const svc of notice.properties?.affectedServices ?? []) affectedServices.add(svc);
    }
    for (const surf of driftedSurfaces) {
      for (const crate of surf.consumerCrates ?? []) affectedCrates.add(crate);
      for (const svc of surf.consumerServices ?? []) affectedServices.add(svc);
    }

    const blockingScopes = new Set([
      ...blockingNotices.map((n) => n.impactScope ?? 'all_venue'),
      ...driftedSurfaces.map((s) => s.impactScope ?? 'all_venue'),
    ]);

    const venueMandateScopes = new Map();
    const venueMandatesById = new Map();
    for (const mkt of markets) {
      const inst = mkt.properties?.instrumentRef
        ? await tryRead(objects, { type: 'Instrument', id: mkt.properties.instrumentRef })
        : null;
      const mktMandates = await objects.follow(mkt.ref, 'mandates');
      for (const m of mktMandates) {
        venueMandatesById.set(m.ref.id, m);
        let scopeSet = venueMandateScopes.get(m.ref.id);
        if (!scopeSet) {
          scopeSet = new Set(['all_venue']);
          venueMandateScopes.set(m.ref.id, scopeSet);
        }
        addMarketScopesToSetQuery(scopeSet, mkt, inst, venueDoc);
      }
    }

    const impactedMandates = [];
    for (const [mandateId, m] of venueMandatesById.entries()) {
      const scopeSet = venueMandateScopes.get(mandateId) ?? new Set(['all_venue']);
      if (m.properties?.programRef) {
        const prog = await tryRead(objects, { type: 'PlaybookProgram', id: m.properties.programRef });
        if (prog?.properties?.paradigm === 'cross_arb_carry') scopeSet.add('funding_transfer');
      }
      const matchedScopes = [...blockingScopes].filter((sc) => impactScopeMatchesQuery(sc, scopeSet));
      if (blockingScopes.size > 0 && matchedScopes.length === 0) continue;
      if (blockingScopes.size === 0) continue;
      impactedMandates.push({
        mandateId,
        title: m.properties?.title ?? mandateId,
        environment: m.properties?.environment ?? null,
        state: m.properties?.state ?? null,
        desiredState: m.properties?.desiredState ?? null,
        observedState: m.properties?.observedState ?? null,
        matchedScopes: matchedScopes.sort(),
      });
    }

    return {
      venueId: venue.id,
      venueCode: vp.venueCode ?? venue.id,
      venueStatus: vp.status ?? 'unknown',
      surfaceCount: surfaces.length,
      totalNoticeCount: notices.length,
      openNoticeCount: openNotices.length,
      blockingNoticeCount: blockingNotices.length,
      driftedSurfaceCount: driftedSurfaces.length,
      blockingScopes: [...blockingScopes].sort(),
      approvalBlocked: blockingNotices.length > 0 || driftedSurfaces.length > 0,
      affectedCrates: [...affectedCrates].sort(),
      affectedServices: [...affectedServices].sort(),
      blockingNotices,
      driftedSurfaces,
      impactedMarketCount: markets.length,
      totalVenueMandateCount: venueMandatesById.size,
      impactedMandates,
      impactedMarginAccountIds: marginAccounts.map((a) => a.ref.id).sort(),
      governanceOnly: true,
    };
  }),

  AggregatePortfolioRiskSurface: scenarioSafe(async ({ portfolio }, { objects }) => {
    const port = await objects.read(portfolio);
    const accounts = await objects.follow(portfolio, 'marginAccounts');
    const groups = await objects.follow(portfolio, 'positionGroups');

    let netDeltaUsd = 0;
    let netGammaUsd = 0;
    let netVegaUsd = 0;
    let netThetaCarryDailyUsd = 0;
    let leggingOrRevertRiskUsd = 0;
    let eventJumpMaxLossUsd = 0;
    let totalEquityUsd = 0;
    let worstMarginBufferRatio = null;
    let unreconciledAccountCount = 0;
    let imbalancedGroupCount = 0;

    for (const acc of accounts) {
      const ap = acc.properties ?? {};
      if (typeof ap.equityUsd === 'number') totalEquityUsd += ap.equityUsd;
      if (typeof ap.marginBufferRatio === 'number') {
        worstMarginBufferRatio = worstMarginBufferRatio === null
          ? ap.marginBufferRatio
          : Math.min(worstMarginBufferRatio, ap.marginBufferRatio);
      }
      if (ap.reconciliationStatus !== 'reconciled') unreconciledAccountCount += 1;
    }

    for (const grp of groups) {
      const gp = grp.properties ?? {};
      if (gp.state === 'LegImbalanced') imbalancedGroupCount += 1;
      const rv = gp.riskProfile ?? {};
      netDeltaUsd += rv.netDeltaUsd ?? 0;
      netGammaUsd += rv.netGammaUsd ?? 0;
      netVegaUsd += rv.netVegaUsd ?? 0;
      netThetaCarryDailyUsd += rv.netThetaCarryDailyUsd ?? 0;
      leggingOrRevertRiskUsd += rv.leggingOrRevertRiskUsd ?? 0;
      eventJumpMaxLossUsd += rv.eventJumpMaxLossUsd ?? 0;
    }

    return {
      portfolioId: port.properties.portfolioId,
      environment: port.properties.kind,
      accountCount: accounts.length,
      positionGroupCount: groups.length,
      totalEquityUsd,
      worstMarginBufferRatio,
      unreconciledAccountCount,
      imbalancedGroupCount,
      aggregatedRiskVector: {
        netDeltaUsd,
        netGammaUsd,
        netVegaUsd,
        netThetaCarryDailyUsd,
        leggingOrRevertRiskUsd,
        eventJumpMaxLossUsd,
      },
    };
  }),

  InspectMandateReadiness: scenarioSafe(async ({ mandate }, { objects }) => {
    const doc = await objects.read(mandate);
    const mp = doc.properties;
    const policy = mp.riskPolicyRef
      ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
      : null;
    const receipt = mp.lastReceiptRef
      ? await tryRead(objects, { type: 'ExecutionReceipt', id: mp.lastReceiptRef })
      : null;
    const reviews = await objects.follow(mandate, 'reviews');
    const blockingReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;

    let ledgerReconciled = true;
    const readinessVenueIds = new Set();
    for (const accId of mp.marginAccountRefs ?? []) {
      const acc = await tryRead(objects, { type: 'MarginAccount', id: accId });
      if (!acc || acc.properties?.reconciliationStatus !== 'reconciled') {
        ledgerReconciled = false;
      }
      if (acc?.properties?.venueRef) readinessVenueIds.add(acc.properties.venueRef);
    }

    const evals = await queryAll(objects, { type: 'EvaluationReport', where: { programRef: mp.programRef } });
    const hasSealedEvaluation = evals.some((e) => e.properties?.conclusion === 'meets_objectives' && Boolean(e.properties?.sealedEvaluationHash));
    const hasFailedEvaluation = evals.some((e) => e.properties?.conclusion === 'does_not_meet');
    const programRef = mp.programRef ? { type: 'PlaybookProgram', id: mp.programRef } : null;
    const program = programRef ? await tryRead(objects, programRef) : null;
    const programReviews = programRef && program ? await objects.follow(programRef, 'reviews') : [];
    const programBlockingReviewCount = programReviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;
    const allowedRegimes = Array.isArray(program?.properties?.applicableRegimes)
      ? new Set(program.properties.applicableRegimes)
      : null;

    let toxicOrBlockedRegimeCount = 0;
    const readinessUnitIds = new Set();
    const readinessScopesByVenue = new Map();
    for (const mktId of mp.targetMarketRefs ?? []) {
      const mktRef = { type: 'Market', id: mktId };
      const mkt = await tryRead(objects, mktRef);
      if (mkt?.properties?.baseUnitRef) readinessUnitIds.add(mkt.properties.baseUnitRef);
      if (mkt?.properties?.quoteUnitRef) readinessUnitIds.add(mkt.properties.quoteUnitRef);
      if (mkt?.properties?.venueRef) {
        const vid = mkt.properties.venueRef;
        readinessVenueIds.add(vid);
        const inst = mkt.properties.instrumentRef
          ? await tryRead(objects, { type: 'Instrument', id: mkt.properties.instrumentRef })
          : null;
        const venueDoc = await tryRead(objects, { type: 'ExecutionVenue', id: vid });
        let vScopes = readinessScopesByVenue.get(vid);
        if (!vScopes) {
          vScopes = new Set(['all_venue']);
          readinessScopesByVenue.set(vid, vScopes);
        }
        addMarketScopesToSetQuery(vScopes, mkt, inst, venueDoc);
        if (program?.properties?.paradigm === 'cross_arb_carry') vScopes.add('funding_transfer');
      }
      const regimes = await objects.follow(mktRef, 'regimes');
      const latestReg = latestRegimeByEventAtQuery(regimes);
      if (latestReg) {
        const regState = latestReg.properties?.regimeState;
        const regReviews = await objects.follow(latestReg.ref, 'reviews');
        const regBlocked = regReviews.some((r) => !['resolved', 'dismissed'].includes(r.properties?.status));
        if (regBlocked || (['toxic_flow_spike', 'chain_congested'].includes(regState) && (!allowedRegimes || !allowedRegimes.has(regState)))) {
          toxicOrBlockedRegimeCount += 1;
        }
      }
    }

    const blockedCorridorIds = new Set();
    for (const unitId of readinessUnitIds) {
      const unitRef = { type: 'SettlementUnit', id: unitId };
      const outbound = await objects.follow(unitRef, 'outboundCorridors');
      const inbound = await objects.follow(unitRef, 'inboundCorridors');
      for (const cor of [...outbound, ...inbound]) {
        const corReviews = await objects.follow(cor.ref, 'reviews');
        const corReviewBlocked = corReviews.some((r) => !['resolved', 'dismissed'].includes(r.properties?.status));
        if (cor.properties?.status === 'paused' || corReviewBlocked) {
          blockedCorridorIds.add(cor.ref.id);
        }
      }
    }
    const pausedCorridorCount = blockedCorridorIds.size;

    const groups = await objects.follow(mandate, 'positionGroups');
    let imbalancedGroupCount = 0;
    for (const grp of groups) {
      const grpReviews = await objects.follow(grp.ref, 'reviews');
      const grpBlocked = grpReviews.some((r) => !['resolved', 'dismissed'].includes(r.properties?.status));
      if (grp.properties?.state === 'LegImbalanced' || grpBlocked) {
        imbalancedGroupCount += 1;
      }
    }

    const {
      blockingNotices: readinessVenueApiNotices,
      driftedSurfaces: readinessVenueApiSurfaces,
    } = await collectVenueApiBlockersQuery(objects, readinessVenueIds, readinessScopesByVenue);
    const blockingVenueApiNoticeCount = readinessVenueApiNotices.length + readinessVenueApiSurfaces.length;

    const corridorBlocked = program?.properties?.paradigm === 'cross_arb_carry' && pausedCorridorCount > 0;
    const upstreamHealthy = !['model_invalidated', 'data_stale', 'evaluation_failed'].includes(program?.properties?.upstreamHealth)
      && !hasFailedEvaluation
      && programBlockingReviewCount === 0
      && toxicOrBlockedRegimeCount === 0
      && !corridorBlocked
      && blockingVenueApiNoticeCount === 0
      && imbalancedGroupCount === 0;
    const obsMs = mp.observedAt ? Date.parse(mp.observedAt) : null;
    const heartbeatStale = (typeof mp.heartbeatAgeSeconds === 'number' && mp.heartbeatAgeSeconds > 120)
      || (obsMs !== null && (!Number.isFinite(obsMs) || (Date.now() - obsMs) > 120_000));
    const driftFree = !['state_mismatch', 'digest_mismatch', 'heartbeat_lost'].includes(mp.syncDriftStatus)
      && (!mp.observedDigest || mp.observedDigest === mp.configDigest)
      && !heartbeatStale;
    const riskPolicyValid = Boolean(policy);
    const liveEligible = riskPolicyValid
      && Boolean(policy?.properties?.allowLiveExecution)
      && ledgerReconciled
      && blockingReviewCount === 0
      && hasSealedEvaluation
      && upstreamHealthy
      && driftFree;

    return {
      mandateId: mp.mandateId,
      state: mp.state,
      desiredState: mp.desiredState,
      observedState: mp.observedState,
      syncDriftStatus: heartbeatStale ? 'heartbeat_lost' : (mp.syncDriftStatus ?? 'unknown'),
      upstreamHealthy,
      programBlockingReviewCount,
      toxicOrBlockedRegimeCount,
      pausedCorridorCount,
      imbalancedGroupCount,
      driftFree,
      heartbeatStale,
      riskPolicyValid,
      ledgerReconciled,
      blockingReviewCount,
      blockingVenueApiNoticeCount,
      hasSealedEvaluation,
      hasExternalReceipt: Boolean(receipt),
      liveEligible,
      governanceOnly: true,
    };
  }),

  InspectObservableFreshness: scenarioSafe(async ({ asOf, maxAgeSeconds }, { objects }) => {
    const cutoffMs = Date.parse(asOf);
    const maxAgeMs = maxAgeSeconds * 1000;
    const items = await queryAll(objects, { type: 'Observable' });
    const stale = [];
    const fresh = [];
    const byType = {};

    for (const item of items) {
      const p = item.properties ?? item;
      const type = item.ref?.type ?? 'Unknown';
      const ts = Date.parse(p.eventAt);
      const ageMs = Number.isFinite(ts) ? cutoffMs - ts : Number.POSITIVE_INFINITY;
      byType[type] = (byType[type] ?? 0) + 1;
      const entry = {
        type,
        id: item.ref?.id,
        eventAt: p.eventAt,
        knownAt: p.knownAt ?? null,
        sourceSystem: p.sourceSystem ?? null,
        ageSeconds: Number.isFinite(ageMs) ? Math.round(ageMs / 1000) : null,
      };
      if (!Number.isFinite(ageMs) || ageMs > maxAgeMs || ageMs < -5000) {
        stale.push(entry);
      } else {
        fresh.push(entry);
      }
    }

    return {
      asOf,
      maxAgeSeconds,
      totalObserved: items.length,
      freshCount: fresh.length,
      staleCount: stale.length,
      byType,
      stale,
    };
  }),

  InspectEvidenceLineage: scenarioSafe(async ({ digest }, { objects }) => {
    const items = await queryAll(objects, { type: 'EvidenceBacked', where: { evidenceDigest: digest } });
    return {
      digest,
      matchCount: items.length,
      records: items.map((item) => ({
        type: item.ref?.type,
        id: item.ref?.id,
        sourceSystem: item.properties?.sourceSystem ?? null,
        knownAt: item.properties?.knownAt ?? null,
      })),
    };
  }),

  InspectProcessBottlenecks: scenarioSafe(async (_input, { objects }) => {
    const logs = await queryAll(objects, { type: 'ProcessLog' });
    const byProcess = {};
    let stateChanges = 0;
    const failureTransitions = [];

    for (const log of logs) {
      const p = log.properties ?? log;
      const key = log.ref?.type ?? 'ProcessLog';
      byProcess[key] = (byProcess[key] ?? 0) + 1;
      if (p.oldState !== p.newState) stateChanges += 1;
      if (['ActivationFailed', 'LegImbalanced', 'Blocked', 'hard_blocked'].includes(p.newState)) {
        failureTransitions.push({
          logType: key,
          processId: p.processId,
          oldState: p.oldState,
          newState: p.newState,
          action: p.action,
          actor: p.actor,
          timestamp: p.timestamp,
        });
      }
    }

    return {
      totalLogs: logs.length,
      stateChanges,
      byProcess,
      failureTransitionCount: failureTransitions.length,
      failureTransitions,
    };
  }),

  InspectHoldoutWindow: scenarioSafe(async ({ study, rangeFrom, rangeTo }, { objects }) => {
    const splits = await queryAll(objects, { type: 'ValidationSplit', where: { studyRef: study.id } });
    const reqStart = Date.parse(rangeFrom);
    const reqEnd = Date.parse(rangeTo);
    const overlaps = (from, to) => Date.parse(from) <= reqEnd && Date.parse(to) >= reqStart;

    const overlappingHoldouts = splits
      .filter((s) => ['holdout', 'sealed_holdout'].includes(s.properties?.role) && overlaps(s.properties.rangeFrom, s.properties.rangeTo))
      .map((s) => ({ splitId: s.ref?.id, role: s.properties.role, rangeFrom: s.properties.rangeFrom, rangeTo: s.properties.rangeTo, frozen: s.properties.frozen }));

    return {
      studyId: study.id,
      rangeFrom,
      rangeTo,
      splitCount: splits.length,
      holdoutBlocked: overlappingHoldouts.some((h) => h.frozen),
      overlappingHoldouts,
    };
  }),

  SimulateOpportunitySensitivity: scenarioSafe(async ({ opportunity, costMultiplier, extraSlippageBps = 0 }, { objects }) => {
    const opp = await objects.read(opportunity);
    const p = opp.properties;
    const legs = await objects.follow(opportunity, 'legs');
    const baseCostBps = typeof p.costBreakdown?.totalCostBps === 'number' ? p.costBreakdown.totalCostBps : p.estimatedCostBps;
    const costCoverage = p.costBreakdown?.coverage ?? p.costCoverage;
    const baselineNetBps = p.estimatedEdgeBps - baseCostBps;
    const stressedCostBps = baseCostBps * costMultiplier + extraSlippageBps;
    const stressedNetBps = p.estimatedEdgeBps - stressedCostBps;

    return {
      opportunityId: p.opportunityId,
      paradigm: p.paradigm ?? null,
      opportunityFamily: p.opportunityFamily,
      legCount: legs.length,
      costCoverage,
      executable: false,
      estimatedEdgeBps: p.estimatedEdgeBps,
      baselineCostBps: baseCostBps,
      baselineNetBps,
      stressedCostBps,
      stressedNetBps,
      remainsPositive: stressedNetBps > 0,
      flippedSign: baselineNetBps > 0 && stressedNetBps <= 0,
    };
  }),

  ScanCrossVenueFundingOpportunities: scenarioSafe(async (input = {}, { objects }) => {
    const holdingHours = Number.isFinite(input.holdingHours) ? input.holdingHours : 24;
    const minNetEdge24hBps = Number.isFinite(input.minNetEdge24hBps) ? input.minNetEdge24hBps : 0;
    const minVolume24hUsd = Number.isFinite(input.minVolume24hUsd) ? input.minVolume24hUsd : 1_000_000;
    const feeMode = input.feeMode === 'maker' ? 'maker' : 'taker';
    const extraSlippageBps = Number.isFinite(input.extraSlippageBps) ? input.extraSlippageBps : 2;
    const maxAgeSeconds = Number.isFinite(input.maxAgeSeconds) ? input.maxAgeSeconds : 1800;
    const limit = Number.isFinite(input.limit) ? Math.min(100, Math.max(1, Math.floor(input.limit))) : 25;

    const [regimes, markets, instruments, venues, underlyings] = await Promise.all([
      queryAll(objects, { type: 'MarketRegime' }),
      queryAll(objects, { type: 'Market' }),
      queryAll(objects, { type: 'Instrument' }),
      queryAll(objects, { type: 'ExecutionVenue' }),
      queryAll(objects, { type: 'Underlying' }),
    ]);

    const marketById = new Map(markets.map((m) => [m.ref?.id ?? m.properties?.marketId, m]));
    const instrumentById = new Map(instruments.map((i) => [i.ref?.id ?? i.properties?.instrumentId, i]));
    const venueById = new Map(venues.map((v) => [v.ref?.id ?? v.properties?.venueId, v]));
    const underlyingById = new Map(underlyings.map((u) => [u.ref?.id ?? u.properties?.underlyingId, u]));

    const refMs = input.asOf ? Date.parse(input.asOf) : Date.now();
    if (!Number.isFinite(refMs)) {
      throw new Error(`Invalid asOf timestamp: ${input.asOf}`);
    }
    const maxAgeMs = maxAgeSeconds * 1000;

    // Apply Point-in-Time asOf cutoff & freshness window BEFORE selecting each market's latest regime
    const latestByMarket = new Map();
    for (const reg of regimes) {
      const mktId = reg.properties?.marketRef;
      if (!mktId) continue;
      const eventMs = Date.parse(reg.properties?.eventAt);
      if (!Number.isFinite(eventMs) || eventMs > (refMs + 60_000) || (refMs - eventMs) > maxAgeMs) continue;
      const prev = latestByMarket.get(mktId);
      latestByMarket.set(mktId, prev ? latestRegimeByEventAtQuery([prev, reg]) : reg);
    }

    const byUnderlying = new Map();
    const venueCoverage = {};
    let scannedMarketCount = 0;
    let skippedMissingPriceCount = 0;

    for (const [mktId, reg] of latestByMarket.entries()) {
      const mkt = marketById.get(mktId);
      if (!mkt) continue;
      const mkp = mkt.properties ?? {};
      if (mkp.status && mkp.status !== 'trading') continue;

      const inst = instrumentById.get(mkp.instrumentRef);
      const ip = inst?.properties ?? {};
      if (ip.productKind !== 'perpetual') continue;

      const venue = venueById.get(mkp.venueRef);
      const vp = venue?.properties ?? {};
      if (vp.status && vp.status !== 'active') continue;

      const rp = reg.properties ?? {};
      const ps = rp.pricingSurface ?? {};

      const intervalHours = Number(rp.fundingIntervalHours ?? ps.fundingIntervalHours);
      if (!Number.isFinite(intervalHours) || intervalHours <= 0 || intervalHours > 24) continue;

      const rawPeriodBps = Number(ps.fundingRateBps);
      const ratePerHour = Number.isFinite(Number(rp.fundingRateBpsPerHour))
        ? Number(rp.fundingRateBpsPerHour)
        : Number.isFinite(Number(ps.fundingRateBpsPerHour))
          ? Number(ps.fundingRateBpsPerHour)
          : (Number.isFinite(rawPeriodBps) ? rawPeriodBps / intervalHours : Number.NaN);
      if (!Number.isFinite(ratePerHour)) continue;

      const volume24hUsd = Number.isFinite(Number(ps.volume24hUsd)) ? Number(ps.volume24hUsd) : null;
      if (minVolume24hUsd > 0 && (volume24hUsd === null || volume24hUsd < minVolume24hUsd)) continue;

      const underlyingId = ip.underlyingRef;
      if (!underlyingId) continue;
      const underlying = underlyingById.get(underlyingId);
      const underlyingSymbol = underlying?.properties?.symbol ?? underlyingId;

      const mult = parsePerpUnitMultiplierQuery(mkp.venueSymbol, ip);
      const bidRaw = Number(rp.bidPrice);
      const askRaw = Number(rp.askPrice);
      const hasBook = Number.isFinite(bidRaw) && Number.isFinite(askRaw) && bidRaw > 0 && askRaw >= bidRaw;
      const midRaw = Number(rp.midPrice ?? ps.markPrice);
      const effectiveMidRaw = Number.isFinite(midRaw) && midRaw > 0 ? midRaw : (hasBook ? (bidRaw + askRaw) / 2 : Number.NaN);
      const storedSpreadBps = Number(rp.spreadBps);

      // Fail closed: require real executable top-of-book (or midPrice + explicit spreadBps) so unknown entry basis is never treated as free
      if (!Number.isFinite(effectiveMidRaw) || effectiveMidRaw <= 0 || (!hasBook && !Number.isFinite(storedSpreadBps))) {
        skippedMissingPriceCount += 1;
        continue;
      }

      const normMid = effectiveMidRaw / mult;
      const spreadBps = hasBook
        ? Math.max(0, ((askRaw - bidRaw) / effectiveMidRaw) * 10_000)
        : Math.max(0, storedSpreadBps);
      const halfSpreadFrac = (spreadBps / 10_000) / 2;
      const normBid = hasBook ? (bidRaw / mult) : (normMid * (1 - halfSpreadFrac));
      const normAsk = hasBook ? (askRaw / mult) : (normMid * (1 + halfSpreadFrac));
      const takerFeeBps = Number.isFinite(Number(mkp.feePpm)) ? Number(mkp.feePpm) / 100 : 5.0;
      const legFeeBps = feeMode === 'maker' ? takerFeeBps * 0.35 : takerFeeBps;
      const venueCode = vp.venueCode ?? mkp.venueRef;

      scannedMarketCount += 1;
      venueCoverage[venueCode] = (venueCoverage[venueCode] ?? 0) + 1;

      const entry = {
        marketId: mktId,
        regimeId: reg.ref?.id ?? rp.regimeId,
        venueId: mkp.venueRef,
        venueCode,
        venueSymbol: mkp.venueSymbol ?? mkp.title ?? mktId,
        underlyingId,
        underlyingSymbol,
        fundingRateBps: Number.isFinite(rawPeriodBps) ? rawPeriodBps : ratePerHour * intervalHours,
        fundingIntervalHours: intervalHours,
        fundingRateBpsPerHour: ratePerHour,
        fundingAprPct: Number.isFinite(Number(rp.fundingAprPct)) ? Number(rp.fundingAprPct) : (ratePerHour * 24 * 365) / 100,
        nextFundingAt: rp.nextFundingAt ?? ps.nextFundingAt ?? null,
        basisBps: Number.isFinite(Number(ps.basisBps)) ? Number(ps.basisBps) : null,
        openInterestUsd: Number.isFinite(Number(ps.openInterestUsd)) ? Number(ps.openInterestUsd) : null,
        volume24hUsd,
        normMid,
        normBid,
        normAsk,
        spreadBps: Math.max(0, spreadBps),
        legFeeBps,
        eventAt: rp.eventAt,
      };
      const list = byUnderlying.get(underlyingId) ?? [];
      list.push(entry);
      byUnderlying.set(underlyingId, list);
    }

    const candidates = [];
    for (const [, legs] of byUnderlying.entries()) {
      if (legs.length < 2) continue;
      for (let i = 0; i < legs.length; i += 1) {
        for (let j = i + 1; j < legs.length; j += 1) {
          const a = legs[i];
          const b = legs[j];
          if (a.venueId === b.venueId) continue;

          // Mechanical price-sanity guard against ticker collisions across exchanges
          if (a.normMid && b.normMid) {
            const ratio = Math.max(a.normMid, b.normMid) / Math.min(a.normMid, b.normMid);
            if (ratio > 1.25) continue;
          }

          const longLeg = a.fundingRateBpsPerHour <= b.fundingRateBpsPerHour ? a : b;
          const shortLeg = longLeg === a ? b : a;
          const grossSpreadBpsPerHour = shortLeg.fundingRateBpsPerHour - longLeg.fundingRateBpsPerHour;
          if (!(grossSpreadBpsPerHour > 0)) continue;

          const grossAprPct = (grossSpreadBpsPerHour * 24 * 365) / 100;
          const grossEdgeHorizonBps = grossSpreadBpsPerHour * holdingHours;
          const grossEdge24hBps = grossSpreadBpsPerHour * 24;
          const grossEdge72hBps = grossSpreadBpsPerHour * 72;

          const roundTripFeeBps = 2 * (longLeg.legFeeBps + shortLeg.legFeeBps);
          let rawEntryBasisBps = 0;
          if (longLeg.normAsk && shortLeg.normBid && longLeg.normMid && shortLeg.normMid) {
            const avgMid = (longLeg.normMid + shortLeg.normMid) / 2;
            rawEntryBasisBps = ((longLeg.normAsk - shortLeg.normBid) / avgMid) * 10_000;
          }
          const adverseEntryBasisCostBps = Math.max(0, rawEntryBasisBps);
          const exitHalfSpreadBps = 0.5 * (longLeg.spreadBps + shortLeg.spreadBps);
          const totalRoundTripCostBps = roundTripFeeBps + adverseEntryBasisCostBps + exitHalfSpreadBps + extraSlippageBps;

          const netEdgeHorizonBps = grossEdgeHorizonBps - totalRoundTripCostBps;
          const netEdge24hBps = grossEdge24hBps - totalRoundTripCostBps;
          const netEdge72hBps = grossEdge72hBps - totalRoundTripCostBps;
          const breakevenHours = totalRoundTripCostBps / grossSpreadBpsPerHour;

          const longNextMs = longLeg.nextFundingAt ? Date.parse(longLeg.nextFundingAt) : Number.NaN;
          const shortNextMs = shortLeg.nextFundingAt ? Date.parse(shortLeg.nextFundingAt) : Number.NaN;
          const nextSettlementSkewMinutes = Number.isFinite(longNextMs) && Number.isFinite(shortNextMs)
            ? Math.abs(longNextMs - shortNextMs) / 60_000
            : null;
          const intervalsMatch = longLeg.fundingIntervalHours === shortLeg.fundingIntervalHours;
          const settlementAligned = intervalsMatch && nextSettlementSkewMinutes !== null && nextSettlementSkewMinutes <= 5;

          const minPairVolume24hUsd = longLeg.volume24hUsd !== null && shortLeg.volume24hUsd !== null
            ? Math.min(longLeg.volume24hUsd, shortLeg.volume24hUsd)
            : null;

          candidates.push({
            underlyingId: longLeg.underlyingId,
            underlyingSymbol: longLeg.underlyingSymbol,
            longMarketId: longLeg.marketId,
            longVenueCode: longLeg.venueCode,
            longVenueSymbol: longLeg.venueSymbol,
            longFundingRateBps: roundFundingNum(longLeg.fundingRateBps, 4),
            longFundingIntervalHours: longLeg.fundingIntervalHours,
            longFundingRateBpsPerHour: roundFundingNum(longLeg.fundingRateBpsPerHour, 4),
            longNextFundingAt: longLeg.nextFundingAt,
            longVolume24hUsd: longLeg.volume24hUsd !== null ? Math.round(longLeg.volume24hUsd) : null,
            shortMarketId: shortLeg.marketId,
            shortVenueCode: shortLeg.venueCode,
            shortVenueSymbol: shortLeg.venueSymbol,
            shortFundingRateBps: roundFundingNum(shortLeg.fundingRateBps, 4),
            shortFundingIntervalHours: shortLeg.fundingIntervalHours,
            shortFundingRateBpsPerHour: roundFundingNum(shortLeg.fundingRateBpsPerHour, 4),
            shortNextFundingAt: shortLeg.nextFundingAt,
            shortVolume24hUsd: shortLeg.volume24hUsd !== null ? Math.round(shortLeg.volume24hUsd) : null,
            grossSpreadBpsPerHour: roundFundingNum(grossSpreadBpsPerHour, 4),
            grossAprPct: roundFundingNum(grossAprPct, 2),
            grossEdgeHorizonBps: roundFundingNum(grossEdgeHorizonBps, 3),
            rawEntryBasisBps: roundFundingNum(rawEntryBasisBps, 3),
            adverseEntryBasisCostBps: roundFundingNum(adverseEntryBasisCostBps, 3),
            roundTripFeeBps: roundFundingNum(roundTripFeeBps, 3),
            exitHalfSpreadBps: roundFundingNum(exitHalfSpreadBps, 3),
            extraSlippageBps: roundFundingNum(extraSlippageBps, 3),
            totalRoundTripCostBps: roundFundingNum(totalRoundTripCostBps, 3),
            netEdgeHorizonBps: roundFundingNum(netEdgeHorizonBps, 3),
            netEdge24hBps: roundFundingNum(netEdge24hBps, 3),
            netEdge72hBps: roundFundingNum(netEdge72hBps, 3),
            breakevenHours: roundFundingNum(breakevenHours, 2),
            intervalsMatch,
            nextSettlementSkewMinutes: roundFundingNum(nextSettlementSkewMinutes, 1),
            settlementAligned,
            minPairVolume24hUsd: minPairVolume24hUsd !== null ? Math.round(minPairVolume24hUsd) : null,
            executable: false,
          });
        }
      }
    }

    const filtered = candidates
      .filter((c) => c.netEdge24hBps >= minNetEdge24hBps)
      .sort((a, b) => (b.netEdgeHorizonBps - a.netEdgeHorizonBps) || (b.grossSpreadBpsPerHour - a.grossSpreadBpsPerHour));

    return {
      asOf: new Date(refMs).toISOString(),
      holdingHours,
      feeMode,
      minNetEdge24hBps,
      minVolume24hUsd,
      scannedMarketCount,
      skippedMissingPriceCount,
      scannedUnderlyingCount: byUnderlying.size,
      venueCoverage,
      candidatePairCount: candidates.length,
      positiveNetCount: candidates.filter((c) => c.netEdge24hBps > 0).length,
      returnedCount: Math.min(limit, filtered.length),
      executable: false,
      opportunities: filtered.slice(0, limit),
    };
  }),

  ValidateFundingArbTriage: scenarioSafe(async ({ opportunity }, { objects }) => {
    const doc = await objects.read(opportunity);
    const p = doc.properties ?? {};
    const legs = await objects.follow(opportunity, 'legs');
    const reviews = await objects.follow(opportunity, 'reviews');
    const openReviewCount = reviews.filter((r) => !['resolved', 'dismissed'].includes(r.properties?.status)).length;

    const unitIds = new Set();
    for (const leg of legs) {
      const mktId = leg.properties?.marketRef;
      if (!mktId) continue;
      const mkt = await tryRead(objects, { type: 'Market', id: mktId });
      if (mkt?.properties?.baseUnitRef) unitIds.add(mkt.properties.baseUnitRef);
      if (mkt?.properties?.quoteUnitRef) unitIds.add(mkt.properties.quoteUnitRef);
    }

    const pausedCorridors = new Set();
    for (const unitId of unitIds) {
      const uRef = { type: 'SettlementUnit', id: unitId };
      const outbound = await objects.follow(uRef, 'outboundCorridors');
      const inbound = await objects.follow(uRef, 'inboundCorridors');
      for (const cor of [...outbound, ...inbound]) {
        if (cor.properties?.status === 'paused') pausedCorridors.add(cor.ref?.id ?? cor.properties?.corridorId);
      }
    }

    const edgeBps = Number(p.estimatedEdgeBps);
    const costBps = Number(typeof p.costBreakdown?.totalCostBps === 'number' ? p.costBreakdown.totalCostBps : p.estimatedCostBps);
    const netEdgeBps = Number.isFinite(edgeBps) && Number.isFinite(costBps) ? roundFundingNum(edgeBps - costBps, 4) : null;
    const issues = [];

    if (p.executable !== false) issues.push('opportunity_must_remain_non_executable');
    if (p.opportunityFamily !== 'funding_arb') issues.push(`unexpected_opportunity_family:${p.opportunityFamily ?? 'missing'}`);
    if (netEdgeBps === null) issues.push('missing_edge_or_cost_metrics');

    const costComplete = (p.costBreakdown?.coverage ?? p.costCoverage) === 'complete';
    const hasTwoLegs = legs.length >= 2;
    const pausedCorridorCount = pausedCorridors.size;
    const riskState = p.riskState ?? null;
    const rejectionReason = p.rejectionReason ?? 'none';

    if (!riskState) {
      issues.push('missing_risk_state');
    } else if (riskState === 'bounded') {
      if (!costComplete) issues.push('bounded_requires_complete_cost_coverage');
      if (!hasTwoLegs) issues.push('bounded_requires_at_least_two_legs');
      if (!(netEdgeBps > 0)) issues.push('bounded_requires_positive_net_edge');
      if (pausedCorridorCount > 0) issues.push('bounded_blocked_by_paused_transfer_corridor');
      if (rejectionReason !== 'none') issues.push(`bounded_conflicts_with_rejection_reason:${rejectionReason}`);
    } else if (riskState === 'rejected') {
      if (rejectionReason === 'none') issues.push('rejected_requires_explicit_rejection_reason');
    } else if (riskState === 'partial_cost_unverified' && costComplete && !(netEdgeBps > 0)) {
      issues.push('negative_net_edge_with_complete_cost_must_be_rejected');
    }

    let recommendedDisposition = 'shadow_candidate';
    if (riskState === 'rejected' && rejectionReason !== 'none') {
      recommendedDisposition = `reject_${rejectionReason}`;
    } else if (pausedCorridorCount > 0 || !costComplete || !hasTwoLegs) {
      recommendedDisposition = 'reject_corridor_or_cost';
    } else if (!(netEdgeBps > 0)) {
      recommendedDisposition = 'reject_cost_exceeds_edge';
    } else if (openReviewCount > 0) {
      recommendedDisposition = 'needs_human_review';
    }

    return {
      valid: issues.length === 0,
      opportunityId: p.opportunityId ?? doc.ref?.id,
      netEdgeBps,
      costCoverage: p.costBreakdown?.coverage ?? p.costCoverage ?? 'unknown',
      riskState,
      rejectionReason,
      legCount: legs.length,
      pausedCorridorCount,
      openReviewCount,
      recommendedDisposition,
      issues,
      executable: false,
    };
  }),

  MatchTradingDecision: scenarioSafe(async ({ policy, review }) => {
    const objs = review?.objects ?? [];
    const types = new Set(objs.map((o) => o.type ?? o.ref?.type).filter(Boolean));
    const policyTargets = {
      MandatePromotionDecisionLoop: ['TradingMandate', 'PlaybookProgram'],
      PortfolioRiskDecisionLoop: ['RiskPolicy', 'Portfolio', 'PositionGroup', 'MarginAccount'],
      ResearchDecisionLoop: ['Study', 'EvaluationReport', 'PlaybookProgram'],
    };
    const expected = policyTargets[policy] ?? [];
    const matchedType = expected.find((t) => types.has(t));
    if (!matchedType) {
      return { matched: false };
    }
    const primary = objs.find((o) => (o.type ?? o.ref?.type) === matchedType);
    const targetId = primary?.id ?? primary?.ref?.id ?? review?.id ?? 'unknown';
    return {
      matched: true,
      matchKey: `${policy}:${matchedType}:${targetId}`,
      name: `${policy} 决策档案 (${matchedType}:${targetId})`,
      evidence: 'live_readonly',
    };
  }),

  EvaluateTradingDecisionOutcome: scenarioSafe(async ({ decision, observation }) => {
    const expected = decision?.properties?.judgment?.expectedMetrics ?? decision?.judgment?.expectedMetrics ?? {};
    const actual = observation?.properties?.metrics ?? observation?.metrics ?? {};

    const minNetBps = typeof expected.minMeanNetBps === 'number' ? expected.minMeanNetBps : null;
    const actualNetBps = typeof actual.meanNetBps === 'number' ? actual.meanNetBps : null;
    const maxDd = typeof expected.maxDrawdownPct === 'number' ? expected.maxDrawdownPct : null;
    const actualDd = typeof actual.maxDrawdownPct === 'number' ? actual.maxDrawdownPct : null;

    if (actualNetBps === null && actualDd === null) {
      return { assessment: 'insufficient', reason: '事后观测缺少 meanNetBps 或 maxDrawdownPct 指标' };
    }
    const netOk = minNetBps === null || (actualNetBps !== null && actualNetBps >= minNetBps);
    const ddOk = maxDd === null || (actualDd !== null && actualDd <= maxDd);
    return {
      assessment: netOk && ddOk ? 'supported' : 'refuted',
      netOk,
      ddOk,
      expectedMetrics: expected,
      actualMetrics: actual,
    };
  }),
};
