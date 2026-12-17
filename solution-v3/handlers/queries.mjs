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

export const queries = {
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
    for (const mktId of mp.targetMarketRefs ?? []) {
      const mkt = await tryRead(objects, { type: 'Market', id: mktId });
      if (!mkt) {
        compatibilityIssues.push(`missing_market:${mktId}`);
        continue;
      }
      const mkp = mkt.properties;
      const venue = await tryRead(objects, { type: 'ExecutionVenue', id: mkp.venueRef });
      if (!venue) {
        compatibilityIssues.push(`missing_venue:${mkp.venueRef}:${mktId}`);
        continue;
      }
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
        precision: mkp.precisionSpec ?? null,
        venueCapabilities: caps,
      });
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

    return {
      schemaVersion: 'monday.ontology_compiled_bundle.v3_1',
      mandateId: mp.mandateId,
      computeEndpointResourceId: mp.computeEndpointResourceId,
      environment: mp.environment,
      rustExecutionArchetype: pp.archetype,
      paradigm: pp.paradigm,
      compatible: compatibilityIssues.length === 0,
      compatibilityIssues,
      upstreamHealth: pp.upstreamHealth ?? 'healthy',
      syncDriftStatus: mp.syncDriftStatus ?? 'unknown',
      sealedEvaluationHash: passingEval?.properties?.sealedEvaluationHash ?? null,
      modelArtifactResourceId: pp.modelArtifactResourceId ?? null,
      factorAstJson: pp.factorAstJson ?? null,
      executionRules: pp.executionRules,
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
    for (const accId of mp.marginAccountRefs ?? []) {
      const acc = await tryRead(objects, { type: 'MarginAccount', id: accId });
      if (!acc || acc.properties?.reconciliationStatus !== 'reconciled') {
        ledgerReconciled = false;
      }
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
    for (const mktId of mp.targetMarketRefs ?? []) {
      const regimes = await objects.follow({ type: 'Market', id: mktId }, 'regimes');
      for (const reg of regimes) {
        const regState = reg.properties?.regimeState;
        const regReviews = await objects.follow(reg.ref, 'reviews');
        const regBlocked = regReviews.some((r) => !['resolved', 'dismissed'].includes(r.properties?.status));
        if (regBlocked || (['toxic_flow_spike', 'chain_congested'].includes(regState) && (!allowedRegimes || !allowedRegimes.has(regState)))) {
          toxicOrBlockedRegimeCount += 1;
        }
      }
    }

    const groups = await objects.follow(mandate, 'positionGroups');
    let imbalancedGroupCount = 0;
    for (const grp of groups) {
      const grpReviews = await objects.follow(grp.ref, 'reviews');
      const grpBlocked = grpReviews.some((r) => !['resolved', 'dismissed'].includes(r.properties?.status));
      if (grp.properties?.state === 'LegImbalanced' || grpBlocked) {
        imbalancedGroupCount += 1;
      }
    }

    const upstreamHealthy = !['model_invalidated', 'data_stale', 'evaluation_failed'].includes(program?.properties?.upstreamHealth)
      && !hasFailedEvaluation
      && programBlockingReviewCount === 0
      && toxicOrBlockedRegimeCount === 0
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
      imbalancedGroupCount,
      driftFree,
      heartbeatStale,
      riskPolicyValid,
      ledgerReconciled,
      blockingReviewCount,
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
