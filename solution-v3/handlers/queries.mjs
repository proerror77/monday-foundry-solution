// MondayV3 read-only analytics, Interface queries, counterfactual sensitivity,
// and native DecisionPolicy match/evaluate Functions.
// All functions here declare `scenarioEvaluation = true` so Foundry can evaluate them
// inside isolated Scenarios (`ontology_trial_scenarios` / `ontology_compare_scenarios`).

async function tryRead(objects, ref) {
  try {
    return await objects.read(ref);
  } catch {
    return null;
  }
}

function scenarioSafe(fn) {
  fn.scenarioEvaluation = true;
  return fn;
}

export const queries = {
  ReadV3DomainSource: async () => ({ readOnly: true, channel: 'data-connection-pipeline' }),

  InspectDeploymentReadiness: scenarioSafe(async ({ deployment }, { objects }) => {
    const dep = await objects.read(deployment);
    const dp = dep.properties;
    const proposal = dp.allocationProposalRef
      ? await tryRead(objects, { type: 'AllocationProposal', id: dp.allocationProposalRef })
      : null;
    const assessment = dp.riskAssessmentRef
      ? await tryRead(objects, { type: 'RiskAssessment', id: dp.riskAssessmentRef })
      : null;
    const approval = dp.approvalRef
      ? await tryRead(objects, { type: 'RiskApproval', id: dp.approvalRef })
      : null;
    const receipt = dp.lastReceiptRef
      ? await tryRead(objects, { type: 'ExecutionReceipt', id: dp.lastReceiptRef })
      : null;

    const now = Date.now();
    const allocationApproved = proposal?.properties.state === 'Approved';
    const riskPassed = assessment?.properties.result === 'pass'
      && Number.isFinite(Date.parse(assessment?.properties.validUntil ?? ''))
      && Date.parse(assessment.properties.validUntil) > now;
    const approvalValid = Boolean(approval)
      && approval.properties.approver !== dp.requestedBy
      && approval.properties.deploymentDigest === dp.configDigest
      && Number.isFinite(Date.parse(approval.properties.validUntil ?? ''))
      && Date.parse(approval.properties.validUntil) > now;

    return {
      deploymentId: dp.deploymentId,
      state: dp.state,
      desiredState: dp.desiredState,
      observedState: dp.observedState,
      allocationApproved,
      riskPassed,
      approvalValid,
      hasExternalReceipt: Boolean(receipt),
      governanceOnly: true,
    };
  }),

  InspectObservableFreshness: scenarioSafe(async ({ asOf, maxAgeSeconds }, { objects }) => {
    const cutoffMs = Date.parse(asOf);
    const maxAgeMs = maxAgeSeconds * 1000;
    const items = (await objects.query({ type: 'Observable', limit: 100 })).items ?? [];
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
    const items = (await objects.query({ type: 'EvidenceBacked', where: { evidenceDigest: digest }, limit: 100 })).items ?? [];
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
    const logs = (await objects.query({ type: 'ProcessLog', limit: 100 })).items ?? [];
    const byProcess = {};
    let stateChanges = 0;
    const failureTransitions = [];

    for (const log of logs) {
      const p = log.properties ?? log;
      const key = log.ref?.type ?? 'ProcessLog';
      byProcess[key] = (byProcess[key] ?? 0) + 1;
      if (p.oldState !== p.newState) stateChanges += 1;
      if (['ActivationFailed', 'Unknown', 'Failed', 'Blocked', 'Rejected'].includes(p.newState)) {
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

  InspectDataWindow: scenarioSafe(async ({ dataset, rangeFrom, rangeTo }, { objects }) => {
    const versions = (await objects.query({ type: 'DatasetVersion', where: { datasetRef: dataset.id }, limit: 100 })).items ?? [];
    const versionIds = new Set(versions.map((v) => v.ref?.id ?? v.properties?.snapshotId));
    const splits = (await objects.query({ type: 'ValidationSplit', limit: 100 })).items ?? [];
    const exposures = (await objects.query({ type: 'DataExposureRecord', limit: 100 })).items ?? [];

    const reqStart = Date.parse(rangeFrom);
    const reqEnd = Date.parse(rangeTo);
    const overlaps = (from, to) => Date.parse(from) <= reqEnd && Date.parse(to) >= reqStart;

    const overlappingHoldouts = splits
      .filter((s) => versionIds.has(s.properties?.datasetVersionRef) && s.properties?.role === 'holdout' && overlaps(s.properties.rangeFrom, s.properties.rangeTo))
      .map((s) => ({ splitId: s.ref?.id, rangeFrom: s.properties.rangeFrom, rangeTo: s.properties.rangeTo, frozen: s.properties.frozen }));

    const overlappingExposures = exposures
      .filter((e) => versionIds.has(e.properties?.datasetVersionRef) && overlaps(e.properties.rangeFrom, e.properties.rangeTo))
      .map((e) => ({ exposureId: e.ref?.id, studyRef: e.properties.studyRef, purpose: e.properties.purpose, rangeFrom: e.properties.rangeFrom, rangeTo: e.properties.rangeTo }));

    return {
      datasetId: dataset.id,
      rangeFrom,
      rangeTo,
      versionCount: versions.length,
      holdoutBlocked: overlappingHoldouts.some((h) => h.frozen),
      overlappingHoldouts,
      overlappingExposures,
    };
  }),

  SimulateOpportunitySensitivity: scenarioSafe(async ({ opportunity, costMultiplier, extraSlippageBps = 0 }, { objects }) => {
    const opp = await objects.read(opportunity);
    const p = opp.properties;
    const legs = await objects.follow(opportunity, 'legs');
    const baselineNetBps = p.estimatedEdgeBps - p.estimatedCostBps;
    const stressedCostBps = p.estimatedCostBps * costMultiplier + extraSlippageBps;
    const stressedNetBps = p.estimatedEdgeBps - stressedCostBps;

    return {
      opportunityId: p.opportunityId,
      opportunityFamily: p.opportunityFamily,
      legCount: legs.length,
      costCoverage: p.costCoverage,
      executable: false,
      estimatedEdgeBps: p.estimatedEdgeBps,
      baselineCostBps: p.estimatedCostBps,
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
      StrategyPromotionDecisionLoop: ['StrategyDeployment', 'StrategyValidation'],
      AllocationDecisionLoop: ['AllocationProposal', 'CapitalAllocation'],
      ResearchDecisionLoop: ['Study', 'ResearchPlanVersion', 'EvaluationReport'],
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
      name: `${policy} decision for ${matchedType}:${targetId}`,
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
      return { assessment: 'insufficient', reason: 'Observation carries neither meanNetBps nor maxDrawdownPct' };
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
