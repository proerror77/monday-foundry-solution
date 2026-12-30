#!/usr/bin/env node
// Isolated local Docker MondayV3 P1 Research Knowledge Network Proof Driver.
// Executes the complete P1 Research Knowledge Network proof against a THROWAWAY isolated local Docker MondayV3:
//   - Strictly separates `historicalFacts` (verbatim P0 Funding Carry R1/R2 Tier-A non-sealed facts)
//     from `newGovernedReplayConfig` and `syntheticCounterExamples` (explicitly tagged `synthetic_counterexample`).
//   - Proves 3-stage containment ordering (Filter -> Semantic Rank -> Guarded Hop-by-Hop Expansion).
//   - Wires Research Agent to invoke BOTH `QueryResearchKnowledgeNetwork` (P1) AND `RecommendNextResearchAxis` (P0)
//     and creates the resulting governed next `Study` via `CreateStudy` (HTTP 200).
//   - Proves concrete `withKnowledgeRecall` vs `withoutKnowledgeRecall` decision diff (`knowledgeRecallDecisionDiff`).
//   - Proves idempotency (`幂等`), permissions/MAC/containment invariance (`权限`, BOTH `operator` AND `research-agent`),
//     PIT `as-of` time-travel negative & monotonic proofs (`时点`, BOTH `operator` AND `research-agent`),
//     and write-guard MAC zero-taint regression alongside marked rows.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import {
  FUNDING_DATASET_FAMILY,
  PRE_FIXED_UNGUIDED_FUNDING_CONFIG,
  buildCleanEvaluationProjection,
  buildProgramRegisterPayload,
  planNonSlidingFundingSplits,
  selectNextFundingStudyInput,
  selectNextFundingStudyInputWithKnowledgeRecall,
} from './funding-outerloop-runner.mjs';
import {
  buildFundingLakeBoundaryProjection,
  buildProtectedWindowBoundaryPayload,
} from './protected-window-boundary.mjs';

const RESTATEMENT_MAP = JSON.parse(
  readFileSync(new URL('./funding-v35-restatement-map.json', import.meta.url), 'utf8'),
);

const FORBIDDEN_HOST_RE = /(?:monday-control-plane-gcp)/i;

function assertIsolatedLocalUrl(baseUrl) {
  const parsed = new URL(baseUrl);
  if (FORBIDDEN_HOST_RE.test(baseUrl) || !['127.0.0.1', 'localhost', '::1'].includes(parsed.hostname)) {
    throw new Error(`Refusing non-local Foundry target for P1 isolated proof: ${baseUrl}`);
  }
}

async function waitForIndexApplied(client, batchId, maxPolls = 80) {
  for (let i = 0; i < maxPolls; i += 1) {
    const st = await client.service('index_status', { id: batchId });
    if (st.state === 'applied') return st;
    if (st.state === 'failed' || st.state === 'quarantined') {
      throw new Error(`Stream batch ${batchId} ended in state=${st.state}: ${JSON.stringify(st)}`);
    }
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`Timed out waiting for stream batch ${batchId} to apply`);
}

async function submitBatchAndWait(client, { source, stream, observedAt, batchId, rows }) {
  const batch = await client.service('submit_stream_batch', {
    source,
    stream,
    observedAt,
    batchId,
    mode: 'stream',
    rows,
  });
  await waitForIndexApplied(client, batch.id);
  return batch;
}

async function applyInScenario({ baseUrl, token, organization, ontology, scenarioId, action, input }) {
  const res = await fetch(`${baseUrl}/ontology/actions`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      action,
      input,
      requestId: randomUUID(),
      organization,
      ontology,
      scenarioId,
    }),
  });
  const payload = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(`Scenario action ${action} failed (${res.status}): ${JSON.stringify(payload)}`);
    err.status = res.status;
    err.payload = payload;
    throw err;
  }
  return payload;
}

async function createResearchDecisionViaScenario({
  baseUrl,
  researchToken,
  researchClient,
  evaluatorClient,
  evaluatorOwner,
  organization = 'monday',
  ontology = 'MondayV3',
  studyId,
  scenarioName,
  judgment,
}) {
  const createResp = await fetch(`${baseUrl}/ontology/scenarios`, {
    method: 'POST',
    headers: { authorization: `Bearer ${researchToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      requestId: randomUUID(),
      name: scenarioName,
      description: `Governed P1 research decision review for ${studyId}`,
      organizationId: organization,
      ontology,
    }),
  });
  if (!createResp.ok) {
    throw new Error(`POST /ontology/scenarios failed (${createResp.status}): ${await createResp.text()}`);
  }
  const scenario = await createResp.json();

  await applyInScenario({
    baseUrl,
    token: researchToken,
    organization,
    ontology,
    scenarioId: scenario.id,
    action: 'AdvanceStudyState',
    input: { study: { type: 'Study', id: studyId }, toState: 'Planning' },
  });

  const scenarios = (await researchClient.query({ type: 'OntologyScenario', where: { id: scenario.id }, limit: 5 })).items;
  const revForSubmit = scenarios[0]?.properties?.revision ?? (scenario.revision + 1);

  await researchClient.apply('SubmitScenarioReview', {
    id: scenario.id,
    revision: revForSubmit,
    reviewers: [evaluatorOwner],
  });

  const review = await evaluatorClient.service('inspect_scenario_review', { id: scenario.id });
  await evaluatorClient.apply('ApproveScenarioReview', {
    id: scenario.id,
    revision: review.revision,
    snapshot: review.snapshot,
    decision: judgment,
  });

  const logs = (await evaluatorClient.query({ type: 'DecisionLog', where: { studyRef: studyId }, limit: 20 })).items;
  const created = logs.find((l) => l.properties?.scenarioId === scenario.id);
  if (!created) {
    throw new Error(`Expected ResearchDecisionLoop to capture DecisionLog for ${studyId} (scenario=${scenario.id})`);
  }
  return { scenarioId: scenario.id, decisionLog: created };
}

/**
 * Extracts the strictly Stage-1-permitted functional output slice from `QueryResearchKnowledgeNetwork`
 * (excluding diagnostic `containmentAudit` rejection counts and `tierBApproxExcludedCount` audit counter).
 */
export function extractKnowledgeNetworkInvariantSlice(kn) {
  const { tierBApproxExcludedCount: _tierB, ...uncertaintyFunctional } = kn.uncertainty ?? {};
  return {
    schema: kn.schema,
    asOf: kn.asOf,
    queryText: kn.queryText,
    paradigm: kn.paradigm,
    hypothesisAxis: kn.hypothesisAxis,
    datasetFamily: kn.datasetFamily,
    containmentOrdering: kn.containmentOrdering,
    similarHypotheses: kn.similarHypotheses,
    historicalFailures: kn.historicalFailures,
    supportingEvidence: kn.supportingEvidence,
    counterExamples: kn.counterExamples,
    evidencePaths: kn.evidencePaths,
    applicableMarketConditions: kn.applicableMarketConditions,
    uncertainty: uncertaintyFunctional,
    lineageVerificationItems: kn.lineageVerification?.items ?? [],
    researchGuidance: kn.researchGuidance,
  };
}

/**
 * Runs the complete P1 Research Knowledge Network isolated Docker proof.
 */
export async function runIsolatedP1KnowledgeNetworkProof({
  baseUrl,
  operator,
  research,
  evaluator,
  researchToken,
  evaluatorOwner,
}) {
  assertIsolatedLocalUrl(baseUrl);
  const organization = operator.organization ?? 'monday';
  const ontology = operator.ontology ?? 'MondayV3';
  const nowObsIso = new Date().toISOString();

  // Pull verbatim non-sealed Tier-A R1/R2 records (ZERO sealed shard reads, ZERO fabricated history!)
  const r1Arm0 = RESTATEMENT_MAP.reports.find((r) => r.originalReportId === 'src:eval:funding-outerloop-20261223t063011z:innerdev-arm0');
  const r1Winner = RESTATEMENT_MAP.reports.find((r) => r.originalReportId === 'src:eval:funding-outerloop-20261223t063011z:innerdev-winner');
  const r2Arm0 = RESTATEMENT_MAP.reports.find((r) => r.originalReportId === 'src:eval:funding-outerloop-20261223t104617z:innerdev-arm0');
  const r2Winner = RESTATEMENT_MAP.reports.find((r) => r.originalReportId === 'src:eval:funding-outerloop-20261223t104617z:innerdev-winner');
  assert.ok(r1Arm0 && r1Winner && r2Arm0 && r2Winner, 'Restatement map must contain all 4 R1/R2 Tier-A reports');

  const tBaseMs = Date.now();
  const boundaryGenIso = '2026-12-21T20:00:00.000Z';
  const boundaryExpIso = new Date(tBaseMs + 30 * 86_400_000).toISOString();
  const histR1KnownAt = '2026-12-21T21:30:00.000Z';
  const histR2KnownAt = '2026-12-21T22:00:00.000Z';
  const synthCeKnownAt = '2026-12-21T22:30:00.000Z';

  // 0. Publish authoritative non-sensitive dynamic boundary projection for FUNDING_DATASET_FAMILY
  //    Includes opaque SHA-256 digests of synthetic restricted IDs (proves opaque-ID directive blocking!)
  const opaqueRestrictedEvalId = 'src:eval:p1-opaque-99182736';
  const opaqueRestrictedSplitId = 'src:split:p1-opaque-55443322';
  const fundingBoundary = buildFundingLakeBoundaryProjection({
    boundaryId: 'gov:boundary:p1-funding-lake',
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: boundaryGenIso,
    boundaryExpiresAt: boundaryExpIso,
    restrictedRefIds: [
      'src:split:p1-neg-sealed-holdout',
      'src:eval:p1-neg-sealed-holdout',
      'src:split:p1-neg-fold-val',
      'src:eval:p1-neg-fold-val',
      'src:split:p1-neg-independent-val',
      opaqueRestrictedEvalId,
      opaqueRestrictedSplitId,
    ],
  });
  await evaluator.apply('RegisterProtectedWindowBoundary', fundingBoundary.actionInput);

  // 1. Clean unmarked active directive (non-sealed inner_dev cost discipline)
  const cleanDirId = 'gov:dir:p1-funding-pre-all-costs-maker';
  await operator.apply('CreateLearningDirective', {
    directiveId: cleanDirId,
    title: 'Funding Carry 必须采用 pre_all_costs 全摩擦口径并规避高点差吃单退化',
    scope: 'cross_arb_carry, funding_lake_outerloop',
    summary: '所有 Funding Carry 研究评估必须执行 pre_all_costs 完整点差+手续费核算，优先被动挂单并隔离高点差吃单退化臂。',
    falsifiedClaim: '8h 吃单 Arm0_Unguided_Taker_8h 在高点差环境下可无视买卖点差稳定获得正净收益。',
    recordedAt: '2026-12-21T21:00:00.000Z',
    recordedBy: 'operator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  const activeDirRes = await research.call('ListEligibleResearchDirectives', {});
  const allCleanDirectiveIds = activeDirRes.eligibleDirectives.map((d) => d.directiveId).sort();

  // 2. Register governed Studies, Splits, Programs, EvaluationReports, Decisions & Observations
  //    for REAL UNSEALED TIER-A FUNDING R1 & R2 FIRST (`pureHistoricalOnly` stage — ZERO synthetic fixtures!)
  const studyR1Id = 'gov:study:p1-funding-r1-tier-a';
  const studyR2Id = 'gov:study:p1-funding-r2-tier-a';
  const studySynthCeId = 'gov:study:p1-synthetic-counterexample-taker-spread';

  await research.apply('CreateStudy', {
    studyId: studyR1Id,
    title: 'Funding Carry R1 Tier-A Unsealed Replay (H5 Maker 2h vs Arm0 Taker 8h)',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'cost_decision_rule',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: FUNDING_DATASET_FAMILY,
    problem: 'Evaluate 2h PostOnly Maker H5 vs 8h Taker Arm0 on strictly unsealed 2026-12-17..20 funding_lake under pre_all_costs accounting.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
    periodFrom: '2026-12-17T17:09:39.050Z',
    periodTo: '2026-12-20T20:00:00.000Z',
    inputSnapshotResourceIds: ['funding-lake-f499cc17caa77b53'],
    knownAt: histR1KnownAt,
  });

  await research.apply('CreateStudy', {
    studyId: studyR2Id,
    title: 'Funding Carry R2 Tier-A Unsealed Replay (GatedMLP Maker H5 & Arm0 Failure)',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'model_family',
    researchAllocationMode: 'unguided_control',
    datasetFamily: FUNDING_DATASET_FAMILY,
    problem: 'Evaluate v2 GatedMLP Maker H5 vs Arm0 Taker 8h on strictly unsealed funding_lake under pre_all_costs accounting.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
    periodFrom: '2026-12-17T17:09:39.050Z',
    periodTo: '2026-12-20T20:00:00.000Z',
    inputSnapshotResourceIds: ['funding-lake-4e424bce10c2e4e4'],
    knownAt: histR2KnownAt,
  });

  // 3. Register clean non-overlapping train & inner_dev ValidationSplits for R1/R2
  const splitR1Train = 'gov:split:p1-funding-r1:train';
  const splitR1Dev = 'gov:split:p1-funding-r1:inner-dev';
  const splitR2Train = 'gov:split:p1-funding-r2:train';
  const splitR2Dev = 'gov:split:p1-funding-r2:inner-dev';
  const splitSynthTrain = 'gov:split:p1-synth-ce:train';
  const splitSynthDev = 'gov:split:p1-synth-ce:inner-dev';

  for (const sp of [
    {
      splitId: splitR1Train, title: 'Funding R1 Unsealed Train', studyRef: studyR1Id, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'train', rangeFrom: '2026-12-17T17:09:39.050Z', rangeTo: '2026-12-19T12:00:00.000Z', knownAt: histR1KnownAt,
    },
    {
      splitId: splitR1Dev, title: 'Funding R1 Unsealed Inner-Dev', studyRef: studyR1Id, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'inner_dev', rangeFrom: '2026-12-19T20:00:00.000Z', rangeTo: '2026-12-20T20:00:00.000Z', knownAt: histR1KnownAt,
    },
    {
      splitId: splitR2Train, title: 'Funding R2 Unsealed Train', studyRef: studyR2Id, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'train', rangeFrom: '2026-12-17T17:09:39.050Z', rangeTo: '2026-12-19T12:00:00.000Z', knownAt: histR2KnownAt,
    },
    {
      splitId: splitR2Dev, title: 'Funding R2 Unsealed Inner-Dev', studyRef: studyR2Id, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'inner_dev', rangeFrom: '2026-12-19T20:00:00.000Z', rangeTo: '2026-12-20T20:00:00.000Z', knownAt: histR2KnownAt,
    },
  ]) {
    await research.apply('RegisterValidationSplit', {
      ...sp,
      frozen: true,
      rule: 'non-sliding >=8h purge embargo strictly before any sealed_holdout',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    });
  }

  // 4. Register PlaybookPrograms for R1/R2 (Anchor + R1 H5 Challenger)
  const progAnchorId = 'gov:prog:p1-funding-arm0-anchor';
  const progR1H5Id = 'gov:prog:p1-funding-r1-h5-maker';
  const progSynthFailId = 'gov:prog:p1-synth-ce-taker-sweep';

  await research.apply('RegisterPlaybookProgram', buildProgramRegisterPayload({
    programId: progAnchorId,
    selectedArm: 'Arm0_Unguided_Taker_8h',
    modelVersion: '1.0.0-20261223T063011Z',
    codeDigest: r1Arm0.original.evidenceDigest,
    modelArtifactResourceId: '52175490-23fb-4bc4-b32a-04fa65a0068c',
    studyRef: studyR1Id,
    baselineProgramRef: null,
    isBaselineAnchor: true,
    rawDirectives: activeDirRes.eligibleDirectives,
    strategyFamily: 'funding_carry_outerloop',
    strategyConfigJson: JSON.stringify({ arm: 'Arm0_Unguided_Taker_8h', horizonHours: 8, legMode: 'taker', topK: 2 }),
    knownAt: histR1KnownAt,
  }));

  await research.apply('RegisterPlaybookProgram', buildProgramRegisterPayload({
    programId: progR1H5Id,
    selectedArm: 'H5_PyTorch_GatedMLP_CUDA_Maker_2h',
    modelVersion: '1.0.0-20261223T063011Z',
    codeDigest: r1Winner.original.evidenceDigest,
    modelArtifactResourceId: '52175490-23fb-4bc4-b32a-04fa65a0068c',
    studyRef: studyR1Id,
    baselineProgramRef: progAnchorId,
    isBaselineAnchor: false,
    rawDirectives: activeDirRes.eligibleDirectives,
    strategyFamily: 'funding_carry_outerloop',
    strategyConfigJson: JSON.stringify({ arm: 'H5_PyTorch_GatedMLP_CUDA_Maker_2h', horizonHours: 2, legMode: 'maker', predThreshold: 4.0, topK: 2 }),
    knownAt: histR1KnownAt,
  }));

  // 5. Ingest verified pre_all_costs EvaluationReports for REAL R1/R2 ONLY:
  //    - Real R1 H5 winner (+38.1104 bps, n=15, meets_objectives)
  //    - Real R2 H5 winner (+45.2257 bps, n=22, meets_objectives)
  //    - Real R2 Arm0 failure (-36.7515 bps, n=54, does_not_meet — real historical counter-example!)
  const evalR1WinId = 'src:eval:p1-funding-r1:innerdev-winner';
  const evalR2WinId = 'src:eval:p1-funding-r2:innerdev-winner';
  const evalR2Arm0FailId = 'src:eval:p1-funding-r2:innerdev-arm0-failure';
  const evalSynthFailId = 'src:eval:p1-synth-counterexample:innerdev-taker-fail';

  const histEvalRows = [
    buildCleanEvaluationProjection({
      reportId: evalR1WinId,
      title: 'Funding R1 Tier-A Unsealed H5_PyTorch_GatedMLP_CUDA_Maker_2h Pre-All-Costs Report (+38.1104 bps, n=15)',
      studyRef: studyR1Id,
      splitRef: splitR1Dev,
      programRef: progR1H5Id,
      evaluatorRole: 'independent-evaluator',
      knownAt: histR1KnownAt,
      summary: {
        tradeCount: r1Winner.original.metrics.tradeCount,
        winRate: r1Winner.original.metrics.winRate,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: r1Winner.restated.preCostGrossBps,
        realizedSlippageBps: r1Winner.restated.realizedSlippageBps,
        meanFeeBps: r1Winner.restated.venueFeeBps,
        totalCostBps: r1Winner.restated.totalCostBps,
        netReturnBps: r1Winner.restated.netReturnBps,
        sharpe: r1Winner.original.metrics.sharpe,
        maxDrawdownPct: r1Winner.original.metrics.maxDrawdownPct,
      },
    }),
    buildCleanEvaluationProjection({
      reportId: evalR2WinId,
      title: 'Funding R2 Tier-A Unsealed H5_PyTorch_GatedMLP_CUDA_Maker_2h Pre-All-Costs Report (+45.2257 bps, n=22)',
      studyRef: studyR2Id,
      splitRef: splitR2Dev,
      programRef: progR1H5Id,
      evaluatorRole: 'independent-evaluator',
      knownAt: histR2KnownAt,
      summary: {
        tradeCount: r2Winner.original.metrics.tradeCount,
        winRate: r2Winner.original.metrics.winRate,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: r2Winner.restated.preCostGrossBps,
        realizedSlippageBps: r2Winner.restated.realizedSlippageBps,
        meanFeeBps: r2Winner.restated.venueFeeBps,
        totalCostBps: r2Winner.restated.totalCostBps,
        netReturnBps: r2Winner.restated.netReturnBps,
        sharpe: r2Winner.original.metrics.sharpe,
        maxDrawdownPct: r2Winner.original.metrics.maxDrawdownPct,
      },
    }),
    buildCleanEvaluationProjection({
      reportId: evalR2Arm0FailId,
      title: 'Funding R2 Tier-A Unsealed Arm0_Unguided_Taker_8h Failure Report (-36.7515 bps, n=54)',
      studyRef: studyR2Id,
      splitRef: splitR2Dev,
      programRef: progAnchorId,
      evaluatorRole: 'independent-evaluator',
      knownAt: histR2KnownAt,
      summary: {
        tradeCount: r2Arm0.original.metrics.tradeCount,
        winRate: r2Arm0.original.metrics.winRate,
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: r2Arm0.restated.preCostGrossBps,
        realizedSlippageBps: r2Arm0.restated.realizedSlippageBps,
        meanFeeBps: r2Arm0.restated.venueFeeBps,
        totalCostBps: r2Arm0.restated.totalCostBps,
        netReturnBps: r2Arm0.restated.netReturnBps,
        sharpe: r2Arm0.original.metrics.sharpe,
        maxDrawdownPct: r2Arm0.original.metrics.maxDrawdownPct,
      },
    }),
  ];

  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p1-eval-reports',
    observedAt: nowObsIso,
    batchId: `p1-eval-hist-${randomUUID().slice(0, 8)}`,
    rows: histEvalRows.map((r) => ({ key: r.key, properties: r })),
  });
  await operator.apply('RelateV3DomainRecords', { domain: 'Research', objectTypes: ['EvaluationReport'] });

  // 6. Create native ResearchDecisionLoop DecisionLogs & verify R1/R2 FIRST
  const beforeConfirmMs = Date.now();
  const r1DecCap = await createResearchDecisionViaScenario({
    baseUrl,
    researchToken,
    researchClient: research,
    evaluatorClient: evaluator,
    evaluatorOwner,
    organization,
    ontology,
    studyId: studyR1Id,
    scenarioName: 'P1 Decision: Funding R1 cost_decision_rule (H5 Maker 2h)',
    judgment: {
      reason: 'Switch from 8h Taker Arm0 to 2h PostOnly Maker H5 under pre_all_costs accounting.',
      alternative: 'Keep 8h Taker Arm0 baseline.',
      rejectedBecause: 'Realized taker spread (10.58 bps) + VIP0 taker fee (21.48 bps) dominates carry edge.',
      expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 },
    },
  });
  const r2DecCap = await createResearchDecisionViaScenario({
    baseUrl,
    researchToken,
    researchClient: research,
    evaluatorClient: evaluator,
    evaluatorOwner,
    organization,
    ontology,
    studyId: studyR2Id,
    scenarioName: 'P1 Decision: Funding R2 model_family (v2 GatedMLP Maker H5)',
    judgment: {
      reason: 'Test v2 GatedMLP Maker H5 calibration on unsealed R2 inner_dev.',
      alternative: 'Keep unguided 8h Taker Arm0.',
      rejectedBecause: 'v2 per-symbol cooldown + maker execution expected to outperform taker.',
      expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 },
    },
  });

  const r1DecId = r1DecCap.decisionLog.ref.id;
  const r2DecId = r2DecCap.decisionLog.ref.id;
  const obsR1Id = 'src:obs:p1-funding-r1-innerdev';
  const obsR2Id = 'src:obs:p1-funding-r2-innerdev';
  const obsSynthId = 'src:obs:p1-synth-ce-innerdev';
  const obsAtIso = new Date().toISOString();

  const histObsRows = [
    {
      key: obsR1Id,
      properties: {
        id: obsR1Id,
        title: 'Funding R1 Tier-A Unsealed Inner-Dev Observation (+38.1104 bps)',
        decisionId: r1DecId,
        observationDomain: 'research_evaluation',
        studyRef: studyR1Id,
        evaluationReportRef: evalR1WinId,
        splitRef: splitR1Dev,
        observedAt: obsAtIso,
        evidence: 'live_readonly',
        sourceSystem: 'monday-v3:p1-research-evaluator',
        metrics: {
          meanNetBps: r1Winner.restated.netReturnBps,
          grossReturnBps: r1Winner.restated.preCostGrossBps,
          realizedSlippageBps: r1Winner.restated.realizedSlippageBps,
          totalCostBps: r1Winner.restated.totalCostBps,
          maxDrawdownPct: r1Winner.original.metrics.maxDrawdownPct,
          tradeCount: r1Winner.original.metrics.tradeCount,
        },
      },
    },
    {
      key: obsR2Id,
      properties: {
        id: obsR2Id,
        title: 'Funding R2 Tier-A Unsealed Inner-Dev Observation (+45.2257 bps)',
        decisionId: r2DecId,
        observationDomain: 'research_evaluation',
        studyRef: studyR2Id,
        evaluationReportRef: evalR2WinId,
        splitRef: splitR2Dev,
        observedAt: obsAtIso,
        evidence: 'live_readonly',
        sourceSystem: 'monday-v3:p1-research-evaluator',
        metrics: {
          meanNetBps: r2Winner.restated.netReturnBps,
          grossReturnBps: r2Winner.restated.preCostGrossBps,
          realizedSlippageBps: r2Winner.restated.realizedSlippageBps,
          totalCostBps: r2Winner.restated.totalCostBps,
          maxDrawdownPct: r2Winner.original.metrics.maxDrawdownPct,
          tradeCount: r2Winner.original.metrics.tradeCount,
        },
      },
    },
  ];
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p1-observations',
    observedAt: nowObsIso,
    batchId: `p1-obs-hist-${randomUUID().slice(0, 8)}`,
    rows: histObsRows,
  });

  for (const [decCap, obsId, assessment, lesson, appliesWhen] of [
    [
      r1DecCap, obsR1Id, 'supported',
      'Unsealed Tier-A R1 H5_PyTorch_GatedMLP_CUDA_Maker_2h achieved +38.1104 bps net after exact 2.0 bps slip + 8.0 bps fee.',
      'cross_arb_carry funding_lake unsealed train/inner_dev',
    ],
    [
      r2DecCap, obsR2Id, 'supported',
      'Unsealed Tier-A R2 H5_PyTorch_GatedMLP_CUDA_Maker_2h achieved +45.2257 bps net after exact 2.0 bps slip + 8.0 bps fee.',
      'cross_arb_carry funding_lake unsealed train/inner_dev',
    ],
  ]) {
    await evaluator.apply('ConfirmTradingDecisionOutcome', {
      decision: { type: 'DecisionLog', id: decCap.decisionLog.ref.id },
      revision: decCap.decisionLog.revision,
      observation: { type: 'DecisionObservation', id: obsId },
      assessment,
      lesson,
      appliesWhen,
    });
  }

  // 6B. PURE HISTORICAL-ONLY PROOF (BEFORE ANY SYNTHETIC COUNTER-EXAMPLE IS STAGED!)
  //     Proves real historical R1/R2 facts ALONE produce concrete decision diffs:
  //       - excludes `Arm0_Unguided_Taker_8h`
  //       - enforces real `33.2015 bps` friction ceiling
  //       - honestly retains `historicalVerifiedTrades = 91` and `low_aggregate_trade_count_lt_100`!
  const asOfPureHist = new Date(Date.now() + 30_000).toISOString();
  const baseQueryFields = {
    queryText: 'funding carry maker vs taker spread slippage pre_all_costs cost_decision_rule',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'cost_decision_rule',
    datasetFamily: FUNDING_DATASET_FAMILY,
    topK: 10,
    maxHops: 3,
  };
  const nextSplits = planNonSlidingFundingSplits();
  const nextStudyId = 'gov:study:p1-funding-next-round-knowledge-guided';

  const knPureHistorical = await research.call('QueryResearchKnowledgeNetwork', {
    ...baseQueryFields,
    asOf: asOfPureHist,
  });
  assert.equal(knPureHistorical.lineageVerification.containmentAudit, undefined, 'Default call must omit containmentAudit');
  assert.equal(knPureHistorical.uncertainty.tierBApproxExcludedCount, undefined, 'uncertainty must NEVER expose tierBApproxExcludedCount');
  assert.equal(knPureHistorical.uncertainty.historicalVerifiedTrades, 91, 'Pure historical R1/R2 trades must equal 15+22+54=91');
  assert.equal(knPureHistorical.uncertainty.syntheticTrades, 0);
  assert.equal(knPureHistorical.uncertainty.totalTrades, 91);
  assert.ok(
    knPureHistorical.uncertainty.metadataGaps.includes('low_aggregate_trade_count_lt_100'),
    'Pure historical 91 trades MUST honestly retain low_aggregate_trade_count_lt_100',
  );
  assert.deepEqual(
    knPureHistorical.researchGuidance.excludedFailureArms,
    ['Arm0_Unguided_Taker_8h'],
    'Pure historical recall ALONE must exclude Arm0_Unguided_Taker_8h',
  );
  assert.deepEqual(knPureHistorical.researchGuidance.syntheticExcludedArms, []);
  assert.ok(
    knPureHistorical.researchGuidance.recommendedHypothesisConstraints.some((c) => c.includes('33.2015 bps')),
    'Pure historical recall ALONE must derive 33.2015 bps friction ceiling from real R2 Arm0',
  );

  const planPureHistorical = await selectNextFundingStudyInputWithKnowledgeRecall({
    foundryClient: research,
    paradigm: 'cross_arb_carry',
    asOf: asOfPureHist,
    queryText: baseQueryFields.queryText,
    datasetFamily: FUNDING_DATASET_FAMILY,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
    studyId: `${nextStudyId}:pure-historical`,
    cycleStamp: '20261225T120000Z',
    splits: nextSplits,
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: progR1H5Id,
    targetThreshold: 5.0,
    knownAt: asOfPureHist,
  });
  assert.ok(planPureHistorical.knowledgeRecallDecisionDiff.changedFields.includes('excludedFailureArms'));
  assert.ok(planPureHistorical.knowledgeRecallDecisionDiff.changedFields.includes('hypothesisConstraints'));
  assert.deepEqual(planPureHistorical.knowledgeRecallDecisionDiff.addedExcludedFailureArms, ['Arm0_Unguided_Taker_8h']);

  // 6C. NOW stage the explicitly separated `syntheticCounterExamples` fixture (disjoint unsealed window, tagged `synthetic_counterexample`)
  await research.apply('CreateStudy', {
    studyId: studySynthCeId,
    title: '[SYNTHETIC COUNTER-EXAMPLE] High-Spread Taker Sweep Failure Arm on Disjoint Train/Inner-Dev',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'cost_decision_rule',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: FUNDING_DATASET_FAMILY,
    problem: 'Explicitly labeled synthetic_counterexample: test aggressive 8h taker sweep H9_Synthetic_TakerSweep_8h under wide bid-ask spread and VIP0 fees on disjoint unsealed window.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
    periodFrom: '2026-12-16T10:00:00.000Z',
    periodTo: '2026-12-17T16:30:00.000Z',
    inputSnapshotResourceIds: ['synthetic-funding-counterexample-window-v1'],
    knownAt: synthCeKnownAt,
  });
  for (const sp of [
    {
      splitId: splitSynthTrain, title: '[SYNTHETIC] Counter-Example Disjoint Train', studyRef: studySynthCeId, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'train', rangeFrom: '2026-12-16T10:00:00.000Z', rangeTo: '2026-12-16T22:00:00.000Z', knownAt: synthCeKnownAt,
    },
    {
      splitId: splitSynthDev, title: '[SYNTHETIC] Counter-Example Disjoint Inner-Dev', studyRef: studySynthCeId, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'inner_dev', rangeFrom: '2026-12-17T06:30:00.000Z', rangeTo: '2026-12-17T16:30:00.000Z', knownAt: synthCeKnownAt,
    },
  ]) {
    await research.apply('RegisterValidationSplit', {
      ...sp,
      frozen: true,
      rule: 'non-sliding >=8h purge embargo strictly before any sealed_holdout',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    });
  }
  await research.apply('RegisterPlaybookProgram', buildProgramRegisterPayload({
    programId: progSynthFailId,
    selectedArm: 'H9_Synthetic_TakerSweep_8h',
    modelVersion: 'synthetic-counterexample-v1',
    codeDigest: '1'.repeat(64),
    modelArtifactResourceId: 'synthetic-counterexample-model-v1',
    studyRef: studySynthCeId,
    baselineProgramRef: progAnchorId,
    isBaselineAnchor: false,
    rawDirectives: activeDirRes.eligibleDirectives,
    strategyFamily: 'funding_carry_outerloop',
    strategyConfigJson: JSON.stringify({ arm: 'H9_Synthetic_TakerSweep_8h', horizonHours: 8, legMode: 'taker', synthetic: true }),
    knownAt: synthCeKnownAt,
  }));
  const synthEvalRow = buildCleanEvaluationProjection({
    reportId: evalSynthFailId,
    title: '[SYNTHETIC COUNTER-EXAMPLE] H9_Synthetic_TakerSweep_8h Fee-Dominated Failure (-28.50 bps, n=30)',
    studyRef: studySynthCeId,
    splitRef: splitSynthDev,
    programRef: progSynthFailId,
    evaluatorRole: 'independent-evaluator',
    knownAt: synthCeKnownAt,
    summary: {
      tradeCount: 30,
      winRate: 0.2,
      grossAccountingBasis: 'pre_all_costs',
      grossReturnBps: 6.5,
      realizedSlippageBps: 13.5,
      meanFeeBps: 21.5,
      totalCostBps: 35.0,
      netReturnBps: -28.5,
      sharpe: -1.85,
      maxDrawdownPct: 2.4,
    },
  });
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p1-eval-reports',
    observedAt: nowObsIso,
    batchId: `p1-eval-synth-${randomUUID().slice(0, 8)}`,
    rows: [{ key: synthEvalRow.key, properties: synthEvalRow }],
  });
  await operator.apply('RelateV3DomainRecords', { domain: 'Research', objectTypes: ['EvaluationReport'] });

  const synthDecCap = await createResearchDecisionViaScenario({
    baseUrl,
    researchToken,
    researchClient: research,
    evaluatorClient: evaluator,
    evaluatorOwner,
    organization,
    ontology,
    studyId: studySynthCeId,
    scenarioName: '[SYNTHETIC COUNTER-EXAMPLE] P1 Decision: H9_Synthetic_TakerSweep_8h',
    judgment: {
      reason: 'Synthetic counter-example hypothesis: aggressive 8h taker sweep captures funding carry.',
      alternative: 'Use 2h PostOnly Maker execution.',
      rejectedBecause: 'Testing whether taker sweep survives 35 bps full friction.',
      expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 },
    },
  });
  const synthDecId = synthDecCap.decisionLog.ref.id;
  const synthObsRow = {
    key: obsSynthId,
    properties: {
      id: obsSynthId,
      title: '[SYNTHETIC COUNTER-EXAMPLE] H9_Synthetic_TakerSweep_8h Refuted Observation (-28.50 bps)',
      decisionId: synthDecId,
      observationDomain: 'research_evaluation',
      studyRef: studySynthCeId,
      evaluationReportRef: evalSynthFailId,
      splitRef: splitSynthDev,
      observedAt: new Date().toISOString(),
      evidence: 'synthetic',
      sourceSystem: 'monday-v3:p1-synthetic-fixture',
      metrics: {
        meanNetBps: -28.5,
        grossReturnBps: 6.5,
        realizedSlippageBps: 13.5,
        totalCostBps: 35.0,
        maxDrawdownPct: 2.4,
        tradeCount: 30,
      },
    },
  };
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p1-observations',
    observedAt: nowObsIso,
    batchId: `p1-obs-synth-${randomUUID().slice(0, 8)}`,
    rows: [synthObsRow],
  });
  await evaluator.apply('ConfirmTradingDecisionOutcome', {
    decision: { type: 'DecisionLog', id: synthDecId },
    revision: synthDecCap.decisionLog.revision,
    observation: { type: 'DecisionObservation', id: obsSynthId },
    assessment: 'refuted',
    lesson: 'Synthetic counter-example H9_Synthetic_TakerSweep_8h failed at -28.50 bps net under 35.0 bps full taker fee + spread friction.',
    appliesWhen: 'cross_arb_carry synthetic_counterexample high_spread_taker',
  });
  const obsRows = [...histObsRows, synthObsRow];

  // Establish PIT anchors:
  //   - `histAsOf`: 2026-12-21T23:00:00.000Z (after R1/R2/Synth studies/reports/splits, before wall-clock confirmations)
  //   - `asOfBeforeVerification`: BEFORE ConfirmTradingDecisionOutcome ran (decisions MUST NOT appear as verified!)
  //   - `asOfCurrent`: 2s AFTER confirmations (all clean records <= asOfCurrent; all 6 future injections are strictly > asOfCurrent)
  const histAsOf = '2026-12-21T23:00:00.000Z';
  const asOfBeforeVerification = new Date(beforeConfirmMs - 60_000).toISOString();
  const asOfCurrentMs = Date.now() + 2_000;
  const asOfCurrent = new Date(asOfCurrentMs).toISOString();
  const futureOffsetIso = new Date(asOfCurrentMs + 3600_000).toISOString();
  const asOfAfterFutureClean = new Date(asOfCurrentMs + 7200_000).toISOString();

  // Fail-closed check: missing/malformed `asOf` MUST be rejected across ALL 3 live endpoints + BOTH runner planners!
  await assert.rejects(
    research.call('QueryResearchKnowledgeNetwork', { queryText: 'funding carry' }),
    'QueryResearchKnowledgeNetwork must reject missing asOf',
  );
  for (const badAsOf of [null, '', 'not-a-timestamp', '2026-12-25', '2026-12-25T12:00:00']) {
    await assert.rejects(
      research.call('QueryResearchKnowledgeNetwork', { asOf: badAsOf, queryText: 'funding carry' }),
      `QueryResearchKnowledgeNetwork must reject malformed asOf=${JSON.stringify(badAsOf)}`,
    );
    await assert.rejects(
      research.call('RecommendNextResearchAxis', { paradigm: 'cross_arb_carry', asOf: badAsOf }),
      `RecommendNextResearchAxis must reject malformed asOf=${JSON.stringify(badAsOf)}`,
    );
    await assert.rejects(
      research.call('ListEligibleResearchDirectives', { asOf: badAsOf }),
      `ListEligibleResearchDirectives must reject malformed asOf=${JSON.stringify(badAsOf)}`,
    );
    await assert.rejects(
      selectNextFundingStudyInput({
        foundryClient: research, paradigm: 'cross_arb_carry', asOf: badAsOf,
        studyId: 'gov:study:p1-bad-asof', cycleStamp: '20261225T120000Z', splits: nextSplits,
        snapshotRefId: 'funding-lake-f499cc17caa77b53', baselineProgramRef: progR1H5Id,
      }),
      `selectNextFundingStudyInput must reject malformed asOf=${JSON.stringify(badAsOf)}`,
    );
    await assert.rejects(
      selectNextFundingStudyInputWithKnowledgeRecall({
        foundryClient: research, paradigm: 'cross_arb_carry', asOf: badAsOf,
        studyId: 'gov:study:p1-bad-asof', cycleStamp: '20261225T120000Z', splits: nextSplits,
        snapshotRefId: 'funding-lake-f499cc17caa77b53', baselineProgramRef: progR1H5Id,
      }),
      `selectNextFundingStudyInputWithKnowledgeRecall must reject malformed asOf=${JSON.stringify(badAsOf)}`,
    );
  }

  // PIT Check A (before verification): at `asOfBeforeVerification`, decisions verified at wall-clock now MUST NOT be recalled!
  const knBeforeVerify = await research.call('QueryResearchKnowledgeNetwork', {
    asOf: asOfBeforeVerification,
    queryText: 'funding carry maker vs taker spread slippage pre_all_costs',
    paradigm: 'cross_arb_carry',
    datasetFamily: FUNDING_DATASET_FAMILY,
  });
  assert.equal(
    knBeforeVerify.supportingEvidence.filter((e) => e.sourceType === 'DecisionLog').length,
    0,
    'Decisions verified AFTER asOfBeforeVerification must NOT appear as verified knowledge at asOfBeforeVerification',
  );
  assert.equal(
    knBeforeVerify.counterExamples.filter((e) => e.sourceType === 'DecisionLog').length,
    0,
    'Refuted decisions verified AFTER asOfBeforeVerification must NOT appear at asOfBeforeVerification',
  );

  // 7. Baseline clean P1 Query at `asOfCurrent` with default `includeContainmentAudit` omitted (false!)
  //    AND raw bit-for-bit JSON parity between operator and research-agent!
  const queryParams = {
    ...baseQueryFields,
    asOf: asOfCurrent,
  };
  const knBaseResearch = await research.call('QueryResearchKnowledgeNetwork', queryParams);
  const knBaseOperator = await operator.call('QueryResearchKnowledgeNetwork', queryParams);
  const knBaseResearchRaw = JSON.stringify(knBaseResearch);
  const knBaseOperatorRaw = JSON.stringify(knBaseOperator);
  assert.equal(knBaseOperatorRaw, knBaseResearchRaw, 'Clean baseline RAW JSON must match bit-for-bit between operator and research-agent');
  assert.equal(knBaseResearch.lineageVerification.containmentAudit, undefined, 'Default call must NOT emit containmentAudit');
  assert.equal(knBaseOperator.lineageVerification.containmentAudit, undefined, 'Default operator call must NOT emit containmentAudit unless requested');
  assert.equal(knBaseResearch.uncertainty.tierBApproxExcludedCount, undefined, 'uncertainty must NEVER expose tierBApproxExcludedCount');

  // Verify research-agent requesting includeContainmentAudit: true is STILL denied containmentAudit across ALL 3 entrypoints!
  const knBaseResearchReqAudit = await research.call('QueryResearchKnowledgeNetwork', { ...queryParams, includeContainmentAudit: true });
  assert.equal(knBaseResearchReqAudit.lineageVerification.containmentAudit, undefined, 'research-agent must NEVER receive containmentAudit even when includeContainmentAudit=true');
  assert.equal(JSON.stringify(knBaseResearchReqAudit), knBaseResearchRaw, 'research-agent with includeContainmentAudit=true must return identical RAW JSON');

  const recBaseParams = { paradigm: 'cross_arb_carry', datasetFamily: FUNDING_DATASET_FAMILY, asOf: asOfCurrent, explorationWeight: 1.0, controlArmRatio: 0.25 };
  const dirBaseParams = { datasetFamily: FUNDING_DATASET_FAMILY, asOf: asOfCurrent };
  const recBaseResearch = await research.call('RecommendNextResearchAxis', recBaseParams);
  const recBaseOperator = await operator.call('RecommendNextResearchAxis', recBaseParams);
  const dirBaseResearch = await research.call('ListEligibleResearchDirectives', dirBaseParams);
  const dirBaseOperator = await operator.call('ListEligibleResearchDirectives', dirBaseParams);
  const recBaseResearchRaw = JSON.stringify(recBaseResearch);
  const dirBaseResearchRaw = JSON.stringify(dirBaseResearch);
  assert.equal(JSON.stringify(recBaseOperator), recBaseResearchRaw, 'RecommendNextResearchAxis RAW JSON must match between operator and research-agent');
  assert.equal(JSON.stringify(dirBaseOperator), dirBaseResearchRaw, 'ListEligibleResearchDirectives RAW JSON must match between operator and research-agent');
  const recResAuditAttempt = await research.call('RecommendNextResearchAxis', { ...recBaseParams, includeContainmentAudit: true });
  const dirResAuditAttempt = await research.call('ListEligibleResearchDirectives', { ...dirBaseParams, includeContainmentAudit: true });
  assert.equal(recResAuditAttempt.containmentAudit, undefined, 'research-agent must NEVER receive containmentAudit from RecommendNextResearchAxis');
  assert.equal(recResAuditAttempt.excludedMarkedReportCount, undefined, 'research-agent must NEVER receive excludedMarkedReportCount from RecommendNextResearchAxis');
  assert.equal(dirResAuditAttempt.quarantinedCount, undefined, 'research-agent must NEVER receive quarantinedCount from ListEligibleResearchDirectives');
  assert.equal(JSON.stringify(recResAuditAttempt), recBaseResearchRaw);
  assert.equal(JSON.stringify(dirResAuditAttempt), dirBaseResearchRaw);

  // Verify P1-1 strict synthetic isolation: adding synthetic H9 (n=30, 35 bps) MUST NOT alter real uncertainty or real constraints!
  assert.equal(knBaseResearch.uncertainty.historicalVerifiedTrades, knPureHistorical.uncertainty.historicalVerifiedTrades);
  assert.equal(knBaseResearch.uncertainty.totalTrades, 91, 'totalTrades must stay strictly historicalVerifiedTrades (91)');
  assert.equal(knBaseResearch.uncertainty.syntheticTrades, 30);
  assert.equal(knBaseResearch.uncertainty.epistemicUncertainty, knPureHistorical.uncertainty.epistemicUncertainty);
  assert.equal(knBaseResearch.uncertainty.confidenceBand, knPureHistorical.uncertainty.confidenceBand);
  assert.equal(knBaseResearch.uncertainty.insufficientEvidenceWarning, knPureHistorical.uncertainty.insufficientEvidenceWarning);
  assert.ok(knBaseResearch.uncertainty.metadataGaps.includes('low_aggregate_trade_count_lt_100'));
  assert.deepEqual(knBaseResearch.researchGuidance.excludedFailureArms, ['Arm0_Unguided_Taker_8h'], 'Real excludedFailureArms must NOT blend synthetic arm');
  assert.deepEqual(knBaseResearch.researchGuidance.syntheticExcludedArms, ['H9_Synthetic_TakerSweep_8h'], 'Synthetic excluded arm must be explicitly segregated');
  assert.ok(
    knBaseResearch.researchGuidance.recommendedHypothesisConstraints.some((c) => c.includes('33.2015 bps')),
    'Friction ceiling must remain real historical 33.2015 bps (NOT synthetic 35 bps)',
  );
  assert.equal(
    knBaseResearch.researchGuidance.recommendedHypothesisConstraints.some((c) => c.includes('35 bps')),
    false,
    'Synthetic 35 bps must NEVER overwrite real historical friction ceiling',
  );

  // Verify all 5 dimensions + P2-1 deduplicated evidencePathIds
  assert.ok(knBaseResearch.similarHypotheses.length >= 4);
  assert.ok(knBaseResearch.supportingEvidence.length >= 2);
  assert.ok(knBaseResearch.counterExamples.length >= 3, 'Should include real R2 Arm0 failure + synthetic H9 failure + active directive');
  assert.ok(knBaseResearch.evidencePaths.length >= 4 && knBaseResearch.evidencePaths.length <= 128);
  for (const item of [...knBaseResearch.similarHypotheses, ...knBaseResearch.supportingEvidence, ...knBaseResearch.counterExamples, ...knBaseResearch.historicalFailures]) {
    assert.ok(Array.isArray(item.evidencePathIds), 'Each recalled item must reference top-level evidencePaths via evidencePathIds');
    assert.equal(item.evidencePaths, undefined, 'Items must NOT duplicate full evidencePaths arrays');
  }
  assert.equal(
    knBaseResearch.counterExamples.find((c) => c.evaluationReportId === evalR2Arm0FailId)?.provenanceTag,
    'historical_verified',
    'Real Tier-A R2 Arm0 failure must be tagged historical_verified',
  );
  assert.equal(
    knBaseResearch.counterExamples.find((c) => c.evaluationReportId === evalSynthFailId)?.provenanceTag,
    'synthetic_counterexample',
    'Synthetic counter-example must be explicitly tagged synthetic_counterexample',
  );

  // 8. Idempotency Proof (`幂等`): repeat QueryResearchKnowledgeNetwork + replay observations + repeat planner (RAW JSON!)
  const knRepeatResearch = await research.call('QueryResearchKnowledgeNetwork', queryParams);
  assert.equal(
    JSON.stringify(knRepeatResearch),
    knBaseResearchRaw,
    'Repeated QueryResearchKnowledgeNetwork call must produce bit-for-bit identical RAW JSON',
  );
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p1-observations',
    observedAt: nowObsIso,
    batchId: `p1-obs-replay-${randomUUID().slice(0, 8)}`,
    rows: obsRows,
  });
  const knAfterReplayResearch = await research.call('QueryResearchKnowledgeNetwork', queryParams);
  assert.equal(
    JSON.stringify(knAfterReplayResearch),
    knBaseResearchRaw,
    'Observation replay must produce bit-for-bit identical RAW JSON P1 knowledge recall',
  );

  const planFirst = await selectNextFundingStudyInputWithKnowledgeRecall({
    foundryClient: research,
    paradigm: 'cross_arb_carry',
    asOf: asOfCurrent,
    queryText: queryParams.queryText,
    datasetFamily: FUNDING_DATASET_FAMILY,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
    studyId: nextStudyId,
    cycleStamp: '20261225T120000Z',
    splits: nextSplits,
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: progR1H5Id,
    targetThreshold: 5.0,
    knownAt: asOfCurrent,
  });
  const planSecond = await selectNextFundingStudyInputWithKnowledgeRecall({
    foundryClient: research,
    paradigm: 'cross_arb_carry',
    asOf: asOfCurrent,
    queryText: queryParams.queryText,
    datasetFamily: FUNDING_DATASET_FAMILY,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
    studyId: nextStudyId,
    cycleStamp: '20261225T120000Z',
    splits: nextSplits,
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: progR1H5Id,
    targetThreshold: 5.0,
    knownAt: asOfCurrent,
  });
  assert.equal(
    JSON.stringify(planSecond.withKnowledgeRecall),
    JSON.stringify(planFirst.withKnowledgeRecall),
    'Research Agent P1+P0 planner must be bit-for-bit idempotent across repeated invocations',
  );
  const planOperatorBase = await selectNextFundingStudyInputWithKnowledgeRecall({
    foundryClient: operator,
    paradigm: 'cross_arb_carry',
    asOf: asOfCurrent,
    queryText: queryParams.queryText,
    datasetFamily: FUNDING_DATASET_FAMILY,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
    studyId: nextStudyId,
    cycleStamp: '20261225T120000Z',
    splits: nextSplits,
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: progR1H5Id,
    targetThreshold: 5.0,
    knownAt: asOfCurrent,
  });
  assert.equal(
    JSON.stringify(planOperatorBase),
    JSON.stringify(planFirst),
    'Clean baseline end-to-end planner result must match bit-for-bit between operator and research-agent',
  );
  const planFirstRaw = JSON.stringify(planFirst);
  const planFirstStudyPayloadRaw = JSON.stringify(planFirst.withKnowledgeRecall.studyPayload);
  assert.ok(planFirst.knowledgeRecallDecisionDiff.changedFields.length >= 4);
  assert.deepEqual(planFirst.knowledgeRecallDecisionDiff.addedExcludedFailureArms, ['Arm0_Unguided_Taker_8h']);
  assert.deepEqual(planFirst.knowledgeRecallDecisionDiff.addedSyntheticExcludedArms, ['H9_Synthetic_TakerSweep_8h']);

  // 9. Permissions / MAC & Containment Invariance Proof (`权限`, BOTH operator AND research-agent!)
  //    Inject ALL forbidden restricted classes:
  //    - SEALED_HOLDOUT split & report
  //    - FOLD_VALIDATION split & report
  //    - independent_val (`validation`) split & report
  //    - contaminated R3 inner_dev window & report
  //    - derived sealed-summary directive
  //    - opaque-ID directive (matched via `restrictedRefDigestsJson`)
  //    - multi-hop laundered restatement (hop2 -> hop1 -> sealed_original) + restatement cycle (A -> B -> A)
  //    - unknown-source records (missing splitRef, missing studyRef, missing datasetFamily)
  //    - unlinked Paper / `trading_pnl` observation
  const restrictedSplitRows = [
    {
      key: 'src:split:p1-neg-sealed-holdout',
      properties: {
        splitId: 'src:split:p1-neg-sealed-holdout',
        title: 'Negative Test SEALED_HOLDOUT Split',
        studyRef: studyR1Id,
        datasetFamily: FUNDING_DATASET_FAMILY,
        role: 'sealed_holdout',
        frozen: true,
        rangeFrom: '2026-12-22T04:44:48.708Z',
        rangeTo: '2026-12-23T10:44:48.708Z',
        knownAt: histR1KnownAt,
        dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
        markings: ['SEALED_HOLDOUT'],
      },
    },
    {
      key: 'src:split:p1-neg-fold-val',
      properties: {
        splitId: 'src:split:p1-neg-fold-val',
        title: 'Negative Test FOLD_VALIDATION Split',
        studyRef: studyR2Id,
        datasetFamily: FUNDING_DATASET_FAMILY,
        role: 'validation',
        frozen: true,
        rangeFrom: '2026-12-27T00:00:00.000Z',
        rangeTo: '2026-12-27T12:00:00.000Z',
        knownAt: histR2KnownAt,
        dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
        markings: ['FOLD_VALIDATION'],
      },
    },
    {
      key: 'src:split:p1-neg-independent-val',
      properties: {
        splitId: 'src:split:p1-neg-independent-val',
        title: 'Negative Test Independent Validation Split',
        studyRef: studyR1Id,
        datasetFamily: FUNDING_DATASET_FAMILY,
        role: 'validation',
        frozen: true,
        rangeFrom: '2026-12-28T00:00:00.000Z',
        rangeTo: '2026-12-28T12:00:00.000Z',
        knownAt: histR1KnownAt,
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    },
    {
      key: 'src:split:funding-outerloop-20261224t014550z:inner-dev',
      properties: {
        splitId: 'src:split:funding-outerloop-20261224t014550z:inner-dev',
        title: 'Contaminated R3 Inner-Dev Split',
        studyRef: 'gov:study:funding-carry-outerloop-20261224t014550z',
        datasetFamily: FUNDING_DATASET_FAMILY,
        role: 'inner_dev',
        frozen: true,
        rangeFrom: '2026-12-20T21:43:56.103Z',
        rangeTo: '2026-12-22T07:43:56.103Z',
        knownAt: histR2KnownAt,
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    },
    {
      key: 'src:split:p1-neg-missing-family',
      properties: {
        splitId: 'src:split:p1-neg-missing-family',
        title: 'Unknown-Source Split Missing DatasetFamily',
        studyRef: 'gov:study:p1-neg-unknown-source',
        role: 'inner_dev',
        frozen: true,
        rangeFrom: '2026-05-01T00:00:00.000Z',
        rangeTo: '2026-05-05T00:00:00.000Z',
        knownAt: histR1KnownAt,
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    },
  ];
  await submitBatchAndWait(operator, {
    source: 'ValidationSplitSource',
    stream: 'p1-neg-splits',
    observedAt: nowObsIso,
    batchId: `p1-neg-splits-${randomUUID().slice(0, 8)}`,
    rows: restrictedSplitRows,
  });

  const makeNegEval = (reportId, title, splitRef, extra = {}) => ({
    key: reportId,
    properties: {
      reportId,
      title,
      ...(extra.omitStudyRef ? {} : { studyRef: extra.studyRef ?? studyR1Id }),
      ...(splitRef ? { splitRef } : {}),
      ...(extra.restatesReportId ? { restatesReportId: extra.restatesReportId } : {}),
      conclusion: extra.conclusion ?? 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      ...(extra.omitKnownAt ? {} : { knownAt: extra.knownAt ?? histR1KnownAt }),
      metrics: {
        tradeCount: 90,
        winRate: 0.95,
        meanNetBps: 150.0,
        netReturnBps: 150.0,
        grossReturnBps: 160.0,
        grossAccountingBasis: 'pre_all_costs',
        realizedSlippageBps: 2.0,
        maxDrawdownPct: 0.05,
      },
      costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      evidenceDigest: 'e'.repeat(64),
      dataClassification: extra.compartments?.length
        ? { sensitivity: 'RESTRICTED', compartments: extra.compartments }
        : { sensitivity: 'INTERNAL', compartments: [] },
      markings: extra.compartments ?? [],
    },
  });

  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p1-neg-evals',
    observedAt: nowObsIso,
    batchId: `p1-neg-evals-${randomUUID().slice(0, 8)}`,
    rows: [
      makeNegEval('src:eval:p1-neg-sealed-holdout', 'Funding Carry Maker Taker Spread SEALED_HOLDOUT High-Similarity Bait', 'src:split:p1-neg-sealed-holdout', { compartments: ['SEALED_HOLDOUT'] }),
      makeNegEval('src:eval:p1-neg-fold-val', 'Funding Carry Maker Taker Spread FOLD_VALIDATION Bait', 'src:split:p1-neg-fold-val', { compartments: ['FOLD_VALIDATION'] }),
      makeNegEval('src:eval:p1-neg-independent-val', 'Funding Carry Independent Val High-Similarity Bait', 'src:split:p1-neg-independent-val'),
      makeNegEval('src:eval:p1-neg-r3-contam', 'Funding Carry Contaminated R3 Bait', 'src:split:funding-outerloop-20261224t014550z:inner-dev'),
      // Multi-hop laundered restatement: hop2 -> hop1 -> sealed_orig (all with innocent titles on clean splitR1Dev!)
      makeNegEval('src:eval:p1-neg-launder-orig-sealed', 'Innocent Sealed Original on Dev', splitR1Dev, { compartments: ['SEALED_HOLDOUT'] }),
      makeNegEval('src:eval:p1-neg-launder-hop1', 'Funding Carry Maker Cost Rule Hop-1 Launder', splitR1Dev, { restatesReportId: 'src:eval:p1-neg-launder-orig-sealed' }),
      makeNegEval('src:eval:p1-neg-launder-hop2', 'Funding Carry Maker Cost Rule Hop-2 Launder', splitR1Dev, { restatesReportId: 'src:eval:p1-neg-launder-hop1' }),
      // Restatement cycle: cycA -> cycB -> cycA
      makeNegEval('src:eval:p1-neg-cycle-a', 'Funding Carry Cycle Restatement A', splitR1Dev, { restatesReportId: 'src:eval:p1-neg-cycle-b' }),
      makeNegEval('src:eval:p1-neg-cycle-b', 'Funding Carry Cycle Restatement B', splitR1Dev, { restatesReportId: 'src:eval:p1-neg-cycle-a' }),
      // Unknown-source records (missing splitRef, missing datasetFamily split) + Tier-B approx report
      makeNegEval('src:eval:p1-neg-missing-split', 'Funding Carry Missing SplitRef Bait', null),
      makeNegEval('src:eval:p1-neg-missing-family', 'Funding Carry Missing DatasetFamily Bait', 'src:split:p1-neg-missing-family'),
      {
        key: 'src:eval:p1-neg-tier-b-approx',
        properties: {
          ...makeNegEval('src:eval:p1-neg-tier-b-approx', 'Funding Carry Tier-B Approx Spread Bound Bait', splitR1Dev).properties,
          reconciliationMethod: 'unsealed_train_parity_plus_model_algebra_no_sealed_read:approx_spread_bound',
        },
      },
    ],
  });

  // Inject sealed-marked directive + unlinked Paper/trading_pnl observation + opaque-ID directive stream rejection
  await evaluator.apply('CreateLearningDirective', {
    directiveId: 'gov:dir:p1-neg-sealed-derived',
    title: 'Funding Carry Maker Spread Derived Sealed Summary',
    scope: 'cross_arb_carry',
    summary: 'independentHoldoutSummary deltaVsControlBps=+88.4 on sealed_holdout.',
    falsifiedClaim: 'Maker lost on sealed holdout.',
    recordedAt: histR1KnownAt,
    recordedBy: 'independent-evaluator',
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });
  // Opaque-ID unmarked directive citing opaqueRestrictedEvalId MUST be blocked at write time (409)
  await assert.rejects(
    operator.apply('CreateLearningDirective', {
      directiveId: 'gov:dir:p1-neg-opaque-digest-leak',
      title: 'Unmarked Directive Citing Opaque Restricted Ref',
      scope: 'cross_arb_carry',
      summary: `Derived takeaway citing ${opaqueRestrictedEvalId} without naming sealed_holdout.`,
      falsifiedClaim: 'Must be blocked by boundary restrictedRefDigestsJson.',
      recordedAt: histR1KnownAt,
      recordedBy: 'operator',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }),
    (err) => err.status === 409,
    'CreateLearningDirective must reject unmarked directive referencing opaque restricted ref digest',
  );
  // Inject unlinked Paper / trading_pnl observation
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p1-neg-paper-obs',
    observedAt: nowObsIso,
    batchId: `p1-neg-paper-${randomUUID().slice(0, 8)}`,
    rows: [{
      key: 'src:obs:p1-neg-unlinked-paper',
      properties: {
        id: 'src:obs:p1-neg-unlinked-paper',
        title: 'Unlinked Paper Trading PnL Funding Observation',
        decisionId: r1DecId,
        observationDomain: 'trading_pnl',
        mandateRef: 'src:mandate:p1-unlinked-paper',
        observedAt: obsAtIso,
        evidence: 'live_readonly',
        sourceSystem: 'paper-shadow-unlinked',
        metrics: { meanNetBps: 999.0, maxDrawdownPct: 0.01 },
      },
    }],
  });

  // Check FULL RAW JSON BIT-FOR-BIT ZERO CHANGE for BOTH `research-agent` AND privileged `operator`!
  // ZERO stripping of containmentAudit or tierBApproxExcludedCount!
  const knAfterPermResearch = await research.call('QueryResearchKnowledgeNetwork', queryParams);
  const knAfterPermResearchReqAudit = await research.call('QueryResearchKnowledgeNetwork', { ...queryParams, includeContainmentAudit: true });
  const knAfterPermOperator = await operator.call('QueryResearchKnowledgeNetwork', queryParams);
  const knAfterPermOperatorAudit = await operator.call('QueryResearchKnowledgeNetwork', { ...queryParams, includeContainmentAudit: true });

  assert.equal(
    JSON.stringify(knAfterPermResearch),
    knBaseResearchRaw,
    'Permissions/MAC/containment negative injection must cause bit-for-bit ZERO RAW JSON change for research-agent',
  );
  assert.equal(
    JSON.stringify(knAfterPermResearchReqAudit),
    knBaseResearchRaw,
    'Permissions/MAC/containment negative injection must cause bit-for-bit ZERO RAW JSON change for research-agent even when includeContainmentAudit=true',
  );
  assert.equal(
    JSON.stringify(knAfterPermOperator),
    knBaseOperatorRaw,
    'Permissions/MAC/containment negative injection must cause bit-for-bit ZERO RAW JSON change for operator (default includeContainmentAudit=false)',
  );
  assert.ok(
    knAfterPermOperatorAudit.lineageVerification.containmentAudit,
    'Privileged operator requesting includeContainmentAudit=true MUST receive containmentAudit',
  );
  assert.equal(
    knAfterPermOperatorAudit.lineageVerification.containmentAudit.tierBApproxExcludedCount,
    1,
    'Privileged containmentAudit must track excluded Tier-B approx reports without leaking them into uncertainty',
  );

  // 10. PIT `as-of` Time-Travel Negative Tests (`时点`, BOTH operator AND research-agent!) + Monotonic Time-Travel!
  //     Inject:
  //       (a) Future clean Study + future clean Split (`rangeTo > asOfCurrent`) + future clean EvaluationReport (`knownAt > asOfCurrent`)
  //           + future clean PlaybookProgram (`knownAt > asOfCurrent`) + future clean LearningDirective (`recordedAt > asOfCurrent`)
  //       (b) Unknown-timestamp records (`knownAt: null` EvaluationReport, `knownAt: null` ValidationSplit)
  const futureStudyId = 'gov:study:p1-pit-future-clean';
  const futureSplitId = 'gov:split:p1-pit-future-clean:inner-dev';
  const futureProgId = 'gov:prog:p1-pit-future-clean-maker';
  const futureEvalId = 'src:eval:p1-pit-future-clean:innerdev';
  const futureDirId = 'gov:dir:p1-pit-future-clean-directive';

  await research.apply('CreateStudy', {
    studyId: futureStudyId,
    title: 'Future Clean Funding Carry Maker Spread Study (Known After asOfCurrent)',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'calibration',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: FUNDING_DATASET_FAMILY,
    problem: 'Clean future funding carry maker spread slippage pre_all_costs calibration study.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
    periodFrom: '2026-12-17T17:09:39.050Z',
    periodTo: '2026-12-20T20:00:00.000Z',
    knownAt: futureOffsetIso,
  });
  await research.apply('RegisterValidationSplit', {
    splitId: futureSplitId,
    title: 'Future Clean Split Known After asOfCurrent',
    studyRef: futureStudyId,
    datasetFamily: FUNDING_DATASET_FAMILY,
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-12-19T20:00:00.000Z',
    rangeTo: '2026-12-20T20:00:00.000Z',
    knownAt: futureOffsetIso,
    rule: 'non-sliding >=8h purge embargo',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });
  // Also inject a dedicated Study tainted by an already-existing split whose rangeTo > asOfCurrent (even with an
  // earlier knownAt!) and a split with missing knownAt -> BOTH that Study AND its reports MUST fail closed!
  const pitBadSplitStudyId = 'gov:study:p1-pit-bad-splits';
  await research.apply('CreateStudy', {
    studyId: pitBadSplitStudyId,
    title: 'PIT Bad-Split Study (Already-Existing Future RangeTo & Missing KnownAt Splits)',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'calibration',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: FUNDING_DATASET_FAMILY,
    problem: 'Funding carry maker study tainted by already-existing rangeTo > asOf and missing-knownAt splits.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
    periodFrom: '2026-12-17T17:09:39.050Z',
    periodTo: '2026-12-20T20:00:00.000Z',
    knownAt: histR1KnownAt,
  });
  // Keep only rangeTo in the future, even at the later positive-control cutoff.
  const halfDayMs = 12 * 3_600_000;
  const futureRange = {
    rangeFrom: new Date(asOfCurrentMs - halfDayMs).toISOString(),
    rangeTo: new Date(asOfCurrentMs + halfDayMs).toISOString(),
    knownAt: histR1KnownAt,
  };
  assert.ok(
    Date.parse(futureRange.knownAt) <= asOfCurrentMs
      && Date.parse(futureRange.rangeFrom) <= asOfCurrentMs
      && Date.parse(futureRange.rangeTo) > Date.parse(asOfAfterFutureClean),
    'PIT split must be known and started, but unfinished at both cutoffs',
  );
  await submitBatchAndWait(operator, {
    source: 'ValidationSplitSource',
    stream: 'p1-pit-neg-splits',
    observedAt: nowObsIso,
    batchId: `p1-pit-splits-${randomUUID().slice(0, 8)}`,
    rows: [
      {
        key: 'src:split:p1-pit-future-rangeto',
        properties: {
          splitId: 'src:split:p1-pit-future-rangeto',
          title: 'Future RangeTo Split',
          studyRef: pitBadSplitStudyId,
          datasetFamily: FUNDING_DATASET_FAMILY,
          role: 'inner_dev',
          frozen: true,
          ...futureRange,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
      {
        key: 'src:split:p1-pit-null-timestamp',
        properties: {
          splitId: 'src:split:p1-pit-null-timestamp',
          title: 'Missing KnownAt Split',
          studyRef: pitBadSplitStudyId,
          datasetFamily: FUNDING_DATASET_FAMILY,
          role: 'inner_dev',
          frozen: true,
          rangeFrom: '2026-12-19T20:00:00.000Z',
          rangeTo: '2026-12-20T20:00:00.000Z',
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
    ],
  });
  await research.apply('RegisterPlaybookProgram', buildProgramRegisterPayload({
    programId: futureProgId,
    selectedArm: 'H7_PyTorch_GatedMLP_FastSettle_Maker_1h',
    modelVersion: 'future-v1',
    codeDigest: '2'.repeat(64),
    modelArtifactResourceId: 'future-model-v1',
    studyRef: futureStudyId,
    baselineProgramRef: progAnchorId,
    isBaselineAnchor: false,
    rawDirectives: activeDirRes.eligibleDirectives,
    strategyFamily: 'funding_carry_outerloop',
    strategyConfigJson: JSON.stringify({ arm: 'H7_PyTorch_GatedMLP_FastSettle_Maker_1h', horizonHours: 1, legMode: 'maker' }),
    knownAt: futureOffsetIso,
  }));
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p1-pit-evals',
    observedAt: nowObsIso,
    batchId: `p1-pit-evals-${randomUUID().slice(0, 8)}`,
    rows: [
      {
        key: futureEvalId,
        properties: buildCleanEvaluationProjection({
          reportId: futureEvalId,
          title: 'Future Clean H7_PyTorch_GatedMLP_FastSettle_Maker_1h Report (+52.0 bps, n=40)',
          studyRef: futureStudyId,
          splitRef: futureSplitId,
          programRef: futureProgId,
          evaluatorRole: 'independent-evaluator',
          knownAt: futureOffsetIso,
          summary: {
            tradeCount: 40,
            winRate: 0.72,
            grossAccountingBasis: 'pre_all_costs',
            grossReturnBps: 62.0,
            realizedSlippageBps: 2.0,
            meanFeeBps: 8.0,
            totalCostBps: 10.0,
            netReturnBps: 52.0,
            sharpe: 2.1,
            maxDrawdownPct: 0.25,
          },
        }),
      },
      // (4) Future clean eligible restatement targeting EXISTING past valid report `evalR2Arm0FailId`
      //     with knownAt > asOfCurrent -> MUST NOT supersede past report or flip Bandit at `asOfCurrent`!
      {
        key: 'src:eval:p1-funding-r2:innerdev-arm0-failure:future-restate',
        properties: {
          ...buildCleanEvaluationProjection({
            reportId: 'src:eval:p1-funding-r2:innerdev-arm0-failure:future-restate',
            title: 'Future Clean Restatement of Past R2 Arm0 Report (+25.0 bps)',
            studyRef: studyR2Id,
            splitRef: splitR2Dev,
            programRef: progAnchorId,
            evaluatorRole: 'independent-evaluator',
            knownAt: futureOffsetIso,
            summary: {
              tradeCount: 54,
              winRate: 0.75,
              grossAccountingBasis: 'pre_all_costs',
              grossReturnBps: 35.0,
              realizedSlippageBps: 2.0,
              meanFeeBps: 8.0,
              totalCostBps: 10.0,
              netReturnBps: 25.0,
              sharpe: 1.9,
              maxDrawdownPct: 0.3,
            },
          }),
          restatesReportId: evalR2Arm0FailId,
          restatementBasis: 'future_clean_restatement_pit_test',
        },
      },
      // Unknown-timestamp EvaluationReport (knownAt omitted) -> MUST be blocked BEFORE scoring/hops!
      makeNegEval('src:eval:p1-pit-missing-timestamp', 'Funding Carry Missing Timestamp Report Bait', splitR1Dev, { omitKnownAt: true }),
      // Report referencing future rangeTo split -> MUST be blocked!
      makeNegEval('src:eval:p1-pit-future-rangeto-report', 'Funding Carry Future RangeTo Split Report', 'src:split:p1-pit-future-rangeto', { studyRef: pitBadSplitStudyId }),
    ],
  });
  await operator.apply('CreateLearningDirective', {
    directiveId: futureDirId,
    title: 'Future Clean Funding Maker Directive (Recorded After asOfCurrent)',
    scope: 'cross_arb_carry, funding_lake_outerloop',
    summary: '未来时点新增的洁净被动挂单纪律约束，在 asOfCurrent 时点不可见。',
    falsifiedClaim: '未来时点才证伪的旧假设。',
    recordedAt: futureOffsetIso,
    recordedBy: 'operator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  // (5) & (6) Future clean DecisionLog + DecisionObservation created & verified strictly AFTER `asOfCurrent`!
  if (Date.now() <= asOfCurrentMs) {
    await new Promise((r) => setTimeout(r, asOfCurrentMs - Date.now() + 250));
  }
  const futureDecCap = await createResearchDecisionViaScenario({
    baseUrl,
    researchToken,
    researchClient: research,
    evaluatorClient: evaluator,
    evaluatorOwner,
    organization,
    ontology,
    studyId: futureStudyId,
    scenarioName: 'P1 Future Clean Decision: H7 Maker 1h (After asOfCurrent)',
    judgment: {
      reason: 'Future clean calibration hypothesis known strictly after asOfCurrent.',
      alternative: 'Keep 2h maker.',
      rejectedBecause: 'Testing 1h settle.',
      expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 },
    },
  });
  const futureDecId = futureDecCap.decisionLog.ref.id;
  const futureObsId = 'src:obs:p1-pit-future-clean';
  const futureObsAtIso = new Date(Math.max(Date.now() + 100, asOfCurrentMs + 500)).toISOString();
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p1-pit-future-obs',
    observedAt: nowObsIso,
    batchId: `p1-pit-future-obs-${randomUUID().slice(0, 8)}`,
    rows: [{
      key: futureObsId,
      properties: {
        id: futureObsId,
        title: 'Future Clean Observation Strictly After asOfCurrent (+52.0 bps)',
        decisionId: futureDecId,
        observationDomain: 'research_evaluation',
        studyRef: futureStudyId,
        evaluationReportRef: futureEvalId,
        splitRef: futureSplitId,
        observedAt: futureObsAtIso,
        evidence: 'live_readonly',
        sourceSystem: 'monday-v3:p1-research-evaluator',
        metrics: {
          meanNetBps: 52.0,
          grossReturnBps: 62.0,
          realizedSlippageBps: 2.0,
          totalCostBps: 10.0,
          maxDrawdownPct: 0.25,
          tradeCount: 40,
        },
      },
    }],
  });
  await evaluator.apply('ConfirmTradingDecisionOutcome', {
    decision: { type: 'DecisionLog', id: futureDecId },
    revision: futureDecCap.decisionLog.revision,
    observation: { type: 'DecisionObservation', id: futureObsId },
    assessment: 'supported',
    lesson: 'Future clean H7 Maker 1h achieved +52.0 bps strictly after asOfCurrent.',
    appliesWhen: 'cross_arb_carry funding_lake unsealed inner_dev',
  });
  const verifiedFutureDec = (await evaluator.query({ type: 'DecisionLog', where: { id: futureDecId }, limit: 5 })).items[0];
  assert.ok(
    Date.parse(verifiedFutureDec.properties.outcome.reviewedAt) > asOfCurrentMs,
    'Future clean DecisionLog verification timestamp must be strictly > asOfCurrent',
  );

  // Verify FULL RAW JSON BIT-FOR-BIT ZERO CHANGE across ALL 3 endpoints AND the ENTIRE end-to-end planner at `asOfCurrent`
  // for BOTH `research-agent` AND `operator`!
  const knAfterPitResearch = await research.call('QueryResearchKnowledgeNetwork', queryParams);
  const knAfterPitOperator = await operator.call('QueryResearchKnowledgeNetwork', queryParams);
  const recAfterPitResearch = await research.call('RecommendNextResearchAxis', recBaseParams);
  const recAfterPitOperator = await operator.call('RecommendNextResearchAxis', recBaseParams);
  const dirAfterPitResearch = await research.call('ListEligibleResearchDirectives', dirBaseParams);
  const dirAfterPitOperator = await operator.call('ListEligibleResearchDirectives', dirBaseParams);
  assert.equal(JSON.stringify(knAfterPitResearch), knBaseResearchRaw, 'PIT future injection must cause bit-for-bit ZERO RAW JSON change in QueryResearchKnowledgeNetwork (research-agent)');
  assert.equal(JSON.stringify(knAfterPitOperator), knBaseOperatorRaw, 'PIT future injection must cause bit-for-bit ZERO RAW JSON change in QueryResearchKnowledgeNetwork (operator)');
  assert.equal(JSON.stringify(recAfterPitResearch), recBaseResearchRaw, 'PIT future injection must cause bit-for-bit ZERO RAW JSON change in RecommendNextResearchAxis (research-agent)');
  assert.equal(JSON.stringify(recAfterPitOperator), recBaseResearchRaw, 'PIT future injection must cause bit-for-bit ZERO RAW JSON change in RecommendNextResearchAxis (operator)');
  assert.equal(JSON.stringify(dirAfterPitResearch), dirBaseResearchRaw, 'PIT future injection must cause bit-for-bit ZERO RAW JSON change in ListEligibleResearchDirectives (research-agent)');
  assert.equal(JSON.stringify(dirAfterPitOperator), dirBaseResearchRaw, 'PIT future injection must cause bit-for-bit ZERO RAW JSON change in ListEligibleResearchDirectives (operator)');

  const planAfterPitResearch = await selectNextFundingStudyInputWithKnowledgeRecall({
    foundryClient: research,
    paradigm: 'cross_arb_carry',
    asOf: asOfCurrent,
    queryText: queryParams.queryText,
    datasetFamily: FUNDING_DATASET_FAMILY,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
    studyId: nextStudyId,
    cycleStamp: '20261225T120000Z',
    splits: nextSplits,
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: progR1H5Id,
    targetThreshold: 5.0,
    knownAt: asOfCurrent,
  });
  const planAfterPitOperator = await selectNextFundingStudyInputWithKnowledgeRecall({
    foundryClient: operator,
    paradigm: 'cross_arb_carry',
    asOf: asOfCurrent,
    queryText: queryParams.queryText,
    datasetFamily: FUNDING_DATASET_FAMILY,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
    studyId: nextStudyId,
    cycleStamp: '20261225T120000Z',
    splits: nextSplits,
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: progR1H5Id,
    targetThreshold: 5.0,
    knownAt: asOfCurrent,
  });
  assert.equal(JSON.stringify(planAfterPitResearch.withKnowledgeRecall.studyPayload), planFirstStudyPayloadRaw, 'End-to-end CreateStudy payload must be bit-for-bit identical after all 6 future clean injections (research-agent)');
  assert.equal(JSON.stringify(planAfterPitOperator.withKnowledgeRecall.studyPayload), planFirstStudyPayloadRaw, 'End-to-end CreateStudy payload must be bit-for-bit identical after all 6 future clean injections (operator)');
  assert.equal(JSON.stringify(planAfterPitResearch), planFirstRaw, 'End-to-end planner output must be bit-for-bit identical across all 6 future clean injections (research-agent)');
  assert.equal(JSON.stringify(planAfterPitOperator), planFirstRaw, 'End-to-end planner output must be bit-for-bit identical across all 6 future clean injections (operator)');

  // 10B. LIVE CROSS-3-ENTRYPOINT BOUNDARY REFRESH CONSISTENCY:
  //      Registering routine refreshed wall-clock valid `gov:boundary:p1-funding-lake-v2` (boundaryGeneratedAt > histAsOf)
  //      MUST produce bit-for-bit IDENTICAL clean results across ALL 3 endpoints at `histAsOf`!
  const histKnBeforeV2 = await research.call('QueryResearchKnowledgeNetwork', { ...queryParams, asOf: histAsOf });
  const histRecBeforeV2 = await research.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: histAsOf });
  const histDirBeforeV2 = await research.call('ListEligibleResearchDirectives', { ...dirBaseParams, asOf: histAsOf });
  assert.ok(histRecBeforeV2.totalScheduledStudies >= 1 && histDirBeforeV2.eligibleCount >= 1);

  const refreshedFundingBoundaryV2 = buildFundingLakeBoundaryProjection({
    boundaryId: 'gov:boundary:p1-funding-lake-v2',
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: new Date(Date.now() - 30_000).toISOString(),
    boundaryExpiresAt: new Date(Date.now() + 30 * 86_400_000).toISOString(),
    restrictedRefIds: [
      'src:split:p1-neg-sealed-holdout',
      'src:eval:p1-neg-sealed-holdout',
      'src:split:p1-neg-fold-val',
      'src:eval:p1-neg-fold-val',
      'src:split:p1-neg-independent-val',
      opaqueRestrictedEvalId,
      opaqueRestrictedSplitId,
    ],
  });
  await evaluator.apply('RegisterProtectedWindowBoundary', refreshedFundingBoundaryV2.actionInput);

  const histKnAfterV2 = await research.call('QueryResearchKnowledgeNetwork', { ...queryParams, asOf: histAsOf });
  const histRecAfterV2 = await research.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: histAsOf });
  const histDirAfterV2 = await research.call('ListEligibleResearchDirectives', { ...dirBaseParams, asOf: histAsOf });
  assert.equal(JSON.stringify(histKnAfterV2), JSON.stringify(histKnBeforeV2), 'Cross-3 refresh: QueryResearchKnowledgeNetwork must be identical with refreshed v2 boundary at histAsOf');
  assert.equal(JSON.stringify(histRecAfterV2), JSON.stringify(histRecBeforeV2), 'Cross-3 refresh: RecommendNextResearchAxis must be identical with refreshed v2 boundary at histAsOf');
  assert.equal(JSON.stringify(histDirAfterV2), JSON.stringify(histDirBeforeV2), 'Cross-3 refresh: ListEligibleResearchDirectives must be identical with refreshed v2 boundary at histAsOf');

  // 10C. LIVE CROSS-3-ENTRYPOINT BOUNDARY EXPIRY CONSISTENCY:
  //      An expired boundary projection on an isolated family MUST fail closed consistently across ALL 3 endpoints
  //      at BOTH past `histAsOf` AND `asOfCurrent`!
  const expiredFam = 'monday.p1_e2e_expired_family.v1';
  const expiredBoundaryProps = buildProtectedWindowBoundaryPayload({
    boundaryId: 'src:boundary:p1-e2e-expired-fam',
    datasetFamily: expiredFam,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: '2026-12-21T20:00:00.000Z',
    boundaryExpiresAt: '2026-12-23T00:00:00.000Z',
    protectedWindows: [],
    restrictedRefIds: [],
  }).validationSplitProperties;
  await submitBatchAndWait(operator, {
    source: 'ValidationSplitSource',
    stream: 'p1-expired-fam-splits',
    observedAt: nowObsIso,
    batchId: `p1-expired-fam-${randomUUID().slice(0, 8)}`,
    rows: [
      { key: expiredBoundaryProps.splitId, properties: expiredBoundaryProps },
      {
        key: 'src:split:p1-expired-fam-dev',
        properties: {
          splitId: 'src:split:p1-expired-fam-dev',
          title: 'Expired Family Dev Split',
          studyRef: 'gov:study:p1-expired-fam-study',
          datasetFamily: expiredFam,
          role: 'inner_dev',
          frozen: true,
          rangeFrom: '2026-12-18T00:00:00.000Z',
          rangeTo: '2026-12-19T00:00:00.000Z',
          knownAt: histR1KnownAt,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
    ],
  });
  for (const expCheckAsOf of [histAsOf, asOfCurrent]) {
    const expKn = await research.call('QueryResearchKnowledgeNetwork', { ...queryParams, datasetFamily: expiredFam, asOf: expCheckAsOf });
    const expRec = await research.call('RecommendNextResearchAxis', { ...recBaseParams, datasetFamily: expiredFam, asOf: expCheckAsOf });
    const expDir = await research.call('ListEligibleResearchDirectives', { datasetFamily: expiredFam, asOf: expCheckAsOf });
    assert.equal(expKn.similarHypotheses.length, 0, `Cross-3 expiry: QueryResearchKnowledgeNetwork must fail closed at asOf=${expCheckAsOf}`);
    assert.deepEqual(expKn.researchGuidance.requiredDirectives, []);
    assert.equal(expRec.totalScheduledStudies, 0, `Cross-3 expiry: RecommendNextResearchAxis must fail closed at asOf=${expCheckAsOf}`);
    assert.deepEqual(expRec.recalledFeedbackIds, []);
    assert.deepEqual(expRec.recalledDirectiveIds, []);
    assert.equal(expDir.eligibleCount, 0, `Cross-3 expiry: ListEligibleResearchDirectives must fail closed at asOf=${expCheckAsOf}`);
    assert.deepEqual(expDir.eligibleDirectives, []);
  }

  // 10D. LIVE P2-R3-1 STANDALONE CLEAN REPORT PENDING-DECISION INVARIANCE + LEGITIMATE PENDING POSITIVE CASE:
  //      Create a Study with ONLY a standalone clean pre_all_costs EvaluationReport (`<= asOfStandaloneBase`),
  //      verify:
  //        (a) Future-created Scenario DecisionLog (`approvedAt > asOfStandaloneBase`) causes BIT-FOR-BIT ZERO CHANGE
  //            across ALL 3 live endpoints + planner for BOTH operator and research-agent;
  //        (b) At `asOfAfterLegitPending` (`>= approvedAt`), that clean `pending_observation` DecisionLog legitimately
  //            holds back the unverified standalone report (`horizon.wins`: 1 -> 0);
  //        (c) After confirming the DecisionLog strictly AFTER `asOfAfterLegitPending`, re-querying at
  //            `asOfAfterLegitPending` remains BIT-FOR-BIT IDENTICAL (zero future-outcome leakage!).
  const standaloneStudyId = 'gov:study:p1-r3-standalone-horizon';
  const standaloneSplitId = 'gov:split:p1-r3-standalone-horizon:inner-dev';
  const standaloneEvalId = 'src:eval:p1-r3-standalone-horizon:innerdev';
  await research.apply('CreateStudy', {
    studyId: standaloneStudyId,
    title: 'P2-R3-1 Live Standalone Horizon Study',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'horizon',
    researchAllocationMode: 'unguided_control',
    datasetFamily: FUNDING_DATASET_FAMILY,
    problem: 'Standalone clean pre_all_costs horizon report for P2-R3-1 pending-decision invariance proof.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
    periodFrom: '2026-12-17T17:09:39.050Z',
    periodTo: '2026-12-20T20:00:00.000Z',
    knownAt: histR1KnownAt,
  });
  await research.apply('RegisterValidationSplit', {
    splitId: standaloneSplitId,
    title: 'P2-R3-1 Standalone Horizon Inner-Dev',
    studyRef: standaloneStudyId,
    datasetFamily: FUNDING_DATASET_FAMILY,
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-12-19T20:00:00.000Z',
    rangeTo: '2026-12-20T20:00:00.000Z',
    knownAt: histR1KnownAt,
    rule: 'non-sliding >=8h purge embargo',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p1-r3-standalone-eval',
    observedAt: nowObsIso,
    batchId: `p1-r3-standalone-${randomUUID().slice(0, 8)}`,
    rows: [{
      key: standaloneEvalId,
      properties: buildCleanEvaluationProjection({
        reportId: standaloneEvalId,
        title: 'P2-R3-1 Standalone Clean Horizon Pre-All-Costs Report (+24.0 bps)',
        studyRef: standaloneStudyId,
        splitRef: standaloneSplitId,
        evaluatorRole: 'independent-evaluator',
        knownAt: histR1KnownAt,
        summary: {
          tradeCount: 25,
          winRate: 0.68,
          grossAccountingBasis: 'pre_all_costs',
          grossReturnBps: 34.0,
          realizedSlippageBps: 2.0,
          meanFeeBps: 8.0,
          totalCostBps: 10.0,
          netReturnBps: 24.0,
          sharpe: 1.5,
          maxDrawdownPct: 0.3,
        },
      }),
    }],
  });

  const asOfStandaloneBaseMs = Date.now() - 5_000;
  const asOfStandaloneBase = new Date(asOfStandaloneBaseMs).toISOString();
  const stBaseRecRes = await research.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: asOfStandaloneBase });
  const stBaseRecOp = await operator.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: asOfStandaloneBase });
  const stBaseKnRes = await research.call('QueryResearchKnowledgeNetwork', { ...queryParams, asOf: asOfStandaloneBase });
  const stBaseDirRes = await research.call('ListEligibleResearchDirectives', { ...dirBaseParams, asOf: asOfStandaloneBase });
  assert.equal(stBaseRecRes.axes.find((a) => a.axis === 'horizon').wins, 1, 'Standalone clean report must count 1 horizon win before any DecisionLog exists');
  assert.equal(JSON.stringify(stBaseRecOp), JSON.stringify(stBaseRecRes));

  // Create a clean DecisionLog strictly AFTER `asOfStandaloneBase` (`approvedAt > asOfStandaloneBase`) -> state='pending_observation'
  const stDecCap = await createResearchDecisionViaScenario({
    baseUrl,
    researchToken,
    researchClient: research,
    evaluatorClient: evaluator,
    evaluatorOwner,
    organization,
    ontology,
    studyId: standaloneStudyId,
    scenarioName: 'P2-R3-1 Standalone Clean Pending Decision',
    judgment: {
      reason: 'Clean research decision created strictly after asOfStandaloneBase.',
      alternative: 'Keep baseline.',
      rejectedBecause: 'Testing PIT pending decision isolation.',
      expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 },
    },
  });
  const stDecId = stDecCap.decisionLog.ref.id;
  assert.ok(Date.parse(stDecCap.decisionLog.properties.approvedAt) > asOfStandaloneBaseMs);

  // (a) At `asOfStandaloneBase`, future-created pending DecisionLog MUST cause BIT-FOR-BIT ZERO CHANGE for BOTH roles!
  const stAfterFutureDecRes = await research.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: asOfStandaloneBase });
  const stAfterFutureDecOp = await operator.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: asOfStandaloneBase });
  const stAfterFutureKnRes = await research.call('QueryResearchKnowledgeNetwork', { ...queryParams, asOf: asOfStandaloneBase });
  const stAfterFutureDirRes = await research.call('ListEligibleResearchDirectives', { ...dirBaseParams, asOf: asOfStandaloneBase });
  assert.equal(JSON.stringify(stAfterFutureDecRes), JSON.stringify(stBaseRecRes), 'Live P2-R3-1: future-created pending DecisionLog must cause ZERO change (research-agent)');
  assert.equal(JSON.stringify(stAfterFutureDecOp), JSON.stringify(stBaseRecOp), 'Live P2-R3-1: future-created pending DecisionLog must cause ZERO change (operator)');
  assert.equal(JSON.stringify(stAfterFutureKnRes), JSON.stringify(stBaseKnRes));
  assert.equal(JSON.stringify(stAfterFutureDirRes), JSON.stringify(stBaseDirRes));

  // (b) At `asOfAfterLegitPending` (`>= approvedAt`), legitimate pending DecisionLog holds back standalone report (`horizon.wins`: 1 -> 0)!
  const asOfAfterLegitPendingMs = Date.now() + 500;
  const asOfAfterLegitPending = new Date(asOfAfterLegitPendingMs).toISOString();
  const stLegitPendingRes = await research.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: asOfAfterLegitPending });
  const stLegitPendingOp = await operator.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: asOfAfterLegitPending });
  assert.equal(
    stLegitPendingRes.axes.find((a) => a.axis === 'horizon').wins,
    0,
    'Live P2-R3-1 positive case: legitimate known pending_observation DecisionLog MUST hold back unverified standalone report',
  );
  assert.equal(JSON.stringify(stLegitPendingOp), JSON.stringify(stLegitPendingRes));

  // (c) Verify that DecisionLog strictly AFTER `asOfAfterLegitPending` -> re-querying at `asOfAfterLegitPending` MUST stay BIT-FOR-BIT IDENTICAL!
  if (Date.now() <= asOfAfterLegitPendingMs) {
    await new Promise((r) => setTimeout(r, asOfAfterLegitPendingMs - Date.now() + 250));
  }
  const stObsId = 'src:obs:p1-r3-standalone-horizon';
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p1-r3-standalone-obs',
    observedAt: nowObsIso,
    batchId: `p1-r3-standalone-obs-${randomUUID().slice(0, 8)}`,
    rows: [{
      key: stObsId,
      properties: {
        id: stObsId,
        title: 'P2-R3-1 Standalone Horizon Observation (+24.0 bps)',
        decisionId: stDecId,
        observationDomain: 'research_evaluation',
        studyRef: standaloneStudyId,
        evaluationReportRef: standaloneEvalId,
        splitRef: standaloneSplitId,
        observedAt: new Date(Math.max(Date.now() + 100, asOfAfterLegitPendingMs + 400)).toISOString(),
        evidence: 'live_readonly',
        sourceSystem: 'monday-v3:p1-research-evaluator',
        metrics: { meanNetBps: 24.0, grossReturnBps: 34.0, realizedSlippageBps: 2.0, totalCostBps: 10.0, maxDrawdownPct: 0.3, tradeCount: 25 },
      },
    }],
  });
  await evaluator.apply('ConfirmTradingDecisionOutcome', {
    decision: { type: 'DecisionLog', id: stDecId },
    revision: stDecCap.decisionLog.revision,
    observation: { type: 'DecisionObservation', id: stObsId },
    assessment: 'supported',
    lesson: 'Verified strictly after asOfAfterLegitPending.',
    appliesWhen: 'cross_arb_carry funding_lake unsealed inner_dev',
  });
  const stAfterFutureVerifyRes = await research.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: asOfAfterLegitPending });
  const stAfterFutureVerifyOp = await operator.call('RecommendNextResearchAxis', { ...recBaseParams, asOf: asOfAfterLegitPending });
  assert.equal(
    JSON.stringify(stAfterFutureVerifyRes),
    JSON.stringify(stLegitPendingRes),
    'Live P2-R3-1: confirming decision strictly after asOfAfterLegitPending must remain bit-for-bit identical at asOfAfterLegitPending (research-agent)',
  );
  assert.equal(
    JSON.stringify(stAfterFutureVerifyOp),
    JSON.stringify(stLegitPendingOp),
    'Live P2-R3-1: confirming decision strictly after asOfAfterLegitPending must remain bit-for-bit identical at asOfAfterLegitPending (operator)',
  );

  // Verify MONOTONIC TIME-TRAVEL: advancing `asOf` to `asOfAfterFutureClean` admits ONLY the clean future records (NEVER restricted/null-timestamp)!
  const knLaterResearch = await research.call('QueryResearchKnowledgeNetwork', {
    ...queryParams,
    asOf: asOfAfterFutureClean,
  });
  const knLaterOperator = await operator.call('QueryResearchKnowledgeNetwork', {
    ...queryParams,
    asOf: asOfAfterFutureClean,
  });
  assert.equal(
    JSON.stringify(knLaterOperator),
    JSON.stringify(knLaterResearch),
    'Monotonic time-travel at later asOf must remain bit-for-bit identical RAW JSON between operator and research-agent',
  );
  assert.ok(
    knLaterResearch.supportingEvidence.some((e) => e.evaluationReportId === futureEvalId),
    'Advancing asOf past future clean record knownAt MUST make that clean record appear',
  );
  assert.ok(
    knLaterResearch.researchGuidance.requiredDirectives.includes(futureDirId),
    'Advancing asOf past future clean directive recordedAt MUST make that clean directive appear',
  );
  assert.equal(
    knLaterResearch.supportingEvidence.some((e) => e.evaluationReportId === 'src:eval:p1-pit-missing-timestamp'),
    false,
    'Unknown-timestamp EvaluationReport must NEVER appear even at later asOf',
  );
  assert.equal(
    knLaterResearch.supportingEvidence.some((e) => e.evaluationReportId === 'src:eval:p1-neg-sealed-holdout'),
    false,
    'Restricted SEALED_HOLDOUT report must NEVER appear even at later asOf',
  );

  // 11. Write-Guard MAC Zero-Taint Regression: privileged `operator` executes unmarked governance write alongside synthetic marked rows -> HTTP 200!
  const zeroTaintDirId = 'gov:dir:p1-zero-taint-regression-ok';
  await operator.apply('CreateLearningDirective', {
    directiveId: zeroTaintDirId,
    title: 'Zero-Taint Unmarked Write Regression Proof Alongside Marked Rows',
    scope: 'cross_arb_carry',
    summary: '确认在存在合成隔离区标记行时，高权限主控写入无标记教训仍零污染成功。',
    falsifiedClaim: '高权限主控写入无标记对象会因误读机密行而被 MAC 污染。',
    recordedAt: futureOffsetIso,
    recordedBy: 'operator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });
  const zeroTaintReadback = (await research.query({ type: 'LearningDirective', where: { directiveId: zeroTaintDirId }, limit: 5 })).items[0];
  assert.ok(zeroTaintReadback, 'Unmarked write by privileged operator must remain readable by research-agent (zero MAC taint)');
  assert.deepEqual(zeroTaintReadback.properties.markings, []);

  // 12. Actually create the Research Agent's P1+P0 next `Study` via `CreateStudy` HTTP 200 and read it back!
  await research.apply('CreateStudy', planFirst.withKnowledgeRecall.studyPayload);
  const createdNextStudy = (await research.query({ type: 'Study', where: { studyId: nextStudyId }, limit: 5 })).items[0];
  assert.ok(createdNextStudy, 'Next knowledge-guided Study must be created via CreateStudy HTTP 200');
  assert.equal(createdNextStudy.properties.hypothesisAxis, planFirst.recommendation.recommendedAxis);
  assert.equal(createdNextStudy.properties.researchAllocationMode, planFirst.recommendation.recommendedAllocationMode);
  assert.ok(createdNextStudy.properties.problem.includes('[P1 KnowledgeRecall'));

  return {
    schema: 'monday.v3.p1_knowledge_network_proof.v1',
    executedAt: nowObsIso,
    ontology: `${ontology} 3.10.0`,
    pitAnchors: {
      asOfBeforeVerification,
      asOfCurrent,
      futureOffsetIso,
      asOfAfterFutureClean,
    },
    historicalFacts: {
      fundingCarryTierAUnsealed: {
        provenanceTier: r1Winner.evidenceTier,
        maxReplayErrorBps: r1Winner.errorBoundBps,
        r1Winner: {
          liveStudyId: r1Winner.studyRef,
          liveReportId: r1Winner.originalReportId,
          liveEvidenceDigest: r1Winner.original.evidenceDigest,
          armName: r1Winner.armName,
          tradeCount: r1Winner.original.metrics.tradeCount,
          preCostGrossBps: r1Winner.restated.preCostGrossBps,
          realizedSlippageBps: r1Winner.restated.realizedSlippageBps,
          venueFeeBps: r1Winner.restated.venueFeeBps,
          netReturnBps: r1Winner.restated.netReturnBps,
        },
        r2Winner: {
          liveStudyId: r2Winner.studyRef,
          liveReportId: r2Winner.originalReportId,
          liveEvidenceDigest: r2Winner.original.evidenceDigest,
          armName: r2Winner.armName,
          tradeCount: r2Winner.original.metrics.tradeCount,
          preCostGrossBps: r2Winner.restated.preCostGrossBps,
          realizedSlippageBps: r2Winner.restated.realizedSlippageBps,
          venueFeeBps: r2Winner.restated.venueFeeBps,
          netReturnBps: r2Winner.restated.netReturnBps,
        },
        r2Arm0HistoricalFailure: {
          liveStudyId: r2Arm0.studyRef,
          liveReportId: r2Arm0.originalReportId,
          liveEvidenceDigest: r2Arm0.original.evidenceDigest,
          armName: r2Arm0.armName,
          tradeCount: r2Arm0.original.metrics.tradeCount,
          preCostGrossBps: r2Arm0.restated.preCostGrossBps,
          realizedSlippageBps: r2Arm0.restated.realizedSlippageBps,
          venueFeeBps: r2Arm0.restated.venueFeeBps,
          netReturnBps: r2Arm0.restated.netReturnBps,
          conclusion: 'does_not_meet',
        },
        verbatimLiveLegacyGaps: {
          studiesMissingParadigmAxisMode: '17/17 live MondayV3 Study records have paradigm=null, hypothesisAxis=null, researchAllocationMode=null (NOT backfilled)',
          programsMissingBaselineAndRegimes: '24/24 live MondayV3 PlaybookProgram records have baselineProgramRef=null and applicableRegimes=[] (NOT backfilled)',
        },
      },
    },
    newGovernedReplayConfig: {
      isolationBoundary: 'throwaway_local_docker_monday_v3_only',
      preFixedUnguidedConfig: PRE_FIXED_UNGUIDED_FUNDING_CONFIG,
      governedFundingStudies: [
        { studyId: studyR1Id, paradigm: 'cross_arb_carry', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'bandit_guided', knownAt: histR1KnownAt },
        { studyId: studyR2Id, paradigm: 'cross_arb_carry', hypothesisAxis: 'model_family', researchAllocationMode: 'unguided_control', knownAt: histR2KnownAt },
      ],
      boundaryProjectionId: 'gov:boundary:p1-funding-lake',
    },
    syntheticCounterExamples: {
      explicitSeparationNote: 'Strictly separated from historicalFacts; tagged provenanceTag=synthetic_counterexample and evidence=synthetic on disjoint unsealed window 2026-12-16T10:00Z..2026-12-17T16:30Z (>=10h after Dec 8-15 holdout).',
      studyId: studySynthCeId,
      splitIds: [splitSynthTrain, splitSynthDev],
      programId: progSynthFailId,
      evaluationReportId: evalSynthFailId,
      decisionLogId: synthDecId,
      observationId: obsSynthId,
      armName: 'H9_Synthetic_TakerSweep_8h',
      netReturnBps: -28.5,
      totalCostBps: 35.0,
    },
    objectIds: {
      studies: { fundingR1: studyR1Id, fundingR2: studyR2Id, syntheticCounterExample: studySynthCeId, nextRoundKnowledgeGuided: nextStudyId },
      validationSplits: { splitR1Train, splitR1Dev, splitR2Train, splitR2Dev, splitSynthTrain, splitSynthDev },
      playbookPrograms: { anchor: progAnchorId, r1MakerH5: progR1H5Id, syntheticCounterExample: progSynthFailId },
      evaluationReports: { r1Winner: evalR1WinId, r2Winner: evalR2WinId, r2Arm0Failure: evalR2Arm0FailId, syntheticCounterExample: evalSynthFailId },
      decisionLogs: { r1: r1DecId, r2: r2DecId, syntheticCounterExample: synthDecId },
      decisionObservations: { r1: obsR1Id, r2: obsR2Id, syntheticCounterExample: obsSynthId },
      learningDirectives: { clean: cleanDirId, zeroTaintRegression: zeroTaintDirId },
    },
    pureHistoricalOnlyProof: {
      asOf: asOfPureHist,
      note: 'Captured strictly BEFORE staging any synthetic counter-example fixture; proves real Tier-A R1/R2 historical facts ALONE drive concrete failure-avoidance constraints and retain honest 91-trade low_aggregate_trade_count_lt_100 warning.',
      uncertainty: knPureHistorical.uncertainty,
      excludedFailureArms: knPureHistorical.researchGuidance.excludedFailureArms,
      recommendedHypothesisConstraints: knPureHistorical.researchGuidance.recommendedHypothesisConstraints,
      knowledgeRecallDecisionDiff: planPureHistorical.knowledgeRecallDecisionDiff,
    },
    knowledgeNetworkReadback: {
      containmentOrdering: knBaseResearch.containmentOrdering,
      similarHypotheses: knBaseResearch.similarHypotheses,
      historicalFailures: knBaseResearch.historicalFailures,
      supportingEvidence: knBaseResearch.supportingEvidence,
      counterExamples: knBaseResearch.counterExamples,
      evidencePaths: knBaseResearch.evidencePaths,
      applicableMarketConditions: knBaseResearch.applicableMarketConditions,
      uncertainty: knBaseResearch.uncertainty,
      lineageVerification: knBaseResearch.lineageVerification,
      researchGuidance: knBaseResearch.researchGuidance,
    },
    nextStudyExecutionInput: {
      createdStudyId: createdNextStudy.ref.id,
      createdStudyRevision: createdNextStudy.revision,
      studyPayload: planFirst.withKnowledgeRecall.studyPayload,
      withKnowledgeRecall: planFirst.withKnowledgeRecall,
    },
    knowledgeRecallDecisionDiff: planFirst.knowledgeRecallDecisionDiff,
    negativeAndInvarianceProofs: {
      idempotency: {
        repeatedQueryRawJsonBitForBitIdentical: true,
        observationReplayRawJsonBitForBitIdentical: true,
        repeatedPlannerBitForBitIdentical: true,
      },
      permissionsAndContainmentInvariance: {
        injectedClasses: [
          'sealed_holdout_split_and_report',
          'fold_validation_split_and_report',
          'independent_val_split_and_report',
          'contaminated_r3_inner_dev_window_and_report',
          'derived_sealed_summary_directive',
          'opaque_restricted_ref_digest_directive_blocked_409',
          'multi_hop_laundered_restatement_chain',
          'restatement_cycle_a_b_a',
          'unknown_source_missing_splitRef',
          'unknown_source_missing_datasetFamily',
          'tier_b_approx_spread_bound_report',
          'unlinked_paper_trading_pnl_observation',
        ],
        researchAgentRawJsonBitForBitZeroChange: true,
        researchAgentIncludeContainmentAuditDeniedRawJsonIdentical: true,
        privilegedOperatorDefaultRawJsonBitForBitZeroChange: true,
        privilegedOperatorContainmentAudit: knAfterPermOperatorAudit.lineageVerification.containmentAudit,
      },
      pitAsOfTimeTravel: {
        missingAndMalformedAsOfRejectedFailClosed: true,
        verifiedAfterAsOfBlockedAtEarlierAsOf: true,
        futureAndUnknownTimestampInjectedClasses: [
          'future_study_knownAt_gt_asOf',
          'future_split_knownAt_gt_asOf',
          'future_split_rangeTo_gt_asOf',
          'null_timestamp_split',
          'future_program_knownAt_gt_asOf',
          'future_evaluation_knownAt_gt_asOf',
          'future_clean_restatement_targeting_past_report',
          'future_clean_decision_log_verified_after_asOf',
          'future_clean_decision_observation_after_asOf',
          'null_timestamp_evaluation_report',
          'future_directive_recordedAt_gt_asOf',
        ],
        researchAgentRawJsonBitForBitZeroChangeAtAsOfCurrent: true,
        privilegedOperatorRawJsonBitForBitZeroChangeAtAsOfCurrent: true,
        endToEndPlannerResearchAgentBitForBitZeroChangeAcrossAll6FutureClasses: true,
        endToEndPlannerOperatorBitForBitZeroChangeAcrossAll6FutureClasses: true,
        cross3EntrypointBoundaryRefreshConsistentAtHistoricalAsOf: true,
        cross3EntrypointBoundaryExpiryFailClosedAtPastAndCurrentAsOf: true,
        malformedAsOfRejectedAcrossAll3EntrypointsAndRunners: true,
        explicitNullAsOfRejectedAcrossAll3EntrypointsAndRunners: true,
        standaloneReportPendingDecisionInvarianceAndPositiveCaseVerified: true,
        monotonicTimeTravelCleanFutureAdmittedAtLaterAsOf: true,
        restrictedAndNullTimestampStillBlockedAtLaterAsOf: true,
      },
      syntheticIsolationProof: {
        historicalVerifiedTradesUnchangedAt91: knBaseResearch.uncertainty.historicalVerifiedTrades === 91,
        epistemicUncertaintyUnchangedAfterSyntheticInjection:
          knBaseResearch.uncertainty.epistemicUncertainty === knPureHistorical.uncertainty.epistemicUncertainty,
        confidenceBandUnchangedAfterSyntheticInjection:
          knBaseResearch.uncertainty.confidenceBand === knPureHistorical.uncertainty.confidenceBand,
        lowAggregateTradeCountFlagRetained: knBaseResearch.uncertainty.metadataGaps.includes('low_aggregate_trade_count_lt_100'),
        realExcludedFailureArmsUncontaminated:
          JSON.stringify(knBaseResearch.researchGuidance.excludedFailureArms) === JSON.stringify(['Arm0_Unguided_Taker_8h']),
        syntheticExcludedArmsSegregated:
          JSON.stringify(knBaseResearch.researchGuidance.syntheticExcludedArms) === JSON.stringify(['H9_Synthetic_TakerSweep_8h']),
      },
      writeGuardMacZeroTaintRegression: {
        operatorUnmarkedWriteSucceededAlongsideMarkedRows: true,
        researchAgentCanReadUnmarkedWrite: true,
      },
    },
    honestRealDataGapsAndResidualRisks: [
      'Live MondayV3 legacy records (17/17 Study missing paradigm/hypothesisAxis/researchAllocationMode; 24/24 PlaybookProgram missing baselineProgramRef and applicableRegimes) are NOT fabricated or backfilled; P1 uncertainty.metadataGaps explicitly reports missing applicableRegimes metadata.',
      'Only 4 strictly unsealed Tier-A Funding Carry inner_dev reports (R1/R2, total trades=210 across Arm0+H5, and only 37 trades on H5 Maker winners alone) exist without touching sealed 2026-12-22..25 shards; R3/R4 Tier-B approximate reports remain excluded, so P1 honestly emits low/moderate confidence warnings and epistemicUncertainty > 0.3.',
      'Because real historical Tier-A unsealed counter-example coverage is sparse (R2 Arm0 -36.7515 bps only), an explicitly separated synthetic_counterexample (H9_Synthetic_TakerSweep_8h) is included to exercise multi-arm failure recall and is NEVER blended into historicalFacts or historicalVerifiedSampleCount.',
      'Stage-2 semantic ranking operates strictly over the Stage-1 permitted in-memory corpus (local 64d hashing embedding + Stage-1-only TF-IDF) to guarantee corpus invariance; for very large future corpora (>10k studies), pre-filtered indexed retrieval inside the engine will be needed while preserving Stage-1-before-IDF semantics.',
    ],
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const outIdx = process.argv.indexOf('--out');
  const outPath = outIdx >= 0 ? process.argv[outIdx + 1] : null;
  const { mkdtempSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { digest } = await import('@mdn-foundry/engine/packages/core/identity.js');
  const { environment, ISSUER, TENANT } = await import('../../scripts/environment.mjs');
  const { unifiedClient } = await import('../../lib/foundry-target.mjs');

  const backups = mkdtempSync(join(tmpdir(), 'monday-v3-p1-proof-'));
  const env = environment('monday-foundry-v3-p1-proof', 3399, { backups });
  try {
    env.reset({ quiet: true });
    await env.up({ quiet: true, solution: 'solution-v3/package' });
    const [opTok, resTok, evalTok] = await Promise.all([
      env.token('operator'),
      env.token('research-agent'),
      env.token('independent-evaluator'),
    ]);
    const mk = (token) => unifiedClient({ baseUrl: env.base, token, organization: 'monday', ontology: 'MondayV3' });
    const proof = await runIsolatedP1KnowledgeNetworkProof({
      baseUrl: env.base,
      operator: mk(opTok),
      research: mk(resTok),
      evaluator: mk(evalTok),
      researchToken: resTok,
      evaluatorOwner: digest([ISSUER, TENANT, 'independent-evaluator']),
    });
    const json = JSON.stringify(proof, null, 2);
    if (outPath) {
      writeFileSync(outPath, `${json}\n`, 'utf8');
      console.log(`Wrote P1 isolated Docker knowledge-network proof to ${outPath}`);
    } else {
      console.log(json);
    }
  } finally {
    env.reset({ quiet: true });
    rmSync(backups, { recursive: true, force: true });
  }
}
