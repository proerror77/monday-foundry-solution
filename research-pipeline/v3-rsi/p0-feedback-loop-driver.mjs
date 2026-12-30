#!/usr/bin/env node
// Isolated local Docker MondayV3 P0 Research Feedback Closed-Loop Proof Driver.
// Executes the complete P0 closed loop using real unsealed Tier A Funding Carry (R1 & R2)
// restated metrics (`funding-v35-restatement-map.json`) and real Strategy B v2 metadata
// (`PINNED_STRATEGY_B_V2_SHA256`), strictly against an ISOLATED local Docker MondayV3 instance:
//   Study -> native ResearchDecisionLoop DecisionLog (via four-eyes Scenario approval)
//   -> pre_all_costs EvaluationReport -> DecisionObservation -> ConfirmTradingDecisionOutcome (核验)
//   -> RecommendNextResearchAxis (train/inner_dev allowlist only) -> Research Agent consumes
//   RecommendNextResearchAxis -> next Study!
//
// Captures ALL 7 mandatory evidence outputs:
//   1. Exact Object IDs
//   2. Exact relation links read back from isolated MondayV3
//   3. Axis statistics before vs after verified permitted feedback (`轴统计前后`)
//   4. Decision rationale (`决策理由`)
//   5. Unguided baseline comparison (`无引导对照`)
//   6. Replay idempotency proof (`重放幂等`)
//   7. Exact next-round execution input (`下一轮执行输入`)
// Plus:
//   - Explicit rejection of real unlinked Strategy B Paper record (`无关联的 Paper 记录作为拒绝例`)
//   - Negative invariance proof (`负测证明受限输入不改变推荐`) across ALL restricted input classes
//   - Honest documentation of real-world metadata/feedback gaps (ZERO fabricated backfills!)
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
} from './funding-outerloop-runner.mjs';
import { buildFundingLakeBoundaryProjection } from './protected-window-boundary.mjs';
import { PINNED_STRATEGY_B_V2_SHA256 } from '../paper_engine/tokyo_r31_shadow_to_v3.mjs';

const RESTATEMENT_MAP = JSON.parse(
  readFileSync(new URL('./funding-v35-restatement-map.json', import.meta.url), 'utf8'),
);

const FORBIDDEN_HOST_RE = /(?:monday-control-plane-gcp)/i;

function assertIsolatedLocalUrl(baseUrl) {
  const parsed = new URL(baseUrl);
  if (FORBIDDEN_HOST_RE.test(baseUrl) || !['127.0.0.1', 'localhost', '::1'].includes(parsed.hostname)) {
    throw new Error(`Refusing non-local Foundry target for P0 isolated proof: ${baseUrl}`);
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
      description: `Governed P0 research decision review for ${studyId}`,
      organizationId: organization,
      ontology,
    }),
  });
  if (!createResp.ok) {
    throw new Error(`POST /ontology/scenarios failed (${createResp.status}): ${await createResp.text()}`);
  }
  const scenario = await createResp.json();

  // Stage a Study transition inside the Scenario so MatchResearchDecision matches `Study`
  await applyInScenario({
    baseUrl,
    token: researchToken,
    organization,
    ontology,
    scenarioId: scenario.id,
    action: 'AdvanceStudyState',
    input: { study: { type: 'Study', id: studyId }, toState: 'Planning' },
  });

  // Read updated scenario revision before submitting for four-eyes review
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

function extractInvariantSlice(rec, feedback, directives) {
  return {
    recommendedAxis: rec.recommendedAxis,
    recommendedAllocationMode: rec.recommendedAllocationMode,
    ranking: rec.ranking,
    rationale: rec.rationale,
    actualControlRatio: rec.actualControlRatio,
    totalScheduledStudies: rec.totalScheduledStudies,
    recalledFeedbackIds: rec.recalledFeedbackIds,
    recalledDirectiveIds: rec.recalledDirectiveIds,
    axes: rec.axes,
    feedbackRecalledStudyIds: feedback.recalledStudyIds,
    feedbackRecalledEvaluationReportIds: feedback.recalledEvaluationReportIds,
    feedbackRecalledDecisionLogIds: feedback.recalledDecisionLogIds,
    feedbackRecalledDirectiveIds: feedback.recalledDirectiveIds,
    eligibleDirectiveIds: directives.eligibleDirectives.map((d) => d.directiveId),
  };
}

/**
 * Runs the complete real-record P0 research feedback closed-loop proof against an isolated Docker MondayV3.
 */
export async function runIsolatedP0FeedbackLoopProof({
  baseUrl,
  operator,
  research,
  evaluator,
  researchToken,
  evaluatorOwner,
  asOf: rawAsOf = null,
}) {
  assertIsolatedLocalUrl(baseUrl);
  const organization = operator.organization ?? 'monday';
  const ontology = operator.ontology ?? 'MondayV3';
  const nowObsIso = new Date().toISOString();
  const asOf = rawAsOf ?? new Date(Date.now() + 300_000).toISOString();
  const histKnownAt = '2026-12-20T20:05:00.000Z';

  // Pull real Tier A unsealed Funding Carry R1 & R2 figures (bit-for-bit replay on 2026-12-17..21; ZERO sealed reads)
  const r1Arm0 = RESTATEMENT_MAP.reports.find((r) => r.originalReportId === 'src:eval:funding-outerloop-20261223t063011z:innerdev-arm0');
  const r1Winner = RESTATEMENT_MAP.reports.find((r) => r.originalReportId === 'src:eval:funding-outerloop-20261223t063011z:innerdev-winner');
  const r2Winner = RESTATEMENT_MAP.reports.find((r) => r.originalReportId === 'src:eval:funding-outerloop-20261223t104617z:innerdev-winner');
  const r3ContamWinner = RESTATEMENT_MAP.reports.find((r) => r.originalReportId === 'src:eval:funding-outerloop-20261224t014550z:innerdev-winner');
  assert.ok(r1Arm0 && r1Winner && r2Winner && r3ContamWinner, 'Restatement map must contain R1/R2 Tier A and R3 Tier B entries');

  // 0. Check & verify mandatory Study metadata guard (409 fail-closed) + legacy Study read compatibility
  const guardRejections = {};
  await assert.rejects(
    research.apply('CreateStudy', {
      studyId: 'gov:study:p0-missing-axis-fail',
      title: 'Missing hypothesisAxis Must Fail',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      researchAllocationMode: 'bandit_guided',
      problem: 'Must be rejected by CanCreateStudy when hypothesisAxis is absent.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
    }),
    (err) => err.status === 409,
  );
  guardRejections.createStudyMissingHypothesisAxis = 'rejected_409';

  await assert.rejects(
    research.apply('CreateStudy', {
      studyId: 'gov:study:p0-missing-mode-fail',
      title: 'Missing researchAllocationMode Must Fail',
      owner: 'research-agent',
      paradigm: 'cross_arb_carry',
      hypothesisAxis: 'cost_decision_rule',
      problem: 'Must be rejected by CanCreateStudy when researchAllocationMode is absent.',
      targetMetric: 'meanNetBps',
      targetThreshold: 5.0,
    }),
    (err) => err.status === 409,
  );
  guardRejections.createStudyMissingAllocationMode = 'rejected_409';

  // Publish authoritative non-sensitive dynamic protected-window boundary projection for FUNDING_DATASET_FAMILY
  const asOfMs = Number.isFinite(Date.parse(asOf)) ? Date.parse(asOf) : Date.now();
  const fundingBoundary = buildFundingLakeBoundaryProjection({
    boundaryId: 'gov:boundary:p0-funding-lake',
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: new Date(Math.min(Date.now(), asOfMs) - 60_000).toISOString(),
    boundaryExpiresAt: new Date(Math.max(Date.now(), asOfMs) + 30 * 86_400_000).toISOString(),
    restrictedRefIds: [
      'src:split:p0-neg-sealed-holdout',
      'src:eval:p0-neg-sealed-holdout',
      'src:split:p0-neg-independent-val',
    ],
  });
  await evaluator.apply('RegisterProtectedWindowBoundary', fundingBoundary.actionInput);

  // 1. Clean unmarked directive + sealed directive
  const cleanDirId = 'gov:dir:p0-vip0-funding-maker-discipline';
  await operator.apply('CreateLearningDirective', {
    directiveId: cleanDirId,
    title: 'VIP0 Funding Carry 必须扣除真实买卖点差与逆向选择滑点',
    scope: 'cross_arb_carry, hft_microstructure',
    summary: '所有 Funding Carry 与 Strategy B 内部评估必须按 pre_all_costs 口径计量真实点差与滑点，严禁硬编码 4bp/2bp。',
    falsifiedClaim: '8h 吃单 Arm0 的买卖点差仅为 4bp。',
    recordedAt: '2026-12-21T21:00:00.000Z',
    recordedBy: 'operator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  // Collect all active unmarked directives currently in this isolated DB so RegisterPlaybookProgram satisfies ProgramAddressesActiveDirectives
  const activeDirRes = await research.call('ListEligibleResearchDirectives', { asOf });
  const allCleanDirectiveIds = activeDirRes.eligibleDirectives.map((d) => d.directiveId).sort();
  assert.ok(allCleanDirectiveIds.includes(cleanDirId));

  // 2. Register real unsealed Funding Carry R1 & R2 Studies + clean non-overlapping train/inner_dev ValidationSplits
  //    (Explicitly configured inside this isolated P0 replay harness; ZERO unverified hardcoded Strategy B wins!)
  const studyR1Id = 'gov:study:p0-funding-r1-unsealed';
  const studyR2Id = 'gov:study:p0-funding-r2-unsealed';

  await research.apply('CreateStudy', {
    studyId: studyR1Id,
    title: 'Funding Carry R1 Unsealed Tier-A Replay (2026-12-17..21)',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'cost_decision_rule',
    researchAllocationMode: 'bandit_guided',
    datasetFamily: FUNDING_DATASET_FAMILY,
    problem: 'Evaluate 2h PostOnly Maker H5 vs 8h Taker Arm0 on strictly unsealed 2026-12-17..21 funding_lake under pre_all_costs accounting.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
    periodFrom: '2026-12-17T17:09:39.050Z',
    periodTo: '2026-12-20T20:00:00.000Z',
    inputSnapshotResourceIds: ['funding-lake-f499cc17caa77b53'],
    knownAt: histKnownAt,
  });

  await research.apply('CreateStudy', {
    studyId: studyR2Id,
    title: 'Funding Carry R2 Unsealed Tier-A Replay (2026-12-17..20)',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'model_family',
    researchAllocationMode: 'unguided_control',
    datasetFamily: FUNDING_DATASET_FAMILY,
    problem: 'Evaluate v2 GatedMLP Maker H5 vs Arm0 on strictly unsealed pre-R3 funding_lake under pre_all_costs accounting.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
    periodFrom: '2026-12-17T17:09:39.050Z',
    periodTo: '2026-12-20T20:00:00.000Z',
    inputSnapshotResourceIds: ['funding-lake-4e424bce10c2e4e4'],
    knownAt: histKnownAt,
  });

  // Register clean train & inner_dev ValidationSplits via governed RegisterValidationSplit
  const splitR1Train = 'gov:split:p0-funding-r1:train';
  const splitR1Dev = 'gov:split:p0-funding-r1:inner-dev';
  const splitR2Train = 'gov:split:p0-funding-r2:train';
  const splitR2Dev = 'gov:split:p0-funding-r2:inner-dev';

  for (const sp of [
    {
      splitId: splitR1Train, title: 'Funding R1 Unsealed Train', studyRef: studyR1Id, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'train', rangeFrom: '2026-12-17T17:09:39.050Z', rangeTo: '2026-12-19T12:00:00.000Z',
      inputSnapshotResourceId: 'funding-lake-f499cc17caa77b53',
    },
    {
      splitId: splitR1Dev, title: 'Funding R1 Unsealed Inner-Dev', studyRef: studyR1Id, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'inner_dev', rangeFrom: '2026-12-19T20:00:00.000Z', rangeTo: '2026-12-20T20:00:00.000Z',
      inputSnapshotResourceId: 'funding-lake-f499cc17caa77b53',
    },
    {
      splitId: splitR2Train, title: 'Funding R2 Unsealed Train', studyRef: studyR2Id, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'train', rangeFrom: '2026-12-17T17:09:39.050Z', rangeTo: '2026-12-19T12:00:00.000Z',
      inputSnapshotResourceId: 'funding-lake-4e424bce10c2e4e4',
    },
    {
      splitId: splitR2Dev, title: 'Funding R2 Unsealed Inner-Dev', studyRef: studyR2Id, datasetFamily: FUNDING_DATASET_FAMILY,
      role: 'inner_dev', rangeFrom: '2026-12-19T20:00:00.000Z', rangeTo: '2026-12-20T20:00:00.000Z',
      inputSnapshotResourceId: 'funding-lake-4e424bce10c2e4e4',
    },
  ]) {
    await research.apply('RegisterValidationSplit', {
      ...sp,
      knownAt: histKnownAt,
      frozen: true,
      rule: 'non-sliding >=8h purge embargo strictly before any sealed_holdout',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    });
  }

  // Mike P1-1 write-time lineage check: RegisterValidationSplit rejects missing studyRef or contradictory datasetFamily
  await assert.rejects(
    research.apply('RegisterValidationSplit', {
      splitId: 'gov:split:p0-bad-missing-family',
      title: 'Split Missing datasetFamily Must Fail',
      studyRef: studyR1Id,
      role: 'inner_dev',
      rangeFrom: '2026-05-01T00:00:00.000Z',
      rangeTo: '2026-05-05T00:00:00.000Z',
      frozen: true,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }),
    (err) => err.status === 409,
  );
  guardRejections.registerSplitMissingDatasetFamily = 'rejected_409';

  await assert.rejects(
    research.apply('RegisterValidationSplit', {
      splitId: 'gov:split:p0-bad-contradictory-family',
      title: 'Split Contradictory datasetFamily Must Fail',
      studyRef: studyR1Id,
      datasetFamily: 'monday.bybit_1m_183d.v1',
      role: 'inner_dev',
      rangeFrom: '2026-05-01T00:00:00.000Z',
      rangeTo: '2026-05-05T00:00:00.000Z',
      frozen: true,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }),
    (err) => err.status === 409,
  );
  guardRejections.registerSplitContradictoryDatasetFamily = 'rejected_409';

  // 3. Comparable PlaybookProgram registration + Rust FactorAst (Terminal/Call) + separate strategyConfigJson
  const fundingAnchorId = 'gov:prog:p0-funding-arm0-anchor';
  const fundingR1ProgId = 'gov:prog:p0-funding-r1-h5';
  const stratBAnchorId = 'gov:prog:p0-strategy-b-ctrl-anchor';

  const validFundingFactorAst = JSON.stringify({
    Call: {
      operator: 'Sub',
      args: [
        { Terminal: { Field: 'best_ask' } },
        { Terminal: { Field: 'best_bid' } },
      ],
    },
  });

  await research.apply('RegisterPlaybookProgram', buildProgramRegisterPayload({
    programId: fundingAnchorId,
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
  }));

  await research.apply('RegisterPlaybookProgram', buildProgramRegisterPayload({
    programId: fundingR1ProgId,
    selectedArm: 'H5_PyTorch_GatedMLP_CUDA_Maker_2h',
    modelVersion: '1.0.0-20261223T063011Z',
    codeDigest: r1Winner.original.evidenceDigest,
    modelArtifactResourceId: '52175490-23fb-4bc4-b32a-04fa65a0068c',
    studyRef: studyR1Id,
    baselineProgramRef: fundingAnchorId,
    isBaselineAnchor: false,
    rawDirectives: activeDirRes.eligibleDirectives,
    strategyFamily: 'funding_carry_outerloop',
    factorAstJson: validFundingFactorAst,
    strategyConfigJson: JSON.stringify({ arm: 'H5_PyTorch_GatedMLP_CUDA_Maker_2h', horizonHours: 2, legMode: 'maker', predThreshold: 4.0, maxStd: 12.0, topK: 2 }),
  }));

  // Register frozen Strategy B v2 model anchor (verified SHA-256 only; ZERO unverified research reports/wins!)
  // Used solely to prove cross-paradigm baseline rejection (Funding Carry cannot bind an hft_microstructure anchor).
  await research.apply('RegisterPlaybookProgram', {
    programId: stratBAnchorId,
    title: 'Strategy B v2 Frozen Model Anchor (Book 0, Cross-Paradigm Guard Target Only)',
    archetype: 'ContinuousQuoting',
    paradigm: 'hft_microstructure',
    strategyFamily: 'strategy_b_deep_wick',
    isBaselineAnchor: true,
    objective: 'Frozen Strategy B v2 uniform 1.0x control anchor (no fabricated research evaluation report).',
    codeDigest: PINNED_STRATEGY_B_V2_SHA256,
    strategyConfigJson: JSON.stringify({ book: 'book0_ctrl_sb_200bp_1x', depths_bps: [200], slot_mult: { broad_sync: 1.0, partial: 1.0, isolated: 1.0 } }),
    modelArtifactResourceId: `res:model:strategy-b-gbdt-v2-${PINNED_STRATEGY_B_V2_SHA256.slice(0, 12)}`,
    toxicityGuardMode: 'pull_quotes',
    legFailurePolicy: 'passive_flatten',
    maxLegUnhedgedMs: 500,
    targetUnderlyingRefs: ['src:underlying:BTC', 'src:underlying:ETH'],
    addressedDirectiveRefs: allCleanDirectiveIds,
  });

  // Negative PlaybookProgram guard proofs on live Docker MondayV3
  await assert.rejects(
    research.apply('RegisterPlaybookProgram', {
      programId: 'gov:prog:p0-self-ref-bad',
      title: 'Self-Referencing Baseline Must Fail',
      archetype: 'SynchronizedMultiLeg',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_outerloop',
      baselineProgramRef: 'gov:prog:p0-self-ref-bad',
      objective: 'Must be rejected for self-reference.',
      codeDigest: r1Winner.original.evidenceDigest,
      legFailurePolicy: 'ioc_unwind_immediately',
      addressedDirectiveRefs: allCleanDirectiveIds,
    }),
    (err) => err.status === 409,
  );
  guardRejections.programSelfRefBaseline = 'rejected_409';

  await assert.rejects(
    research.apply('RegisterPlaybookProgram', {
      programId: 'gov:prog:p0-cross-paradigm-bad',
      title: 'Cross-Paradigm Baseline Must Fail',
      archetype: 'SynchronizedMultiLeg',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_outerloop',
      baselineProgramRef: stratBAnchorId,
      objective: 'Funding carry challenger attempting to bind Strategy B hft_microstructure baseline must fail.',
      codeDigest: r1Winner.original.evidenceDigest,
      legFailurePolicy: 'ioc_unwind_immediately',
      addressedDirectiveRefs: allCleanDirectiveIds,
    }),
    (err) => err.status === 409,
  );
  guardRejections.programCrossParadigmBaseline = 'rejected_409';

  await assert.rejects(
    research.apply('RegisterPlaybookProgram', {
      programId: 'gov:prog:p0-bad-ast-config-stuffing',
      title: 'Strategy Config Stuffed Into FactorAst Must Fail',
      archetype: 'SynchronizedMultiLeg',
      paradigm: 'cross_arb_carry',
      strategyFamily: 'funding_carry_outerloop',
      baselineProgramRef: fundingAnchorId,
      factorAstJson: JSON.stringify({ horizonHours: 2, predThreshold: 4.0, topK: 2 }),
      objective: 'Raw strategy config stuffed into factorAstJson must be rejected.',
      codeDigest: r1Winner.original.evidenceDigest,
      legFailurePolicy: 'ioc_unwind_immediately',
      addressedDirectiveRefs: allCleanDirectiveIds,
    }),
    (err) => err.status === 409,
  );
  guardRejections.programStrategyConfigInFactorAst = 'rejected_409';

  // 4. Create native ResearchDecisionLoop DecisionLogs via four-eyes Scenario approval
  const r1DecCap = await createResearchDecisionViaScenario({
    baseUrl,
    researchToken,
    researchClient: research,
    evaluatorClient: evaluator,
    evaluatorOwner,
    organization,
    ontology,
    studyId: studyR1Id,
    scenarioName: 'P0 Research Decision: Funding R1 cost_decision_rule (H5 Maker vs Arm0)',
    judgment: {
      reason: 'Switch from 8h Taker Arm0 to 2h PostOnly Maker H5 under pre_all_costs accounting on unsealed R1 inner_dev.',
      alternative: 'Keep 8h Taker Arm0 baseline.',
      rejectedBecause: 'Realized taker bid-ask spread (10.58 bps) + 21.48 bps fee consumes carry edge.',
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
    scenarioName: 'P0 Research Decision: Funding R2 model_family (v2 GatedMLP Maker H5)',
    judgment: {
      reason: 'Test v2 GatedMLP calibration on strictly unsealed R2 inner_dev.',
      alternative: 'Keep v1 linear threshold.',
      rejectedBecause: 'v2 per-symbol cooldown + train-calibrated threshold expected to improve net bps.',
      expectedMetrics: { minMeanNetBps: 5.0, maxDrawdownPct: 5.0 },
    },
  });

  const r1DecisionId = r1DecCap.decisionLog.ref.id;
  const r2DecisionId = r2DecCap.decisionLog.ref.id;

  // Verify MatchResearchDecision tagged decisionDomain='research_evaluation'
  assert.equal(r1DecCap.decisionLog.properties.decisionDomain, 'research_evaluation');
  assert.equal(r1DecCap.decisionLog.properties.decisionKind, 'ResearchDecisionLoop');
  assert.equal(r2DecCap.decisionLog.properties.decisionDomain, 'research_evaluation');

  // 5. Ingest fixed pre_all_costs EvaluationReports strictly from verifiable Tier A R1/R2 unsealed replays
  const evalR1Id = 'src:eval:p0-funding-r1:innerdev-winner';
  const evalR2Id = 'src:eval:p0-funding-r2:innerdev-winner';

  const evalR1Row = buildCleanEvaluationProjection({
    reportId: evalR1Id,
    title: 'Funding R1 Tier-A Unsealed H5 Pre-All-Costs Report (38.1104 bps, n=15)',
    studyRef: studyR1Id,
    splitRef: splitR1Dev,
    programRef: fundingR1ProgId,
    evaluatorRole: 'independent-evaluator',
    knownAt: histKnownAt,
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
  });
  const evalR2Row = buildCleanEvaluationProjection({
    reportId: evalR2Id,
    title: 'Funding R2 Tier-A Unsealed H5 Pre-All-Costs Report (45.2257 bps, n=22)',
    studyRef: studyR2Id,
    splitRef: splitR2Dev,
    programRef: fundingR1ProgId,
    evaluatorRole: 'independent-evaluator',
    knownAt: histKnownAt,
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
  });

  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p0-eval-reports',
    observedAt: nowObsIso,
    batchId: `p0-eval-clean-${randomUUID().slice(0, 8)}`,
    rows: [
      { key: evalR1Row.key, properties: evalR1Row },
      { key: evalR2Row.key, properties: evalR2Row },
    ],
  });
  await operator.apply('RelateV3DomainRecords', { domain: 'Research', objectTypes: ['EvaluationReport'] });

  // 6. Snapshot Axis Statistics BEFORE verified permitted feedback (`轴统计前`)
  const axisStatsBeforeVerification = await research.call('RecommendNextResearchAxis', {
    paradigm: 'cross_arb_carry',
    asOf,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
  });

  // 7. Explicit Rejection Case: real unlinked Strategy B Paper record (`无关联的 Paper 记录作为拒绝例`)
  const unlinkedPaperObsId = 'src:obs:p0-strategy-b-unlinked-paper';
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p0-observations',
    observedAt: nowObsIso,
    batchId: `p0-obs-paper-reject-${randomUUID().slice(0, 8)}`,
    rows: [{
      key: unlinkedPaperObsId,
      properties: {
        id: unlinkedPaperObsId,
        title: 'Strategy B Unlinked Paper Trading PnL Observation (Rejection Example)',
        decisionId: r1DecisionId,
        observationDomain: 'trading_pnl',
        mandateRef: 'src:mandate:r31-shadow:book0-ctrl-sb-200bp-1x',
        observedAt: new Date(Date.now() + 2000).toISOString(),
        evidence: 'live_readonly',
        sourceSystem: 'aliyun-tokyo:bybit-r31-regime-shadow',
        metrics: { meanNetBps: 14.5, maxDrawdownPct: 0.8, book: 'book0_ctrl_sb_200bp_1x' },
      },
    }],
  });

  const paperObsDoc = (await evaluator.query({ type: 'DecisionObservation', where: { id: unlinkedPaperObsId }, limit: 5 })).items[0];
  const paperEvalVerdict = await evaluator.call('EvaluateResearchDecisionOutcome', {
    decision: r1DecCap.decisionLog.properties,
    observation: paperObsDoc.properties,
  });
  assert.equal(paperEvalVerdict.rejected, true);
  assert.equal(paperEvalVerdict.code, 'unlinked_paper_or_trading_pnl_rejected');

  await assert.rejects(
    evaluator.apply('ConfirmTradingDecisionOutcome', {
      decision: { type: 'DecisionLog', id: r1DecisionId },
      revision: r1DecCap.decisionLog.revision,
      observation: { type: 'DecisionObservation', id: unlinkedPaperObsId },
      assessment: 'supported',
      lesson: 'Unlinked Strategy B Paper record must NEVER verify a research DecisionLog.',
      appliesWhen: 'Never',
    }),
    (err) => err.status === 409,
    'ConfirmTradingDecisionOutcome must fail closed (409) when given an unlinked Paper/trading_pnl observation',
  );
  guardRejections.unlinkedStrategyBPaperRecord = {
    observationId: unlinkedPaperObsId,
    evaluateResearchOutcome: paperEvalVerdict,
    confirmActionStatus: 'rejected_409',
  };

  // 7b. Mike P1-1 Live Docker Negative Checks:
  //     (i) EvaluationReport missing splitRef attempting to borrow clean observation.splitRef -> rejected (409)
  //     (ii) DecisionObservation spoofing metrics (+99.0 bps vs authoritative R1 EvaluationReport +38.1104 bps) -> rejected (409)
  const evalMissingSplitId = 'src:eval:p0-neg-missing-split-borrow';
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p0-neg-p11-evals',
    observedAt: nowObsIso,
    batchId: `p0-neg-p11-evals-${randomUUID().slice(0, 8)}`,
    rows: [
      {
        key: evalMissingSplitId,
        properties: {
          reportId: evalMissingSplitId,
          title: 'Negative Test: Report Missing splitRef Attempting Borrow',
          studyRef: studyR1Id,
          conclusion: 'meets_objectives',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'monday.eval.v3.6',
          metrics: { tradeCount: 15, winRate: 0.6, meanNetBps: 38.1104, netReturnBps: 38.1104, grossReturnBps: 48.1104, grossAccountingBasis: 'pre_all_costs', realizedSlippageBps: 2.0, maxDrawdownPct: 0.3464 },
          costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
          evidenceDigest: 'c'.repeat(64),
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
    ],
  });
  const obsBorrowSplitId = 'src:obs:p0-neg-borrow-split';
  const obsSpoofMetricsId = 'src:obs:p0-neg-spoof-metrics';
  const negObsAt = new Date(Date.now() + 3000).toISOString();
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p0-observations',
    observedAt: nowObsIso,
    batchId: `p0-obs-p11-neg-${randomUUID().slice(0, 8)}`,
    rows: [
      {
        key: obsBorrowSplitId,
        properties: {
          id: obsBorrowSplitId,
          title: 'Negative Test: Observation Supplying splitRef for Splitless Report',
          decisionId: r1DecisionId,
          observationDomain: 'research_evaluation',
          studyRef: studyR1Id,
          evaluationReportRef: evalMissingSplitId,
          splitRef: splitR1Dev,
          observedAt: negObsAt,
          evidence: 'synthetic',
          metrics: { meanNetBps: 38.1104, maxDrawdownPct: 0.3464 },
        },
      },
      {
        key: obsSpoofMetricsId,
        properties: {
          id: obsSpoofMetricsId,
          title: 'Negative Test: Spoofed Observation Overriding Authoritative R1 Report (+38.1104 bps) with +99.0 bps',
          decisionId: r1DecisionId,
          observationDomain: 'research_evaluation',
          studyRef: studyR1Id,
          evaluationReportRef: evalR1Id,
          splitRef: splitR1Dev,
          observedAt: negObsAt,
          evidence: 'synthetic',
          metrics: { meanNetBps: 99.0, maxDrawdownPct: 0.01 },
        },
      },
    ],
  });
  const borrowObsDoc = (await evaluator.query({ type: 'DecisionObservation', where: { id: obsBorrowSplitId }, limit: 5 })).items[0];
  const borrowVerdict = await evaluator.call('EvaluateResearchDecisionOutcome', {
    decision: r1DecCap.decisionLog.properties,
    observation: borrowObsDoc.properties,
  });
  assert.equal(borrowVerdict.rejected, true);
  assert.equal(borrowVerdict.code, 'evaluation_split_missing_or_mismatch');
  await assert.rejects(
    evaluator.apply('ConfirmTradingDecisionOutcome', {
      decision: { type: 'DecisionLog', id: r1DecisionId },
      revision: r1DecCap.decisionLog.revision,
      observation: { type: 'DecisionObservation', id: obsBorrowSplitId },
      assessment: 'supported',
      lesson: 'Splitless report must never borrow observation splitRef.',
      appliesWhen: 'Never',
    }),
    (err) => err.status === 409,
  );
  guardRejections.reportMissingSplitRefBorrow = { code: borrowVerdict.code, confirmActionStatus: 'rejected_409' };

  const spoofObsDoc = (await evaluator.query({ type: 'DecisionObservation', where: { id: obsSpoofMetricsId }, limit: 5 })).items[0];
  const spoofVerdict = await evaluator.call('EvaluateResearchDecisionOutcome', {
    decision: r1DecCap.decisionLog.properties,
    observation: spoofObsDoc.properties,
  });
  assert.equal(spoofVerdict.rejected, true);
  assert.equal(spoofVerdict.code, 'observation_metrics_mismatch_evaluation_report');
  await assert.rejects(
    evaluator.apply('ConfirmTradingDecisionOutcome', {
      decision: { type: 'DecisionLog', id: r1DecisionId },
      revision: r1DecCap.decisionLog.revision,
      observation: { type: 'DecisionObservation', id: obsSpoofMetricsId },
      assessment: 'supported',
      lesson: 'Spoofed observation metrics must never override EvaluationReport.',
      appliesWhen: 'Never',
    }),
    (err) => err.status === 409,
  );
  guardRejections.observationMetricSpoofing = { code: spoofVerdict.code, confirmActionStatus: 'rejected_409' };

  // 8. Ingest valid research_evaluation DecisionObservations strictly for verifiable Tier A R1/R2 Funding Carry
  const obsR1Id = 'src:obs:p0-funding-r1-innerdev';
  const obsR2Id = 'src:obs:p0-funding-r2-innerdev';
  const obsAt = new Date(Date.now() + 5000).toISOString();

  const researchObsRows = [
    {
      key: obsR1Id,
      properties: {
        id: obsR1Id,
        title: 'Funding R1 Tier-A Unsealed Inner-Dev Research Observation (+38.1104 bps)',
        decisionId: r1DecisionId,
        observationDomain: 'research_evaluation',
        studyRef: studyR1Id,
        evaluationReportRef: evalR1Id,
        splitRef: splitR1Dev,
        observedAt: obsAt,
        evidence: 'live_readonly',
        sourceSystem: 'monday-v3:p0-research-evaluator',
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
        title: 'Funding R2 Tier-A Unsealed Inner-Dev Research Observation (+45.2257 bps)',
        decisionId: r2DecisionId,
        observationDomain: 'research_evaluation',
        studyRef: studyR2Id,
        evaluationReportRef: evalR2Id,
        splitRef: splitR2Dev,
        observedAt: obsAt,
        evidence: 'live_readonly',
        sourceSystem: 'monday-v3:p0-research-evaluator',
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
    stream: 'p0-observations',
    observedAt: nowObsIso,
    batchId: `p0-obs-research-${randomUUID().slice(0, 8)}`,
    rows: researchObsRows,
  });

  // Evaluate + Verify (`核验`) each research decision via ConfirmTradingDecisionOutcome
  const verifyDecisionIdempotent = async ({ decisionId, observationId, lesson, appliesWhen }) => {
    const decDoc = (await evaluator.query({ type: 'DecisionLog', where: { id: decisionId }, limit: 5 })).items[0];
    const obsDoc = (await evaluator.query({ type: 'DecisionObservation', where: { id: observationId }, limit: 5 })).items[0];
    const evalOutcome = await evaluator.call('EvaluateResearchDecisionOutcome', {
      decision: decDoc.properties,
      observation: obsDoc.properties,
    });
    assert.equal(evalOutcome.verified, true, JSON.stringify(evalOutcome));
    assert.equal(evalOutcome.assessment, 'supported');
    if (decDoc.properties.state === 'verified') {
      // Confirm live engine rejects duplicate confirmation with 409, then treat as idempotent no-op
      await assert.rejects(
        evaluator.apply('ConfirmTradingDecisionOutcome', {
          decision: { type: 'DecisionLog', id: decisionId },
          revision: decDoc.revision,
          observation: { type: 'DecisionObservation', id: observationId },
          assessment: evalOutcome.assessment,
          lesson,
          appliesWhen,
        }),
        (err) => err.status === 409,
      );
      return { status: 'already_verified_idempotent_noop', revision: decDoc.revision, evalOutcome };
    }
    await evaluator.apply('ConfirmTradingDecisionOutcome', {
      decision: { type: 'DecisionLog', id: decisionId },
      revision: decDoc.revision,
      observation: { type: 'DecisionObservation', id: observationId },
      assessment: evalOutcome.assessment,
      lesson,
      appliesWhen,
    });
    const after = (await evaluator.query({ type: 'DecisionLog', where: { id: decisionId }, limit: 5 })).items[0];
    return { status: 'verified', revision: after.revision, evalOutcome };
  };

  await verifyDecisionIdempotent({
    decisionId: r1DecisionId,
    observationId: obsR1Id,
    lesson: 'Unsealed Tier-A R1 H5 PostOnly Maker achieved +38.1104 bps net after exact 2.0 bps slip + 8.0 bps fee.',
    appliesWhen: 'cross_arb_carry funding_lake unsealed train/inner_dev',
  });
  await verifyDecisionIdempotent({
    decisionId: r2DecisionId,
    observationId: obsR2Id,
    lesson: 'Unsealed Tier-A R2 H5 GatedMLP Maker achieved +45.2257 bps net after exact 2.0 bps slip + 8.0 bps fee.',
    appliesWhen: 'cross_arb_carry funding_lake unsealed train/inner_dev',
  });

  // 9. Snapshot Axis Statistics AFTER verified permitted feedback (`轴统计后`) + read back graph links
  const axisStatsAfterVerification = await research.call('RecommendNextResearchAxis', {
    paradigm: 'cross_arb_carry',
    asOf,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
  });
  const feedbackAfterVerification = await research.call('ListEligibleResearchFeedback', { paradigm: 'cross_arb_carry', asOf });
  const directivesAfterVerification = await research.call('ListEligibleResearchDirectives', { asOf });

  // Confirm stats actually moved from before (0 wins) to after (1 win on cost_decision_rule, 1 win on model_family)
  assert.equal(axisStatsBeforeVerification.axes.find((a) => a.axis === 'cost_decision_rule').wins, 0);
  assert.equal(axisStatsBeforeVerification.axes.find((a) => a.axis === 'model_family').wins, 0);
  assert.equal(axisStatsAfterVerification.axes.find((a) => a.axis === 'cost_decision_rule').wins, 1);
  assert.equal(axisStatsAfterVerification.axes.find((a) => a.axis === 'model_family').wins, 1);

  // 10. Negative Invariance Proof (`负测证明受限输入不改变推荐`): inject ALL restricted input classes!
  const baselineInvariantSlice = extractInvariantSlice(
    axisStatsAfterVerification,
    feedbackAfterVerification,
    directivesAfterVerification,
  );

  // Inject restricted splits (`validation`/`independent_val`, `holdout`, `sealed_holdout`, contaminated R3 `inner_dev`, missing-datasetFamily `inner_dev`)
  const restrictedSplits = [
    {
      key: 'src:split:p0-neg-independent-val',
      properties: {
        splitId: 'src:split:p0-neg-independent-val',
        title: 'Negative Test independent_val Split (Non-Overlapping Future Window)',
        studyRef: studyR1Id,
        datasetFamily: FUNDING_DATASET_FAMILY,
        role: 'validation',
        frozen: true,
        rangeFrom: '2026-12-27T12:00:00.000Z',
        rangeTo: '2026-12-28T12:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    },
    {
      key: 'src:split:p0-neg-missing-family',
      properties: {
        splitId: 'src:split:p0-neg-missing-family',
        title: 'Negative Test Missing-DatasetFamily Split (Unknown Source)',
        studyRef: 'gov:study:p0-neg-unsplit-unknown',
        role: 'inner_dev',
        frozen: true,
        rangeFrom: '2026-05-01T00:00:00.000Z',
        rangeTo: '2026-05-10T00:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    },
    {
      key: 'src:split:p0-neg-holdout',
      properties: {
        splitId: 'src:split:p0-neg-holdout',
        title: 'Negative Test Holdout Split',
        studyRef: studyR1Id,
        datasetFamily: FUNDING_DATASET_FAMILY,
        role: 'holdout',
        frozen: true,
        rangeFrom: '2026-12-26T00:00:00.000Z',
        rangeTo: '2026-12-27T00:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    },
    {
      key: 'src:split:p0-neg-sealed-holdout',
      properties: {
        splitId: 'src:split:p0-neg-sealed-holdout',
        title: 'Negative Test Sealed Holdout Split (R2 Sealed Window, >=8h after R1/R2 inner_dev)',
        studyRef: studyR2Id,
        datasetFamily: FUNDING_DATASET_FAMILY,
        role: 'sealed_holdout',
        frozen: true,
        rangeFrom: '2026-12-22T04:44:48.708Z',
        rangeTo: '2026-12-23T10:44:48.708Z',
        dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
        markings: ['SEALED_HOLDOUT'],
      },
    },
    {
      key: 'src:split:funding-outerloop-20261224t014550z:inner-dev',
      properties: {
        splitId: 'src:split:funding-outerloop-20261224t014550z:inner-dev',
        title: 'Contaminated R3 Inner-Dev Split (Overlaps R1/R2 Sealed Holdout)',
        studyRef: 'gov:study:funding-carry-outerloop-20261224t014550z',
        datasetFamily: FUNDING_DATASET_FAMILY,
        role: 'inner_dev',
        frozen: true,
        rangeFrom: '2026-12-20T21:43:56.103Z',
        rangeTo: '2026-12-22T07:43:56.103Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    },
  ];
  await submitBatchAndWait(operator, {
    source: 'ValidationSplitSource',
    stream: 'p0-neg-splits',
    observedAt: nowObsIso,
    batchId: `p0-neg-splits-${randomUUID().slice(0, 8)}`,
    rows: restrictedSplits,
  });

  // Inject restricted EvaluationReports across ALL forbidden categories (unknown-source, unregistered split, missing-datasetFamily split, R3 contaminated, validation/independent_val, holdout, sealed_holdout, post_slippage_legacy, partial costBreakdown)
  const makeNegEval = (reportId, title, splitRef, extra = {}) => ({
    key: reportId,
    properties: {
      reportId,
      title,
      studyRef: extra.studyRef ?? studyR1Id,
      ...(splitRef ? { splitRef } : {}),
      ...(extra.restatesReportId ? { restatesReportId: extra.restatesReportId } : {}),
      conclusion: 'meets_objectives',
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.eval.v3.6',
      metrics: extra.metrics ?? {
        tradeCount: 20,
        winRate: 0.9,
        meanNetBps: 99.0,
        netReturnBps: 99.0,
        grossReturnBps: 109.0,
        grossAccountingBasis: 'pre_all_costs',
        realizedSlippageBps: 2.0,
        maxDrawdownPct: 0.1,
      },
      costBreakdown: extra.costBreakdown ?? { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'complete' },
      evidenceDigest: 'e'.repeat(64),
      dataClassification: extra.sealed
        ? { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] }
        : { sensitivity: 'INTERNAL', compartments: [] },
      markings: extra.sealed ? ['SEALED_HOLDOUT'] : [],
    },
  });
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p0-neg-evals',
    observedAt: nowObsIso,
    batchId: `p0-neg-evals-${randomUUID().slice(0, 8)}`,
    rows: [
      makeNegEval('src:eval:p0-neg-unknown-source', 'Unknown-Source Missing SplitRef Report', null),
      makeNegEval('src:eval:p0-neg-unregistered-split', 'Unregistered SplitRef Report', 'src:split:does-not-exist'),
      makeNegEval('src:eval:p0-neg-missing-family', 'Missing-DatasetFamily Split Report', 'src:split:p0-neg-missing-family', { studyRef: 'gov:study:p0-neg-unsplit-unknown' }),
      makeNegEval('src:eval:p0-neg-r3-contaminated', 'Contaminated R3 Inner-Dev Report', 'src:split:funding-outerloop-20261224t014550z:inner-dev'),
      makeNegEval('src:eval:p0-neg-independent-val', 'Independent Val Split Report', 'src:split:p0-neg-independent-val'),
      makeNegEval('src:eval:p0-neg-holdout', 'Holdout Split Report', 'src:split:p0-neg-holdout'),
      makeNegEval('src:eval:p0-neg-sealed-holdout', 'Sealed Holdout Split Report', 'src:split:p0-neg-sealed-holdout', { sealed: true }),
      makeNegEval('src:eval:p0-neg-legacy-basis', 'Legacy post_slippage_legacy Report Must Not Move Bandit', splitR1Dev, {
        metrics: {
          tradeCount: 25,
          winRate: 0.95,
          meanNetBps: 120.0,
          netReturnBps: 120.0,
          grossReturnBps: 128.0,
          grossAccountingBasis: 'post_slippage_legacy',
          realizedSlippageBps: 4.0,
          maxDrawdownPct: 0.1,
        },
        costBreakdown: { venueFeeBps: 8.0, slippageBps: 4.0, totalCostBps: 12.0, coverage: 'complete' },
      }),
      makeNegEval('src:eval:p0-neg-partial-cost', 'Partial costBreakdown Report Must Not Move Bandit', splitR1Dev, {
        costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'partial' },
      }),
      // Thread 3: Excluded restatements pointing restatesReportId at clean evalR1Id MUST NOT suppress evalR1Id!
      makeNegEval('src:eval:p0-neg-sealed-restatement', 'Sealed Restatement Must Not Suppress Clean Original', splitR1Dev, {
        sealed: true,
        restatesReportId: evalR1Id,
      }),
      makeNegEval('src:eval:p0-neg-partial-restatement', 'Broken-Cost Restatement Must Not Suppress Clean Original', splitR1Dev, {
        restatesReportId: evalR1Id,
        costBreakdown: { venueFeeBps: 8.0, slippageBps: 2.0, totalCostBps: 10.0, coverage: 'partial' },
      }),
      makeNegEval('src:eval:p0-neg-wrong-lineage-restatement', 'Mismatched-Lineage Restatement Must Not Suppress Clean Original', splitR2Dev, {
        studyRef: studyR2Id,
        restatesReportId: evalR1Id,
      }),
      // Round-4 P1-2: Unmarked restatement with innocent title trying to launder a synthetic marked original on inner_dev!
      makeNegEval('src:eval:p0-neg-restricted-orig-on-dev', 'Synthetic Marked Original on Inner-Dev', splitR1Dev, {
        sealed: true,
      }),
      makeNegEval('src:eval:p0-neg-launder-restricted-orig', 'Unmarked Companion Restatement of Restricted Original', splitR1Dev, {
        restatesReportId: 'src:eval:p0-neg-restricted-orig-on-dev',
      }),
    ],
  });

  // Also inject an unsplit unknown-source Study (lacking datasetFamily + ValidationSplits) to verify Bandit ignores it
  await research.apply('CreateStudy', {
    studyId: 'gov:study:p0-neg-unsplit-unknown',
    title: 'Unsplit Unknown-Source Study (Must Not Shift Bandit Control Ratio)',
    owner: 'research-agent',
    paradigm: 'cross_arb_carry',
    hypothesisAxis: 'horizon',
    researchAllocationMode: 'bandit_guided',
    problem: 'Negative invariance test: unsplit study lacking datasetFamily and ValidationSplits must not enter Bandit.',
    targetMetric: 'meanNetBps',
    targetThreshold: 5.0,
    addressedDirectiveRefs: allCleanDirectiveIds,
  });

  // Inject sealed-marked LearningDirective + confirm unmarked leaked directive is blocked at write time (409)!
  await evaluator.apply('CreateLearningDirective', {
    directiveId: 'gov:dir:p0-neg-sealed-summary',
    title: 'Sealed Holdout Derived Summary (Restricted)',
    scope: 'cross_arb_carry',
    summary: 'independentHoldoutSummary deltaVsControlBps=-12.3 on sealed_holdout.',
    falsifiedClaim: 'Sealed holdout beat control.',
    recordedAt: nowObsIso,
    recordedBy: 'independent-evaluator',
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });
  await assert.rejects(
    operator.apply('CreateLearningDirective', {
      directiveId: 'gov:dir:p0-neg-unmarked-leak-attempt',
      title: 'Unmarked Sealed Leak Attempt Must Fail',
      scope: 'cross_arb_carry',
      summary: 'independentHoldoutSummary deltaVsControlBps=-12.3',
      falsifiedClaim: 'Must be blocked.',
      recordedAt: nowObsIso,
      recordedBy: 'operator',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    }),
    (err) => err.status === 409,
  );
  guardRejections.unmarkedSealedDirectiveLeak = 'rejected_409';

  // Re-evaluate BOTH research-agent and privileged operator (who CAN see SEALED_HOLDOUT!) -> bit-for-bit ZERO change!
  const axisStatsAfterRestrictedInjection = await research.call('RecommendNextResearchAxis', {
    paradigm: 'cross_arb_carry',
    asOf,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
  });
  const operatorAxisStatsAfterRestricted = await operator.call('RecommendNextResearchAxis', {
    paradigm: 'cross_arb_carry',
    asOf,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
    includeContainmentAudit: true,
  });
  const feedbackAfterRestricted = await research.call('ListEligibleResearchFeedback', { paradigm: 'cross_arb_carry', asOf });
  const directivesAfterRestricted = await research.call('ListEligibleResearchDirectives', { asOf });

  const postRestrictedSliceResearch = extractInvariantSlice(
    axisStatsAfterRestrictedInjection,
    feedbackAfterRestricted,
    directivesAfterRestricted,
  );
  const postRestrictedSliceOperator = extractInvariantSlice(
    operatorAxisStatsAfterRestricted,
    await operator.call('ListEligibleResearchFeedback', { paradigm: 'cross_arb_carry', asOf }),
    await operator.call('ListEligibleResearchDirectives', { asOf }),
  );
  assert.deepEqual(
    postRestrictedSliceResearch,
    baselineInvariantSlice,
    'Restricted inputs MUST cause bit-for-bit ZERO change in research-agent Bandit & recall outputs',
  );
  assert.deepEqual(
    postRestrictedSliceOperator,
    baselineInvariantSlice,
    'Restricted inputs MUST cause bit-for-bit ZERO change even for privileged operator holding SEALED_HOLDOUT clearance',
  );

  // 11. Replay Idempotency Proof (`重放幂等`): re-submit identical observations + re-run verification + re-call RecommendNextResearchAxis
  await submitBatchAndWait(operator, {
    source: 'DecisionObservationSource',
    stream: 'p0-observations',
    observedAt: nowObsIso,
    batchId: `p0-obs-research-replay-${randomUUID().slice(0, 8)}`,
    rows: researchObsRows,
  });
  const replayR1 = await verifyDecisionIdempotent({
    decisionId: r1DecisionId,
    observationId: obsR1Id,
    lesson: 'Replay check',
    appliesWhen: 'Replay check',
  });
  const replayR2 = await verifyDecisionIdempotent({
    decisionId: r2DecisionId,
    observationId: obsR2Id,
    lesson: 'Replay check',
    appliesWhen: 'Replay check',
  });
  const axisStatsAfterReplay = await research.call('RecommendNextResearchAxis', {
    paradigm: 'cross_arb_carry',
    asOf,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
  });
  assert.equal(replayR1.status, 'already_verified_idempotent_noop');
  assert.equal(replayR2.status, 'already_verified_idempotent_noop');
  assert.deepEqual(
    axisStatsAfterReplay.axes,
    axisStatsAfterVerification.axes,
    'Replay must produce bit-for-bit identical axis statistics with zero double-counting',
  );
  assert.equal(axisStatsAfterReplay.recommendedAxis, axisStatsAfterVerification.recommendedAxis);
  assert.equal(axisStatsAfterReplay.rationale, axisStatsAfterVerification.rationale);

  // 12. Research Agent ACTUALLY calls & consumes RecommendNextResearchAxis -> constructs & creates next Study!
  //     Uses the canonical PRE_FIXED_UNGUIDED_FUNDING_CONFIG (NO artificially forced axis difference!)
  const nextSplits = planNonSlidingFundingSplits();
  const nextStudyId = 'gov:study:p0-funding-next-round-guided';
  const planInput = {
    foundryClient: research,
    paradigm: 'cross_arb_carry',
    asOf,
    explorationWeight: 1.0,
    controlArmRatio: 0.25,
    studyId: nextStudyId,
    cycleStamp: '20261225T120000Z',
    splits: nextSplits,
    snapshotRefId: 'funding-lake-f499cc17caa77b53',
    baselineProgramRef: fundingR1ProgId,
    targetThreshold: 5.0,
  };
  const tied = await selectNextFundingStudyInput(planInput);
  assert.equal(tied.recommendation.reason, 'tied_scores');
  assert.equal(tied.nextInput, null);
  // Independently exercise the seeded policy with the same verified feedback.
  const planned = await selectNextFundingStudyInput({ ...planInput, seed: 'p0-isolated-thompson' });
  assert.equal(planned.recommendation.policyMode, 'deterministic_thompson_beta');
  assert.ok(planned.nextInput, planned.recommendation.reason);
  assert.equal(
    planned.nextInput.unguidedComparison.unguided.hypothesisAxis,
    PRE_FIXED_UNGUIDED_FUNDING_CONFIG.hypothesisAxis,
    'Unguided baseline MUST use canonical PRE_FIXED_UNGUIDED_FUNDING_CONFIG without artificial override',
  );

  await research.apply('CreateStudy', planned.nextInput.studyPayload);
  const createdNextStudy = (await research.query({ type: 'Study', where: { studyId: nextStudyId }, limit: 5 })).items[0];
  assert.equal(createdNextStudy.properties.hypothesisAxis, planned.recommendation.recommendedAxis);
  assert.equal(createdNextStudy.properties.researchAllocationMode, planned.recommendation.recommendedAllocationMode);

  // Read back exact relation links from isolated MondayV3
  const r1DecRef = { type: 'DecisionLog', id: r1DecisionId };
  const obsR1Ref = { type: 'DecisionObservation', id: obsR1Id };
  const progR1Ref = { type: 'PlaybookProgram', id: fundingR1ProgId };
  const nextStudyRef = { type: 'Study', id: nextStudyId };
  const relationLinksReadback = {
    decisionLogR1: {
      study: (await evaluator.linked(r1DecRef, 'study', 'Study')).map((x) => x.ref.id),
      observation: (await evaluator.linked(r1DecRef, 'observation', 'DecisionObservation')).map((x) => x.ref.id),
      evaluationReport: (await evaluator.linked(r1DecRef, 'evaluationReport', 'EvaluationReport')).map((x) => x.ref.id),
      split: (await evaluator.linked(r1DecRef, 'split', 'ValidationSplit')).map((x) => x.ref.id),
    },
    decisionObservationR1: {
      study: (await evaluator.linked(obsR1Ref, 'study', 'Study')).map((x) => x.ref.id),
      evaluationReport: (await evaluator.linked(obsR1Ref, 'evaluationReport', 'EvaluationReport')).map((x) => x.ref.id),
      split: (await evaluator.linked(obsR1Ref, 'split', 'ValidationSplit')).map((x) => x.ref.id),
    },
    playbookProgramR1: {
      study: (await research.linked(progR1Ref, 'study', 'Study')).map((x) => x.ref.id),
      baselineProgram: (await research.linked(progR1Ref, 'baselineProgram', 'PlaybookProgram')).map((x) => x.ref.id),
      addressedDirectives: (await research.linked(progR1Ref, 'addressedDirectives', 'LearningDirective')).map((x) => x.ref.id).sort(),
    },
    nextStudy: {
      addressedDirectives: (await research.linked(nextStudyRef, 'addressedDirectives', 'LearningDirective')).map((x) => x.ref.id).sort(),
    },
  };

  assert.deepEqual(relationLinksReadback.decisionLogR1.study, [studyR1Id]);
  assert.deepEqual(relationLinksReadback.decisionLogR1.observation, [obsR1Id]);
  assert.deepEqual(relationLinksReadback.decisionLogR1.evaluationReport, [evalR1Id]);
  assert.deepEqual(relationLinksReadback.decisionLogR1.split, [splitR1Dev]);
  assert.deepEqual(relationLinksReadback.playbookProgramR1.baselineProgram, [fundingAnchorId]);
  assert.ok(relationLinksReadback.nextStudy.addressedDirectives.includes(cleanDirId));

  return {
    schema: 'monday.v3.p0_feedback_loop_proof.v2',
    executedAt: nowObsIso,
    asOf,
    ontology: `${ontology} 3.10.0`,
    historicalFacts: {
      fundingCarryTierAUnsealed: {
        provenanceTier: r1Winner.evidenceTier,
        maxReplayErrorBps: r1Winner.errorBoundBps,
        r1Winner: {
          liveStudyId: r1Winner.studyRef,
          liveReportId: r1Winner.originalReportId,
          liveEvidenceDigest: r1Winner.original.evidenceDigest,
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
          tradeCount: r2Winner.original.metrics.tradeCount,
          preCostGrossBps: r2Winner.restated.preCostGrossBps,
          realizedSlippageBps: r2Winner.restated.realizedSlippageBps,
          venueFeeBps: r2Winner.restated.venueFeeBps,
          netReturnBps: r2Winner.restated.netReturnBps,
        },
        verbatimLiveLegacyGaps: {
          studiesMissingParadigmAxisMode: '17/17 live MondayV3 Study records have paradigm=null, hypothesisAxis=null, researchAllocationMode=null (NOT backfilled)',
          programsMissingBaselineRef: '24/24 live MondayV3 PlaybookProgram records have baselineProgramRef=null (NOT backfilled)',
        },
      },
      strategyBStatus: {
        pinnedModelSha256: PINNED_STRATEGY_B_V2_SHA256,
        admittedRealResearchWins: 0,
        roleInP0Proof: 'unlinked_paper_rejection_example_and_cross_paradigm_anchor_only',
        reasonNoRealResearchWinAdmitted: 'No verifiable unsealed pre_all_costs Strategy B train/inner_dev EvaluationReport exists (historical r31 splits carry FOLD_VALIDATION and live Tokyo/GCP shadow telemetry is trading_pnl Paper data). Zero hardcoded or synthetic Strategy B metrics are admitted into Bandit wins.',
      },
    },
    newGovernedReplayConfig: {
      isolationBoundary: 'throwaway_local_docker_monday_v3_only',
      preFixedUnguidedConfig: PRE_FIXED_UNGUIDED_FUNDING_CONFIG,
      governedFundingStudies: [
        {
          studyId: studyR1Id,
          paradigm: 'cross_arb_carry',
          hypothesisAxis: 'cost_decision_rule',
          researchAllocationMode: 'bandit_guided',
          datasetFamily: FUNDING_DATASET_FAMILY,
          trainWindow: ['2026-12-17T17:09:39.050Z', '2026-12-19T12:00:00.000Z'],
          innerDevWindow: ['2026-12-19T20:00:00.000Z', '2026-12-20T20:00:00.000Z'],
          baselineProgramRef: fundingAnchorId,
        },
        {
          studyId: studyR2Id,
          paradigm: 'cross_arb_carry',
          hypothesisAxis: 'model_family',
          researchAllocationMode: 'unguided_control',
          datasetFamily: FUNDING_DATASET_FAMILY,
          trainWindow: ['2026-12-17T17:09:39.050Z', '2026-12-19T12:00:00.000Z'],
          innerDevWindow: ['2026-12-19T20:00:00.000Z', '2026-12-20T20:00:00.000Z'],
          baselineProgramRef: fundingAnchorId,
        },
      ],
    },
    objectIds: {
      studies: {
        fundingR1: studyR1Id,
        fundingR2: studyR2Id,
        nextRoundGuided: nextStudyId,
      },
      validationSplits: {
        fundingR1Train: splitR1Train,
        fundingR1InnerDev: splitR1Dev,
        fundingR2Train: splitR2Train,
        fundingR2InnerDev: splitR2Dev,
      },
      playbookPrograms: {
        fundingAnchor: fundingAnchorId,
        fundingR1Challenger: fundingR1ProgId,
        strategyBCrossParadigmAnchor: stratBAnchorId,
      },
      evaluationReports: {
        fundingR1InnerDevWinner: evalR1Id,
        fundingR2InnerDevWinner: evalR2Id,
      },
      decisionLogs: {
        fundingR1: r1DecisionId,
        fundingR2: r2DecisionId,
      },
      decisionObservations: {
        fundingR1: obsR1Id,
        fundingR2: obsR2Id,
        rejectedUnlinkedStrategyBPaper: unlinkedPaperObsId,
        rejectedReportMissingSplitBorrow: obsBorrowSplitId,
        rejectedSpoofedObservationMetrics: obsSpoofMetricsId,
      },
      learningDirectives: {
        clean: cleanDirId,
        quarantinedSealed: 'gov:dir:p0-neg-sealed-summary',
      },
    },
    relationLinksReadback,
    axisStatsBeforeVsAfter: {
      crossArbCarryBeforeVerification: axisStatsBeforeVerification.axes,
      crossArbCarryAfterVerification: axisStatsAfterVerification.axes,
    },
    decisionRationale: {
      recommendedAxis: planned.recommendation.recommendedAxis,
      recommendedAllocationMode: planned.recommendation.recommendedAllocationMode,
      ranking: planned.recommendation.ranking,
      rationale: planned.recommendation.rationale,
      recalledFeedbackIds: planned.recommendation.recalledFeedbackIds,
      recalledDirectiveIds: planned.recommendation.recalledDirectiveIds,
    },
    unguidedBaselineComparison: planned.nextInput.unguidedComparison,
    replayIdempotencyProof: {
      r1ReplayStatus: replayR1.status,
      r2ReplayStatus: replayR2.status,
      axesBitForBitIdentical: JSON.stringify(axisStatsAfterReplay.axes) === JSON.stringify(axisStatsAfterVerification.axes),
      recommendationBitForBitIdentical:
        axisStatsAfterReplay.recommendedAxis === axisStatsAfterVerification.recommendedAxis
        && axisStatsAfterReplay.rationale === axisStatsAfterVerification.rationale,
    },
    nextRoundExecutionInput: planned.nextInput,
    guardRejections,
    restrictedInputNegativeInvariance: {
      injectedClasses: [
        'unknown_source_missing_splitRef',
        'report_missing_splitRef_attempting_observation_borrow',
        'spoofed_observation_metrics_contradicting_evaluation_report',
        'unregistered_splitRef',
        'missing_dataset_family_split',
        'unsplit_unknown_source_study',
        'contaminated_r3_inner_dev_overlap',
        'independent_val_or_validation_split',
        'holdout_split',
        'sealed_holdout_split_and_report',
        'legacy_post_slippage_report',
        'partial_cost_breakdown_report',
        'sealed_restatement_attempting_original_suppression',
        'broken_cost_restatement_attempting_original_suppression',
        'mismatched_lineage_restatement_attempting_original_suppression',
        'unmarked_restatement_laundering_sealed_original',
        'derived_sealed_summary_directive',
        'unlinked_strategy_b_paper_trading_pnl_observation',
      ],
      researchAgentBitForBitZeroChange: true,
      privilegedOperatorBitForBitZeroChange: true,
      operatorContainmentAudit: operatorAxisStatsAfterRestricted.containmentAudit,
    },
    honestRealDataMetadataGaps: [
      'Live MondayV3 (monday-control-plane-gcp) 17/17 legacy Study objects currently have paradigm=null, hypothesisAxis=null, researchAllocationMode=null; per P0 non-fabrication rules these legacy records are NOT guessed or silently backfilled and are excluded from Bandit scheduling until new governed P0 Studies are created.',
      'Live MondayV3 24/24 legacy PlaybookProgram objects currently have baselineProgramRef=null; legacy records remain readable without fabricated backfills while new challengers must bind a comparable real baselineProgramRef.',
      'Funding Carry R3/R4 inner_dev windows overlap prior R1/R2/R3 SEALED_HOLDOUT windows and GCS model.json artifacts contain zero persisted per-trade fill logs (Tier B: exact maker identity for R4 H2; approximate spread bounds for R3 Arm0, R3 H6, R4 Arm0 without reading sealed 2026-12-22..25 shards). Only Tier A strictly unsealed R1/R2 records (<= 1.14e-13 replay parity on 2026-12-17..21) are admitted into the P0 closed-loop proof.',
      'Verbatim Strategy B shadow/paper telemetry records on Tokyo/GCP are trading_pnl observations lacking research Study/EvaluationReport/ValidationSplit linkage, and historical r31 splits carry FOLD_VALIDATION without unsealed pre_all_costs EvaluationReports. Therefore Strategy B contributes ZERO real permitted Bandit wins and is used strictly as the unlinked Paper rejection example and cross-paradigm anchor guard.',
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

  const backups = mkdtempSync(join(tmpdir(), 'monday-v3-p0-proof-'));
  const env = environment('monday-foundry-v3-p0-proof', 3398, { backups });
  try {
    env.reset({ quiet: true });
    await env.up({ quiet: true, solution: 'solution-v3/package' });
    const [opTok, resTok, evalTok] = await Promise.all([
      env.token('operator'),
      env.token('research-agent'),
      env.token('independent-evaluator'),
    ]);
    const mk = (token) => unifiedClient({ baseUrl: env.base, token, organization: 'monday', ontology: 'MondayV3' });
    const opClient = mk(opTok);
    const proof = await runIsolatedP0FeedbackLoopProof({
      baseUrl: env.base,
      operator: opClient,
      research: mk(resTok),
      evaluator: mk(evalTok),
      researchToken: resTok,
      evaluatorOwner: digest([ISSUER, TENANT, 'independent-evaluator']),
    });
    // Live isolated `--apply` restatement readback proof (preserving immutable original v3.5 report)
    const { applyRestatedEvaluationRows, loadRestatementMap } = await import('./restate_funding_v35_reports.mjs');
    const restateMap = loadRestatementMap();
    const sampleOrig = restateMap.reports[0];
    await submitBatchAndWait(opClient, {
      source: 'EvaluationReportSource',
      stream: 'p0-proof-v35-orig-seed',
      observedAt: new Date().toISOString(),
      batchId: `p0-proof-v35-orig-${randomUUID().slice(0, 8)}`,
      rows: [{
        key: sampleOrig.originalReportId,
        properties: {
          reportId: sampleOrig.originalReportId,
          title: sampleOrig.original.title,
          studyRef: sampleOrig.studyRef,
          splitRef: sampleOrig.splitRef,
          protocolVersion: 'monday.eval.v3.5',
          evaluatorRole: 'independent-evaluator',
          metrics: sampleOrig.original.metrics,
          conclusion: 'meets_objectives',
          evidenceDigest: sampleOrig.original.evidenceDigest,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      }],
    });
    const appliedRestatement = await applyRestatedEvaluationRows({
      foundryUrl: env.base,
      token: opTok,
    });
    const origAfter = (await opClient.query({
      type: 'EvaluationReport',
      where: { reportId: sampleOrig.originalReportId },
      limit: 5,
    })).items[0];
    const readbackRestated = [];
    for (const entry of restateMap.reports) {
      const doc = (await opClient.query({
        type: 'EvaluationReport',
        where: { reportId: entry.restatedReportId },
        limit: 5,
      })).items[0];
      assert.ok(doc, `Missing restated companion ${entry.restatedReportId}`);
      readbackRestated.push({
        reportId: doc.properties.reportId,
        restatesReportId: doc.properties.restatesReportId,
        grossAccountingBasis: doc.properties.metrics?.grossAccountingBasis,
        coverage: doc.properties.costBreakdown?.coverage,
        netReturnBps: doc.properties.metrics?.netReturnBps,
      });
    }
    proof.restatementApplyProof = {
      mode: appliedRestatement.mode,
      count: appliedRestatement.count,
      indexStatusState: appliedRestatement.indexStatus?.state,
      originalUntouched: {
        reportId: origAfter?.properties?.reportId,
        evidenceDigestMatches: origAfter?.properties?.evidenceDigest === sampleOrig.original.evidenceDigest,
        grossReturnBpsMatches: origAfter?.properties?.metrics?.grossReturnBps === sampleOrig.original.metrics.grossReturnBps,
      },
      readbackRestated,
    };
    const json = JSON.stringify(proof, null, 2);
    if (outPath) {
      writeFileSync(outPath, `${json}\n`, 'utf8');
      console.log(`Wrote P0 isolated Docker feedback-loop proof to ${outPath}`);
    } else {
      console.log(json);
    }
  } finally {
    env.reset({ quiet: true });
    rmSync(backups, { recursive: true, force: true });
  }
}
