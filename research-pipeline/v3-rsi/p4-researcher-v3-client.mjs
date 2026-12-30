// MondayV3 P4 Gate-1 Live-Query Consumer & Synthetic Contract E2E Driver.
// Strictly synthetic/in-memory Gate-1 only: ZERO real market data reads, ZERO external network I/O.
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { ISSUER, TENANT } from '../../scripts/environment.mjs';
import {
  CANONICAL_P4_PROTOCOL_DIGEST,
  CANONICAL_P4_PROTOCOL_SPEC,
  buildProtectedWindowBoundaryPayload,
  canonicalJsonBoundary,
  computeResearcherConfigDigest,
  recomputeResearchEfficiencyFromTrajectories,
  sha256HexBoundary,
} from '../../solution-v3/handlers/index.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
export const P4_PROTOCOL_PATH = resolve(HERE, 'p4-equal-budget-protocol.v1.json');
export const P4_PYTHON_RUNNER_PATH = resolve(HERE, 'p4_researcher_loop.py');

export function resolveP4PythonBin() {
  return process.env.ALPHAPILOT_PYTHON_BIN || process.env.PYTHON || 'python3';
}

export function loadFrozenP4Protocol() {
  const raw = readFileSync(P4_PROTOCOL_PATH, 'utf8');
  const protocol = JSON.parse(raw);
  const frozenProtocolDigest = sha256HexBoundary(canonicalJsonBoundary(protocol));
  assert.equal(
    frozenProtocolDigest,
    CANONICAL_P4_PROTOCOL_DIGEST,
    'p4-equal-budget-protocol.v1.json must match compiled Ontology CANONICAL_P4_PROTOCOL_DIGEST verbatim',
  );
  return { protocol, frozenProtocolDigest };
}

export function runPythonSyntheticSeed(req, { pythonBin = resolveP4PythonBin() } = {}) {
  const stdout = execFileSync(pythonBin, ['-B', P4_PYTHON_RUNNER_PATH, '--mode', 'run-seed-stdin'], {
    input: JSON.stringify(req),
    encoding: 'utf8',
    env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
  });
  return JSON.parse(stdout);
}

/**
 * Real next-round live-query consumer entrypoint with NO hardcoded version flag.
 * Invokes `p4_researcher_loop.py --mode run-live-next-round`, which queries
 * `ResolveActiveResearcherVersion` & `QueryResearcherImprovementStatus` over live HTTP,
 * verifies `configDigest`, runs strictly under the resolved `policySpecJson`, and records
 * the resulting `ResearchTrajectory` back to live MondayV3.
 */
export function executeNextRoundFromLiveOntology({
  foundryUrl,
  token,
  organization = 'monday',
  ontology = 'MondayV3',
  family,
  asOf,
  studyRef,
  datasetFamily,
  benchmarkId,
  datasetSourceDigest,
  datasetSourceUri,
  evalSplitRef,
  evalLabelRangeFrom,
  evalLabelRangeTo,
  evalLabelHorizonHours = 24,
  evalPurgeHours = 24,
  seed = 'p4-synth-seed-101',
  priorCumulativeTrials = 0,
  trajectoryId,
  startedAt,
  completedAt,
  knownAt,
  pythonBin = resolveP4PythonBin(),
}) {
  const args = [
    '-B',
    P4_PYTHON_RUNNER_PATH,
    '--mode', 'run-live-next-round',
    '--foundry-url', foundryUrl,
    '--token', token,
    '--organization', organization,
    '--ontology', ontology,
    '--family', family,
    '--as-of', asOf,
    '--study-ref', studyRef,
    '--dataset-family', datasetFamily,
    '--benchmark-id', benchmarkId,
    '--dataset-source-digest', datasetSourceDigest,
    '--dataset-source-uri', datasetSourceUri,
    '--eval-split-ref', evalSplitRef,
    '--eval-label-range-from', evalLabelRangeFrom,
    '--eval-label-range-to', evalLabelRangeTo,
    '--eval-label-horizon-hours', String(evalLabelHorizonHours),
    '--eval-purge-hours', String(evalPurgeHours),
    '--seed', seed,
    '--prior-cumulative-trials', String(priorCumulativeTrials),
    '--trajectory-id', trajectoryId,
    '--started-at', startedAt,
    '--completed-at', completedAt,
    '--known-at', knownAt,
  ];
  const stdout = execFileSync(pythonBin, args, {
    encoding: 'utf8',
    env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
  });
  return JSON.parse(stdout);
}

export const SYNTH_POLICIES = Object.freeze({
  v0: {
    policySchema: 'monday.v3.researcher_policy.v1',
    strategyMode: 'v0_naive_baseline',
    pruneKnownFailurePatterns: false,
    preEvalExpressionDedup: false,
    prioritizeOrthogonalHypotheses: false,
  },
  v1Bad: {
    policySchema: 'monday.v3.researcher_policy.v1',
    strategyMode: 'v1_regressed_candidate',
    pruneKnownFailurePatterns: false,
    preEvalExpressionDedup: false,
    prioritizeOrthogonalHypotheses: false,
    regressionSabotageBadPolicy: true,
  },
  v1Good: {
    policySchema: 'monday.v3.researcher_policy.v1',
    strategyMode: 'v1_ontology_guided',
    pruneKnownFailurePatterns: true,
    preEvalExpressionDedup: true,
    prioritizeOrthogonalHypotheses: true,
  },
});

const COMMIT_SHA_A = '4f1df45823298b75307778c7c8a40d5fb95a190a';
const CODE_DIGEST_A = 'b'.repeat(64);
const PRIOR_SOURCE_DIGEST = 'a'.repeat(64);
const UNSEEN_SOURCE_DIGEST = 'c'.repeat(64);
const SECOND_UNSEEN_SOURCE_DIGEST = 'd'.repeat(64);

function buildEfficiencyInput({
  efficiencyId,
  title,
  studyRef,
  researcherVersionRef,
  baselineVersionRef,
  datasetFamily,
  benchmarkId,
  frozenProtocolDigest,
  trajectories,
  datasetSourceDigest,
  evalLabelHorizonHours,
  evalPurgeHours,
  evaluatedAt,
  knownAt,
}) {
  const recomp = recomputeResearchEfficiencyFromTrajectories(trajectories, CANONICAL_P4_PROTOCOL_SPEC);
  assert.equal(recomp.ok, true, `Efficiency recomputation failed: ${recomp.reason}`);
  const m = recomp.metrics;
  const trajIds = trajectories.map((t) => t.trajectoryId).sort();
  return {
    efficiencyId,
    title,
    studyRef,
    researcherVersionRef,
    ...(baselineVersionRef ? { baselineVersionRef } : {}),
    datasetFamily,
    benchmarkId,
    frozenProtocolDigest,
    trajectoryRefsJson: JSON.stringify(trajIds),
    evalSplitRef: m.evalSplitRef,
    datasetSourceDigest,
    evalCoverageFrom: m.evalCoverageFrom,
    evalCoverageTo: m.evalCoverageTo,
    evalLabelHorizonHours,
    evalPurgeHours,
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
    evaluatedAt,
    knownAt,
  };
}

/**
 * Executes the complete live isolated Docker P4 Gate-1 contract E2E proof:
 * 1. Engine bi-temporal history > 32 transitions (35 transitions) + exact PIT asOf reconstruction & parity.
 * 2. Single-active concurrency guard (concurrent RegisterResearcherVersion & concurrent adopt).
 * 3. Anti-overlap, anti-feedback-leakage, anti-future-knowledge, missing-evidence, unequal-budget & sub-threshold 409 rejections.
 * 4. Full live next-round query-driven lifecycle (`reject` -> `adopt` -> `rollback`) using `p4_researcher_loop.py` with NO version flag.
 * 5. RBAC 403 enforcement across all 7 principals + MAC zero-taint + expired-boundary fail-closed 409.
 */
export async function runIsolatedP4Gate1ContractProof({
  foundryUrl,
  researchToken,
  organization = 'monday',
  ontology = 'MondayV3',
  operator,
  research,
  evaluator,
  tradingOps,
  marketIntel,
  portfolioRisk,
  strategyDeploy,
}) {
  const { protocol, frozenProtocolDigest } = loadFrozenP4Protocol();
  const seeds = protocol.equalBudgetCaps.seeds;
  const datasetFamily = 'p4-synth-gate1-dataset';
  const studyId = 'gov:study:p4-synth-gate1';
  const priorDirId = 'gov:dir:p4-synth-prior-lesson';
  const futureDirId = 'gov:dir:p4-synth-future-lesson';
  const sealedSplitId = 'gov:split:p4-synth-sealed-holdout';
  const unseenJulySplitId = 'gov:split:p4-unseen-july';
  const unfrozenSplitId = 'gov:split:p4-unfrozen-probe';
  const nextRoundSplitId = 'gov:split:p4-next-round';
  const boundaryId = 'gov:boundary:p4-synth-gate1-dataset';
  const benchmarkId = 'p4-synth-unseen-bench-v1';

  // 0. Seed Study, unmarked synthetic eval ValidationSplits (P1-3), unmarked prior/future directives, sealed holdout split, and active ProtectedWindowBoundary
  await research.apply('CreateStudy', {
    studyId,
    title: 'P4 Gate-1 Synthetic Researcher Self-Improvement Study',
    owner: 'research-agent',
    paradigm: 'trend_alpha',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
    targetMetric: 'meanNetReturnBps',
    targetThreshold: 2.0,
    problem: 'Synthetic Gate-1 contract verification of P4 researcher self-improvement governance',
    datasetFamily,
    knownAt: '2026-06-01T00:00:00.000Z',
  });

  await evaluator.apply('RegisterProtectedWindowBoundary', buildProtectedWindowBoundaryPayload({
    boundaryId,
    datasetFamily,
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: new Date(Date.now() - 60_000).toISOString(),
    boundaryExpiresAt: new Date(Date.now() + 7 * 86_400_000).toISOString(),
    protectedWindows: [{
      windowId: 'p4-synth-sealed-2026-09',
      role: 'sealed_holdout',
      rangeFrom: '2026-09-01T00:00:00.000Z',
      rangeTo: '2026-10-01T00:00:00.000Z',
      purgeGapSeconds: 86_400,
    }],
    restrictedRefIds: [sealedSplitId],
  }).actionInput);

  await evaluator.apply('RegisterValidationSplit', {
    splitId: sealedSplitId,
    title: 'P4 Synthetic Sealed Holdout Split (MAC isolation probe)',
    studyRef: studyId,
    datasetFamily,
    role: 'sealed_holdout',
    frozen: true,
    rangeFrom: '2026-09-01T00:00:00.000Z',
    rangeTo: '2026-10-01T00:00:00.000Z',
    rule: 'Sealed holdout for MAC zero-taint verification',
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
    knownAt: '2026-06-01T00:00:00.000Z',
  });

  await research.apply('RegisterValidationSplit', {
    splitId: unseenJulySplitId,
    title: 'P4 Synthetic Unseen Eval Split (July 1..15)',
    studyRef: studyId,
    datasetFamily,
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-07-01T00:00:00.000Z',
    rangeTo: '2026-07-15T00:00:00.000Z',
    rule: 'Unmarked synthetic non-overlapping eval window (>=24h purge clear of sealed holdout)',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
    knownAt: '2026-06-20T00:00:00.000Z',
  });

  await research.apply('RegisterValidationSplit', {
    splitId: unfrozenSplitId,
    title: 'P4 Synthetic Unfrozen Split (P2-R2-1 negative probe)',
    studyRef: studyId,
    datasetFamily,
    role: 'inner_dev',
    frozen: false,
    rangeFrom: '2026-07-01T00:00:00.000Z',
    rangeTo: '2026-07-15T00:00:00.000Z',
    rule: 'Unfrozen split that must be rejected by CanRecordResearchTrajectory',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
    knownAt: '2026-06-20T00:00:00.000Z',
  });

  await research.apply('RegisterValidationSplit', {
    splitId: nextRoundSplitId,
    title: 'P4 Synthetic Next-Round Live Split (July 20..Aug 05)',
    studyRef: studyId,
    datasetFamily,
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-07-20T00:00:00.000Z',
    rangeTo: '2026-08-05T00:00:00.000Z',
    rule: 'Unmarked synthetic next-round window clear of sealed holdout',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
    knownAt: '2026-06-20T00:00:00.000Z',
  });

  await evaluator.apply('CreateLearningDirective', {
    directiveId: priorDirId,
    title: 'P4 Synthetic Prior Directive (Known before unseen window)',
    scope: 'p4-synth-gate1',
    summary: 'Prune repeated synthetic failure patterns before evaluation.',
    falsifiedClaim: 'Unpruned naive search avoids repeated fee-eaten failures.',
    recordedBy: 'independent-evaluator',
    recordedAt: '2026-06-20T00:00:00.000Z',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  await evaluator.apply('CreateLearningDirective', {
    directiveId: futureDirId,
    title: 'P4 Synthetic Future Directive (Known AFTER unseen window opens)',
    scope: 'p4-synth-gate1',
    summary: 'Synthetic future knowledge probe directive.',
    falsifiedClaim: 'Future information is causally admissible before eval start.',
    recordedBy: 'independent-evaluator',
    recordedAt: '2026-07-10T00:00:00.000Z',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  const makeValidOverlapAudit = (srcDigest = UNSEEN_SOURCE_DIGEST) => JSON.stringify({
    nonOverlapping: true,
    causalityVerified: true,
    purgeHoursVerified: 24,
    overlaps: [],
    futureKnowledgeLeaks: [],
    datasetSourceDigest: srcDigest,
  });

  const cleanPriorLineage = JSON.stringify({
    datasetFamily,
    isBaselineZeroPriorFeedback: false,
    studyRefs: [studyId],
    factoryRunRefs: [],
    evaluationReportRefs: [],
    directiveRefs: [priorDirId],
    consumedIntervals: [{
      datasetSourceDigest: PRIOR_SOURCE_DIGEST,
      datasetSourceUri: 'artifact://synthetic/p4-prior-june.parquet',
      marketScope: 'synthetic-perp-1h',
      rangeFrom: '2026-06-01T00:00:00.000Z',
      rangeTo: '2026-06-15T00:00:00.000Z',
      labelHorizonHours: 24,
      purgeHours: 24,
      knownAt: '2026-06-20T00:00:00.000Z',
    }],
    latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
  });

  const zeroPriorLineage = JSON.stringify({
    datasetFamily,
    isBaselineZeroPriorFeedback: true,
    studyRefs: [],
    factoryRunRefs: [],
    evaluationReportRefs: [],
    directiveRefs: [],
    consumedIntervals: [],
  });

  // 1. ENGINE BI-TEMPORAL HISTORY > 32 GOVERNED TRANSITIONS (36 transitions = 18 adopt + 18 rollback cycles via RecordImprovementDecision, ZERO statusLedgerJson array!)
  const histFamily = 'p4_bitemporal_36_family';
  const histV0Id = 'gov:researcher:p4-bitemp:v0';
  const histV0PolicyJson = canonicalJsonBoundary(SYNTH_POLICIES.v0);
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: histV0Id,
    title: 'Bi-Temporal 36-Transition Baseline v0',
    family: histFamily,
    status: 'active',
    policySpecJson: histV0PolicyJson,
    configDigest: computeResearcherConfigDigest(histV0PolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: zeroPriorLineage,
    createdAt: '2026-06-21T00:00:00.000Z',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
    updatedAt: '2026-06-21T00:00:00.000Z',
  });

  const recordThreeSeedHistEff = async (verId, pol, tag) => {
    const trajs = [];
    let cum = 0;
    for (let sIdx = 0; sIdx < seeds.length; sIdx += 1) {
      const t = runPythonSyntheticSeed({
        policySpec: pol,
        benchmarkId: 'p4-synth-hist36-bench',
        seed: seeds[sIdx],
        priorCumulativeTrials: cum,
        researcherVersionRef: verId,
        studyRef: studyId,
        datasetFamily,
        datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
        datasetSourceUri: 'artifact://synthetic/p4-unseen-july.parquet',
        evalSplitRef: unseenJulySplitId,
        evalLabelRangeFrom: '2026-07-01T00:00:00.000Z',
        evalLabelRangeTo: '2026-07-15T00:00:00.000Z',
        evalLabelHorizonHours: 24,
        evalPurgeHours: 24,
        trajectoryId: `gov:traj:hist36-${tag}-s${sIdx + 1}`,
        startedAt: '2026-07-16T01:00:00.000Z',
        completedAt: '2026-07-16T01:05:00.000Z',
        knownAt: '2026-07-16T01:06:00.000Z',
      }).trajectory;
      cum = t.cumulativeTrialsDenominator;
      await research.apply('RecordResearchTrajectory', t);
      trajs.push(t);
    }
    const effInput = buildEfficiencyInput({
      efficiencyId: `gov:eff:hist36-${tag}`,
      title: `Hist36 Eff ${tag}`,
      studyRef: studyId,
      researcherVersionRef: verId,
      baselineVersionRef: verId === histV0Id ? undefined : histV0Id,
      datasetFamily,
      benchmarkId: 'p4-synth-hist36-bench',
      frozenProtocolDigest,
      trajectories: trajs,
      datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
      evalLabelHorizonHours: 24,
      evalPurgeHours: 24,
      evaluatedAt: '2026-07-16T02:00:00.000Z',
      knownAt: '2026-07-16T02:01:00.000Z',
    });
    await evaluator.apply('RecordResearchEfficiency', effInput);
    return effInput.efficiencyId;
  };

  const histV0EffId = await recordThreeSeedHistEff(histV0Id, SYNTH_POLICIES.v0, 'v0');
  const histBaseMs = Date.parse('2026-07-17T00:00:00.000Z');
  const histCheckpoints = [];
  for (let k = 1; k <= 18; k += 1) {
    const candId = `gov:researcher:p4-bitemp:v${k}`;
    const candPol = { ...SYNTH_POLICIES.v1Good, cycle: k };
    const candPolJson = canonicalJsonBoundary(candPol);
    await evaluator.apply('RegisterResearcherVersion', {
      versionId: candId,
      title: `Bi-Temporal 36-Transition Candidate v${k}`,
      family: histFamily,
      parentVersionRef: histV0Id,
      status: 'candidate',
      policySpecJson: candPolJson,
      configDigest: computeResearcherConfigDigest(candPolJson),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: cleanPriorLineage,
      createdAt: '2026-06-22T00:00:00.000Z',
      knownAt: '2026-06-22T00:00:00.000Z',
      effectiveAt: '2026-06-22T00:00:00.000Z',
      updatedAt: '2026-06-22T00:00:00.000Z',
    });
    const candEffId = await recordThreeSeedHistEff(candId, candPol, `v${k}`);
    const adoptTs = new Date(histBaseMs + ((k * 2 - 1) * 60_000)).toISOString();
    const rollbackTs = new Date(histBaseMs + ((k * 2) * 60_000)).toISOString();
    await evaluator.apply('RecordImprovementDecision', {
      decisionId: `gov:dec:hist36-adopt-${k}`,
      title: `Hist36 Governed Adopt ${k}`,
      studyRef: studyId,
      family: histFamily,
      datasetFamily,
      benchmarkId: 'p4-synth-hist36-bench',
      frozenProtocolDigest,
      baselineVersionRef: histV0Id,
      candidateVersionRef: candId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: histV0EffId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: candEffId },
      verdict: 'adopt',
      rationale: `Governed bi-temporal adopt cycle ${k}`,
      overlapAuditJson: makeValidOverlapAudit(UNSEEN_SOURCE_DIGEST),
      decidedAt: adoptTs,
      knownAt: adoptTs,
    });
    histCheckpoints.push({ step: k * 2 - 1, ts: adoptTs, expectedActiveId: candId, expectedV0Status: 'retired' });
    await evaluator.apply('RecordImprovementDecision', {
      decisionId: `gov:dec:hist36-rollback-${k}`,
      title: `Hist36 Governed Rollback ${k}`,
      studyRef: studyId,
      family: histFamily,
      datasetFamily,
      benchmarkId: 'p4-synth-hist36-bench',
      frozenProtocolDigest,
      baselineVersionRef: histV0Id,
      candidateVersionRef: candId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: histV0EffId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: candEffId },
      verdict: 'rollback',
      rationale: `Governed bi-temporal rollback cycle ${k}`,
      overlapAuditJson: makeValidOverlapAudit(UNSEEN_SOURCE_DIGEST),
      decidedAt: rollbackTs,
      knownAt: rollbackTs,
    });
    histCheckpoints.push({ step: k * 2, ts: rollbackTs, expectedActiveId: histV0Id, expectedV0Status: 'active' });
  }

  // Exact PIT asOf historical reconstruction at governed transitions #1, #15, #34, and #36 (>32!)
  // with 100% raw JSON bit-for-bit parity across operator, research-agent, and independent-evaluator!
  for (const cpIdx of [0, 14, 33, 35]) {
    const cp = histCheckpoints[cpIdx];
    const queryTs = new Date(Date.parse(cp.ts) + 15_000).toISOString();
    const [opSt, resSt, evSt] = await Promise.all([
      operator.call('QueryResearcherImprovementStatus', { family: histFamily, asOf: queryTs, datasetFamily }),
      research.call('QueryResearcherImprovementStatus', { family: histFamily, asOf: queryTs, datasetFamily }),
      evaluator.call('QueryResearcherImprovementStatus', { family: histFamily, asOf: queryTs, datasetFamily }),
    ]);
    assert.equal(JSON.stringify(opSt), JSON.stringify(resSt), `PIT parity operator==research at governed step ${cp.step}`);
    assert.equal(JSON.stringify(opSt), JSON.stringify(evSt), `PIT parity operator==evaluator at governed step ${cp.step}`);
    assert.equal(opSt.activeVersion?.versionId, cp.expectedActiveId, `Exact bi-temporal active version at governed step ${cp.step}`);
    const v0Snap = opSt.versions.find((v) => v.versionId === histV0Id);
    assert.equal(v0Snap?.status, cp.expectedV0Status, `Exact bi-temporal v0 status at governed step ${cp.step}`);
    assert.equal(v0Snap?.statusLedgerJson, undefined, 'Zero embedded statusLedgerJson array');
  }

  // 2. SINGLE-ACTIVE CONCURRENCY GUARD (parallel RegisterResearcherVersion trying to bootstrap 2 active versions in same empty family)
  const concFamily = 'p4_concurrency_family';
  const concPolicyA = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: 'conc_a' });
  const concPolicyB = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: 'conc_b' });
  const concTs = '2026-06-15T00:00:00.000Z';
  const concResults = await Promise.allSettled([
    evaluator.apply('RegisterResearcherVersion', {
      versionId: 'gov:researcher:p4-conc:a',
      title: 'Concurrent Active A',
      family: concFamily,
      status: 'active',
      policySpecJson: concPolicyA,
      configDigest: computeResearcherConfigDigest(concPolicyA),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: zeroPriorLineage,
      knownAt: concTs,
      effectiveAt: concTs,
    }),
    operator.apply('RegisterResearcherVersion', {
      versionId: 'gov:researcher:p4-conc:b',
      title: 'Concurrent Active B',
      family: concFamily,
      status: 'active',
      policySpecJson: concPolicyB,
      configDigest: computeResearcherConfigDigest(concPolicyB),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: zeroPriorLineage,
      knownAt: concTs,
      effectiveAt: concTs,
    }),
  ]);
  const concFulfilled = concResults.filter((r) => r.status === 'fulfilled');
  const concRejected = concResults.filter((r) => r.status === 'rejected');
  assert.equal(concFulfilled.length, 1, 'Exactly 1 concurrent active registration must succeed');
  assert.equal(concRejected.length, 1, 'Exactly 1 concurrent active registration must fail');
  assert.equal(concRejected[0].reason?.status, 409, 'Single-active conflict must return HTTP 409');
  const resolvedConc = await research.call('ResolveActiveResearcherVersion', {
    family: concFamily,
    asOf: '2026-06-15T01:00:00.000Z',
    datasetFamily,
  });
  assert.ok(['gov:researcher:p4-conc:a', 'gov:researcher:p4-conc:b'].includes(resolvedConc.versionId));

  // 3. MAIN LIFECYCLE SETUP + ALL ROUND-1 ADVERSARIAL ATTACK REGRESSIONS (ATTACK_1A..6 + P1-3)
  const mainFamily = 'r28_synth_researcher';
  const v0Id = 'gov:researcher:r28-synth:v0';
  const v1BadId = 'gov:researcher:r28-synth:v1-bad';
  const v1GoodId = 'gov:researcher:r28-synth:v1-good';
  const v1OverlapId = 'gov:researcher:r28-synth:v1-overlap';
  const v1FutureId = 'gov:researcher:r28-synth:v1-future';
  const v1RetroId = 'gov:researcher:r28-synth:v1-retroactive';
  const v1MissingId = 'gov:researcher:r28-synth:v1-missing-lineage';
  const v1Race2Id = 'gov:researcher:r28-synth:v1-race2';

  const v0PolicyJson = canonicalJsonBoundary(SYNTH_POLICIES.v0);
  const v1BadPolicyJson = canonicalJsonBoundary(SYNTH_POLICIES.v1Bad);
  const v1GoodPolicyJson = canonicalJsonBoundary(SYNTH_POLICIES.v1Good);

  // Register v0 (active bootstrap)
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v0Id,
    title: 'Synthetic Researcher v0 Baseline',
    family: mainFamily,
    status: 'active',
    policySpecJson: v0PolicyJson,
    configDigest: computeResearcherConfigDigest(v0PolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: zeroPriorLineage,
    createdAt: '2026-06-21T00:00:00.000Z',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
    updatedAt: '2026-06-21T00:00:00.000Z',
  });

  // P0-1 Live Docker ATTACK_1A: Silent active policy mutation via RegisterResearcherVersion -> HTTP 409!
  const maliciousPolJson = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: 'UNVETTED_MALICIOUS_POLICY' });
  await assert.rejects(
    evaluator.apply('RegisterResearcherVersion', {
      versionId: v0Id,
      title: 'Synthetic Researcher v0 Baseline',
      family: mainFamily,
      status: 'active',
      policySpecJson: maliciousPolJson,
      configDigest: computeResearcherConfigDigest(maliciousPolJson),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: zeroPriorLineage,
      createdAt: '2026-06-21T00:00:00.000Z',
      knownAt: '2026-06-21T00:00:00.000Z',
      effectiveAt: '2026-06-21T01:00:00.000Z',
      updatedAt: '2026-06-21T01:00:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-1 Live Docker ATTACK_1A: Silent active policy mutation via RegisterResearcherVersion must fail closed 409',
  );

  // P0-1 Live Docker ATTACK_1B: 2-step retire-then-activate swap via RegisterResearcherVersion -> HTTP 409!
  await assert.rejects(
    evaluator.apply('RegisterResearcherVersion', {
      versionId: v0Id,
      title: 'Synthetic Researcher v0 Baseline',
      family: mainFamily,
      status: 'retired',
      policySpecJson: v0PolicyJson,
      configDigest: computeResearcherConfigDigest(v0PolicyJson),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: zeroPriorLineage,
      createdAt: '2026-06-21T00:00:00.000Z',
      knownAt: '2026-06-21T00:00:00.000Z',
      effectiveAt: '2026-06-21T02:00:00.000Z',
      updatedAt: '2026-06-21T02:00:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-1 Live Docker ATTACK_1B: Retiring active version via RegisterResearcherVersion must fail closed 409',
  );

  // P0-2 Live Docker ATTACK_2: Non-baseline candidate spoofing isBaselineZeroPriorFeedback=true -> HTTP 409!
  await assert.rejects(
    evaluator.apply('RegisterResearcherVersion', {
      versionId: 'gov:researcher:r28-synth:v1-attack2-spoof',
      title: 'ATTACK_2 Spoofed Zero-Prior Candidate',
      family: mainFamily,
      parentVersionRef: v0Id,
      status: 'candidate',
      policySpecJson: v1GoodPolicyJson,
      configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: '[]',
      feedbackLineageJson: zeroPriorLineage,
      createdAt: '2026-06-22T00:00:00.000Z',
      knownAt: '2026-06-22T00:00:00.000Z',
      effectiveAt: '2026-06-22T00:00:00.000Z',
      updatedAt: '2026-06-22T00:00:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-2 Live Docker ATTACK_2: Spoofing isBaselineZeroPriorFeedback=true on non-baseline candidate must fail closed 409',
  );

  // P0-5 Live Docker ATTACK_5: Candidate with future knownAt > effectiveAt -> HTTP 409!
  await assert.rejects(
    evaluator.apply('RegisterResearcherVersion', {
      versionId: 'gov:researcher:r28-synth:v1-attack5-future-knownat',
      title: 'ATTACK_5 Future knownAt Candidate',
      family: mainFamily,
      parentVersionRef: v0Id,
      status: 'candidate',
      policySpecJson: v1GoodPolicyJson,
      configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: cleanPriorLineage,
      createdAt: '2026-06-22T00:00:00.000Z',
      knownAt: '2026-08-20T00:00:00.000Z',
      effectiveAt: '2026-06-22T00:00:00.000Z',
      updatedAt: '2026-06-22T00:00:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-5 Live Docker ATTACK_5: Candidate with knownAt > effectiveAt must fail closed 409',
  );

  // Register candidates v1_bad, v1_good, v1_overlap, v1_future, v1_retroactive, v1_missing, v1_race2
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1BadId,
    title: 'Synthetic Researcher v1 Bad Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1BadPolicyJson,
    configDigest: computeResearcherConfigDigest(v1BadPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: cleanPriorLineage,
    createdAt: '2026-06-22T00:00:00.000Z',
    knownAt: '2026-06-22T00:00:00.000Z',
    effectiveAt: '2026-06-22T00:00:00.000Z',
    updatedAt: '2026-06-22T00:00:00.000Z',
  });

  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1GoodId,
    title: 'Synthetic Researcher v1 Good Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: cleanPriorLineage,
    createdAt: '2026-06-22T01:00:00.000Z',
    knownAt: '2026-06-22T01:00:00.000Z',
    effectiveAt: '2026-06-22T01:00:00.000Z',
    updatedAt: '2026-06-22T01:00:00.000Z',
  });

  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1Race2Id,
    title: 'Synthetic Researcher v1 Race Candidate 2',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: cleanPriorLineage,
    createdAt: '2026-06-22T01:05:00.000Z',
    knownAt: '2026-06-22T01:05:00.000Z',
    effectiveAt: '2026-06-22T01:05:00.000Z',
    updatedAt: '2026-06-22T01:05:00.000Z',
  });

  // Candidate whose feedback lineage consumed 1464..2159-style window overlapping evalCoverage!
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1OverlapId,
    title: 'Synthetic Researcher v1 Overlapping Lineage Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: JSON.stringify({
      datasetFamily,
      isBaselineZeroPriorFeedback: false,
      studyRefs: [studyId],
      factoryRunRefs: [],
      evaluationReportRefs: [],
      directiveRefs: [priorDirId],
      consumedIntervals: [{
        datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
        datasetSourceUri: 'artifact://synthetic/p4-unseen-july.parquet',
        marketScope: 'synthetic-perp-1h',
        rangeFrom: '2026-06-25T00:00:00.000Z',
        rangeTo: '2026-07-15T00:00:00.000Z',
        labelHorizonHours: 24,
        purgeHours: 24,
        knownAt: '2026-06-30T00:00:00.000Z',
      }],
      latestFeedbackKnownAt: '2026-06-30T00:00:00.000Z',
    }),
    createdAt: '2026-06-30T01:00:00.000Z',
    knownAt: '2026-06-30T01:00:00.000Z',
    effectiveAt: '2026-06-30T01:00:00.000Z',
    updatedAt: '2026-06-30T01:00:00.000Z',
  });

  // Candidate referencing a directive known AFTER evalCoverageFrom (future knowledge leak!)
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1FutureId,
    title: 'Synthetic Researcher v1 Future Knowledge Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId, futureDirId]),
    feedbackLineageJson: JSON.stringify({
      datasetFamily,
      isBaselineZeroPriorFeedback: false,
      studyRefs: [studyId],
      factoryRunRefs: [],
      evaluationReportRefs: [],
      directiveRefs: [priorDirId, futureDirId],
      consumedIntervals: [{
        datasetSourceDigest: PRIOR_SOURCE_DIGEST,
        rangeFrom: '2026-06-01T00:00:00.000Z',
        rangeTo: '2026-06-15T00:00:00.000Z',
        labelHorizonHours: 24,
        purgeHours: 24,
        knownAt: '2026-06-20T00:00:00.000Z',
      }],
      latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
    }),
    createdAt: '2026-06-22T01:30:00.000Z',
    knownAt: '2026-06-22T01:30:00.000Z',
    effectiveAt: '2026-06-22T01:30:00.000Z',
    updatedAt: '2026-06-22T01:30:00.000Z',
  });

  // P0-3 ATTACK_3C: Retroactive candidate created AFTER eval window closed (2026-08-15)
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1RetroId,
    title: 'ATTACK_3C Post-Eval Created Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: cleanPriorLineage,
    createdAt: '2026-08-15T00:00:00.000Z',
    knownAt: '2026-08-15T00:00:00.000Z',
    effectiveAt: '2026-08-15T00:00:00.000Z',
    updatedAt: '2026-08-15T00:00:00.000Z',
  });

  // Candidate with empty/missing provenance lineage evidence (not baseline zero-prior!)
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1MissingId,
    title: 'Synthetic Researcher v1 Missing Lineage Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([]),
    feedbackLineageJson: JSON.stringify({
      datasetFamily,
      isBaselineZeroPriorFeedback: false,
      studyRefs: [],
      factoryRunRefs: [],
      evaluationReportRefs: [],
      directiveRefs: [],
      consumedIntervals: [],
    }),
    createdAt: '2026-06-22T02:00:00.000Z',
    knownAt: '2026-06-22T02:00:00.000Z',
    effectiveAt: '2026-06-22T02:00:00.000Z',
    updatedAt: '2026-06-22T02:00:00.000Z',
  });

  // 4A. LIVE NEXT-ROUND QUERY-DRIVEN RUN #1 (v0 active, NO version flag!)
  const liveRun1 = executeNextRoundFromLiveOntology({
    foundryUrl,
    token: researchToken,
    organization,
    ontology,
    family: mainFamily,
    asOf: '2026-07-16T00:00:00.000Z',
    studyRef: studyId,
    datasetFamily,
    benchmarkId,
    datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
    datasetSourceUri: 'artifact://synthetic/p4-unseen-july.parquet',
    evalSplitRef: unseenJulySplitId,
    evalLabelRangeFrom: '2026-07-01T00:00:00.000Z',
    evalLabelRangeTo: '2026-07-15T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    seed: seeds[0],
    priorCumulativeTrials: 0,
    trajectoryId: 'gov:traj:p4-live-round-1',
    startedAt: '2026-07-16T01:00:00.000Z',
    completedAt: '2026-07-16T01:05:00.000Z',
    knownAt: '2026-07-16T01:06:00.000Z',
  });
  assert.equal(liveRun1.resolvedVersionId, v0Id, 'Live Round 1 must resolve v0 with zero hardcoded version flag');
  assert.equal(liveRun1.policyStrategyMode, 'v0_naive_baseline');

  // P0-4 Live Docker ATTACK_4: Zero-trial trajectory with fabricated +999 bps net return -> HTTP 409!
  await assert.rejects(
    research.apply('RecordResearchTrajectory', {
      ...liveRun1.trajectory,
      trajectoryId: 'gov:traj:p4-attack4-zero-trials',
      trialsExecuted: 0,
      validCount: 0,
      falsifiedCount: 0,
      preEvalEliminatedCount: 0,
      repeatedFailureCount: 0,
      cpuSecondsUsed: 0,
      wallClockSecondsUsed: 0,
      costAccountingJson: JSON.stringify({
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: 999,
        feeBps: 0,
        slippageBps: 0,
        totalCostBps: 0,
        netReturnBps: 999,
        residualBps: 0,
      }),
      netReturnBps: 999,
      orthogonalizedIncrementalNetBps: 999,
      cumulativeTrialsDenominator: 0,
    }),
    (err) => err.status === 409,
    'P0-4 Live Docker ATTACK_4: Zero-trial fabricated +999 bps trajectory must fail closed 409',
  );

  // P1-3 Live Docker: Missing, marked SEALED_HOLDOUT, and window-mismatched evalSplitRef -> ALL HTTP 409!
  await assert.rejects(
    research.apply('RecordResearchTrajectory', {
      ...liveRun1.trajectory,
      trajectoryId: 'gov:traj:p4-p13-missing-split',
      evalSplitRef: 'gov:split:does-not-exist',
    }),
    (err) => err.status === 409,
    'P1-3 Live Docker: Missing evalSplitRef must fail closed 409',
  );
  await assert.rejects(
    research.apply('RecordResearchTrajectory', {
      ...liveRun1.trajectory,
      trajectoryId: 'gov:traj:p4-p13-sealed-split',
      evalSplitRef: sealedSplitId,
    }),
    (err) => err.status === 409,
    'P1-3 Live Docker: Marked SEALED_HOLDOUT evalSplitRef must fail closed 409',
  );
  await assert.rejects(
    research.apply('RecordResearchTrajectory', {
      ...liveRun1.trajectory,
      trajectoryId: 'gov:traj:p4-p13-mismatch-window',
      evalLabelRangeFrom: '2026-07-02T00:00:00.000Z',
    }),
    (err) => err.status === 409,
    'P1-3 Live Docker: Window-mismatched evalSplitRef must fail closed 409',
  );
  // P2-R2-1 Live Docker: Unfrozen ValidationSplit (frozen: false) -> HTTP 409!
  await assert.rejects(
    research.apply('RecordResearchTrajectory', {
      ...liveRun1.trajectory,
      trajectoryId: 'gov:traj:p4-p2-r2-1-unfrozen-split',
      evalSplitRef: unfrozenSplitId,
    }),
    (err) => err.status === 409,
    'P2-R2-1 Live Docker: Unfrozen evalSplitRef (frozen: false) must fail closed 409',
  );

  // Helper to record synthetic trajectories & efficiency for a candidate across all 3 equal-budget seeds
  const recordSeedSuite = async ({ versionRef, policySpec, prefix, baseTrials = 0, overrideTrialsPlanned = null }) => {
    const trajs = [];
    let cum = baseTrials;
    for (let i = 0; i < seeds.length; i += 1) {
      const res = runPythonSyntheticSeed({
        policySpec,
        benchmarkId,
        seed: seeds[i],
        priorCumulativeTrials: cum,
        researcherVersionRef: versionRef,
        studyRef: studyId,
        datasetFamily,
        datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
        datasetSourceUri: 'artifact://synthetic/p4-unseen-july.parquet',
        evalSplitRef: unseenJulySplitId,
        evalLabelRangeFrom: '2026-07-01T00:00:00.000Z',
        evalLabelRangeTo: '2026-07-15T00:00:00.000Z',
        evalLabelHorizonHours: 24,
        evalPurgeHours: 24,
        trajectoryId: `gov:traj:${prefix}-${i + 1}`,
        startedAt: '2026-07-16T01:00:00.000Z',
        completedAt: '2026-07-16T01:05:00.000Z',
        knownAt: '2026-07-16T01:06:00.000Z',
      });
      const traj = res.trajectory;
      if (overrideTrialsPlanned !== null) {
        traj.trialsPlanned = overrideTrialsPlanned;
      }
      cum = traj.cumulativeTrialsDenominator;
      await research.apply('RecordResearchTrajectory', traj);
      trajs.push(traj);
    }
    const effId = `gov:eff:${prefix}`;
    const effInput = buildEfficiencyInput({
      efficiencyId: effId,
      title: `P4 Efficiency ${prefix}`,
      studyRef: studyId,
      researcherVersionRef: versionRef,
      baselineVersionRef: versionRef === v0Id ? undefined : v0Id,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      trajectories: trajs,
      datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
      evalLabelHorizonHours: 24,
      evalPurgeHours: 24,
      evaluatedAt: '2026-07-16T02:00:00.000Z',
      knownAt: '2026-07-16T02:01:00.000Z',
    });
    await evaluator.apply('RecordResearchEfficiency', effInput);
    return { effId, effInput, trajs };
  };

  const baseSuite = await recordSeedSuite({ versionRef: v0Id, policySpec: SYNTH_POLICIES.v0, prefix: 'v0-base' });
  const badSuite = await recordSeedSuite({ versionRef: v1BadId, policySpec: SYNTH_POLICIES.v1Bad, prefix: 'v1-bad' });
  const goodSuite = await recordSeedSuite({ versionRef: v1GoodId, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-good' });
  const race2Suite = await recordSeedSuite({ versionRef: v1Race2Id, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-race2' });
  const overlapSuite = await recordSeedSuite({ versionRef: v1OverlapId, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-overlap' });
  const futureSuite = await recordSeedSuite({ versionRef: v1FutureId, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-future' });
  const retroSuite = await recordSeedSuite({ versionRef: v1RetroId, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-retro' });
  const missingSuite = await recordSeedSuite({ versionRef: v1MissingId, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-missing' });

  // Neg 4 (Coordinator Review Blocker Fix): Pre-registered protocol binding, complete 3-seed, budget caps & stopReason completeness -> ALL HTTP 409!
  const FORGED_PROTO_E2E = 'f'.repeat(64);
  // 4a. Forged frozenProtocolDigest rejected at RecordResearchTrajectory & RecordResearchEfficiency & RecordImprovementDecision (even when both arms pass SAME forged digest!)
  await assert.rejects(
    research.apply('RecordResearchTrajectory', {
      ...goodSuite.trajs[0],
      trajectoryId: 'gov:traj:p4-neg-forged-proto',
      frozenProtocolDigest: FORGED_PROTO_E2E,
    }),
    (err) => err.status === 409,
    'Forged frozenProtocolDigest must fail closed 409 on RecordResearchTrajectory',
  );
  await assert.rejects(
    evaluator.apply('RecordResearchEfficiency', {
      ...goodSuite.effInput,
      efficiencyId: 'gov:eff:p4-neg-forged-proto',
      frozenProtocolDigest: FORGED_PROTO_E2E,
    }),
    (err) => err.status === 409,
    'Forged frozenProtocolDigest must fail closed 409 on RecordResearchEfficiency',
  );
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-forged-proto',
      title: 'Neg Forged Protocol Digest Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest: FORGED_PROTO_E2E,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1GoodId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: goodSuite.effId },
      verdict: 'adopt',
      rationale: 'Must reject forged frozenProtocolDigest',
      overlapAuditJson: makeValidOverlapAudit(UNSEEN_SOURCE_DIGEST),
      decidedAt: '2026-07-16T03:00:00.000Z',
      knownAt: '2026-07-16T03:01:00.000Z',
    }),
    (err) => err.status === 409,
    'Forged frozenProtocolDigest must fail closed 409 on RecordImprovementDecision',
  );

  // 4b. Altered budget caps (maxCandidates != 12, trialsPlanned != 8, cpuSecondsCap != 30, wallClockSecondsCap != 45) -> ALL HTTP 409!
  for (const [capLabel, capOverride] of [
    ['maxCandidates=10', { maxCandidates: 10, candidatesEvaluated: 10, preEvalEliminatedCount: 4 }],
    ['trialsPlanned=12', { trialsPlanned: 12 }],
    ['cpuSecondsCap=20', { cpuSecondsCap: 20 }],
    ['wallClockSecondsCap=40', { wallClockSecondsCap: 40 }],
  ]) {
    await assert.rejects(
      research.apply('RecordResearchTrajectory', {
        ...goodSuite.trajs[0],
        trajectoryId: `gov:traj:p4-neg-cap-${capLabel.replace(/[^a-z0-9]/gi, '-')}`,
        ...capOverride,
      }),
      (err) => err.status === 409,
      `Altered budget cap (${capLabel}) must fail closed 409 on RecordResearchTrajectory`,
    );
  }

  // 4c. Missing seeds (1/3 seeds, 2/3 seeds, duplicate seed) -> ALL HTTP 409 on RecordResearchEfficiency!
  const oneSeedRecomp = recomputeResearchEfficiencyFromTrajectories([goodSuite.trajs[0]], CANONICAL_P4_PROTOCOL_SPEC).metrics;
  await assert.rejects(
    evaluator.apply('RecordResearchEfficiency', {
      ...goodSuite.effInput,
      efficiencyId: 'gov:eff:p4-neg-1seed',
      trajectoryRefsJson: JSON.stringify([goodSuite.trajs[0].trajectoryId]),
      seedCount: 1,
      totalTrialsExecuted: oneSeedRecomp.totalTrialsExecuted,
      validYieldPerTrial: oneSeedRecomp.validYieldPerTrial,
      validYieldPerCpuSec: oneSeedRecomp.validYieldPerCpuSec,
      repeatedFailureRate: oneSeedRecomp.repeatedFailureRate,
      preEvalWasteRate: oneSeedRecomp.preEvalWasteRate,
      meanNetReturnBps: oneSeedRecomp.meanNetReturnBps,
      meanOrthogonalizedIncrementalNetBps: oneSeedRecomp.meanOrthogonalizedIncrementalNetBps,
      totalCpuSeconds: oneSeedRecomp.totalCpuSeconds,
      totalWallClockSeconds: oneSeedRecomp.totalWallClockSeconds,
      cumulativeTrialsDenominator: oneSeedRecomp.cumulativeTrialsDenominator,
    }),
    (err) => err.status === 409,
    '1/3 seeds must fail closed 409 on RecordResearchEfficiency',
  );
  const twoSeedRecomp = recomputeResearchEfficiencyFromTrajectories(goodSuite.trajs.slice(0, 2), CANONICAL_P4_PROTOCOL_SPEC).metrics;
  await assert.rejects(
    evaluator.apply('RecordResearchEfficiency', {
      ...goodSuite.effInput,
      efficiencyId: 'gov:eff:p4-neg-2seeds',
      trajectoryRefsJson: JSON.stringify(goodSuite.trajs.slice(0, 2).map((t) => t.trajectoryId).sort()),
      seedCount: 2,
      totalTrialsExecuted: twoSeedRecomp.totalTrialsExecuted,
      validYieldPerTrial: twoSeedRecomp.validYieldPerTrial,
      validYieldPerCpuSec: twoSeedRecomp.validYieldPerCpuSec,
      repeatedFailureRate: twoSeedRecomp.repeatedFailureRate,
      preEvalWasteRate: twoSeedRecomp.preEvalWasteRate,
      meanNetReturnBps: twoSeedRecomp.meanNetReturnBps,
      meanOrthogonalizedIncrementalNetBps: twoSeedRecomp.meanOrthogonalizedIncrementalNetBps,
      totalCpuSeconds: twoSeedRecomp.totalCpuSeconds,
      totalWallClockSeconds: twoSeedRecomp.totalWallClockSeconds,
      cumulativeTrialsDenominator: twoSeedRecomp.cumulativeTrialsDenominator,
    }),
    (err) => err.status === 409,
    '2/3 seeds must fail closed 409 on RecordResearchEfficiency',
  );
  await assert.rejects(
    evaluator.apply('RecordResearchEfficiency', {
      ...goodSuite.effInput,
      efficiencyId: 'gov:eff:p4-neg-dupseed',
      trajectoryRefsJson: JSON.stringify([goodSuite.trajs[0].trajectoryId, goodSuite.trajs[0].trajectoryId, goodSuite.trajs[1].trajectoryId]),
      seedCount: 3,
    }),
    (err) => err.status === 409,
    'Duplicate seed must fail closed 409 on RecordResearchEfficiency',
  );

  // 4d. Partial completion falsely reporting stopReason='completed_queue' -> HTTP 409!
  await assert.rejects(
    research.apply('RecordResearchTrajectory', {
      ...goodSuite.trajs[0],
      trajectoryId: 'gov:traj:p4-neg-partial-completed-queue',
      trialsExecuted: 3,
      validCount: 2,
      falsifiedCount: 1,
      preEvalEliminatedCount: 2,
      candidatesEvaluated: 5,
      repeatedFailureCount: 0,
      stopReason: 'completed_queue',
    }),
    (err) => err.status === 409,
    'Partial completion falsely claiming stopReason=completed_queue must fail closed 409',
  );

  // 4e. Failed sample (stopReason='fail_closed_gate_error') included in candidate 3-seed efficiency -> HTTP 409 on adopt!
  const failSampleTrajs = [
    { ...goodSuite.trajs[0], trajectoryId: 'gov:traj:p4-failsamp-s1' },
    { ...goodSuite.trajs[1], trajectoryId: 'gov:traj:p4-failsamp-s2' },
    {
      ...goodSuite.trajs[2],
      trajectoryId: 'gov:traj:p4-failsamp-s3',
      trialsExecuted: 0,
      validCount: 0,
      falsifiedCount: 0,
      preEvalEliminatedCount: 0,
      candidatesEvaluated: 0,
      repeatedFailureCount: 0,
      cpuSecondsUsed: 0,
      wallClockSecondsUsed: 0,
      stopReason: 'fail_closed_gate_error',
      costAccountingJson: JSON.stringify({
        grossAccountingBasis: 'pre_all_costs',
        grossReturnBps: 0,
        feeBps: 0,
        slippageBps: 0,
        totalCostBps: 0,
        netReturnBps: 0,
        residualBps: 0,
      }),
      netReturnBps: 0,
      orthogonalizedIncrementalNetBps: 0,
      cumulativeTrialsDenominator: goodSuite.trajs[1].cumulativeTrialsDenominator,
    },
  ];
  for (const ft of failSampleTrajs) {
    await research.apply('RecordResearchTrajectory', ft);
  }
  const failSampleEffInput = buildEfficiencyInput({
    efficiencyId: 'gov:eff:p4-failsamp-cand',
    title: 'P4 Efficiency Candidate With Failed Seed Sample',
    studyRef: studyId,
    researcherVersionRef: v1GoodId,
    baselineVersionRef: v0Id,
    datasetFamily,
    benchmarkId,
    frozenProtocolDigest,
    trajectories: failSampleTrajs,
    datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    evaluatedAt: '2026-07-16T02:00:00.000Z',
    knownAt: '2026-07-16T02:01:00.000Z',
  });
  assert.equal(failSampleEffInput.incompleteOrFailedSeedCount, 1);
  await evaluator.apply('RecordResearchEfficiency', failSampleEffInput);
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-adopt-failsamp',
      title: 'Neg Adopt Candidate Containing Failed Seed Sample',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1GoodId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: failSampleEffInput.efficiencyId },
      verdict: 'adopt',
      rationale: 'Must reject adopt containing a fail_closed_gate_error seed',
      overlapAuditJson: makeValidOverlapAudit(UNSEEN_SOURCE_DIGEST),
      decidedAt: '2026-07-16T03:00:00.000Z',
      knownAt: '2026-07-16T03:01:00.000Z',
    }),
    (err) => err.status === 409,
    'Candidate efficiency containing fail_closed_gate_error seed must fail closed 409 on adopt',
  );

  // Verify ALL negative adoption rejections (HTTP 409):
  const overlapAuditOkJson = makeValidOverlapAudit(UNSEEN_SOURCE_DIGEST);

  // Neg 1: Overlapping evalCoverage / feedback lineage -> adopt rejected 409
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-overlap',
      title: 'Neg Overlap Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1OverlapId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: overlapSuite.effId },
      verdict: 'adopt',
      rationale: 'Must be rejected for overlapping consumed interval',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T03:00:00.000Z',
      knownAt: '2026-07-16T03:01:00.000Z',
    }),
    (err) => err.status === 409,
    'Overlapping feedback/eval window adopt must fail closed 409',
  );

  // Neg 2: Future knowledge (`directive.knownAt > evalCoverageFrom`) -> adopt rejected 409
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-future',
      title: 'Neg Future Knowledge Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1FutureId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: futureSuite.effId },
      verdict: 'adopt',
      rationale: 'Must be rejected for future directive knownAt > evalCoverageFrom',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T03:00:00.000Z',
      knownAt: '2026-07-16T03:01:00.000Z',
    }),
    (err) => err.status === 409,
    'Future knowledge adopt must fail closed 409',
  );

  // Neg 2b (P0-3 Live Docker ATTACK_3C): Post-eval-created candidate (createdAt=Aug 15) adopted on past July window -> HTTP 409!
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-attack3c',
      title: 'Neg ATTACK_3C Retroactive Candidate Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1RetroId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: retroSuite.effId },
      verdict: 'adopt',
      rationale: 'Must be rejected because candidate created after eval window opened',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-08-20T00:00:00.000Z',
      knownAt: '2026-08-20T00:01:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-3 Live Docker ATTACK_3C: Post-eval-created candidate adopt must fail closed 409',
  );

  // Neg 3: Missing independence/lineage evidence -> adopt rejected 409
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-missing',
      title: 'Neg Missing Lineage Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1MissingId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: missingSuite.effId },
      verdict: 'adopt',
      rationale: 'Must be rejected for missing provenance/lineage evidence',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T03:00:00.000Z',
      knownAt: '2026-07-16T03:01:00.000Z',
    }),
    (err) => err.status === 409,
    'Missing lineage evidence adopt must fail closed 409',
  );

  // (Neg 4 unequal/altered budget, forged protocol, missing seeds, partial completed_queue & failed sample checks verified above!)

  // Neg 5: Sub-threshold / non-positive net return (v1_bad) -> adopt rejected 409
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-subthreshold',
      title: 'Neg Sub-Threshold Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1BadId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: badSuite.effId },
      verdict: 'adopt',
      rationale: 'Must be rejected because net return <= 0 bps',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T03:00:00.000Z',
      knownAt: '2026-07-16T03:01:00.000Z',
    }),
    (err) => err.status === 409,
    'Sub-threshold/non-positive candidate adopt must fail closed 409',
  );

  // Neg 6 (P1-2 Live Docker ATTACK_6): Empty {} or contradictory overlapAuditJson on adopt -> HTTP 409!
  for (const badAudit of [
    '{}',
    JSON.stringify({ nonOverlapping: false, causalityVerified: true, purgeHoursVerified: 24, overlaps: ['contradictory'], futureKnowledgeLeaks: [], datasetSourceDigest: UNSEEN_SOURCE_DIGEST }),
  ]) {
    await assert.rejects(
      evaluator.apply('RecordImprovementDecision', {
        decisionId: 'gov:dec:p4-neg-attack6',
        title: 'Neg ATTACK_6 Contradictory overlapAuditJson',
        studyRef: studyId,
        family: mainFamily,
        datasetFamily,
        benchmarkId,
        frozenProtocolDigest,
        baselineVersionRef: v0Id,
        candidateVersionRef: v1GoodId,
        baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
        candidateEfficiency: { type: 'ResearchEfficiency', id: goodSuite.effId },
        verdict: 'adopt',
        rationale: 'Must be rejected for contradictory overlapAuditJson',
        overlapAuditJson: badAudit,
        decidedAt: '2026-07-16T03:00:00.000Z',
        knownAt: '2026-07-16T03:01:00.000Z',
      }),
      (err) => err.status === 409,
      'P1-2 Live Docker ATTACK_6: Contradictory or empty overlapAuditJson adopt must fail closed 409',
    );
  }

  // 4B. UNFORCED REJECT of v1_bad -> ATTACK_R2_1 rejected 409 -> next-round live runner STILL resolves & runs v0!
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-reject-v1-bad',
    title: 'Reject Regressed Candidate v1_bad',
    studyRef: studyId,
    family: mainFamily,
    datasetFamily,
    benchmarkId,
    frozenProtocolDigest,
    baselineVersionRef: v0Id,
    candidateVersionRef: v1BadId,
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: badSuite.effId },
    verdict: 'reject',
    rationale: 'Unforced rejection: v1_bad produced non-positive net return and higher repeated failure rate',
    overlapAuditJson: overlapAuditOkJson,
    decidedAt: '2026-07-16T03:10:00.000Z',
    knownAt: '2026-07-16T03:11:00.000Z',
  });

  // P0-R2-1 Live Docker ATTACK_R2_1: 2-step reject(v0, v1_bad) -> rollback(baseline=v1_bad, candidate=v0) promotion hijack -> HTTP 409!
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-attack-r2-1-reject-rollback',
      title: 'ATTACK_R2_1 Reject-Then-Rollback Promotion Hijack',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v1BadId,
      candidateVersionRef: v0Id,
      baselineEfficiency: { type: 'ResearchEfficiency', id: badSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      verdict: 'rollback',
      rationale: 'Attempt to hijack active status for rejected v1_bad by rolling back bootstrap v0',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T03:20:00.000Z',
      knownAt: '2026-07-16T03:21:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-R2-1 Live Docker ATTACK_R2_1: reject -> rollback promotion hijack must fail closed 409',
  );
  const resolvedAfterAttackR21 = await research.call('ResolveActiveResearcherVersion', {
    family: mainFamily,
    asOf: '2026-07-16T03:25:00.000Z',
    datasetFamily,
  });
  assert.equal(resolvedAfterAttackR21.versionId, v0Id, 'After blocked ATTACK_R2_1, active version MUST remain v0');

  const liveRunAfterReject = executeNextRoundFromLiveOntology({
    foundryUrl,
    token: researchToken,
    organization,
    ontology,
    family: mainFamily,
    asOf: '2026-07-16T03:30:00.000Z',
    studyRef: studyId,
    datasetFamily,
    benchmarkId,
    datasetSourceDigest: SECOND_UNSEEN_SOURCE_DIGEST,
    datasetSourceUri: 'artifact://synthetic/p4-unseen-next-round.parquet',
    evalSplitRef: nextRoundSplitId,
    evalLabelRangeFrom: '2026-07-20T00:00:00.000Z',
    evalLabelRangeTo: '2026-08-05T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    seed: seeds[1],
    priorCumulativeTrials: 8,
    trajectoryId: 'gov:traj:p4-live-round-2-after-reject',
    startedAt: '2026-08-06T03:35:00.000Z',
    completedAt: '2026-08-06T03:40:00.000Z',
    knownAt: '2026-08-06T03:41:00.000Z',
  });
  assert.equal(liveRunAfterReject.resolvedVersionId, v0Id, 'After reject of v1_bad, live next-round runner MUST still execute v0');

  // 4C. CONCURRENT ADOPT RACE (v1_good vs v1_race2 against same active v0 -> strictly 1 succeeds, 1 gets 409!)
  const adoptTs = '2026-07-16T04:00:00.000Z';
  const adoptRace = await Promise.allSettled([
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-adopt-v1-good',
      title: 'Adopt v1_good on Unseen Synthetic Benchmark',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1GoodId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: goodSuite.effId },
      verdict: 'adopt',
      rationale: 'v1_good passed equal-budget unseen synthetic thresholds with zero overlap and forward causality',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: adoptTs,
      knownAt: '2026-07-16T04:01:00.000Z',
    }),
    operator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-adopt-v1-race2',
      title: 'Concurrent Adopt v1_race2',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1Race2Id,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: race2Suite.effId },
      verdict: 'adopt',
      rationale: 'Concurrent adopt race must respect single-active invariant',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: adoptTs,
      knownAt: '2026-07-16T04:01:00.000Z',
    }),
  ]);
  const adoptFulfilled = adoptRace.filter((r) => r.status === 'fulfilled');
  const adoptRejected = adoptRace.filter((r) => r.status === 'rejected');
  assert.equal(adoptFulfilled.length, 1, 'Exactly 1 concurrent adopt must succeed');
  assert.equal(adoptRejected.length, 1, 'Second concurrent adopt must fail closed');
  assert.equal(adoptRejected[0].reason?.status, 409, 'Concurrent adopt conflict must return HTTP 409');

  const adoptedWinnerId = adoptRace[0].status === 'fulfilled' ? v1GoodId : v1Race2Id;
  const adoptedWinnerEffId = adoptRace[0].status === 'fulfilled' ? goodSuite.effId : race2Suite.effId;

  // P0-R2-1 Live Docker ATTACK_R2_2: Rollback targeting rejected v1_bad after valid adopt(v0 -> adoptedWinner) -> HTTP 409!
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-attack-r2-2-rollback-to-rejected',
      title: 'ATTACK_R2_2 Rollback Targeting Rejected Candidate After Valid Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v1BadId,
      candidateVersionRef: adoptedWinnerId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: badSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: adoptedWinnerEffId },
      verdict: 'rollback',
      rationale: 'Attempt to activate never-active rejected v1_bad via rollback after adopt',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T04:15:00.000Z',
      knownAt: '2026-07-16T04:16:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-R2-1 Live Docker ATTACK_R2_2: rollback targeting rejected v1_bad after valid adopt must fail closed 409',
  );
  const resolvedAfterAttackR22 = await research.call('ResolveActiveResearcherVersion', {
    family: mainFamily,
    asOf: '2026-07-16T04:20:00.000Z',
    datasetFamily,
  });
  assert.equal(resolvedAfterAttackR22.versionId, adoptedWinnerId, 'After blocked ATTACK_R2_2, active version MUST remain adoptedWinnerId');

  // LIVE NEXT-ROUND RUN #3 (after adopt): zero hardcoded version flag -> deterministically switches to adopted v1!
  const liveRunAfterAdopt = executeNextRoundFromLiveOntology({
    foundryUrl,
    token: researchToken,
    organization,
    ontology,
    family: mainFamily,
    asOf: '2026-07-16T04:30:00.000Z',
    studyRef: studyId,
    datasetFamily,
    benchmarkId,
    datasetSourceDigest: SECOND_UNSEEN_SOURCE_DIGEST,
    datasetSourceUri: 'artifact://synthetic/p4-unseen-next-round.parquet',
    evalSplitRef: nextRoundSplitId,
    evalLabelRangeFrom: '2026-07-20T00:00:00.000Z',
    evalLabelRangeTo: '2026-08-05T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    seed: seeds[1],
    priorCumulativeTrials: 16,
    trajectoryId: 'gov:traj:p4-live-round-3-after-adopt',
    startedAt: '2026-08-06T04:35:00.000Z',
    completedAt: '2026-08-06T04:40:00.000Z',
    knownAt: '2026-08-06T04:41:00.000Z',
  });
  assert.equal(liveRunAfterAdopt.resolvedVersionId, adoptedWinnerId, 'After adopt, live next-round runner MUST switch to adopted v1');
  assert.equal(liveRunAfterAdopt.policyStrategyMode, 'v1_ontology_guided');
  assert.ok(
    liveRunAfterAdopt.trajectory.netReturnBps > liveRunAfterReject.trajectory.netReturnBps,
    'Adopted v1 ontology-guided policy must deterministically outperform v0 on the same synthetic seed',
  );

  // 4D. ROLLBACK -> live next-round runner deterministically reverts to v0!
  const rollbackTs = '2026-07-16T05:00:00.000Z';
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-rollback-to-v0',
    title: 'Rollback Adopted Candidate Back to v0',
    studyRef: studyId,
    family: mainFamily,
    datasetFamily,
    benchmarkId,
    frozenProtocolDigest,
    baselineVersionRef: v0Id,
    candidateVersionRef: adoptedWinnerId,
    baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
    candidateEfficiency: { type: 'ResearchEfficiency', id: adoptedWinnerEffId },
    verdict: 'rollback',
    rationale: 'Contract proof of atomic bi-temporal rollback from adopted v1 back to v0',
    overlapAuditJson: overlapAuditOkJson,
    decidedAt: rollbackTs,
    knownAt: '2026-07-16T05:01:00.000Z',
  });

  const liveRunAfterRollback = executeNextRoundFromLiveOntology({
    foundryUrl,
    token: researchToken,
    organization,
    ontology,
    family: mainFamily,
    asOf: '2026-07-16T05:30:00.000Z',
    studyRef: studyId,
    datasetFamily,
    benchmarkId,
    datasetSourceDigest: SECOND_UNSEEN_SOURCE_DIGEST,
    datasetSourceUri: 'artifact://synthetic/p4-unseen-next-round.parquet',
    evalSplitRef: nextRoundSplitId,
    evalLabelRangeFrom: '2026-07-20T00:00:00.000Z',
    evalLabelRangeTo: '2026-08-05T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    seed: seeds[2],
    priorCumulativeTrials: 24,
    trajectoryId: 'gov:traj:p4-live-round-4-after-rollback',
    startedAt: '2026-08-06T05:35:00.000Z',
    completedAt: '2026-08-06T05:40:00.000Z',
    knownAt: '2026-08-06T05:41:00.000Z',
  });
  assert.equal(liveRunAfterRollback.resolvedVersionId, v0Id, 'After rollback, live next-round runner MUST revert to v0');
  assert.equal(liveRunAfterRollback.policyStrategyMode, 'v0_naive_baseline');

  // Verify PIT bi-temporal reconstruction across reject -> adopt -> rollback, INCLUDING Codex Thread 1 (5077799783)
  // exact 5-point asOf boundary synchronization when decidedAt < knownAt (adopt: 04:00/04:01, rollback: 05:00/05:01)!
  const adoptWinDecisionId = adoptRace[0].status === 'fulfilled' ? 'gov:dec:p4-adopt-v1-good' : 'gov:dec:p4-adopt-v1-race2';
  for (const [label, asOf, expectVer, expectHasAdopt, expectHasRb] of [
    ['before adopt decidedAt', '2026-07-16T03:59:59.000Z', v0Id, false, false],
    ['at adopt decidedAt (< knownAt)', '2026-07-16T04:00:00.000Z', v0Id, false, false],
    ['between adopt decidedAt and knownAt', '2026-07-16T04:00:30.000Z', v0Id, false, false],
    ['at adopt knownAt', '2026-07-16T04:01:00.000Z', adoptedWinnerId, true, false],
    ['after adopt knownAt', '2026-07-16T04:30:00.000Z', adoptedWinnerId, true, false],
    ['before rollback decidedAt', '2026-07-16T04:59:59.000Z', adoptedWinnerId, true, false],
    ['at rollback decidedAt (< knownAt)', '2026-07-16T05:00:00.000Z', adoptedWinnerId, true, false],
    ['between rollback decidedAt and knownAt', '2026-07-16T05:00:30.000Z', adoptedWinnerId, true, false],
    ['at rollback knownAt', '2026-07-16T05:01:00.000Z', v0Id, true, true],
    ['after rollback knownAt', '2026-07-16T05:30:00.000Z', v0Id, true, true],
  ]) {
    const pitResolved = await research.call('ResolveActiveResearcherVersion', { family: mainFamily, asOf, datasetFamily });
    const pitStatus = await research.call('QueryResearcherImprovementStatus', { family: mainFamily, asOf, datasetFamily });
    assert.equal(pitResolved.versionId, expectVer, `Live Docker Codex Thread 1 ResolveActive (${label})`);
    assert.equal(pitStatus.activeVersion?.versionId, expectVer, `Live Docker Codex Thread 1 Status.activeVersion (${label})`);
    assert.equal(pitStatus.decisions.some((d) => d.decisionId === adoptWinDecisionId), expectHasAdopt, `Live Docker Codex Thread 1 adopt presence (${label})`);
    assert.equal(pitStatus.decisions.some((d) => d.decisionId === 'gov:dec:p4-rollback-to-v0'), expectHasRb, `Live Docker Codex Thread 1 rollback presence (${label})`);
  }

  // Codex Thread 1 negative: knownAt < decidedAt -> HTTP 409!
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-codex-t1-known-before-decided',
      title: 'Codex T1 knownAt < decidedAt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1Race2Id === adoptedWinnerId ? v1GoodId : v1Race2Id,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: v1Race2Id === adoptedWinnerId ? goodSuite.effId : race2Suite.effId },
      verdict: 'reject',
      rationale: 'Must reject knownAt < decidedAt',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T05:10:00.000Z',
      knownAt: '2026-07-16T05:09:00.000Z',
    }),
    (err) => err.status === 409,
    'Live Docker Codex Thread 1: knownAt < decidedAt must fail closed 409',
  );

  // 4D-2. LIVE DOCKER LEGITIMATE CHAINED ROLLBACK: adopt(c0 -> c1) -> adopt(c1 -> c2) -> reject skip(c2 -> c0) 409 -> rollback(c2 -> c1) 200 -> rollback(c1 -> c0) 200!
  const chainFamily = 'p4_chain_rollback_family';
  const chainC0Id = 'gov:researcher:p4-chain:c0';
  const chainC1Id = 'gov:researcher:p4-chain:c1';
  const chainC2Id = 'gov:researcher:p4-chain:c2';
  const chainC0Pol = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: 'chain_c0' });
  const chainC1Pol = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: 'chain_c1' });
  const chainC2Pol = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: 'chain_c2' });
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: chainC0Id,
    title: 'Chain Rollback Baseline c0',
    family: chainFamily,
    status: 'active',
    policySpecJson: chainC0Pol,
    configDigest: computeResearcherConfigDigest(chainC0Pol),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: zeroPriorLineage,
    createdAt: '2026-06-21T00:00:00.000Z',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
    updatedAt: '2026-06-21T00:00:00.000Z',
  });
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: chainC1Id,
    title: 'Chain Rollback Candidate c1',
    family: chainFamily,
    parentVersionRef: chainC0Id,
    status: 'candidate',
    policySpecJson: chainC1Pol,
    configDigest: computeResearcherConfigDigest(chainC1Pol),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: cleanPriorLineage,
    createdAt: '2026-06-22T00:30:00.000Z',
    knownAt: '2026-06-22T00:30:00.000Z',
    effectiveAt: '2026-06-22T00:30:00.000Z',
    updatedAt: '2026-06-22T00:30:00.000Z',
  });
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: chainC2Id,
    title: 'Chain Rollback Candidate c2',
    family: chainFamily,
    parentVersionRef: chainC1Id,
    status: 'candidate',
    policySpecJson: chainC2Pol,
    configDigest: computeResearcherConfigDigest(chainC2Pol),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: cleanPriorLineage,
    createdAt: '2026-06-22T00:45:00.000Z',
    knownAt: '2026-06-22T00:45:00.000Z',
    effectiveAt: '2026-06-22T00:45:00.000Z',
    updatedAt: '2026-06-22T00:45:00.000Z',
  });
  const recordChainEff = async (verRef, tag, { gross, perSeed, ortho, wallUsed = 12.0, benchId = 'p4-synth-chain-bench' }) => {
    const fee = 6.0;
    const slip = 2.0;
    const net = Number((gross - fee - slip).toFixed(6));
    const trajs = [];
    for (let sIdx = 0; sIdx < seeds.length; sIdx += 1) {
      const sc = perSeed[sIdx];
      const traj = {
        trajectoryId: `gov:traj:p4-chain-${tag}-s${sIdx + 1}`,
        title: `Chain Rollback Traj ${tag} s${sIdx + 1}`,
        studyRef: studyId,
        researcherVersionRef: verRef,
        datasetFamily,
        frozenProtocolDigest,
        datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
        datasetSourceUri: 'artifact://synthetic/p4-unseen-july.parquet',
        evalSplitRef: unseenJulySplitId,
        evalLabelRangeFrom: '2026-07-01T00:00:00.000Z',
        evalLabelRangeTo: '2026-07-15T00:00:00.000Z',
        evalLabelHorizonHours: 24,
        evalPurgeHours: 24,
        seed: seeds[sIdx],
        maxCandidates: 12,
        candidatesEvaluated: 8 + sc.preEval,
        trialsPlanned: 8,
        trialsExecuted: 8,
        validCount: sc.validCount,
        falsifiedCount: sc.falsifiedCount,
        preEvalEliminatedCount: sc.preEval,
        repeatedFailureCount: sc.repFail,
        cpuSecondsUsed: 10.0,
        cpuSecondsCap: 30.0,
        wallClockSecondsUsed: wallUsed,
        wallClockSecondsCap: 45.0,
        stopReason: 'completed_queue',
        costAccountingJson: JSON.stringify({
          grossAccountingBasis: 'pre_all_costs',
          grossReturnBps: gross,
          feeBps: fee,
          slippageBps: slip,
          totalCostBps: 8.0,
          netReturnBps: net,
          residualBps: 0,
        }),
        netReturnBps: net,
        orthogonalizedIncrementalNetBps: ortho,
        cumulativeTrialsDenominator: (sIdx + 1) * 8,
        startedAt: '2026-07-16T01:00:00.000Z',
        completedAt: '2026-07-16T01:05:00.000Z',
        knownAt: '2026-07-16T01:06:00.000Z',
      };
      await research.apply('RecordResearchTrajectory', traj);
      trajs.push(traj);
    }
    const effId = `gov:eff:p4-chain-${tag}`;
    await evaluator.apply('RecordResearchEfficiency', buildEfficiencyInput({
      efficiencyId: effId,
      title: `Chain Rollback Eff ${tag}`,
      studyRef: studyId,
      researcherVersionRef: verRef,
      baselineVersionRef: verRef === chainC0Id ? undefined : chainC0Id,
      datasetFamily,
      benchmarkId: benchId,
      frozenProtocolDigest,
      trajectories: trajs,
      datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
      evalLabelHorizonHours: 24,
      evalPurgeHours: 24,
      evaluatedAt: '2026-07-16T02:00:00.000Z',
      knownAt: '2026-07-16T02:01:00.000Z',
    }));
    return effId;
  };
  const chainC0Eff = await recordChainEff(chainC0Id, 'c0', {
    gross: 10.0, ortho: 1.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 2 },
    ], // net=2.0, repFail=6/20=0.30
  });
  const chainC1Eff = await recordChainEff(chainC1Id, 'c1', {
    gross: 15.0, ortho: 3.0,
    perSeed: [
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
      { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
    ], // net=7.0 (+5.0), repFail=2/20=0.10
  });
  const chainC2Eff = await recordChainEff(chainC2Id, 'c2', {
    gross: 20.0, ortho: 5.0,
    perSeed: [
      { validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0 },
      { validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0 },
      { validCount: 6, falsifiedCount: 2, preEval: 4, repFail: 0 },
    ], // net=12.0 (+5.0), repFail=0.0
  });
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-chain-adopt-c1',
    title: 'Live Chain Adopt c0 -> c1',
    studyRef: studyId,
    family: chainFamily,
    datasetFamily,
    benchmarkId: 'p4-synth-chain-bench',
    frozenProtocolDigest,
    baselineVersionRef: chainC0Id,
    candidateVersionRef: chainC1Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: chainC0Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: chainC1Eff },
    verdict: 'adopt',
    rationale: 'Live Docker chained adopt step 1 (c0 -> c1)',
    overlapAuditJson: overlapAuditOkJson,
    decidedAt: '2026-07-16T05:10:00.000Z',
    knownAt: '2026-07-16T05:11:00.000Z',
  });
  assert.equal((await research.call('ResolveActiveResearcherVersion', { family: chainFamily, asOf: '2026-07-16T05:12:00.000Z', datasetFamily })).versionId, chainC1Id);
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-chain-adopt-c2',
    title: 'Live Chain Adopt c1 -> c2',
    studyRef: studyId,
    family: chainFamily,
    datasetFamily,
    benchmarkId: 'p4-synth-chain-bench',
    frozenProtocolDigest,
    baselineVersionRef: chainC1Id,
    candidateVersionRef: chainC2Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: chainC1Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: chainC2Eff },
    verdict: 'adopt',
    rationale: 'Live Docker chained adopt step 2 (c1 -> c2)',
    overlapAuditJson: overlapAuditOkJson,
    decidedAt: '2026-07-16T05:15:00.000Z',
    knownAt: '2026-07-16T05:16:00.000Z',
  });
  assert.equal((await research.call('ResolveActiveResearcherVersion', { family: chainFamily, asOf: '2026-07-16T05:17:00.000Z', datasetFamily })).versionId, chainC2Id);
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-chain-skip-c0',
      title: 'Live Chain Invalid Skip Rollback c2 -> c0',
      studyRef: studyId,
      family: chainFamily,
      datasetFamily,
      benchmarkId: 'p4-synth-chain-bench',
      frozenProtocolDigest,
      baselineVersionRef: chainC0Id,
      candidateVersionRef: chainC2Id,
      baselineEfficiency: { type: 'ResearchEfficiency', id: chainC0Eff },
      candidateEfficiency: { type: 'ResearchEfficiency', id: chainC2Eff },
      verdict: 'rollback',
      rationale: 'Must fail closed because c2 replaced c1, not c0',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T05:20:00.000Z',
      knownAt: '2026-07-16T05:21:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-R2-1 Live Docker: Skipping intermediate baseline in chained rollback (c2 -> c0) must fail closed 409',
  );
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-chain-rb-c2-c1',
    title: 'Live Chain Rollback c2 -> c1',
    studyRef: studyId,
    family: chainFamily,
    datasetFamily,
    benchmarkId: 'p4-synth-chain-bench',
    frozenProtocolDigest,
    baselineVersionRef: chainC1Id,
    candidateVersionRef: chainC2Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: chainC1Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: chainC2Eff },
    verdict: 'rollback',
    rationale: 'Live Docker chained rollback step 1 (c2 -> c1)',
    overlapAuditJson: overlapAuditOkJson,
    decidedAt: '2026-07-16T05:25:00.000Z',
    knownAt: '2026-07-16T05:26:00.000Z',
  });
  assert.equal((await research.call('ResolveActiveResearcherVersion', { family: chainFamily, asOf: '2026-07-16T05:27:00.000Z', datasetFamily })).versionId, chainC1Id);
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-chain-rb-c1-c0',
    title: 'Live Chain Rollback c1 -> c0',
    studyRef: studyId,
    family: chainFamily,
    datasetFamily,
    benchmarkId: 'p4-synth-chain-bench',
    frozenProtocolDigest,
    baselineVersionRef: chainC0Id,
    candidateVersionRef: chainC1Id,
    baselineEfficiency: { type: 'ResearchEfficiency', id: chainC0Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: chainC1Eff },
    verdict: 'rollback',
    rationale: 'Live Docker chained rollback step 2 (c1 -> c0)',
    overlapAuditJson: overlapAuditOkJson,
    decidedAt: '2026-07-16T05:30:00.000Z',
    knownAt: '2026-07-16T05:31:00.000Z',
  });
  assert.equal((await research.call('ResolveActiveResearcherVersion', { family: chainFamily, asOf: '2026-07-16T05:32:00.000Z', datasetFamily })).versionId, chainC0Id);

  // 4D-3. LIVE DOCKER EXACT RESTORED THRESHOLD BOUNDARY PROOFS (BOTH 409 FAIL-JUST-OUTSIDE AND 200 PASS-AT-BOUNDARY!)
  const bndBench = 'p4-synth-boundary-bench';
  const makeBoundaryFamilyPair = async (suffix) => {
    const fam = `p4_bnd_${suffix}_fam`;
    const bId = `gov:researcher:p4-bnd-${suffix}:v0`;
    const cId = `gov:researcher:p4-bnd-${suffix}:v1`;
    const bPol = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: `bnd_${suffix}_v0` });
    const cPol = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: `bnd_${suffix}_v1` });
    await evaluator.apply('RegisterResearcherVersion', {
      versionId: bId,
      title: `Boundary ${suffix} Base v0`,
      family: fam,
      status: 'active',
      policySpecJson: bPol,
      configDigest: computeResearcherConfigDigest(bPol),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: zeroPriorLineage,
      createdAt: '2026-06-21T00:00:00.000Z',
      knownAt: '2026-06-21T00:00:00.000Z',
      effectiveAt: '2026-06-21T00:00:00.000Z',
      updatedAt: '2026-06-21T00:00:00.000Z',
    });
    await evaluator.apply('RegisterResearcherVersion', {
      versionId: cId,
      title: `Boundary ${suffix} Cand v1`,
      family: fam,
      parentVersionRef: bId,
      status: 'candidate',
      policySpecJson: cPol,
      configDigest: computeResearcherConfigDigest(cPol),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: cleanPriorLineage,
      createdAt: '2026-06-22T00:30:00.000Z',
      knownAt: '2026-06-22T00:30:00.000Z',
      effectiveAt: '2026-06-22T00:30:00.000Z',
      updatedAt: '2026-06-22T00:30:00.000Z',
    });
    return { fam, bId, cId };
  };

  const rep20Base = [
    { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
    { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
    { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 1 },
  ]; // 4/20 = 0.20
  const rep30Base = [
    { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
    { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 2 },
    { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 2 },
  ]; // 6/20 = 0.30
  const rep16Base = [
    { validCount: 1, falsifiedCount: 7, preEval: 2, repFail: 2 },
    { validCount: 2, falsifiedCount: 6, preEval: 2, repFail: 1 },
    { validCount: 2, falsifiedCount: 6, preEval: 2, repFail: 1 },
  ]; // 4/25 = 0.16
  const rep10Cand = [
    { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
    { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
    { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 0 },
  ]; // 2/20 = 0.10
  const rep15Cand = [
    { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
    { validCount: 1, falsifiedCount: 7, preEval: 0, repFail: 1 },
    { validCount: 2, falsifiedCount: 6, preEval: 0, repFail: 1 },
  ]; // 3/20 = 0.15 (> 0.10)
  const rep0909Cand = [
    { validCount: 1, falsifiedCount: 7, preEval: 4, repFail: 1 },
    { validCount: 1, falsifiedCount: 7, preEval: 4, repFail: 1 },
    { validCount: 1, falsifiedCount: 7, preEval: 4, repFail: 1 },
  ]; // 3/33 = 0.090909 (<= 0.10, > 0.08 = 0.5*0.16)
  const rep1034Cand = [
    { validCount: 1, falsifiedCount: 7, preEval: 3, repFail: 1 },
    { validCount: 1, falsifiedCount: 7, preEval: 3, repFail: 1 },
    { validCount: 2, falsifiedCount: 6, preEval: 3, repFail: 1 },
  ]; // 3/29 = 0.103448 (> 0.10)

  // Boundary Group 1: candNet === 0.0 (409) vs candNet === 0.01 (200)
  const bndNet = await makeBoundaryFamilyPair('net');
  const bndNetBaseEff = await recordChainEff(bndNet.bId, 'bnd-net-base', { gross: 3.0, perSeed: rep20Base, ortho: 0.0, wallUsed: 10.0, benchId: bndBench });
  const bndNetZeroEff = await recordChainEff(bndNet.cId, 'bnd-net-zero', { gross: 8.0, perSeed: rep10Cand, ortho: 0.0, wallUsed: 10.0, benchId: bndBench });
  const bndNetPosEff = await recordChainEff(bndNet.cId, 'bnd-net-pos001', { gross: 8.01, perSeed: rep10Cand, ortho: 0.0, wallUsed: 10.0, benchId: bndBench });
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-bnd-net-zero-fail',
      title: 'Live Boundary candNet === 0.0 Must Fail 409',
      studyRef: studyId, family: bndNet.fam, datasetFamily, benchmarkId: bndBench, frozenProtocolDigest,
      baselineVersionRef: bndNet.bId, candidateVersionRef: bndNet.cId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: bndNetBaseEff },
      candidateEfficiency: { type: 'ResearchEfficiency', id: bndNetZeroEff },
      verdict: 'adopt', rationale: 'candNet === 0.0 must fail closed',
      overlapAuditJson: overlapAuditOkJson, decidedAt: '2026-07-16T05:35:00.000Z', knownAt: '2026-07-16T05:35:00.000Z',
    }),
    (err) => err.status === 409,
    'Live Docker Boundary: candNet === 0.0 must fail closed 409',
  );
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-bnd-net-pos001-pass',
    title: 'Live Boundary candNet === 0.01 Must Pass 200',
    studyRef: studyId, family: bndNet.fam, datasetFamily, benchmarkId: bndBench, frozenProtocolDigest,
    baselineVersionRef: bndNet.bId, candidateVersionRef: bndNet.cId,
    baselineEfficiency: { type: 'ResearchEfficiency', id: bndNetBaseEff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: bndNetPosEff },
    verdict: 'adopt', rationale: 'candNet === 0.01 with +5.01 lift passes',
    overlapAuditJson: overlapAuditOkJson, decidedAt: '2026-07-16T05:36:00.000Z', knownAt: '2026-07-16T05:36:00.000Z',
  });

  // Boundary Group 2: netLift === 4.99 (409) vs netLift === 5.00 (200), AND repFail 0.30->0.15 (409), 0.16->0.0909 (409), 0.20->0.1034 (409) vs 0.20->0.10 (200)
  const bndLift = await makeBoundaryFamilyPair('lift');
  const bndLiftBase30Eff = await recordChainEff(bndLift.bId, 'bnd-lift-base30', { gross: 9.0, perSeed: rep30Base, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  const bndLiftBase16Eff = await recordChainEff(bndLift.bId, 'bnd-lift-base16', { gross: 9.0, perSeed: rep16Base, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  const bndLiftBase20Eff = await recordChainEff(bndLift.bId, 'bnd-lift-base20', { gross: 9.0, perSeed: rep20Base, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  const bndLift499Eff = await recordChainEff(bndLift.cId, 'bnd-lift-499', { gross: 13.99, perSeed: rep10Cand, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  const bndRep15Eff = await recordChainEff(bndLift.cId, 'bnd-rep-15', { gross: 14.0, perSeed: rep15Cand, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  const bndRep0909Eff = await recordChainEff(bndLift.cId, 'bnd-rep-0909', { gross: 14.0, perSeed: rep0909Cand, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  const bndRep1034Eff = await recordChainEff(bndLift.cId, 'bnd-rep-1034', { gross: 14.0, perSeed: rep1034Cand, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  const bndLift500Rep10Eff = await recordChainEff(bndLift.cId, 'bnd-lift-500-rep10', { gross: 14.0, perSeed: rep10Cand, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  for (const [tag, bEff, cEff, msg] of [
    ['lift-499', bndLiftBase30Eff, bndLift499Eff, 'netLift === 4.99 must fail closed 409'],
    ['rep-30-to-15', bndLiftBase30Eff, bndRep15Eff, 'baseRep=0.30, candRep=0.15 (> 0.10) must fail closed 409'],
    ['rep-16-to-0909', bndLiftBase16Eff, bndRep0909Eff, 'baseRep=0.16, candRep=0.0909 (> 0.08) must fail closed 409'],
    ['rep-20-to-1034', bndLiftBase20Eff, bndRep1034Eff, 'baseRep=0.20, candRep=0.1034 (> 0.10) must fail closed 409'],
  ]) {
    await assert.rejects(
      evaluator.apply('RecordImprovementDecision', {
        decisionId: `gov:dec:p4-bnd-${tag}-fail`,
        title: `Live Boundary ${tag} Must Fail 409`,
        studyRef: studyId, family: bndLift.fam, datasetFamily, benchmarkId: bndBench, frozenProtocolDigest,
        baselineVersionRef: bndLift.bId, candidateVersionRef: bndLift.cId,
        baselineEfficiency: { type: 'ResearchEfficiency', id: bEff },
        candidateEfficiency: { type: 'ResearchEfficiency', id: cEff },
        verdict: 'adopt', rationale: msg,
        overlapAuditJson: overlapAuditOkJson, decidedAt: '2026-07-16T05:37:00.000Z', knownAt: '2026-07-16T05:37:00.000Z',
      }),
      (err) => err.status === 409,
      `Live Docker Boundary: ${msg}`,
    );
  }
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-bnd-lift500-rep10-pass',
    title: 'Live Boundary netLift === 5.00 & repFail 0.20 -> 0.10 Must Pass 200',
    studyRef: studyId, family: bndLift.fam, datasetFamily, benchmarkId: bndBench, frozenProtocolDigest,
    baselineVersionRef: bndLift.bId, candidateVersionRef: bndLift.cId,
    baselineEfficiency: { type: 'ResearchEfficiency', id: bndLiftBase20Eff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: bndLift500Rep10Eff },
    verdict: 'adopt', rationale: 'Exact boundary netLift=5.00 and repFail 0.20->0.10 passes',
    overlapAuditJson: overlapAuditOkJson, decidedAt: '2026-07-16T05:38:00.000Z', knownAt: '2026-07-16T05:38:00.000Z',
  });

  // Boundary Group 3: wallClockRatio === 1.1001 (409) vs wallClockRatio === 1.10 (200)
  const bndWall = await makeBoundaryFamilyPair('wall');
  const bndWallBaseEff = await recordChainEff(bndWall.bId, 'bnd-wall-base', { gross: 9.0, perSeed: rep20Base, ortho: 1.0, wallUsed: 10.0, benchId: bndBench });
  const bndWall11001Eff = await recordChainEff(bndWall.cId, 'bnd-wall-11001', { gross: 14.0, perSeed: rep10Cand, ortho: 1.0, wallUsed: 11.001, benchId: bndBench });
  const bndWall11000Eff = await recordChainEff(bndWall.cId, 'bnd-wall-11000', { gross: 14.0, perSeed: rep10Cand, ortho: 1.0, wallUsed: 11.0, benchId: bndBench });
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-bnd-wall-11001-fail',
      title: 'Live Boundary wallClockRatio === 1.1001 Must Fail 409',
      studyRef: studyId, family: bndWall.fam, datasetFamily, benchmarkId: bndBench, frozenProtocolDigest,
      baselineVersionRef: bndWall.bId, candidateVersionRef: bndWall.cId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: bndWallBaseEff },
      candidateEfficiency: { type: 'ResearchEfficiency', id: bndWall11001Eff },
      verdict: 'adopt', rationale: 'wallClockRatio=1.1001 must fail closed',
      overlapAuditJson: overlapAuditOkJson, decidedAt: '2026-07-16T05:39:00.000Z', knownAt: '2026-07-16T05:39:00.000Z',
    }),
    (err) => err.status === 409,
    'Live Docker Boundary: wallClockRatio === 1.1001 must fail closed 409',
  );
  await evaluator.apply('RecordImprovementDecision', {
    decisionId: 'gov:dec:p4-bnd-wall-11000-pass',
    title: 'Live Boundary wallClockRatio === 1.10 Must Pass 200',
    studyRef: studyId, family: bndWall.fam, datasetFamily, benchmarkId: bndBench, frozenProtocolDigest,
    baselineVersionRef: bndWall.bId, candidateVersionRef: bndWall.cId,
    baselineEfficiency: { type: 'ResearchEfficiency', id: bndWallBaseEff },
    candidateEfficiency: { type: 'ResearchEfficiency', id: bndWall11000Eff },
    verdict: 'adopt', rationale: 'wallClockRatio === 1.10 passes',
    overlapAuditJson: overlapAuditOkJson, decidedAt: '2026-07-16T05:40:00.000Z', knownAt: '2026-07-16T05:40:00.000Z',
  });

  // 4D-4. LIVE DOCKER CODEX THREAD 2 (5077799794), THREAD 3 (5077799803), & THREAD 4 (5077799811) PROOFS!
  // Thread 2: Live Docker cross-seed cumulativeTrialsDenominator 409 rejections (reset, regression, partial overlap, chrono backwards) + valid non-zero prior (24, 32, 40) -> 200!
  // Use baseSuite.trajs (v0 baseline executes exactly 8 trials per seed -> 3x8 = 24 total trials)
  assert.equal(baseSuite.trajs.every((t) => t.trialsExecuted === 8), true, 'Expected 8 trialsExecuted per seed in baseSuite');
  for (const [tag, badCums, timings] of [
    ['reset-8-8-8', [8, 8, 8], null],
    ['reg-8-16-12', [8, 16, 12], null],
    ['ovlp-8-14-22', [8, 14, 22], null],
    ['chrono-24-16-8', [24, 16, 8], [
      { startedAt: '2026-07-16T01:00:00.000Z', completedAt: '2026-07-16T01:05:00.000Z', knownAt: '2026-07-16T01:06:00.000Z' },
      { startedAt: '2026-07-16T01:06:00.000Z', completedAt: '2026-07-16T01:10:00.000Z', knownAt: '2026-07-16T01:11:00.000Z' },
      { startedAt: '2026-07-16T01:11:00.000Z', completedAt: '2026-07-16T01:15:00.000Z', knownAt: '2026-07-16T01:16:00.000Z' },
    ]],
  ]) {
    const badIds = [];
    for (let i = 0; i < seeds.length; i += 1) {
      const tid = `gov:traj:p4-codex-t2-${tag}-s${i + 1}`;
      badIds.push(tid);
      await research.apply('RecordResearchTrajectory', {
        ...baseSuite.trajs[i],
        trajectoryId: tid,
        cumulativeTrialsDenominator: badCums[i],
        ...(timings ? timings[i] : {}),
      });
    }
    await assert.rejects(
      evaluator.apply('RecordResearchEfficiency', {
        ...baseSuite.effInput,
        efficiencyId: `gov:eff:p4-codex-t2-${tag}`,
        trajectoryRefsJson: JSON.stringify(badIds.sort()),
        cumulativeTrialsDenominator: Math.max(...badCums),
      }),
      (err) => err.status === 409,
      `Live Docker Codex Thread 2 (${tag}): invalid cross-seed cumulativeTrialsDenominator must fail closed 409`,
    );
  }
  const nzTrajs = [];
  for (let i = 0; i < seeds.length; i += 1) {
    const t = {
      ...baseSuite.trajs[i],
      trajectoryId: `gov:traj:p4-codex-t2-nz-s${i + 1}`,
      cumulativeTrialsDenominator: 16 + (i + 1) * 8,
    };
    await research.apply('RecordResearchTrajectory', t);
    nzTrajs.push(t);
  }
  const nzEff = buildEfficiencyInput({
    efficiencyId: 'gov:eff:p4-codex-t2-nonzero-prior',
    title: 'Live Docker Codex T2 Valid Non-Zero Prior (24,32,40)',
    studyRef: studyId,
    researcherVersionRef: v0Id,
    datasetFamily,
    benchmarkId,
    frozenProtocolDigest,
    trajectories: nzTrajs,
    datasetSourceDigest: UNSEEN_SOURCE_DIGEST,
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    evaluatedAt: '2026-07-16T02:00:00.000Z',
    knownAt: '2026-07-16T02:01:00.000Z',
  });
  assert.equal(nzEff.cumulativeTrialsDenominator, 40);
  await evaluator.apply('RecordResearchEfficiency', nzEff);

  // Thread 3: Live Docker empty-family candidate-first rejection (409) leaves family unbricked for valid zero-prior active baseline + idempotent replay!
  const t3EmptyFam = 'p4_codex_t3_empty_family';
  const t3CandFirstPol = canonicalJsonBoundary({ policySchema: 'monday.v3.researcher_policy.v1', strategyMode: 't3_cand_first' });
  await assert.rejects(
    evaluator.apply('RegisterResearcherVersion', {
      versionId: 'gov:researcher:p4-t3:cand-first',
      title: 'Live Docker Codex T3 Candidate First',
      family: t3EmptyFam,
      status: 'candidate',
      policySpecJson: t3CandFirstPol,
      configDigest: computeResearcherConfigDigest(t3CandFirstPol),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: cleanPriorLineage,
      createdAt: '2026-06-21T00:00:00.000Z',
      knownAt: '2026-06-21T00:00:00.000Z',
      effectiveAt: '2026-06-21T00:00:00.000Z',
      updatedAt: '2026-06-21T00:00:00.000Z',
    }),
    (err) => err.status === 409,
    'Live Docker Codex Thread 3: candidate-first in empty family must fail closed 409',
  );
  const t3BaseInput = {
    versionId: 'gov:researcher:p4-t3:v0',
    title: 'Live Docker Codex T3 Unbricked Active Baseline v0',
    family: t3EmptyFam,
    status: 'active',
    policySpecJson: v0PolicyJson,
    configDigest: computeResearcherConfigDigest(v0PolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: zeroPriorLineage,
    createdAt: '2026-06-21T00:00:00.000Z',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
    updatedAt: '2026-06-21T00:00:00.000Z',
  };
  await evaluator.apply('RegisterResearcherVersion', t3BaseInput);
  await evaluator.apply('RegisterResearcherVersion', t3BaseInput); // exact idempotent replay -> 200!
  await assert.rejects(
    evaluator.apply('RegisterResearcherVersion', { ...t3BaseInput, title: 'Mutated Replay Must Fail 409' }),
    (err) => err.status === 409,
    'Live Docker Codex Thread 3: mutated replay must fail closed 409',
  );

  // Thread 4: Live Docker scientific-notation float policy (1e-7, 1e-6, 1e20, 1e21) consumed by real Python run_live_next_round over live HTTP!
  const t4FloatFam = 'p4_codex_t4_float_family';
  const t4FloatV0Id = 'gov:researcher:p4-t4:v0';
  const t4FloatPol = canonicalJsonBoundary({
    policySchema: 'monday.v3.researcher_policy.v1',
    strategyMode: 'v1_ontology_guided',
    pruneKnownFailurePatterns: true,
    preEvalExpressionDedup: true,
    prioritizeOrthogonalHypotheses: true,
    epsilon: 1e-7,
    belowThresholdEdge: 9.999999e-7,
    minThreshold: 1e-6,
    scaleCap: 1e20,
    largeBound: 1e21,
  });
  const t4FloatDigest = computeResearcherConfigDigest(t4FloatPol);
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: t4FloatV0Id,
    title: 'Live Docker Codex T4 Scientific Float Policy v0',
    family: t4FloatFam,
    status: 'active',
    policySpecJson: t4FloatPol,
    configDigest: t4FloatDigest,
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: zeroPriorLineage,
    createdAt: '2026-06-21T00:00:00.000Z',
    knownAt: '2026-06-21T00:00:00.000Z',
    effectiveAt: '2026-06-21T00:00:00.000Z',
    updatedAt: '2026-06-21T00:00:00.000Z',
  });
  const liveFloatRun1 = executeNextRoundFromLiveOntology({
    foundryUrl,
    token: researchToken,
    organization,
    ontology,
    family: t4FloatFam,
    asOf: '2026-07-16T06:00:00.000Z',
    studyRef: studyId,
    datasetFamily,
    benchmarkId,
    datasetSourceDigest: SECOND_UNSEEN_SOURCE_DIGEST,
    datasetSourceUri: 'artifact://synthetic/p4-unseen-next-round.parquet',
    evalSplitRef: nextRoundSplitId,
    evalLabelRangeFrom: '2026-07-20T00:00:00.000Z',
    evalLabelRangeTo: '2026-08-05T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    seed: seeds[0],
    priorCumulativeTrials: 0,
    trajectoryId: 'gov:traj:p4-codex-t4-float-live-1',
    startedAt: '2026-08-06T06:05:00.000Z',
    completedAt: '2026-08-06T06:10:00.000Z',
    knownAt: '2026-08-06T06:11:00.000Z',
  });
  assert.equal(liveFloatRun1.resolvedVersionId, t4FloatV0Id);
  assert.equal(liveFloatRun1.resolvedConfigDigest, t4FloatDigest, 'Live Docker Codex Thread 4: Python configDigest must match JS for 1e-7/1e-6/1e20/1e21');
  const liveFloatRun2 = executeNextRoundFromLiveOntology({
    foundryUrl,
    token: researchToken,
    organization,
    ontology,
    family: t4FloatFam,
    asOf: '2026-08-06T06:15:00.000Z',
    studyRef: studyId,
    datasetFamily,
    benchmarkId,
    datasetSourceDigest: SECOND_UNSEEN_SOURCE_DIGEST,
    datasetSourceUri: 'artifact://synthetic/p4-unseen-next-round.parquet',
    evalSplitRef: nextRoundSplitId,
    evalLabelRangeFrom: '2026-07-20T00:00:00.000Z',
    evalLabelRangeTo: '2026-08-05T00:00:00.000Z',
    evalLabelHorizonHours: 24,
    evalPurgeHours: 24,
    seed: seeds[1],
    priorCumulativeTrials: 0,
    trajectoryId: 'gov:traj:p4-codex-t4-float-live-2',
    startedAt: '2026-08-06T06:20:00.000Z',
    completedAt: '2026-08-06T06:25:00.000Z',
    knownAt: '2026-08-06T06:26:00.000Z',
  });
  assert.equal(
    liveFloatRun2.trajectory.cumulativeTrialsDenominator,
    liveFloatRun1.trajectory.cumulativeTrialsDenominator + liveFloatRun2.trajectory.trialsExecuted,
    'Live Docker Codex Thread 2+4: second live next-round must carry forward prior cumulativeTrialsDenominator monotonically',
  );

  // 4E. POST-ROLLBACK LIVE DOCKER REGRESSIONS FOR ATTACK_1B (rolled_back revival) + ATTACK_3D + ATTACK_3B + ATTACK_3A
  const waitApplied = async (batchId) => {
    for (let i = 0; i < 60; i += 1) {
      const st = await operator.service('index_status', { id: batchId });
      if (st.state === 'applied') return;
      assert.notEqual(st.state, 'failed', `Stream batch failed: ${JSON.stringify(st)}`);
      await new Promise((r) => setTimeout(r, 150));
    }
    throw new Error(`Timed out waiting for stream batch ${batchId} to apply`);
  };

  // ATTACK_1B (rolled_back revival via RegisterResearcherVersion) -> HTTP 409!
  await assert.rejects(
    evaluator.apply('RegisterResearcherVersion', {
      versionId: adoptedWinnerId,
      title: 'Attempt Revive Rolled-Back Version via RegisterResearcherVersion',
      family: mainFamily,
      parentVersionRef: v0Id,
      status: 'active',
      policySpecJson: v1GoodPolicyJson,
      configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
      feedbackLineageJson: cleanPriorLineage,
      createdAt: '2026-06-22T01:00:00.000Z',
      knownAt: '2026-06-22T01:00:00.000Z',
      effectiveAt: '2026-07-16T05:45:00.000Z',
      updatedAt: '2026-07-16T05:45:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-1 Live Docker ATTACK_1B: Reviving rolled_back version via RegisterResearcherVersion must fail closed 409',
  );

  // ATTACK_3D (Live Docker): Cross-family Study with periodTo > evalCoverageFrom -> HTTP 409!
  const attack3dStudyId = 'gov:study:p4-attack3d-future-period';
  await research.apply('CreateStudy', {
    studyId: attack3dStudyId,
    title: 'ATTACK_3D Cross-Family Study with Future periodTo',
    owner: 'research-agent',
    paradigm: 'trend_alpha',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
    problem: 'Synthetic cross-family future periodTo probe',
    targetMetric: 'net_return_bps',
    targetThreshold: 1.0,
    datasetFamily: 'other_synth_market',
    periodFrom: '2026-06-01T00:00:00.000Z',
    periodTo: '2026-07-10T00:00:00.000Z',
    knownAt: '2026-06-20T00:00:00.000Z',
  });
  const v1Attack3dId = 'gov:researcher:r28-synth:v1-attack3d';
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1Attack3dId,
    title: 'ATTACK_3D Cross-Family Future Study Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: JSON.stringify({
      datasetFamily,
      isBaselineZeroPriorFeedback: false,
      studyRefs: [attack3dStudyId],
      factoryRunRefs: [],
      evaluationReportRefs: [],
      directiveRefs: [priorDirId],
      consumedIntervals: [{
        datasetSourceDigest: PRIOR_SOURCE_DIGEST,
        rangeFrom: '2026-06-01T00:00:00.000Z',
        rangeTo: '2026-06-15T00:00:00.000Z',
        labelHorizonHours: 24,
        purgeHours: 24,
        knownAt: '2026-06-20T00:00:00.000Z',
      }],
      latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
    }),
    createdAt: '2026-06-22T02:10:00.000Z',
    knownAt: '2026-06-22T02:10:00.000Z',
    effectiveAt: '2026-06-22T02:10:00.000Z',
    updatedAt: '2026-06-22T02:10:00.000Z',
  });
  const attack3dSuite = await recordSeedSuite({ versionRef: v1Attack3dId, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-attack3d' });
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-attack3d',
      title: 'Neg ATTACK_3D Cross-Family Future Study.periodTo Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1Attack3dId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: attack3dSuite.effId },
      verdict: 'adopt',
      rationale: 'Must be rejected for cross-family Study.periodTo > evalCoverageFrom',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T05:50:00.000Z',
      knownAt: '2026-07-16T05:50:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-3 Live Docker ATTACK_3D: Cross-family Study with periodTo > evalCoverageFrom must fail closed 409',
  );

  // ATTACK_3B (Live Docker): Lineage EvaluationReport pointing to marked SEALED_HOLDOUT split -> HTTP 409!
  const attack3bReportId = 'src:eval:p4-attack3b-marked-split';
  const attack3bBatch = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'p4-attack3b-stream',
    observedAt: '2026-06-20T00:00:00.000Z',
    batchId: `p4-attack3b-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: attack3bReportId,
      properties: {
        reportId: attack3bReportId,
        title: 'ATTACK_3B Report on Marked SEALED_HOLDOUT Split',
        studyRef: attack3dStudyId,
        splitRef: sealedSplitId,
        protocolVersion: 'monday.eval.v3.6',
        evaluatorRole: 'independent-evaluator',
        conclusion: 'meets_objectives',
        knownAt: '2026-06-20T00:00:00.000Z',
        metrics: { tradeCount: 10, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 10, netReturnBps: 8, meanNetBps: 8 },
        costBreakdown: { venueFeeBps: 1, slippageBps: 1, totalCostBps: 2, coverage: 'complete' },
        evidenceDigest: 'e'.repeat(64),
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    }],
  });
  await waitApplied(attack3bBatch.id);
  const v1Attack3bId = 'gov:researcher:r28-synth:v1-attack3b';
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1Attack3bId,
    title: 'ATTACK_3B Marked-Split Lineage Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: JSON.stringify({
      datasetFamily,
      isBaselineZeroPriorFeedback: false,
      studyRefs: [studyId],
      factoryRunRefs: [],
      evaluationReportRefs: [attack3bReportId],
      directiveRefs: [priorDirId],
      consumedIntervals: [{
        datasetSourceDigest: PRIOR_SOURCE_DIGEST,
        rangeFrom: '2026-06-01T00:00:00.000Z',
        rangeTo: '2026-06-15T00:00:00.000Z',
        labelHorizonHours: 24,
        purgeHours: 24,
        knownAt: '2026-06-20T00:00:00.000Z',
      }],
      latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
    }),
    createdAt: '2026-06-22T02:20:00.000Z',
    knownAt: '2026-06-22T02:20:00.000Z',
    effectiveAt: '2026-06-22T02:20:00.000Z',
    updatedAt: '2026-06-22T02:20:00.000Z',
  });
  const attack3bSuite = await recordSeedSuite({ versionRef: v1Attack3bId, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-attack3b' });
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-attack3b',
      title: 'Neg ATTACK_3B Marked Split in EvaluationReport Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1Attack3bId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: attack3bSuite.effId },
      verdict: 'adopt',
      rationale: 'Must be rejected for marked SEALED_HOLDOUT splitRef in lineage EvaluationReport',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T05:52:00.000Z',
      knownAt: '2026-07-16T05:52:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-3 Live Docker ATTACK_3B: Lineage EvaluationReport referencing marked SEALED_HOLDOUT split must fail closed 409',
  );

  // ATTACK_3A (Live Docker): EvaluationReport with mismatched evidenceDigest overlapping on same datasetFamily -> HTTP 409!
  const attack3aReportId = 'src:eval:p4-attack3a-digest-mismatch';
  const attack3aBatch = await operator.service('submit_stream_batch', {
    source: 'EvaluationReportSource',
    stream: 'p4-attack3a-stream',
    observedAt: '2026-06-20T00:00:00.000Z',
    batchId: `p4-attack3a-${randomUUID().slice(0, 8)}`,
    mode: 'stream',
    rows: [{
      key: attack3aReportId,
      properties: {
        reportId: attack3aReportId,
        title: 'ATTACK_3A Overlapping Split with Mismatched Digest',
        studyRef: studyId,
        splitRef: unseenJulySplitId,
        protocolVersion: 'monday.eval.v3.6',
        evaluatorRole: 'independent-evaluator',
        conclusion: 'meets_objectives',
        knownAt: '2026-06-20T00:00:00.000Z',
        metrics: { tradeCount: 10, grossAccountingBasis: 'pre_all_costs', grossReturnBps: 10, netReturnBps: 8, meanNetBps: 8 },
        costBreakdown: { venueFeeBps: 1, slippageBps: 1, totalCostBps: 2, coverage: 'complete' },
        evidenceDigest: 'f'.repeat(64),
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    }],
  });
  await waitApplied(attack3aBatch.id);
  const v1Attack3aId = 'gov:researcher:r28-synth:v1-attack3a';
  await evaluator.apply('RegisterResearcherVersion', {
    versionId: v1Attack3aId,
    title: 'ATTACK_3A Mismatched-Digest Overlap Candidate',
    family: mainFamily,
    parentVersionRef: v0Id,
    status: 'candidate',
    policySpecJson: v1GoodPolicyJson,
    configDigest: computeResearcherConfigDigest(v1GoodPolicyJson),
    codeCommitSha: COMMIT_SHA_A,
    codeDigest: CODE_DIGEST_A,
    addressedDirectiveRefsJson: JSON.stringify([priorDirId]),
    feedbackLineageJson: JSON.stringify({
      datasetFamily,
      isBaselineZeroPriorFeedback: false,
      studyRefs: [studyId],
      factoryRunRefs: [],
      evaluationReportRefs: [attack3aReportId],
      directiveRefs: [priorDirId],
      consumedIntervals: [{
        datasetSourceDigest: PRIOR_SOURCE_DIGEST,
        rangeFrom: '2026-06-01T00:00:00.000Z',
        rangeTo: '2026-06-15T00:00:00.000Z',
        labelHorizonHours: 24,
        purgeHours: 24,
        knownAt: '2026-06-20T00:00:00.000Z',
      }],
      latestFeedbackKnownAt: '2026-06-20T00:00:00.000Z',
    }),
    createdAt: '2026-06-22T02:30:00.000Z',
    knownAt: '2026-06-22T02:30:00.000Z',
    effectiveAt: '2026-06-22T02:30:00.000Z',
    updatedAt: '2026-06-22T02:30:00.000Z',
  });
  const attack3aSuite = await recordSeedSuite({ versionRef: v1Attack3aId, policySpec: SYNTH_POLICIES.v1Good, prefix: 'v1-attack3a' });
  await assert.rejects(
    evaluator.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:p4-neg-attack3a',
      title: 'Neg ATTACK_3A Mismatched-Digest Split Overlap Adopt',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1Attack3aId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: attack3aSuite.effId },
      verdict: 'adopt',
      rationale: 'Must be rejected for same-datasetFamily overlapping EvaluationReport split despite mismatched evidenceDigest',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T05:54:00.000Z',
      knownAt: '2026-07-16T05:54:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-3 Live Docker ATTACK_3A: EvaluationReport overlapping on same datasetFamily with mismatched digest must fail closed 409',
  );

  // 5. RBAC & MAC ZERO-TAINT CHECKS
  // research-agent denied 403 on evaluator-only actions
  await assert.rejects(
    research.apply('RegisterResearcherVersion', {
      versionId: 'gov:researcher:p4-unauth:1',
      title: 'Unauthorized Research Version',
      family: mainFamily,
      status: 'candidate',
      policySpecJson: v0PolicyJson,
      configDigest: computeResearcherConfigDigest(v0PolicyJson),
      codeCommitSha: COMMIT_SHA_A,
      codeDigest: CODE_DIGEST_A,
      addressedDirectiveRefsJson: '[]',
      feedbackLineageJson: cleanPriorLineage,
      knownAt: '2026-07-16T06:00:00.000Z',
      effectiveAt: '2026-07-16T06:00:00.000Z',
    }),
    (err) => err.status === 403,
    'research-agent must get HTTP 403 on RegisterResearcherVersion',
  );
  await assert.rejects(
    research.apply('RecordResearchEfficiency', { ...goodSuite.effInput, efficiencyId: 'gov:eff:unauth-res' }),
    (err) => err.status === 403,
    'research-agent must get HTTP 403 on RecordResearchEfficiency',
  );
  await assert.rejects(
    research.apply('RecordImprovementDecision', {
      decisionId: 'gov:dec:unauth-res',
      title: 'Unauth Research Decision',
      studyRef: studyId,
      family: mainFamily,
      datasetFamily,
      benchmarkId,
      frozenProtocolDigest,
      baselineVersionRef: v0Id,
      candidateVersionRef: v1GoodId,
      baselineEfficiency: { type: 'ResearchEfficiency', id: baseSuite.effId },
      candidateEfficiency: { type: 'ResearchEfficiency', id: goodSuite.effId },
      verdict: 'reject',
      rationale: 'Unauthorized',
      overlapAuditJson: overlapAuditOkJson,
      decidedAt: '2026-07-16T06:00:00.000Z',
      knownAt: '2026-07-16T06:01:00.000Z',
    }),
    (err) => err.status === 403,
    'research-agent must get HTTP 403 on RecordImprovementDecision',
  );

  // independent-evaluator denied 403 on RecordResearchTrajectory
  await assert.rejects(
    evaluator.apply('RecordResearchTrajectory', { ...liveRun1.trajectory, trajectoryId: 'gov:traj:unauth-eval' }),
    (err) => err.status === 403,
    'independent-evaluator must get HTTP 403 on RecordResearchTrajectory',
  );

  // All 4 non-research roles denied 403 on P4 queries & Can* guard functions
  for (const [roleName, client] of [
    ['trading-operations-agent', tradingOps],
    ['market-intelligence-agent', marketIntel],
    ['portfolio-risk-agent', portfolioRisk],
    ['strategy-deployment-agent', strategyDeploy],
  ]) {
    for (const fnName of [
      'QueryResearcherImprovementStatus',
      'ResolveActiveResearcherVersion',
      'CanRegisterResearcherVersion',
      'CanRecordResearchTrajectory',
      'CanRecordResearchEfficiency',
      'CanRecordImprovementDecision',
    ]) {
      await assert.rejects(
        client.call(fnName, fnName.startsWith('Can') ? {} : { family: mainFamily, asOf: '2026-07-16T05:30:00.000Z' }),
        (err) => err.status === 403,
        `${roleName} must get HTTP 403 on ${fnName}`,
      );
    }
  }

  // Raw JSON bit-for-bit parity across operator, research-agent, independent-evaluator (0 MAC taint!)
  const [finalOp, finalRes, finalEv] = await Promise.all([
    operator.call('QueryResearcherImprovementStatus', { family: mainFamily, asOf: '2026-07-16T06:00:00.000Z', studyId, datasetFamily }),
    research.call('QueryResearcherImprovementStatus', { family: mainFamily, asOf: '2026-07-16T06:00:00.000Z', studyId, datasetFamily }),
    evaluator.call('QueryResearcherImprovementStatus', { family: mainFamily, asOf: '2026-07-16T06:00:00.000Z', studyId, datasetFamily }),
  ]);
  assert.equal(JSON.stringify(finalOp), JSON.stringify(finalRes), 'Final status parity operator == research-agent');
  assert.equal(JSON.stringify(finalOp), JSON.stringify(finalEv), 'Final status parity operator == independent-evaluator');
  assert.equal(finalOp.activeVersion?.versionId, v0Id);

  return {
    schema: 'monday.v3.p4_gate1_synthetic_contract_proof.v1',
    isSyntheticContractFixture: true,
    bitemporalTransitionsVerified: 36,
    singleActiveConcurrencyVerified: true,
    antiOverlapAndCausalityRejectionsVerified: 10,
    lifecycleRejectAdoptRollbackVerified: true,
    rbacAndMacZeroTaintVerified: true,
    rawJsonParityVerified: true,
  };
}

export const P4_UPGRADE_BASELINE_COMMIT = 'c0fc9db536f20935457c889d46a9d0da6fc794ee';
export const P4_UPGRADE_BASELINE_VERSION = '3.19.0';
export const P4_UPGRADE_BASELINE_DEFINITION_DIGEST = 'be088f6855b368f76abf9c5a0d4ee7b1e17ebb938d6becd610cedd42324c3180';
export const P4_UPGRADE_BASELINE_IMPL_SHA256 = '201c18e9f9f0307aed32aeef081a1a0a89271a10d77bfaaf23d8aa9256e5bf18';
export const EXPECTED_V3_PACKAGE_FILES = Object.freeze([
  'automate.json',
  'implementation.mjs',
  'manifest.json',
  'mondayv3.package.json',
  'operations.json',
  'roles.json',
]);

/**
 * Extracts ALL 6 unmodified files of a pinned baseline commit's `solution-v3/package/`
 * directly from git (auto-fetching exact pinned SHA when running inside a `depth=1` shallow
 * clone, and failing closed loudly if unreachable). NEVER rewrites `manifest.json` and NEVER
 * copies HEAD's `implementation.mjs` into the baseline package.
 */
export function extractUnmodifiedBaselinePackage({
  repoRoot = resolve(HERE, '../..'),
  baselineCommit = P4_UPGRADE_BASELINE_COMMIT,
  destDir,
  remote = 'origin',
  fetchIfMissing = true,
  expectedVersion = baselineCommit === P4_UPGRADE_BASELINE_COMMIT ? P4_UPGRADE_BASELINE_VERSION : null,
  expectedDefinitionDigest = baselineCommit === P4_UPGRADE_BASELINE_COMMIT ? P4_UPGRADE_BASELINE_DEFINITION_DIGEST : null,
  expectedImplSha256 = baselineCommit === P4_UPGRADE_BASELINE_COMMIT ? P4_UPGRADE_BASELINE_IMPL_SHA256 : null,
}) {
  if (!destDir || typeof destDir !== 'string') {
    throw new Error('extractUnmodifiedBaselinePackage requires destDir');
  }
  if (!/^[a-f0-9]{40}$/.test(baselineCommit)) {
    throw new Error(`extractUnmodifiedBaselinePackage requires a full 40-hex commit SHA, got: ${baselineCommit}`);
  }
  const hasCommit = () => spawnSync(
    'git',
    ['-C', repoRoot, 'cat-file', '-e', `${baselineCommit}^{commit}`],
    { stdio: 'ignore' },
  ).status === 0;

  let fetchedFromShallowClone = false;
  if (!hasCommit()) {
    if (!fetchIfMissing) {
      throw new Error(`Fail-closed: pinned baseline commit ${baselineCommit} is absent from ${repoRoot} and fetchIfMissing=false`);
    }
    const fetchRes = spawnSync(
      'git',
      ['-C', repoRoot, 'fetch', '--no-tags', '--depth=1', remote, baselineCommit],
      { encoding: 'utf8' },
    );
    if (fetchRes.status !== 0 || !hasCommit()) {
      throw new Error(
        `Fail-closed: unable to fetch pinned baseline commit ${baselineCommit} from ${remote} in ${repoRoot}: ${(fetchRes.stderr || fetchRes.stdout || '').trim()}`,
      );
    }
    fetchedFromShallowClone = true;
  }

  const treeRes = spawnSync(
    'git',
    ['-C', repoRoot, 'ls-tree', '-r', '--name-only', baselineCommit, '--', 'solution-v3/package'],
    { encoding: 'utf8' },
  );
  if (treeRes.status !== 0) {
    throw new Error(`Fail-closed: git ls-tree failed for ${baselineCommit}: ${(treeRes.stderr || '').trim()}`);
  }
  const treeFiles = treeRes.stdout
    .split('\n')
    .map((line) => line.trim())
    .filter(Boolean)
    .map((p) => p.replace(/^solution-v3\/package\//, ''))
    .sort();
  assert.deepEqual(
    treeFiles,
    [...EXPECTED_V3_PACKAGE_FILES],
    `Baseline ${baselineCommit} must contain the exact 6 solution-v3/package files`,
  );

  mkdirSync(destDir, { recursive: true });
  const fileDigests = {};
  for (const fname of treeFiles) {
    const rawBytes = execFileSync('git', ['-C', repoRoot, 'show', `${baselineCommit}:solution-v3/package/${fname}`], {
      maxBuffer: 50 * 1024 * 1024,
    });
    writeFileSync(join(destDir, fname), rawBytes);
    fileDigests[fname] = createHash('sha256').update(rawBytes).digest('hex');
  }

  const manifest = JSON.parse(readFileSync(join(destDir, 'manifest.json'), 'utf8'));
  const pkg = JSON.parse(readFileSync(join(destDir, 'mondayv3.package.json'), 'utf8'));
  assert.equal(
    manifest.definitionDigest,
    pkg.digest,
    `Unmodified ${baselineCommit} manifest.definitionDigest must match mondayv3.package.json digest`,
  );
  assert.equal(
    manifest.implementation?.sha256,
    fileDigests['implementation.mjs'],
    `Unmodified ${baselineCommit} manifest.implementation.sha256 must match exact extracted implementation.mjs bytes`,
  );
  if (expectedVersion) {
    assert.equal(pkg.version, expectedVersion, `Baseline ${baselineCommit} must be MondayV3 ${expectedVersion}`);
  }
  if (expectedDefinitionDigest) {
    assert.equal(
      manifest.definitionDigest,
      expectedDefinitionDigest,
      `Baseline ${baselineCommit} definitionDigest mismatch`,
    );
  }
  if (expectedImplSha256) {
    assert.equal(
      fileDigests['implementation.mjs'],
      expectedImplSha256,
      `Baseline ${baselineCommit} unmodified implementation.mjs SHA-256 mismatch`,
    );
  }

  return {
    destDir,
    baselineCommit,
    version: pkg.version,
    definitionDigest: manifest.definitionDigest,
    implementationSha256: fileDigests['implementation.mjs'],
    fileDigests,
    fetchedFromShallowClone,
  };
}

/**
 * Genuine same-Postgres in-place runtime upgrade proof from UNMODIFIED 6-file `c0fc9db5`
 * (`MondayV3 3.19.0`, `implementation.sha256 = 201c18e9...`) -> UNMODIFIED 6-file P4 HEAD
 * (`MondayV3 3.20.2`, `implementation.sha256 != 201c18e9...`) on `@mdn-foundry/engine 0.20.2 @ 82bdc32`.
 *
 * ZERO hybrid packages, ZERO manifest rewrites:
 * 1. Boots the isolated Docker Compose stack (`postgres` + `bootstrap` + `gateway`/`worker`/`indexer`/`edge`)
 *    baked strictly with all 6 unmodified files extracted from `c0fc9db5`.
 * 2. Verifies live PRE-UPGRADE container `/app/solution/implementation.mjs` SHA-256 (`201c18e9...`),
 *    Postgres active release (`definitionDigest = be088f68...`, `preRuntimeId`), `14/14` RBAC,
 *    seeds synthetic `Study`/`ResearchRun`, and executes all PRE-UPGRADE probes (including genuine
 *    unmodified `c0fc9db5` `QueryResearchLabIndex({ asOf })`).
 * 3. Preserves the EXACT SAME isolated Postgres container & volume (`0` DB wipe), rebuilds/replaces
 *    ONLY the runtime containers with P4 HEAD's unmodified 6-file `solution-v3/package`, verifies live
 *    POST-UPGRADE container `/app/solution/implementation.mjs` SHA-256 (`!== 201c18e9...`), Postgres
 *    active release (`postRuntimeId !== preRuntimeId`, release count >= 2, identical Postgres container ID),
 *    `42/42` RBAC, exact PRE vs POST parity on preserved rows, and independent P4 bitemporal `asOf` HTTP 200.
 */
export async function runOfficialMainlineToP4UpgradeProof({
  env,
  unifiedClient,
  baselineCommit = P4_UPGRADE_BASELINE_COMMIT,
}) {
  const {
    DEFAULT_V3_PACKAGE_DIR,
    loadBuiltMondayV3Package,
    verifyRestrictedFunctionsRbac,
  } = await import('../../scripts/install-monday-v3.mjs');
  const { syntheticReplay } = await import('../../solution-v3/tests/cex-replay-fixture.mjs');

  const repoRoot = resolve(HERE, '../..');
  const solutionNextRoot = resolve(repoRoot, 'solution-next');
  const baselineRelPath = `solution-next/p4-baseline-${baselineCommit.slice(0, 8)}-${randomUUID().slice(0, 8)}`;
  const baselineHostDir = resolve(repoRoot, baselineRelPath);
  const targetOrg = 'monday';
  const targetOntology = 'MondayV3';

  const psqlSuper = (sql) => execFileSync(
    'docker',
    ['exec', env.inspect('postgres').Id, 'psql', '-U', 'postgres', '-d', 'monday', '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', sql],
    { encoding: 'utf8' },
  ).trim();
  const readLiveGatewayImplSha = () => {
    const res = env.exec(
      'gateway',
      'node',
      '-e',
      "const c=require('node:crypto'),fs=require('node:fs');console.log(c.createHash('sha256').update(fs.readFileSync('/app/solution/implementation.mjs')).digest('hex'))",
    );
    assert.equal(res.status, 0, `gateway impl digest probe failed: ${res.stderr}`);
    return res.stdout.trim();
  };
  const readActiveDbRelease = () => {
    const row = psqlSuper(
      `SELECT r.definition_digest || '|' || r.runtime_id || '|' || (SELECT count(DISTINCT definition_digest) FROM eigos_monday.releases) FROM eigos_monday.ontology o JOIN eigos_monday.releases r ON r.digest=o.release WHERE o.id='${targetOntology}'`,
    );
    const [definitionDigest, runtimeId, releaseCountStr] = row.split('|');
    return { definitionDigest, runtimeId, releaseCount: Number(releaseCountStr) };
  };

  try {
    // 0. Extract ALL 6 unmodified files from baselineCommit (depth=1 shallow-clone safe, zero manifest rewrite)
    const extracted = extractUnmodifiedBaselinePackage({
      repoRoot,
      baselineCommit,
      destDir: baselineHostDir,
    });
    const p4Manifest = JSON.parse(readFileSync(resolve(DEFAULT_V3_PACKAGE_DIR, 'manifest.json'), 'utf8'));
    const p4ImplSha256 = createHash('sha256')
      .update(readFileSync(resolve(DEFAULT_V3_PACKAGE_DIR, 'implementation.mjs')))
      .digest('hex');
    assert.equal(p4Manifest.implementation.sha256, p4ImplSha256, 'HEAD manifest.implementation.sha256 must match built implementation.mjs');
    assert.notEqual(
      extracted.implementationSha256,
      p4ImplSha256,
      'Unmodified baseline c0fc9db5 implementation.mjs SHA-256 MUST strictly differ from P4 HEAD implementation.mjs SHA-256 (zero hybrid package!)',
    );

    // 1. Boot the isolated stack on GENUINE UNMODIFIED 6-file c0fc9db5 (MondayV3 3.19.0) runtime!
    await env.up({ quiet: true, solution: baselineRelPath });

    const prePostgresId = env.inspect('postgres').Id;
    const preLiveGatewayImplSha = readLiveGatewayImplSha();
    const preDbRelease = readActiveDbRelease();
    assert.equal(
      preLiveGatewayImplSha,
      extracted.implementationSha256,
      'Live PRE-UPGRADE gateway container must execute unmodified c0fc9db5 implementation.mjs bytes',
    );
    assert.equal(
      preDbRelease.definitionDigest,
      extracted.definitionDigest,
      'Live PRE-UPGRADE Postgres active release must match unmodified c0fc9db5 definitionDigest',
    );

    const principalNames = [
      'operator',
      'research-agent',
      'independent-evaluator',
      'trading-operations-agent',
      'market-intelligence-agent',
      'portfolio-risk-agent',
      'strategy-deployment-agent',
    ];
    const principalTokens = Object.fromEntries(
      await Promise.all(principalNames.map(async (p) => [p, await env.token(p)])),
    );
    const mk = (p) => unifiedClient({
      baseUrl: env.base,
      token: principalTokens[p],
      organization: targetOrg,
      ontology: targetOntology,
    });
    const opsClient = mk('trading-operations-agent');
    const mktClient = mk('market-intelligence-agent');
    const resClient = mk('research-agent');
    const evalClient = mk('independent-evaluator');
    const opClient = mk('operator');

    // Verify PRE-UPGRADE live raw_definition is genuine 3.19.0 with ZERO P4 types
    const preDef = await opClient.service('raw_definition', {});
    assert.equal(preDef.version, '3.19.0');
    assert.equal(
      (preDef.objectTypes ?? []).some((o) => o.apiName === 'ResearcherVersion'),
      false,
      'PRE-UPGRADE genuine c0fc9db5 runtime must NOT contain P4 ResearcherVersion',
    );

    // Verify PRE-UPGRADE 14/14 restrictedFunctions RBAC against genuine c0fc9db5 runtime
    const baseLoaded = loadBuiltMondayV3Package(baselineHostDir);
    const baseRbac = await verifyRestrictedFunctionsRbac({
      loaded: baseLoaded,
      opts: { foundryUrl: env.base, org: targetOrg },
      ontologyId: targetOntology,
      getPrincipalClient: async (p) => mk(p),
    });
    assert.equal(baseRbac.ok, true, `Baseline c0fc9db5 RBAC verification failed: ${JSON.stringify(baseRbac)}`);
    assert.equal(baseRbac.probesExecuted, 14);
    assert.equal(baseRbac.denied403Verified, 14);

    // 1b. Seed real synthetic Study + ResearchRun on GENUINE c0fc9db5 (3.19.0) and record PRE-UPGRADE behavior!
    const replayFixture = syntheticReplay('bybit_linear', false, 2);
    await evalClient.apply('RegisterProtectedWindowBoundary', replayFixture.boundary.actionInput);
    await resClient.apply('CreateStudy', replayFixture.studyPayload);
    await resClient.apply('RegisterValidationSplit', replayFixture.split);
    await resClient.apply('AdvanceStudyState', { study: replayFixture.study, toState: 'Planning' });
    await resClient.apply('AdvanceStudyState', { study: replayFixture.study, toState: 'AwaitingPlanApproval' });
    await evalClient.apply('AdvanceStudyState', { study: replayFixture.study, toState: 'Executing' });
    await resClient.apply('RequestCexReplay', replayFixture.request);
    await opClient.apply('ApproveResearchRun', replayFixture.approval);
    await resClient.apply('RecordCexReplayResult', replayFixture.result);

    const missingRunId = 'gov:run:p4-upgrade-probe-missing';
    const missingDecisionId = 'gov:dec:p4-upgrade-probe-missing';
    const missingReportId = 'src:eval:p4-upgrade-probe-missing';
    const labAsOfProbeTs = new Date().toISOString();

    const probeMainline319Surface = async (phaseLabel) => {
      const replayPositive = await resClient.call('InspectCexReplay', { runId: replayFixture.run.id });
      const replayNegative = await resClient.call('InspectCexReplay', { runId: missingRunId });
      await assert.rejects(
        opsClient.apply('RequestCexReplay', {
          study: replayFixture.study,
          requestJson: '{}',
          engineSha256: 'a'.repeat(64),
          arm: 'unguided_control',
          variable: 'baseline',
        }),
        (err) => err.status === 403,
        `${phaseLabel}: unauthorized trading-operations-agent must receive HTTP 403 on RequestCexReplay`,
      );
      const dummyForwardPrecommit = {
        study: replayFixture.study,
        replicationStudyId: replayFixture.studyId,
        directiveId: 'gov:dir:p4-upgrade-probe-none',
        engineSha256: 'a'.repeat(64),
        selectionDigest: 'b'.repeat(64),
        controlJson: '{}',
        guidedJson: '{}',
        replicationSplitId: 'gov:split:p4-upgrade-probe-none',
        splitRole: 'train',
      };
      const dummyForwardVerify = {
        run: replayFixture.run,
        replicationDigest: 'a'.repeat(64),
        auditDigest: 'b'.repeat(64),
        permits: [1, 2, 3, 4].map((i) => ({ runId: `gov:run:p4-probe-${i}`, permitSha256: String(i).repeat(64) })),
      };
      for (const client of [opsClient, evalClient]) {
        await assert.rejects(
          client.apply('PrecommitForwardReplication', dummyForwardPrecommit),
          (err) => err.status === 403,
          `${phaseLabel}: unauthorized principal must receive HTTP 403 on PrecommitForwardReplication`,
        );
      }
      for (const client of [opsClient, resClient]) {
        await assert.rejects(
          client.apply('VerifyForwardReplicationInputs', dummyForwardVerify),
          (err) => err.status === 403,
          `${phaseLabel}: unauthorized principal must receive HTTP 403 on VerifyForwardReplicationInputs`,
        );
      }
      const compareRuns = await resClient.call('CompareResearchRuns', { studyId: replayFixture.studyId });
      const replication = await evalClient.call('InspectResearchReplication', { runId: replayFixture.run.id });
      const decision = await resClient.call('InspectResearchDecision', { decisionId: missingDecisionId });
      const evalReport = await resClient.call('InspectEvaluationReport', { reportId: missingReportId });
      const labIndexNoAsOfRes = await resClient.call('QueryResearchLabIndex', {});
      const labIndexNoAsOfEval = await evalClient.call('QueryResearchLabIndex', {});

      // Explicitly probe QueryResearchLabIndex({ asOf }) pre & post upgrade — never disguise `{}` as historical acceptance!
      let labIndexWithAsOf;
      try {
        const res = await resClient.call('QueryResearchLabIndex', { asOf: labAsOfProbeTs });
        const study = res.studies.find(row => row.studyId === replayFixture.studyId);
        labIndexWithAsOf = { ok: true, status: 200, studyId: study?.studyId, state: study?.state };
      } catch (err) {
        labIndexWithAsOf = {
          ok: false,
          status: err?.status ?? null,
          error: err?.body?.error ?? err?.message ?? String(err),
        };
      }
      return {
        replayPositive,
        replayNegative,
        compareRuns,
        replication,
        decision,
        evalReport,
        labIndexNoAsOfResTotal: labIndexNoAsOfRes?.summary?.totalStudies,
        labIndexNoAsOfEvalTotal: labIndexNoAsOfEval?.summary?.totalStudies,
        labIndexWithAsOf,
      };
    };

    const preUpgrade = await probeMainline319Surface('pre-upgrade-genuine-c0fc9db5');
    assert.equal(preUpgrade.replayPositive.runId, replayFixture.run.id);
    assert.equal(preUpgrade.replayPositive.status, 'completed');
    assert.equal(preUpgrade.replayNegative.runId, missingRunId);
    assert.equal(preUpgrade.replayNegative.status, 'blocked');
    assert.equal(preUpgrade.compareRuns.status, 'ok');
    assert.equal(preUpgrade.compareRuns.runs.length, 1);
    assert.equal(preUpgrade.compareRuns.runs[0].realizedPnlUsd, replayFixture.receipt.realizedPnlUsd);
    assert.equal(preUpgrade.replication.adopted, false);
    assert.equal(preUpgrade.replication.consumed, false);
    assert.equal(preUpgrade.replication.verdict, 'inconclusive');
    assert.equal(preUpgrade.replication.feedbackEligible, false);
    assert.equal(preUpgrade.decision.status, 'unavailable');
    assert.equal(preUpgrade.evalReport.status, 'unavailable');
    assert.ok(preUpgrade.labIndexNoAsOfResTotal >= 1, 'Pre-upgrade genuine c0fc9db5 QueryResearchLabIndex({}) must see seeded Study');
    assert.equal(preUpgrade.labIndexNoAsOfEvalTotal, preUpgrade.labIndexNoAsOfResTotal);
    assert.equal(
      preUpgrade.labIndexWithAsOf.status,
      409,
      'GENUINE unmodified c0fc9db5 runtime QueryResearchLabIndex({ asOf }) empirically returns HTTP 409 on non-bitemporal Study (recorded separately, never masked)',
    );
    assert.match(preUpgrade.labIndexWithAsOf.error, /bitemporal: true on ObjectType Study/);

    // 2. TRUE SAME-POSTGRES IN-PLACE RUNTIME SWITCH to P4 HEAD's unmodified 6-file solution-v3/package (0 DB wipe!)
    await env.up({ quiet: true, solution: 'solution-v3/package' });

    const postPostgresId = env.inspect('postgres').Id;
    assert.equal(
      postPostgresId,
      prePostgresId,
      'Postgres container ID MUST stay identical across in-place runtime upgrade (0 DB wipe!)',
    );
    const postLiveGatewayImplSha = readLiveGatewayImplSha();
    const postDbRelease = readActiveDbRelease();
    assert.equal(
      postLiveGatewayImplSha,
      p4ImplSha256,
      'Live POST-UPGRADE gateway container must execute P4 HEAD unmodified implementation.mjs bytes',
    );
    assert.notEqual(
      postLiveGatewayImplSha,
      preLiveGatewayImplSha,
      'Live POST-UPGRADE runtime implementation digest MUST strictly differ from live PRE-UPGRADE c0fc9db5 digest',
    );
    assert.equal(
      postDbRelease.definitionDigest,
      p4Manifest.definitionDigest,
      'Live POST-UPGRADE Postgres active release must match P4 HEAD definitionDigest',
    );
    assert.notEqual(
      postDbRelease.runtimeId,
      preDbRelease.runtimeId,
      'Live POST-UPGRADE runtime_id MUST strictly differ from PRE-UPGRADE c0fc9db5 runtime_id',
    );
    assert.ok(
      postDbRelease.releaseCount >= 2,
      `Immutable Postgres release ledger must retain both baseline c0fc9db5 and upgraded P4 releases (found ${postDbRelease.releaseCount})`,
    );

    // Verify POST-UPGRADE 42/42 restrictedFunctions RBAC against live upgraded P4 runtime
    const p4Loaded = loadBuiltMondayV3Package(DEFAULT_V3_PACKAGE_DIR);
    const p4Rbac = await verifyRestrictedFunctionsRbac({
      loaded: p4Loaded,
      opts: { foundryUrl: env.base, org: targetOrg },
      ontologyId: targetOntology,
      getPrincipalClient: async (p) => mk(p),
    });
    assert.equal(p4Rbac.ok, true, `Post-upgrade P4 RBAC verification failed: ${JSON.stringify(p4Rbac)}`);
    assert.equal(p4Rbac.probesExecuted, 42);
    assert.equal(p4Rbac.denied403Verified, 42);

    // 3. Verify live HTTP 403 on P4 & P3 restricted functions for unauthorized principals & exact PRE vs POST upgrade parity!
    await assert.rejects(
      opsClient.call('QueryResearcherImprovementStatus', { family: 'r28_synth', asOf: '2026-07-16T00:00:00.000Z' }),
      (err) => err.status === 403,
    );
    await assert.rejects(
      opsClient.call('ResolveActiveResearcherVersion', { family: 'r28_synth', asOf: '2026-07-16T00:00:00.000Z' }),
      (err) => err.status === 403,
    );
    await assert.rejects(
      opsClient.call('QueryFactorFactoryStatus', { datasetFamily: 'r28', asOf: '2026-07-16T00:00:00.000Z' }),
      (err) => err.status === 403,
    );
    await assert.rejects(
      resClient.call('CanRegisterResearcherVersion', {}),
      (err) => err.status === 403,
    );
    await assert.rejects(
      resClient.call('CanRecordImprovementDecision', {}),
      (err) => err.status === 403,
    );
    await assert.rejects(
      evalClient.call('CanRecordResearchTrajectory', {}),
      (err) => err.status === 403,
    );

    // Verify upgraded live definition retains 3.19.0 Research Lab (#180), Evidence/Decision (#185), ResearchRun (#187), Replication (#188), Forward Replication (#191), 3.12.0 Polymarket structs + P4 types!
    const upgradedDef = await opClient.service('raw_definition', {});
    assert.equal(upgradedDef.version, '3.20.2');
    const pmStruct = (upgradedDef.structTypes ?? []).find((s) => s.apiName === 'PredictionMetricsSpec');
    assert.ok(pmStruct, 'Upgraded ontology must preserve 3.12.0 PredictionMetricsSpec');
    const faStruct = (upgradedDef.structTypes ?? []).find((s) => s.apiName === 'ForecastAssessmentSpec');
    assert.ok(faStruct?.fields?.pitForwardOnly && faStruct?.fields?.sourceCitationsJson && faStruct?.fields?.riskCritiqueJson, 'Upgraded ontology must preserve 3.12.0 ForecastAssessmentSpec PIT social intel fields');
    const studyType = (upgradedDef.objectTypes ?? []).find((o) => o.apiName === 'Study');
    assert.ok(
      studyType?.properties?.studySlug && studyType?.properties?.stageKey && studyType?.properties?.falsifiableHypothesis && studyType?.properties?.screeningSpecDigest && studyType?.properties?.budgetCapJson,
      'Upgraded ontology must preserve 3.13.0 Research Lab Study fields',
    );
    assert.ok(
      studyType?.properties?.cexReplayStatus && studyType?.properties?.cexReplayRequestJson && studyType?.properties?.cexReplayReceiptJson,
      'Upgraded ontology must preserve 3.14.0+ CEX Replay Study fields',
    );
    assert.ok((upgradedDef.objectTypes ?? []).some((o) => o.apiName === 'ResearchRun'), 'Upgraded ontology must preserve 3.17.0 ResearchRun objectType');
    assert.equal((upgradedDef.linkTypes ?? []).some((l) => l.apiName === 'StudyParentStudy'), true, 'Upgraded ontology must preserve bounded StudyParentStudy link');
    assert.equal((upgradedDef.linkTypes ?? []).some((l) => l.apiName === 'ResearchRunStudy'), true, 'Upgraded ontology must preserve bounded ResearchRunStudy link');
    for (const act of [
      'ApplyStudyPlanScenario', 'UpdateStudyPlan', 'RequestCexReplay', 'ApproveResearchRun', 'RecordCexReplayResult',
      'FreezeResearchReplication', 'AttestResearchReplication', 'PrecommitForwardReplication', 'VerifyForwardReplicationInputs',
    ]) {
      assert.equal((upgradedDef.actionTypes ?? []).some((a) => a.apiName === act), true, `Upgraded ontology must preserve ${act} action`);
    }
    for (const fn of ['CanPrecommitForwardReplication', 'CanVerifyForwardReplicationInputs']) {
      assert.equal((upgradedDef.functionTypes ?? []).some((f) => f.apiName === fn), true, `Upgraded ontology must preserve ${fn} guard`);
    }
    const rvType = (upgradedDef.objectTypes ?? []).find((o) => o.apiName === 'ResearcherVersion');
    assert.ok(rvType && rvType.bitemporal === true && !rvType.properties?.statusLedgerJson, 'Upgraded ontology must expose bitemporal ResearcherVersion without statusLedgerJson');
    assert.equal((upgradedDef.linkTypes ?? []).some((l) => l.apiName === 'ResearcherVersionParent'), false, 'Upgraded ontology must not add ResearcherVersionParent link');

    // Re-probe ALL 6 mainline 3.19.0 interfaces POST-UPGRADE against preserved Postgres rows and assert exact parity!
    const postUpgrade = await probeMainline319Surface('post-upgrade-p4');
    assert.deepEqual(postUpgrade.replayPositive, preUpgrade.replayPositive);
    assert.deepEqual(postUpgrade.replayNegative, preUpgrade.replayNegative);
    assert.deepEqual(postUpgrade.compareRuns, preUpgrade.compareRuns);
    assert.deepEqual(postUpgrade.replication, preUpgrade.replication);
    assert.deepEqual(postUpgrade.decision, preUpgrade.decision);
    assert.deepEqual(postUpgrade.evalReport, preUpgrade.evalReport);
    assert.equal(postUpgrade.labIndexNoAsOfResTotal, preUpgrade.labIndexNoAsOfResTotal);
    assert.equal(postUpgrade.labIndexNoAsOfEvalTotal, preUpgrade.labIndexNoAsOfEvalTotal);
    assert.equal(postUpgrade.labIndexWithAsOf.status, 200, postUpgrade.labIndexWithAsOf.error);
    assert.equal(postUpgrade.labIndexWithAsOf.studyId, replayFixture.studyId);
    assert.equal(postUpgrade.labIndexWithAsOf.state, 'Executing');

    // Explicit P4 bitemporal asOf historical proof POST-UPGRADE (proves P4 historical queries succeed independently of QueryResearchLabIndex({ asOf })!)
    const upgFamily = 'p4_upgrade_bitemp_probe';
    const upgVerId = 'gov:researcher:p4-upgrade-probe:v0';
    const upgPolJson = canonicalJsonBoundary(SYNTH_POLICIES.v0);
    await evalClient.apply('RegisterResearcherVersion', {
      versionId: upgVerId,
      title: 'Post-Upgrade Bitemporal Probe v0',
      family: upgFamily,
      status: 'active',
      policySpecJson: upgPolJson,
      configDigest: computeResearcherConfigDigest(upgPolJson),
      codeCommitSha: 'a'.repeat(40),
      codeDigest: 'b'.repeat(64),
      addressedDirectiveRefsJson: '[]',
      feedbackLineageJson: JSON.stringify({
        datasetFamily: replayFixture.studyPayload.datasetFamily,
        isBaselineZeroPriorFeedback: true,
        studyRefs: [],
        factoryRunRefs: [],
        evaluationReportRefs: [],
        directiveRefs: [],
        consumedIntervals: [],
      }),
      createdAt: '2026-06-21T00:00:00.000Z',
      knownAt: '2026-06-21T00:00:00.000Z',
      effectiveAt: '2026-06-21T00:00:00.000Z',
      updatedAt: '2026-06-21T00:00:00.000Z',
    });
    const upgActive = await resClient.call('ResolveActiveResearcherVersion', {
      family: upgFamily,
      asOf: '2026-06-22T00:00:00.000Z',
    });
    assert.equal(upgActive.versionId, upgVerId);
    assert.equal(upgActive.status, 'active');
    const upgStatus = await evalClient.call('QueryResearcherImprovementStatus', {
      family: upgFamily,
      asOf: '2026-06-22T00:00:00.000Z',
    });
    assert.equal(upgStatus.activeVersion?.versionId, upgVerId);

    // Verify existing 3.12.0 Polymarket, P0-P3, AlphaPilot & NBA Shock queries remain callable (HTTP 200) post-upgrade
    const shockCheck = await opClient.call('InspectPreGameShockOpportunities', { asOf: '2026-12-26T22:00:00.000Z' });
    assert.equal(shockCheck.schema, 'monday.v3.pregame_shock_discovery.v1');
    const apCheck = await resClient.call('QueryHistoricalDataSources', { asOf: '2026-12-26T22:00:00.000Z' });
    assert.equal(apCheck.governanceOnly, true);
    const predDirCheck = await resClient.call('InspectPredictionResearchDirectives', {});
    assert.equal(typeof predDirCheck.activePredictionDirectiveCount, 'number');
    const combCheck = await mktClient.call('ScanCombinatorialPredictionOpportunities', { asOf: '2026-12-26T22:00:00.000Z' });
    assert.ok(Array.isArray(combCheck.opportunities));

    // Verify R28 study evidence (#178) remains intact in V3 repository layout
    const studiesEvidence = JSON.parse(
      readFileSync(resolve(dirname(fileURLToPath(import.meta.url)), '../../evidence/2026-12-studies.json'), 'utf8'),
    );
    const r28EvidencePresent = JSON.stringify(studiesEvidence).includes('r28');
    assert.equal(r28EvidencePresent, true, 'R28 Bybit study evidence (#178) must remain intact');

    return {
      schema: 'monday.v3.p4_upgrade_from_c0fc9db5_319_proof.v2',
      baselineCommit,
      baselineVersion: extracted.version,
      baselineDefinitionDigest: extracted.definitionDigest,
      baselineImplSha256: extracted.implementationSha256,
      baselineFileDigests: extracted.fileDigests,
      baselinePackageUnmodifiedVerified: true,
      preUpgradeLiveImplSha256: preLiveGatewayImplSha,
      postUpgradeLiveImplSha256: postLiveGatewayImplSha,
      preUpgradeRuntimeId: preDbRelease.runtimeId,
      postUpgradeRuntimeId: postDbRelease.runtimeId,
      samePostgresContainerVerified: postPostgresId === prePostgresId,
      immutableReleaseLedgerCount: postDbRelease.releaseCount,
      upgradedVersion: upgradedDef.version,
      upgradedDefinitionDigest: postDbRelease.definitionDigest,
      upgradeAction: 'in-place-runtime-switch-same-postgres',
      baselineRbacProbes403: `${baseRbac.denied403Verified}/${baseRbac.probesExecuted}`,
      upgradedRbacProbes403: `${p4Rbac.denied403Verified}/${p4Rbac.probesExecuted}`,
      prePostParityVerified: {
        inspectCexReplayPositiveAndNegative: true,
        forwardReplicationRbac403: true,
        compareResearchRuns: true,
        inspectResearchReplication: true,
        inspectResearchDecision: true,
        inspectEvaluationReport: true,
        queryResearchLabIndexNoAsOf: true,
        queryResearchLabIndexWithAsOfBaselineStatus: preUpgrade.labIndexWithAsOf.status,
        queryResearchLabIndexWithAsOfPostUpgradeStatus: postUpgrade.labIndexWithAsOf.status,
      },
      p4BitemporalAsOfIndependentVerified: true,
      researchLab313PreservedVerified: true,
      cexReplayAndResearchRun317PreservedVerified: true,
      researchReplication318PreservedVerified: true,
      forwardReplication319PreservedVerified: true,
      r28EvidencePreservedVerified: true,
      polymarket312PreservedVerified: true,
      zeroRegressionsVerified: true,
    };
  } finally {
    rmSync(baselineHostDir, { recursive: true, force: true });
    if (existsSync(solutionNextRoot) && readdirSync(solutionNextRoot).length === 0) {
      rmSync(solutionNextRoot, { recursive: true, force: true });
    }
  }
}

export const runOfficialMainline4f1df458ToP4UpgradeProof = runOfficialMainlineToP4UpgradeProof;
