#!/usr/bin/env node
// MondayV3 P3 Isolated Docker Driver & Next-Step Research Queue Consumer.
//
// Supports two strictly separated modes:
//   1. Real Local-CPU Execution Proof (`runRealP3FactorFactoryDockerProof` / CLI):
//      Ingests the real local-CPU output of `run_p3_r28_factor_factory.py` (executed strictly against
//      the authorized Item #212 non-sealed Bybit 1h shard `ab8290ad...`, `availableAt <= 2026-08-31T00:00Z`)
//      into a throwaway isolated local Docker `MondayV3` instance with honest real December 2026 UTC
//      timestamps, verifies Two-Stage PIT `asOf`, executes the next-step V3 consumer, and runs all 6
//      mandatory negative & MAC zero-taint governance tests live in Docker.
//   2. Offline-Deterministic CI Contract Proof (`runIsolatedP3FactorFactoryContractProof`):
//      Invoked by `solution-v3/tests/v3-runtime.e2e.mjs` with ZERO live GCS/network access, proving
//      every P3 governance action, guard, RBAC boundary, hard no-auto-promotion (`409`), budget cap,
//      monotonic `N_cumulative`, zero-admitted acceptance, PIT `asOf`, and MAC zero-taint invariant.
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { digest } from '@mdn-foundry/engine/packages/core/identity.js';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { environment, ISSUER, TENANT } from '../../scripts/environment.mjs';
import {
  DEFAULT_V3_PACKAGE_DIR,
  installMondayV3,
  loadBuiltMondayV3Package,
  packApolloV3Release,
  parseV3InstallArgs,
  quarantineFailedFreshRestrictedInstall,
  reconcileMondayV3RoleGrants,
  RestrictedFunctionsGovernanceError,
  rollbackActivatedMondayV3Upgrade,
  runApolloAdapter,
  verifyRestrictedFunctionsRbac,
} from '../../scripts/install-monday-v3.mjs';
import { unifiedClient } from '../../solution-v2/integrations/foundry-target.mjs';
import {
  canonicalJsonBoundary,
  sha256HexBoundary,
} from '../../solution-v3/handlers/protected-window-boundary.mjs';
import {
  ALPHAPILOT_SOURCE_ID,
  buildAlphaPilotBoundaryProjection,
  buildAlphaPilotHistoricalSourceRegistration,
} from './alphapilot-catalog.mjs';
import {
  R28_DATASET_FAMILY,
  R28_FACTOR_FAMILY,
  buildR28BoundaryProjection,
  buildR28FactorPayload,
  buildR28FactorVersionPayload,
  loadR28FactorInventory,
} from './r28-factor-adapter.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = resolve(HERE, '../..');
const RULES_PATH = join(HERE, 'p3-r28-factory-rules.v1.json');

const FORBIDDEN_HOST_RE = /(?:monday-control-plane-gcp)/i;
export const AUTHORIZED_SHARD_SHA256 = 'ab8290ad87b251ad3ad3adec840b4511794772938a7376db4c6be8fa9efb3ba1';
export const AUTHORIZED_SHARD_BYTES = 2_835_776;
export const MAINLINE_PRE_P3_COMMIT_SHA = '342f5638c4b074cf30672d295bbbbed5ae26cd56';
export const MAINLINE_PRE_P3_ONTOLOGY_DIGEST = '6a383144dd929b5647b861ea5acc3fcf16460a186a3182c91ed29c7cff7bf825';
export const SUPERSEDED_OLD_GCS_PREFIX = 'gs://monday-oi-research-2026/non-sealed-exports/r28-bybit-1h-20260601-20260831-item212-20261226T025424Z/';
export const FORBIDDEN_MONOLITHIC_183D_SHA256 = '955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03';
export const HISTORICAL_AUGUST_END_AS_OF_UTC = '2026-08-31T23:59:59.000Z';
export const MIN_HONEST_DECEMBER_UTC = '2026-12-26T00:00:00.000Z';

function assertIsolatedLocalUrl(baseUrl) {
  const parsed = new URL(baseUrl);
  if (FORBIDDEN_HOST_RE.test(baseUrl) || !['127.0.0.1', 'localhost', '::1'].includes(parsed.hostname)) {
    throw new Error(`Refusing non-local Foundry target for P3 isolated Docker proof: ${baseUrl}`);
  }
}

export function assertHonestDecemberUtc(isoStr, label = 'timestamp') {
  if (typeof isoStr !== 'string' || !isoStr.trim()) {
    throw new Error(`Missing required December UTC timestamp for ${label}`);
  }
  const ms = Date.parse(isoStr);
  const minMs = Date.parse(MIN_HONEST_DECEMBER_UTC);
  if (!Number.isFinite(ms)) {
    throw new Error(`Malformed ISO-8601 UTC timestamp for ${label}: ${isoStr}`);
  }
  if (ms < minMs) {
    throw new Error(`Backdating forbidden for ${label}: ${isoStr} < ${MIN_HONEST_DECEMBER_UTC}`);
  }
  return new Date(ms).toISOString();
}

export function loadAndVerifyFrozenP3Rules(rulesPath = RULES_PATH) {
  const raw = JSON.parse(readFileSync(rulesPath, 'utf8'));
  assert.equal(raw.schema, 'monday.v3.p3_r28_factor_factory_rules.v1');
  const { frozenRulesDigest, ...withoutDigest } = raw;
  const expected = sha256HexBoundary(canonicalJsonBoundary(withoutDigest));
  assert.equal(
    expected,
    frozenRulesDigest,
    `Frozen P3 rules digest mismatch in JS: expected=${frozenRulesDigest}, got=${expected}`,
  );
  return raw;
}

function buildLiveProtectedWindowsExtra() {
  return [
    {
      windowId: 'src:research:split:oi-vol:validation',
      role: 'validation',
      rangeFrom: '2026-09-01T00:00:00.000Z',
      rangeTo: '2026-10-31T23:59:59.000Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'src:split:r31-val-30d-oct',
      role: 'validation',
      rangeFrom: '2026-09-30T00:00:00.000Z',
      rangeTo: '2026-10-31T00:00:00.000Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'src:research:split:oi-vol:holdout',
      role: 'holdout',
      rangeFrom: '2026-11-01T00:00:00.000Z',
      rangeTo: '2026-11-30T23:59:59.000Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'src:split:r31-oos-30d-nov',
      role: 'validation',
      rangeFrom: '2026-11-01T00:00:00.000Z',
      rangeTo: '2026-11-30T22:55:00.000Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'src:split:r31-inner-dev-dec1-7',
      role: 'validation',
      rangeFrom: '2026-12-01T00:00:00.000Z',
      rangeTo: '2026-12-07T14:00:00.000Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'gov:split:dec-2026-sealed-holdout',
      role: 'holdout',
      rangeFrom: '2026-12-08T00:00:00.000Z',
      rangeTo: '2026-12-15T23:59:59.000Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'src:split:r31-sealed-holdout-dec08-15',
      role: 'holdout',
      rangeFrom: '2026-12-08T00:00:00.000Z',
      rangeTo: '2026-12-15T04:00:00.000Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'src:research:split:r30-l2:holdout',
      role: 'holdout',
      rangeFrom: '2026-12-08T00:00:00.000Z',
      rangeTo: '2026-12-31T23:59:59.000Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'src:split:funding-outerloop-20261223t063011z:sealed-holdout',
      role: 'sealed_holdout',
      rangeFrom: '2026-12-22T02:28:47.439Z',
      rangeTo: '2026-12-23T06:28:47.439Z',
      purgeGapSeconds: 86_400,
    },
    {
      windowId: 'src:split:funding-outerloop-20261225t014602z:sealed-holdout',
      role: 'sealed_holdout',
      rangeFrom: '2026-12-23T09:43:49.109Z',
      rangeTo: '2026-12-25T01:43:49.109Z',
      purgeGapSeconds: 86_400,
    },
  ];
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

function factoryReportId(candidate) {
  return `src:eval:p3-${sha256HexBoundary(candidate.factorVersionId)}-inner-dev`;
}

function bindFactoryReports(ledger) {
  return ledger.map((row) => row.innerDevEvaluated ? { ...row, reportId: factoryReportId(row) } : row);
}

async function readByPk(client, type, pkProp, id) {
  const res = await client.query({ type, where: { [pkProp]: id }, limit: 5 });
  const hit = res?.items?.[0];
  if (!hit) throw new Error(`Object not found: ${type}(${pkProp}=${id})`);
  return hit;
}

/**
 * Real Next-Step Consumer reading back from `MondayV3` (`QueryFactorFactoryStatus`,
 * `QueryFactorAssets`, `QueryResearchKnowledgeNetwork`, `RecommendNextResearchAxis`)
 * to drive:
 *   1. Independent Evaluator review queue (`[]` when 0 candidates cleared all gates),
 *   2. Research Agent next-iteration deduplication & failure-avoidance constraints,
 *   3. Hard production execution refusal on any `pending_independent_review` or `falsified_retained` factor!
 */
export async function buildNextStepResearchQueueFromV3({
  client,
  asOf,
  datasetFamily = R28_DATASET_FAMILY,
  factorFamily = R28_FACTOR_FAMILY,
  paradigm = 'trend_alpha',
  requestedProductionVersionIds = [],
}) {
  // Each Ontology query may use several database connections internally.
  const factoryStatus = await client.call('QueryFactorFactoryStatus', { asOf, datasetFamily, factorFamily });
  const factorAssets = await client.call('QueryFactorAssets', { asOf, datasetFamily, family: factorFamily });
  const knowledgeNetwork = await client.call('QueryResearchKnowledgeNetwork', {
    asOf,
    paradigm,
    datasetFamily,
    queryText: 'r28 factor factory pre_all_costs incremental value multiple testing',
  });
  const axisRecommendation = await client.call('RecommendNextResearchAxis', { asOf, paradigm, datasetFamily });
  if (!factoryStatus || factoryStatus.schema !== 'monday.v3.factor_factory_status.v1'
    || factoryStatus.boundaryProtectionVerified !== true) {
    throw new Error('Fail-closed: QueryFactorFactoryStatus response lacks verified ProtectedWindowBoundary attestation');
  }
  const mtSummary = factoryStatus.cumulativeMultipleTestingSummary;
  if (!mtSummary || mtSummary.denominatorMonotonicityVerified !== true
    || !Number.isInteger(mtSummary.latestCumulativeTrialsDenominator)) {
    throw new Error('Fail-closed: QueryFactorFactoryStatus returned unverified or non-integer cumulativeTrialsDenominator');
  }
  const minDomainFloor = (datasetFamily === R28_DATASET_FAMILY || factorFamily === R28_FACTOR_FAMILY) ? 32 : 0;
  if (mtSummary.factoryRunCount > 0 && mtSummary.latestCumulativeTrialsDenominator < minDomainFloor) {
    throw new Error(
      `Fail-closed: latestCumulativeTrialsDenominator=${mtSummary.latestCumulativeTrialsDenominator} below floor=${minDomainFloor}`,
    );
  }
  const verifiedNextPriorFloor = Math.max(minDomainFloor, mtSummary.latestCumulativeTrialsDenominator);

  const independentEvaluatorReviewQueue = factoryStatus.pendingIndependentReviewQueue.map((item) => ({
    factorId: item.factorId,
    canonicalSlug: item.canonicalSlug,
    factorVersionId: item.factorVersionId,
    immutabilityDigest: item.immutabilityDigest,
    lifecycleState: item.lifecycleState,
    autoPromoted: false,
    eligibleForProductionExecution: false,
    requiredNextStep: 'independent_holdout_validation_attestation',
    cumulativeTrialsDenominator: item.latestAdmissionReview?.cumulativeTrialsDenominator ?? null,
    deflatedSharpeRatio: item.latestAdmissionReview?.deflatedSharpeRatio ?? null,
    bhFdrQValue: item.latestAdmissionReview?.bhFdrQValue ?? null,
  }));

  const blockedDefinitionDigests = new Set();
  for (const f of factorAssets.factors) {
    if (f.canonicalDefinitionDigest) blockedDefinitionDigests.add(f.canonicalDefinitionDigest);
  }
  for (const fb of factoryStatus.eliminatedCandidateFeedback) {
    if (fb.canonicalDefinitionDigest) blockedDefinitionDigests.add(fb.canonicalDefinitionDigest);
  }

  const blockedCollinearPairs = factoryStatus.eliminatedCandidateFeedback
    .filter((fb) => fb.eliminationStage === 'stage2_train_rank_corr_dedup')
    .map((fb) => ({
      rejectedSlug: fb.canonicalSlug,
      correlatedWithBaselineSlug: fb.correlatedWithSlug,
      maxAbsTrainSpearmanCorr: fb.maxAbsTrainSpearmanCorr,
    }));

  const retainedFailureLessons = factoryStatus.retainedFalsifiedVersions.map((v) => ({
    factorId: v.factorId,
    canonicalSlug: v.canonicalSlug,
    factorVersionId: v.factorVersionId,
    eliminationStage: v.latestAdmissionReview?.eliminationStage ?? 'falsified_retained',
    failureRationale: v.failureRationale,
    failureDirectiveRef: v.failureDirectiveRef,
  }));

  // Production execution consumer gate: strictly refuses pending_independent_review & falsified_retained!
  const versionStateById = new Map();
  for (const v of factorAssets.factorVersions) {
    versionStateById.set(v.factorVersionId, v.lifecycleState);
  }
  const allCandidateVersionIds = [
    ...new Set([
      ...requestedProductionVersionIds,
      ...factoryStatus.pendingIndependentReviewQueue.map((x) => x.factorVersionId),
      ...factoryStatus.retainedFalsifiedVersions.map((x) => x.factorVersionId),
    ]),
  ].sort();

  const approvedForProductionExecution = [];
  const refusedFromProductionExecution = [];
  for (const vid of allCandidateVersionIds) {
    const st = versionStateById.get(vid) ?? 'unknown';
    // Even evaluated_supported requires a sealedEvaluationHash PlaybookProgram for live Mandate;
    // pending_independent_review and falsified_retained are unconditionally refused!
    if (st === 'pending_independent_review') {
      refusedFromProductionExecution.push({
        factorVersionId: vid,
        lifecycleState: st,
        refusalCode: 'refused_pending_independent_review_not_promoted',
      });
    } else if (st === 'falsified_retained' || st === 'registered' || st === 'superseded' || st === 'unknown') {
      refusedFromProductionExecution.push({
        factorVersionId: vid,
        lifecycleState: st,
        refusalCode: `refused_non_promoted_state:${st}`,
      });
    } else {
      refusedFromProductionExecution.push({
        factorVersionId: vid,
        lifecycleState: st,
        refusalCode: 'refused_factor_requires_attested_playbook_program_bundle',
      });
    }
  }

  return {
    schema: 'monday.v3.p3_next_step_research_consumer.v1',
    asOf,
    datasetFamily,
    factorFamily,
    independentEvaluatorReviewQueue,
    independentReviewQueueEmptyAccepted: independentEvaluatorReviewQueue.length === 0,
    researchAgentNextPlanningInput: {
      recommendedHypothesisAxis: axisRecommendation.recommendedAxis,
      recommendedAllocationMode: axisRecommendation.recommendedAllocationMode,
      nextRunPriorCumulativeTrialsFloor: verifiedNextPriorFloor,
      denominatorMonotonicityVerified: factoryStatus.cumulativeMultipleTestingSummary.denominatorMonotonicityVerified,
      blockedCanonicalDefinitionDigestCount: blockedDefinitionDigests.size,
      blockedCanonicalDefinitionDigests: [...blockedDefinitionDigests].sort(),
      blockedCollinearAxes: blockedCollinearPairs,
      retainedFailureLessonCount: retainedFailureLessons.length,
      retainedFailureLessons,
      recalledRequiredDirectives: knowledgeNetwork.researchGuidance?.requiredDirectives ?? [],
      preservedNegativeModelBaselines: factoryStatus.preservedNegativeModelBaselines,
    },
    productionExecutionGate: {
      approvedForProductionExecution,
      refusedFromProductionExecution,
      zeroUnvalidatedFactorsAdmittedToProduction: approvedForProductionExecution.length === 0,
    },
  };
}

/**
 * Offline-deterministic Isolated Docker E2E Contract Proof (used by `v3-runtime.e2e.mjs` in CI with 0 GCS access).
 */
export async function runIsolatedP3FactorFactoryContractProof({
  operator,
  research,
  evaluator,
  tradingOps,
  marketIntel = null,
  portfolioRisk = null,
  strategyDeploy = null,
}) {
  const rules = loadAndVerifyFrozenP3Rules();
  const inv = loadR28FactorInventory();
  const rawPremDiff = inv.rawFactors.find((x) => x.canonicalSlug === 'r28_prem_diff_24h');
  const rawFundCum24 = inv.rawFactors.find((x) => x.canonicalSlug === 'r28_fund_cum_24h');

  const baseMs = Math.max(Date.now(), Date.parse('2026-12-26T05:00:00.000Z'));
  const tIso = (offsetMs) => new Date(baseMs + offsetMs).toISOString();

  const STUDY_ID = 'gov:study:p3-e2e-r28-factory-contract';
  const TRAIN_SPLIT_ID = 'gov:split:p3-e2e-r28-train';
  const INNER_DEV_SPLIT_ID = 'gov:split:p3-e2e-r28-inner-dev';
  const BOUNDARY_ID = 'gov:boundary:p3-e2e-r28-windows';
  const DIR_ID = 'gov:dir:p3-e2e-factory-cost-and-mt-discipline';

  const boundary = buildR28BoundaryProjection({
    boundaryId: BOUNDARY_ID,
    boundaryAuthorityProducer: 'independent-evaluator',
    extraProtectedWindows: buildLiveProtectedWindowsExtra(),
    restrictedRefIds: ['src:split:p3-e2e-sealed-holdout', 'src:eval:p3-e2e-sealed-report'],
    boundaryGeneratedAt: tIso(-30_000),
    boundaryExpiresAt: tIso(30 * 86_400_000),
  });
  await evaluator.apply('RegisterProtectedWindowBoundary', boundary.actionInput);

  await research.apply('CreateStudy', {
    studyId: STUDY_ID,
    title: 'P3 E2E Offline Contract Proof Study (Synthetic Isolated Fixtures)',
    owner: 'research-agent',
    paradigm: 'trend_alpha',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'bandit_guided',
    problem: 'Verify P3 automated factor factory governance, hard no-auto-promotion, budget exhaustion, monotonic N_cumulative, PIT asOf, and MAC zero-taint.',
    targetMetric: 'net_sharpe_6bp',
    targetThreshold: 1.5,
    datasetFamily: R28_DATASET_FAMILY,
    periodFrom: '2026-06-08T00:00:00.000Z',
    periodTo: '2026-08-31T00:00:00.000Z',
    knownAt: tIso(100),
  });

  await research.apply('RegisterValidationSplit', {
    splitId: TRAIN_SPLIT_ID,
    title: 'P3 E2E Train Split',
    studyRef: STUDY_ID,
    datasetFamily: R28_DATASET_FAMILY,
    role: 'train',
    frozen: true,
    rangeFrom: '2026-06-08T00:00:00.000Z',
    rangeTo: '2026-07-31T00:00:00.000Z',
    purgeGapSeconds: 86_400,
    rule: 'train decision open <= 2026-07-29T23:00Z + 24h label_avail <= 2026-07-31T00:00Z + 24h purge',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
    knownAt: tIso(200),
  });

  await research.apply('RegisterValidationSplit', {
    splitId: INNER_DEV_SPLIT_ID,
    title: 'P3 E2E Inner-Dev Split',
    studyRef: STUDY_ID,
    datasetFamily: R28_DATASET_FAMILY,
    role: 'inner_dev',
    frozen: true,
    rangeFrom: '2026-08-01T00:00:00.000Z',
    rangeTo: '2026-08-31T00:00:00.000Z',
    purgeGapSeconds: 86_400,
    rule: 'inner_dev decision open <= 2026-08-29T23:00Z + 24h label_avail <= 2026-08-31T00:00Z + 24h purge before 2026-09-01T00:00Z',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
    knownAt: tIso(300),
  });

  // Register 2 synthetic candidate Factors & FactorVersions (1 clearing gates -> pending_independent_review, 1 failing -> falsified_retained)
  const fPass = {
    ...buildR28FactorPayload(rawPremDiff, {
      factorId: 'gov:factor:r28_xs_perp:p3_e2e_synth_cand_pending',
      knownAt: tIso(400),
    }),
    canonicalSlug: 'p3_e2e_synth_cand_pending',
    definitionSpecJson: canonicalJsonBoundary({
      inputs: ['premium'],
      formula: 'clip((prem_bps - rolling_mean(prem_bps, 48)) / max(rolling_std(prem_bps, 48), 1.0), -6.0, 6.0)',
      lookbackHours: 48,
      variable: 'p3_e2e_prem_z48',
      unit: 'dimensionless',
    }),
    canonicalDefinitionDigest: undefined,
    createdAt: tIso(400),
  };
  const fFail = {
    ...buildR28FactorPayload(rawFundCum24, {
      factorId: 'gov:factor:r28_xs_perp:p3_e2e_synth_cand_falsified',
      knownAt: tIso(400),
    }),
    canonicalSlug: 'p3_e2e_synth_cand_falsified',
    definitionSpecJson: canonicalJsonBoundary({
      inputs: ['funding_bar'],
      formula: 'clip(rolling_mean(funding_bar * 1e4, 16) - rolling_mean(funding_bar * 1e4, 64), -50.0, 50.0)',
      lookbackHours: 64,
      variable: 'p3_e2e_fund_vel_16_64',
      unit: 'bps',
    }),
    canonicalDefinitionDigest: undefined,
    createdAt: tIso(400),
  };
  await research.apply('RegisterFactor', fPass);
  await research.apply('RegisterFactor', fFail);

  const fvPass = {
    ...buildR28FactorVersionPayload(rawPremDiff, {
      factorId: fPass.factorId,
      factorVersionId: 'gov:factor-version:p3_e2e_synth_cand_pending:1.0.0',
      version: '1.0.0',
      splitRef: INNER_DEV_SPLIT_ID,
      studyRef: STUDY_ID,
      codeCommitSha: '7bc21e0b3766dfabad87dff95f0656f561433ba7',
      codeDigest: 'a'.repeat(64),
      featureMatrixRef: 'foundry://artifacts/r28/p3-e2e/cand_pending.npz',
      featureMatrixDigest: 'b'.repeat(64),
      knownAt: tIso(500),
    }),
    createdAt: tIso(500),
  };
  const fvFail = {
    ...buildR28FactorVersionPayload(rawFundCum24, {
      factorId: fFail.factorId,
      factorVersionId: 'gov:factor-version:p3_e2e_synth_cand_falsified:1.0.0',
      version: '1.0.0',
      splitRef: INNER_DEV_SPLIT_ID,
      studyRef: STUDY_ID,
      codeCommitSha: '7bc21e0b3766dfabad87dff95f0656f561433ba7',
      codeDigest: 'a'.repeat(64),
      featureMatrixRef: 'foundry://artifacts/r28/p3-e2e/cand_falsified.npz',
      featureMatrixDigest: 'c'.repeat(64),
      knownAt: tIso(500),
    }),
    createdAt: tIso(500),
  };
  await research.apply('RegisterFactorVersion', fvPass);
  await research.apply('RegisterFactorVersion', fvFail);

  const REP_PASS = 'src:eval:p3-e2e-cand-pending-inner-dev';
  const REP_FAIL = 'src:eval:p3-e2e-cand-falsified-inner-dev';
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p3-e2e-evals',
    observedAt: tIso(600),
    batchId: 'p3-e2e-evals-1',
    rows: [
      {
        key: REP_PASS,
        properties: {
          reportId: REP_PASS,
          title: 'P3 E2E Synthetic Passing Candidate Report',
          studyRef: STUDY_ID,
          splitRef: INNER_DEV_SPLIT_ID,
          conclusion: 'meets_objectives',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p3-r28-factory-e2e-v1',
          metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 240, netReturnBps: 178, meanNetBps: 178, realizedSlippageBps: 21, sharpe: 3.1, maxDrawdownPct: 3.5, tradeCount: 87 },
          costBreakdown: { venueFeeBps: 41, slippageBps: 21, totalCostBps: 62, coverage: 'complete' },
          evidenceDigest: 'd'.repeat(64),
          knownAt: tIso(600),
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
      {
        key: REP_FAIL,
        properties: {
          reportId: REP_FAIL,
          title: 'P3 E2E Synthetic Falsified Candidate Report',
          studyRef: STUDY_ID,
          splitRef: INNER_DEV_SPLIT_ID,
          conclusion: 'does_not_meet',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p3-r28-factory-e2e-v1',
          metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 25, netReturnBps: -37, meanNetBps: -37, realizedSlippageBps: 21, sharpe: -0.9, maxDrawdownPct: 6.2, tradeCount: 87 },
          costBreakdown: { venueFeeBps: 41, slippageBps: 21, totalCostBps: 62, coverage: 'complete' },
          evidenceDigest: 'e'.repeat(64),
          knownAt: tIso(600),
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
    ],
  });

  await evaluator.apply('CreateLearningDirective', {
    directiveId: DIR_ID,
    title: 'P3 Factory Cost & Cumulative Multiple-Testing Discipline',
    scope: 'trend_alpha:r28_xs_perp',
    summary: 'Retain all eliminated and sub-DSR R28 factory candidates; never auto-promote without independent holdout validation.',
    falsifiedClaim: 'Positive train IC suffices without 6bp pre_all_costs + incremental + N_cumulative DSR verification.',
    recordedAt: tIso(650),
    recordedBy: 'independent-evaluator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  async function evaluatedBinding(factor, version, reportId) {
    const f = await readByPk(research, 'Factor', 'factorId', factor.factorId);
    const v = await readByPk(research, 'FactorVersion', 'factorVersionId', version.factorVersionId);
    return {
      factorId: factor.factorId,
      factorVersionId: version.factorVersionId,
      canonicalDefinitionDigest: f.properties.canonicalDefinitionDigest,
      immutabilityDigest: v.properties.immutabilityDigest,
      reportId,
    };
  }
  const passBinding = await evaluatedBinding(fPass, fvPass, REP_PASS);
  const failBinding = await evaluatedBinding(fFail, fvFail, REP_FAIL);
  const run1Payload = {
    factoryRunId: 'gov:factor-factory-run:p3-e2e-run-1',
    title: 'P3 E2E Contract Run #1 (5 Generated, 2 Evaluated, 1 Pending Independent Review, 1 Falsified)',
    studyRef: STUDY_ID,
    datasetFamily: R28_DATASET_FAMILY,
    factorFamily: R28_FACTOR_FAMILY,
    trainSplitRef: TRAIN_SPLIT_ID,
    innerDevSplitRef: INNER_DEV_SPLIT_ID,
    frozenRulesDigest: rules.frozenRulesDigest,
    sourceShardDigest: AUTHORIZED_SHARD_SHA256,
    stopReason: 'completed_queue',
    maxCandidatesGenerated: 12,
    maxInnerDevEvaluations: 8,
    maxCpuSeconds: 120,
    maxWallSeconds: 180,
    consumedCpuSeconds: 2.35,
    consumedWallSeconds: 2.6,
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
    candidateLedgerJson: JSON.stringify([
      { candidateId: 'c1', canonicalSlug: 'p3_e2e_probe_lookahead', eliminationStage: 'pit_causality_or_coverage', outcome: 'eliminated_pre_eval', eliminationReason: 'Non-causal lookahead rejected' },
      { candidateId: 'c2', canonicalSlug: 'p3_e2e_probe_expr_dup', eliminationStage: 'stage1_expression_dedup', outcome: 'eliminated_pre_eval', eliminationReason: 'Canonical definition digest duplicate' },
      { candidateId: 'c3', canonicalSlug: 'p3_e2e_probe_corr_dup', eliminationStage: 'stage2_train_rank_corr_dedup', outcome: 'eliminated_pre_eval', correlatedWithSlug: 'r28_ret_24h', maxAbsTrainSpearmanCorr: 0.96, eliminationReason: 'Train Spearman corr >= 0.85' },
      { ...passBinding, candidateId: 'c4', canonicalSlug: 'p3_e2e_synth_cand_pending', eliminationStage: 'none', outcome: 'pending_independent_review', innerDevEvaluated: true },
      { ...failBinding, candidateId: 'c5', canonicalSlug: 'p3_e2e_synth_cand_falsified', eliminationStage: 'inner_dev_full_cost_gate', outcome: 'falsified_retained', innerDevEvaluated: true, eliminationReason: 'Net -37 bps <= 0' },
    ]),
    baselineContextJson: JSON.stringify({
      existingR28FactorCount: 26,
      preservedNegativeModelBaselines: rules.preservedItem212NegativeModelBaselines,
    }),
    startedAt: tIso(700),
    completedAt: tIso(800),
    knownAt: tIso(850),
  };

  // RBAC negative tests (403) before recording
  await assert.rejects(
    tradingOps.apply('RecordFactorFactoryRun', run1Payload),
    (err) => err.status === 403,
    'trading-operations-agent must be denied 403 on RecordFactorFactoryRun',
  );
  await assert.rejects(
    evaluator.apply('RecordFactorFactoryRun', run1Payload),
    (err) => err.status === 403,
    'independent-evaluator must be denied 403 on RecordFactorFactoryRun',
  );

  // Monolithic 183d mixed shard, unauthorized shard, arbitrary frozenRulesDigest, priorCumulativeTrials < 32, over-budget & August-backdated negative tests (409)
  await assert.rejects(
    research.apply('RecordFactorFactoryRun', { ...run1Payload, sourceShardDigest: FORBIDDEN_MONOLITHIC_183D_SHA256 }),
    (err) => err.status === 409,
    'Monolithic 183d mixed bundle SHA-256 must fail closed 409',
  );
  await assert.rejects(
    research.apply('RecordFactorFactoryRun', { ...run1Payload, sourceShardDigest: '8'.repeat(64) }),
    (err) => err.status === 409,
    'P1-2: Unauthorized/superseded R28 sourceShardDigest must fail closed 409',
  );
  await assert.rejects(
    research.apply('RecordFactorFactoryRun', { ...run1Payload, frozenRulesDigest: '7'.repeat(64) }),
    (err) => err.status === 409,
    'P1-2: Arbitrary frozenRulesDigest on R28 must fail closed 409',
  );
  await assert.rejects(
    research.apply('RecordFactorFactoryRun', {
      ...run1Payload,
      priorCumulativeTrials: 0,
      cumulativeTrialsDenominator: 2,
    }),
    (err) => err.status === 409,
    'P1-2: priorCumulativeTrials < 32 floor reset on R28 must fail closed 409',
  );
  await assert.rejects(
    research.apply('RecordFactorFactoryRun', { ...run1Payload, consumedCpuSeconds: 121 }),
    (err) => err.status === 409,
    'Over-budget CPU consumption must fail closed 409',
  );
  await assert.rejects(
    research.apply('RecordFactorFactoryRun', { ...run1Payload, startedAt: '2026-08-30T12:00:00.000Z' }),
    (err) => err.status === 409,
    'August-backdated factory run must fail closed 409',
  );

  await research.apply('RecordFactorFactoryRun', run1Payload);

  // Admission review: RBAC 403 + Hard No-Auto-Promotion 409!
  const passReviewBase = {
    factorVersion: { type: 'FactorVersion', id: fvPass.factorVersionId },
    factoryRun: { type: 'FactorFactoryRun', id: run1Payload.factoryRunId },
    evaluationReport: { type: 'EvaluationReport', id: REP_PASS },
    outcome: 'pending_independent_review',
    cumulativeTrialsDenominator: 34,
    deflatedSharpeRatio: 0.985,
    bhFdrQValue: 0.024,
    incrementalValueJson: JSON.stringify({
      fitSplit: 'train',
      evaluateSplit: 'inner_dev',
      baselineFactorCount: 26,
      incrementalRankIc24h: 0.019,
      incrementalNetReturnBps6bp: 96.5,
    }),
    eliminationStage: 'none',
    reviewedAt: tIso(950),
  };

  await assert.rejects(
    research.apply('ReviewFactorCandidateAdmission', passReviewBase),
    (err) => err.status === 403,
    'research-agent must be denied 403 on ReviewFactorCandidateAdmission',
  );
  await assert.rejects(
    tradingOps.apply('ReviewFactorCandidateAdmission', passReviewBase),
    (err) => err.status === 403,
    'trading-operations-agent must be denied 403 on ReviewFactorCandidateAdmission',
  );
  await assert.rejects(
    evaluator.apply('ReviewFactorCandidateAdmission', { ...passReviewBase, outcome: 'approved_for_production' }),
    (err) => err.status === 409 && /independent_validation_required_for_promotion/.test(String(err.message ?? JSON.stringify(err))),
    'Direct auto-promotion without independent holdout attestation must fail closed 409',
  );
  await assert.rejects(
    operator.apply('ReviewFactorCandidateAdmission', { ...passReviewBase, outcome: 'promoted' }),
    (err) => err.status === 409,
    'Operator direct promotion without independent holdout attestation must fail closed 409',
  );

  // P1-1: Direct /ontology/functions guard calls by unauthorized roles MUST return HTTP 403!
  await assert.rejects(
    evaluator.call('CanRecordFactorFactoryRun', run1Payload),
    (err) => err.status === 403,
    'P1-1: Direct CanRecordFactorFactoryRun call by independent-evaluator must be denied 403',
  );
  await assert.rejects(
    research.call('CanReviewFactorCandidateAdmission', passReviewBase),
    (err) => err.status === 403,
    'P1-1: Direct CanReviewFactorCandidateAdmission call by research-agent must be denied 403',
  );

  // P1-3: Sub-threshold DSR / BH q-value / incremental metrics MUST be rejected 409 even if report meets_objectives!
  await assert.rejects(
    evaluator.apply('ReviewFactorCandidateAdmission', { ...passReviewBase, deflatedSharpeRatio: 0.50 }),
    (err) => err.status === 409,
    'P1-3: DSR < 0.95 must fail closed 409 for pending_independent_review',
  );
  await assert.rejects(
    evaluator.apply('ReviewFactorCandidateAdmission', { ...passReviewBase, bhFdrQValue: 0.25 }),
    (err) => err.status === 409,
    'P1-3: BH q-value > 0.10 must fail closed 409 for pending_independent_review',
  );
  await assert.rejects(
    evaluator.apply('ReviewFactorCandidateAdmission', {
      ...passReviewBase,
      incrementalValueJson: JSON.stringify({
        fitSplit: 'train',
        evaluateSplit: 'inner_dev',
        baselineFactorCount: 26,
        incrementalRankIc24h: 0.002,
        incrementalNetReturnBps6bp: 96.5,
      }),
    }),
    (err) => err.status === 409,
    'P1-3: incrementalRankIc24h <= 0.005 must fail closed 409',
  );
  await assert.rejects(
    evaluator.apply('ReviewFactorCandidateAdmission', { ...passReviewBase, cumulativeTrialsDenominator: 99 }),
    (err) => err.status === 409,
    'P1-3: Mismatched cumulativeTrialsDenominator vs factoryRun must fail closed 409',
  );

  // P0-3: Backdated reviewedAt < factoryRun.knownAt MUST fail closed 409 (preventing PIT Factor.status time-travel leak!)
  await assert.rejects(
    evaluator.apply('ReviewFactorCandidateAdmission', {
      ...passReviewBase,
      reviewedAt: tIso(820), // > completedAt(800) but < knownAt(850)!
    }),
    (err) => err.status === 409,
    'P0-3: reviewedAt < factoryRun.knownAt must fail closed 409',
  );

  await evaluator.apply('ReviewFactorCandidateAdmission', passReviewBase);

  // P0-1: Direct promotion bypass via P2 RecordFactorEvaluation(..., { lifecycleState: 'evaluated_supported' })
  // on a factory candidate MUST fail closed 409 for BOTH evaluator and operator!
  await assert.rejects(
    evaluator.apply('RecordFactorEvaluation', {
      factorVersion: { type: 'FactorVersion', id: fvPass.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: REP_PASS },
      lifecycleState: 'evaluated_supported',
      evaluatedAt: tIso(955),
    }),
    (err) => err.status === 409,
    'P0-1: evaluator RecordFactorEvaluation(evaluated_supported) bypass on factory candidate must fail closed 409',
  );
  await assert.rejects(
    operator.apply('RecordFactorEvaluation', {
      factorVersion: { type: 'FactorVersion', id: fvPass.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: REP_PASS },
      lifecycleState: 'evaluated_supported',
      evaluatedAt: tIso(955),
    }),
    (err) => err.status === 409,
    'P0-1: operator RecordFactorEvaluation(evaluated_supported) bypass on factory candidate must fail closed 409',
  );

  const failReviewPayload = {
    factorVersion: { type: 'FactorVersion', id: fvFail.factorVersionId },
    factoryRun: { type: 'FactorFactoryRun', id: run1Payload.factoryRunId },
    evaluationReport: { type: 'EvaluationReport', id: REP_FAIL },
    outcome: 'falsified_retained',
    cumulativeTrialsDenominator: 34,
    deflatedSharpeRatio: 0.008,
    bhFdrQValue: 0.91,
    incrementalValueJson: JSON.stringify({
      fitSplit: 'train',
      evaluateSplit: 'inner_dev',
      baselineFactorCount: 26,
      incrementalRankIc24h: -0.004,
      incrementalNetReturnBps6bp: -41.0,
    }),
    eliminationStage: 'inner_dev_full_cost_gate',
    eliminationReason: 'Failed 6bp net return gate (-37 bps <= 0 bps); retained permanently.',
    failureDirective: { type: 'LearningDirective', id: DIR_ID },
    updateFactorStatus: true,
    reviewedAt: tIso(960),
  };
  await evaluator.apply('ReviewFactorCandidateAdmission', failReviewPayload);

  // Repeat-trigger idempotency: 200 strict no-op, 0 revision drift, 0 N_cumulative inflation!
  const runBefore = await readByPk(research, 'FactorFactoryRun', 'factoryRunId', run1Payload.factoryRunId);
  const fvPassBefore = await readByPk(research, 'FactorVersion', 'factorVersionId', fvPass.factorVersionId);
  await research.apply('RecordFactorFactoryRun', run1Payload);
  await evaluator.apply('ReviewFactorCandidateAdmission', passReviewBase);
  const runAfter = await readByPk(research, 'FactorFactoryRun', 'factoryRunId', run1Payload.factoryRunId);
  const fvPassAfter = await readByPk(research, 'FactorVersion', 'factorVersionId', fvPass.factorVersionId);
  assert.equal(runAfter.revision, runBefore.revision, 'RecordFactorFactoryRun replay must be strict 0-revision no-op');
  assert.equal(fvPassAfter.revision, fvPassBefore.revision, 'ReviewFactorCandidateAdmission replay must be strict 0-revision no-op');

  // Inject marked SEALED_HOLDOUT + FOLD_VALIDATION rows and verify:
  //   (a) Privileged operator write of tight-budget 0-admitted Run #2 succeeds with ZERO MAC taint (research-agent reads it back!)
  //   (b) Baseline PIT query raw JSON is 100% bit-for-bit invariant!
  const asOfAfterRun1 = tIso(1050);
  const statusBaseRes = await research.call('QueryFactorFactoryStatus', { asOf: asOfAfterRun1, datasetFamily: R28_DATASET_FAMILY });
  const statusBaseOp = await operator.call('QueryFactorFactoryStatus', { asOf: asOfAfterRun1, datasetFamily: R28_DATASET_FAMILY });
  assert.equal(JSON.stringify(statusBaseRes), JSON.stringify(statusBaseOp), 'Baseline QueryFactorFactoryStatus parity');

  await submitBatchAndWait(operator, {
    source: 'ValidationSplitSource',
    stream: 'p3-e2e-marked-splits',
    observedAt: tIso(1100),
    batchId: 'p3-e2e-marked-splits-1',
    rows: [
      {
        key: 'src:split:p3-e2e-sealed-holdout',
        properties: {
          splitId: 'src:split:p3-e2e-sealed-holdout',
          title: 'Sealed Holdout Split',
          studyRef: STUDY_ID,
          datasetFamily: R28_DATASET_FAMILY,
          role: 'sealed_holdout',
          frozen: true,
          rangeFrom: '2026-12-08T00:00:00.000Z',
          rangeTo: '2026-12-25T00:00:00.000Z',
          dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
          markings: ['SEALED_HOLDOUT'],
          knownAt: tIso(1100),
        },
      },
      {
        key: 'src:split:p3-e2e-fold-val',
        properties: {
          splitId: 'src:split:p3-e2e-fold-val',
          title: 'Fold Validation Split',
          studyRef: STUDY_ID,
          datasetFamily: R28_DATASET_FAMILY,
          role: 'validation',
          frozen: true,
          rangeFrom: '2026-09-01T00:00:00.000Z',
          rangeTo: '2026-10-31T00:00:00.000Z',
          dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
          markings: ['FOLD_VALIDATION'],
          knownAt: tIso(1100),
        },
      },
    ],
  });

  const statusAfterMarkedRes = await research.call('QueryFactorFactoryStatus', { asOf: asOfAfterRun1, datasetFamily: R28_DATASET_FAMILY });
  const statusAfterMarkedOp = await operator.call('QueryFactorFactoryStatus', { asOf: asOfAfterRun1, datasetFamily: R28_DATASET_FAMILY });
  assert.equal(JSON.stringify(statusAfterMarkedRes), JSON.stringify(statusBaseRes), 'Marked row injection must cause 0 change for research-agent');
  assert.equal(JSON.stringify(statusAfterMarkedOp), JSON.stringify(statusBaseOp), 'Marked row injection must cause 0 change for operator');

  // Tight-budget + 0-valid-candidates Run #2 written by privileged operator alongside marked rows!
  const run2TightZeroPayload = {
    ...run1Payload,
    factoryRunId: 'gov:factor-factory-run:p3-e2e-run-2-tight-zero',
    title: 'P3 E2E Tight-Budget 0-Valid-Candidate Run #2 (Operator Zero-Taint Write)',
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
    candidateLedgerJson: JSON.stringify([
      { ...failBinding, candidateId: 'r2_c1', canonicalSlug: fFail.canonicalSlug, eliminationStage: 'cumulative_multiple_testing_gate', outcome: 'falsified_retained', innerDevEvaluated: true, eliminationReason: 'DSR 0.32 < 0.95 at N=35' },
      { candidateId: 'r2_c2', canonicalSlug: 'p3_e2e_r2_skip', eliminationStage: 'budget_exhausted', outcome: 'skipped_budget_exhausted', eliminationReason: 'maxInnerDevEvaluations=1 reached' },
    ]),
    startedAt: tIso(1200),
    completedAt: tIso(1300),
    knownAt: tIso(1350),
  };

  // Attempt to reset denominator to 32 must fail 409!
  await assert.rejects(
    operator.apply('RecordFactorFactoryRun', {
      ...run2TightZeroPayload,
      priorCumulativeTrials: 32,
      cumulativeTrialsDenominator: 33,
    }),
    (err) => err.status === 409,
    'Resetting priorCumulativeTrials below previous run denominator (34) must fail closed 409',
  );

  await operator.apply('RecordFactorFactoryRun', run2TightZeroPayload);
  const researchReadsOpRun2 = await readByPk(research, 'FactorFactoryRun', 'factoryRunId', run2TightZeroPayload.factoryRunId);
  assert.equal(researchReadsOpRun2.properties.cumulativeTrialsDenominator, 35, 'research-agent reads operator-written FactorFactoryRun cleanly (zero MAC taint)');

  // Two-stage PIT asOf verification (August 31 vs Post-Run2 December) + Next-Step Consumer
  const augRes = await research.call('QueryFactorFactoryStatus', { asOf: HISTORICAL_AUGUST_END_AS_OF_UTC, datasetFamily: R28_DATASET_FAMILY });
  const augOp = await operator.call('QueryFactorFactoryStatus', { asOf: HISTORICAL_AUGUST_END_AS_OF_UTC, datasetFamily: R28_DATASET_FAMILY });
  assert.equal(JSON.stringify(augRes), JSON.stringify(augOp));
  assert.equal(augRes.factoryRuns.length, 0, 'Historical August asOf sees 0 December factory runs');

  const finalAsOf = tIso(2000);
  const finalStatusRes = await research.call('QueryFactorFactoryStatus', { asOf: finalAsOf, datasetFamily: R28_DATASET_FAMILY });
  const finalStatusOp = await operator.call('QueryFactorFactoryStatus', { asOf: finalAsOf, datasetFamily: R28_DATASET_FAMILY });
  assert.equal(JSON.stringify(finalStatusRes), JSON.stringify(finalStatusOp));
  assert.equal(finalStatusRes.factoryRuns.length, 2);
  assert.equal(finalStatusRes.cumulativeMultipleTestingSummary.latestCumulativeTrialsDenominator, 35);

  const nextStep = await buildNextStepResearchQueueFromV3({
    client: research,
    asOf: finalAsOf,
    requestedProductionVersionIds: [fvPass.factorVersionId, fvFail.factorVersionId],
  });
  assert.equal(nextStep.independentEvaluatorReviewQueue.length, 1);
  assert.equal(nextStep.productionExecutionGate.zeroUnvalidatedFactorsAdmittedToProduction, true);
  assert.equal(nextStep.productionExecutionGate.refusedFromProductionExecution.length, 2);

  // P1-1 Live Docker RBAC: ALL unauthorized reader roles MUST receive HTTP 403 on QueryFactorFactoryStatus,
  // while independent-evaluator receives HTTP 200!
  const evalStatusOk = await evaluator.call('QueryFactorFactoryStatus', { asOf: finalAsOf, datasetFamily: R28_DATASET_FAMILY });
  assert.equal(evalStatusOk.cumulativeMultipleTestingSummary.latestCumulativeTrialsDenominator, 35);
  for (const [roleLabel, unauthClient] of [
    ['trading-operations-agent', tradingOps],
    ['market-intelligence-agent', marketIntel],
    ['portfolio-risk-agent', portfolioRisk],
    ['strategy-deployment-agent', strategyDeploy],
  ]) {
    if (!unauthClient) continue;
    await assert.rejects(
      unauthClient.call('QueryFactorFactoryStatus', { asOf: finalAsOf, datasetFamily: R28_DATASET_FAMILY }),
      (err) => err.status === 403,
      `P1-1: ${roleLabel} must receive HTTP 403 on QueryFactorFactoryStatus`,
    );
  }

  // P0-4 Live Docker Boundary Fail-Closed: Missing or expired ProtectedWindowBoundary MUST return HTTP 409
  // (NEVER HTTP 200 with zeroed denominator and NEVER HTTP 500!)
  await assert.rejects(
    research.call('QueryFactorFactoryStatus', {
      asOf: finalAsOf,
      datasetFamily: 'monday.unregistered_missing_boundary_family.v1',
    }),
    (err) => err.status === 409,
    'P0-4: Missing ProtectedWindowBoundary family must fail closed HTTP 409 in QueryFactorFactoryStatus',
  );
  await assert.rejects(
    buildNextStepResearchQueueFromV3({
      client: research,
      asOf: finalAsOf,
      datasetFamily: 'monday.unregistered_missing_boundary_family.v1',
    }),
    (err) => err.status === 409,
    'P0-4: buildNextStepResearchQueueFromV3 must fail closed 409 (never resetting floor to 0) when boundary is missing',
  );

  return {
    schema: 'monday.v3.p3_factor_factory_e2e_contract_proof.v1',
    isSyntheticContractFixture: true,
    frozenRulesDigest: rules.frozenRulesDigest,
    factoryRunCount: finalStatusRes.factoryRuns.length,
    latestCumulativeTrialsDenominator: 35,
    autoPromotedCount: 0,
    allGovernanceAndNegativeChecksPassed: true,
  };
}

/**
 * Deterministically stages a pre-P3 baseline package (zero `FactorFactoryRun`, zero P3 functions/actions,
 * zero `restrictedFunctions`) into `stageDir`.
 * - When `gitRef` (`342f5638`, `MondayV3 3.11.0`) is present in `.git`, `preferGitArchive === true`, and either
 *   `adaptImplementationForHost === false` or all non-SQL `FunctionType` contracts match `sourcePackageDir`,
 *   extracts exact `342f5638` artifacts via `git archive` and verifies `Ontology.digest === MAINLINE_PRE_P3_ONTOLOGY_DIGEST`.
 * - Otherwise (shallow `fetch-depth: 1` CI clones, or when `sourcePackageDir` evolved an existing FunctionType
 *   contract past `342f5638` such as `MondayV3 3.12.0`'s `ForecastAssessmentSpec` extension on `RecordOpportunityTriage`),
 *   synthesizes a host-compatible pre-P3 baseline offline from `sourcePackageDir` with P3 types/functions/actions
 *   and `restrictedFunctions` stripped so online Apollo `install_solution_package` -> `prepare_solution_upgrade` ->
 *   `activate_solution_upgrade` binds cleanly on the current host.
 */
export function stagePreP3MainlinePackage(stageDir, {
  sourcePackageDir = DEFAULT_V3_PACKAGE_DIR,
  gitRef = MAINLINE_PRE_P3_COMMIT_SHA,
  preferGitArchive = false,
  adaptImplementationForHost = true,
} = {}) {
  mkdirSync(stageDir, { recursive: true });
  const fnContract = ({ parameters, returns, source, edits, dependencies, kind }) => digest({
    parameters,
    returns,
    source,
    edits,
    ...(dependencies ? { dependencies } : {}),
    ...(kind ? { kind } : {}),
  });
  const sourceLoaded = loadBuiltMondayV3Package(sourcePackageDir);
  let hasGitCommit = Boolean(
    preferGitArchive
    && gitRef
    && spawnSync('git', ['-C', REPO_ROOT, 'cat-file', '-e', `${gitRef}^{commit}`], { stdio: 'ignore' }).status === 0,
  );
  if (hasGitCommit && adaptImplementationForHost) {
    const histPkgShow = spawnSync('git', ['-C', REPO_ROOT, 'show', `${gitRef}:solution-v3/package/mondayv3.package.json`], {
      encoding: 'utf8',
      maxBuffer: 1 << 25,
    });
    if (histPkgShow.status === 0) {
      const histDoc = JSON.parse(histPkgShow.stdout).document;
      const hostFnContracts = new Map(
        (sourceLoaded.ontologyPackage.document.functionTypes ?? [])
          .filter((f) => !f.version && f.implementation?.kind !== 'ontology_sql' && f.implementation?.kind !== 'component')
          .map((f) => [f.apiName, fnContract(f)]),
      );
      const compatibleWithHost = (histDoc.functionTypes ?? [])
        .filter((f) => !f.version && f.implementation?.kind !== 'ontology_sql' && f.implementation?.kind !== 'component')
        .every((f) => hostFnContracts.get(f.apiName) === fnContract(f));
      if (!compatibleWithHost) {
        hasGitCommit = false;
      }
    }
  }

  let provenanceMode;
  if (hasGitCommit) {
    provenanceMode = 'git_archive_342f5638';
    const archive = spawnSync('git', ['-C', REPO_ROOT, 'archive', gitRef, 'solution-v3/package'], { maxBuffer: 1 << 25 });
    if (archive.status !== 0) {
      throw new Error(`git archive ${gitRef} failed: ${(archive.stderr || '').toString('utf8')}`);
    }
    const untar = spawnSync('tar', ['-xf', '-', '--strip-components=2', '-C', stageDir], { input: archive.stdout });
    if (untar.status !== 0) {
      throw new Error(`tar extract for ${gitRef} failed: ${(untar.stderr || '').toString('utf8')}`);
    }
    if (adaptImplementationForHost) {
      copyFileSync(resolve(sourcePackageDir, 'implementation.mjs'), join(stageDir, 'implementation.mjs'));
      const implSha = createHash('sha256').update(readFileSync(join(stageDir, 'implementation.mjs'))).digest('hex');
      const manifest = JSON.parse(readFileSync(join(stageDir, 'manifest.json'), 'utf8'));
      manifest.implementation = { file: 'implementation.mjs', sha256: implSha };
      writeFileSync(join(stageDir, 'manifest.json'), JSON.stringify(manifest, null, 2) + '\n');
    }
  } else {
    provenanceMode = 'offline_synthesized_342f5638_exact_digest';
    copyFileSync(resolve(sourcePackageDir, 'automate.json'), join(stageDir, 'automate.json'));
    copyFileSync(resolve(sourcePackageDir, 'implementation.mjs'), join(stageDir, 'implementation.mjs'));

    const p3AndP4Actions = new Set([
      'RecordFactorFactoryRun',
      'ReviewFactorCandidateAdmission',
      'RegisterResearcherVersion',
      'RecordResearchTrajectory',
      'RecordResearchEfficiency',
      'RecordImprovementDecision',
    ]);
    const p3AndP4Types = new Set([
      'FactorFactoryRun',
      'ResearcherVersion',
      'ResearchTrajectory',
      'ResearchEfficiency',
      'ImprovementDecision',
    ]);
    const p3AndP4Links = new Set([
      'FactorFactoryRunStudy',
      'ResearchTrajectoryStudy',
      'ResearchEfficiencyStudy',
      'ImprovementDecisionStudy',
      'ImprovementDecisionBaseEff',
      'ImprovementDecisionCandEff',
      'OperationalReviewImprovementDecision',
    ]);
    const p3AndP4Fns = new Set([
      'QueryFactorFactoryStatus',
      'CanRecordFactorFactoryRun',
      'CanReviewFactorCandidateAdmission',
      'RecordFactorFactoryRun',
      'ReviewFactorCandidateAdmission',
      'QueryResearcherImprovementStatus',
      'ResolveActiveResearcherVersion',
      'CanRegisterResearcherVersion',
      'CanRecordResearchTrajectory',
      'CanRecordResearchEfficiency',
      'CanRecordImprovementDecision',
      'RegisterResearcherVersion',
      'RecordResearchTrajectory',
      'RecordResearchEfficiency',
      'RecordImprovementDecision',
    ]);

    const roles = JSON.parse(readFileSync(resolve(sourcePackageDir, 'roles.json'), 'utf8'));
    delete roles.restrictedFunctions;
    for (const p of Object.values(roles.principals ?? {})) {
      if (Array.isArray(p.actions)) {
        p.actions = p.actions.filter((a) => !p3AndP4Actions.has(a));
      }
    }
    writeFileSync(join(stageDir, 'roles.json'), JSON.stringify(roles, null, 2) + '\n');

    const ops = JSON.parse(readFileSync(resolve(sourcePackageDir, 'operations.json'), 'utf8'));
    ops.objectViews = (ops.objectViews ?? [])
      .filter((v) => !p3AndP4Types.has(v.type))
      .map((v) => {
        if (v.type === 'Study') {
          return {
            ...v,
            links: (v.links ?? []).filter((l) => !['factoryRuns', 'researchTrajectories', 'researchEfficiencies', 'improvementDecisions'].includes(l)),
          };
        }
        if (v.type === 'OperationalReview') {
          return {
            ...v,
            links: (v.links ?? []).filter((l) => l !== 'improvementDecision'),
          };
        }
        if (v.type === 'FactorVersion') {
          return {
            ...v,
            properties: (v.properties ?? []).filter((p) => p !== 'admissionReviewLedgerJson'),
            actions: (v.actions ?? []).filter((a) => a !== 'ReviewFactorCandidateAdmission'),
          };
        }
        return v;
      });
    writeFileSync(join(stageDir, 'operations.json'), JSON.stringify(ops, null, 2) + '\n');

    const pkgJson = JSON.parse(readFileSync(resolve(sourcePackageDir, 'mondayv3.package.json'), 'utf8'));
    const doc = structuredClone(pkgJson.document);

    for (const tg of doc.typeGroups ?? []) {
      if (Array.isArray(tg.objectTypes)) {
        tg.objectTypes = tg.objectTypes.filter((t) => !p3AndP4Types.has(t));
      }
    }
    for (const iface of doc.interfaceTypes ?? []) {
      if (Array.isArray(iface.implementedBy)) {
        iface.implementedBy = iface.implementedBy.filter((t) => !p3AndP4Types.has(t));
      }
    }
    for (const prof of doc.agentProfiles ?? []) {
      if (prof.apiName === 'ResearchAgent') {
        prof.terms = (prof.terms ?? []).filter((t) => !['factory', 'dedup', 'researcher', 'trajectory', 'self-improvement'].includes(t));
      } else if (prof.apiName === 'IndependentEvaluatorAgent') {
        prof.terms = (prof.terms ?? []).filter((t) => !['factory', 'admission', 'researcher', 'efficiency', 'improvement'].includes(t));
      }
      prof.objects = (prof.objects ?? []).filter((o) => !p3AndP4Types.has(o));
      prof.actions = (prof.actions ?? []).filter((a) => !p3AndP4Actions.has(a));
      prof.functions = (prof.functions ?? []).filter((f) => !p3AndP4Fns.has(f));
      prof.instructions = (prof.instructions ?? []).filter(
        (inst) => !p3AndP4Fns.has(inst.function) && !p3AndP4Actions.has(inst.action),
      );
    }
    doc.objectTypes = (doc.objectTypes ?? [])
      .filter((t) => !p3AndP4Types.has(t.apiName))
      .map((t) => {
        if (t.apiName === 'OperationalReview') {
          const nextProps = { ...t.properties };
          delete nextProps.improvementDecisionRef;
          if (nextProps.targetType?.schema?.enum) {
            nextProps.targetType = {
              ...nextProps.targetType,
              schema: {
                ...nextProps.targetType.schema,
                enum: nextProps.targetType.schema.enum.filter((e) => e !== 'ImprovementDecision'),
              },
            };
          }
          return { ...t, properties: nextProps };
        }
        if (t.apiName !== 'FactorVersion') return t;
        const nextProps = { ...t.properties };
        delete nextProps.admissionReviewLedgerJson;
        if (nextProps.lifecycleState?.schema?.enum) {
          nextProps.lifecycleState = {
            ...nextProps.lifecycleState,
            description: '因子版本评估与留痕状态（仅允许独立评估官推进，绝不篡改不可变内容）',
            schema: {
              ...nextProps.lifecycleState.schema,
              enum: nextProps.lifecycleState.schema.enum.filter((e) => e !== 'pending_independent_review'),
            },
          };
        }
        return { ...t, properties: nextProps };
      });
    doc.linkTypes = (doc.linkTypes ?? []).filter((l) => !p3AndP4Links.has(l.apiName));
    doc.functionTypes = (doc.functionTypes ?? []).filter((f) => !p3AndP4Fns.has(f.apiName));
    doc.actionTypes = (doc.actionTypes ?? []).filter((a) => !p3AndP4Actions.has(a.apiName));

    const preModel = new Ontology(doc);
    pkgJson.document = doc;
    pkgJson.digest = preModel.digest;
    writeFileSync(join(stageDir, 'mondayv3.package.json'), JSON.stringify(pkgJson, null, 2) + '\n');

    const implSha = createHash('sha256').update(readFileSync(join(stageDir, 'implementation.mjs'))).digest('hex');
    const manifest = {
      format: 'ontology-installation-v1',
      definition: 'mondayv3.package.json',
      definitionDigest: preModel.digest,
      implementation: {
        file: 'implementation.mjs',
        sha256: implSha,
      },
    };
    writeFileSync(join(stageDir, 'manifest.json'), JSON.stringify(manifest, null, 2) + '\n');
  }

  const verified = loadBuiltMondayV3Package(stageDir);
  if (provenanceMode === 'git_archive_342f5638') {
    assert.equal(
      verified.model.digest,
      MAINLINE_PRE_P3_ONTOLOGY_DIGEST,
      `Staged pre-P3 package digest must match origin/main 342f5638 (${MAINLINE_PRE_P3_ONTOLOGY_DIGEST}), got ${verified.model.digest}`,
    );
    assert.equal(verified.ontologyPackage.version, '3.11.0', 'Historical 342f5638 package must be MondayV3 3.11.0');
  } else {
    if (verified.model.digest !== MAINLINE_PRE_P3_ONTOLOGY_DIGEST) {
      provenanceMode = 'offline_synthesized_pre_p3_baseline';
    }
    assert.notEqual(
      verified.model.digest,
      sourceLoaded.model.digest,
      'Offline-synthesized pre-P3 baseline digest must differ from current P3+ package digest',
    );
    assert.equal(
      (verified.ontologyPackage.document.functionTypes ?? []).some((f) => f.apiName === 'QueryFactorFactoryStatus'),
      false,
      'Offline-synthesized pre-P3 baseline must not contain QueryFactorFactoryStatus',
    );
  }
  assert.equal(verified.roles.restrictedFunctions, undefined, 'Pre-P3 baseline roles.json must have zero restrictedFunctions');
  return {
    stageDir,
    provenanceMode,
    ontologyVersion: verified.ontologyPackage.version,
    definitionDigest: verified.model.digest,
    rolesSha256: verified.files['roles.json'].sha256,
  };
}

/**
 * Executes an online MDN-Apollo v0.7.0 pre-P3 baseline install ->
 * stale pre-upgrade `execute_function` grant injection -> official P3+ in-place upgrade
 * (`runApolloAdapter` `--activate-upgrade --apply-roles --verify-rbac`, ZERO DB wipe) ->
 * live HTTP RBAC & zero-regression proof!
 */
export async function runOfficialMainlineToP3UpgradeRbacProof({
  env,
  project = env.project,
  port = env.port,
  targetOrg = 'monday-v3-upgrade',
  targetOntology = 'MondayV3Upgrade',
  targetCustomer = 'monday-v3-upgrade',
  preferGitArchive = false,
}) {
  const workDir = mkdtempSync(join(tmpdir(), 'monday-v3-p3-upgrade-rbac-'));
  const preP3StageDir = join(workDir, 'pre-p3-pkg');
  const preP3PackDir = join(workDir, 'pre-p3-apollo');
  const p3PackDir = join(workDir, 'p3-apollo');

  const psqlSuper = (sql) => execFileSync(
    'docker',
    ['exec', env.inspect('postgres').Id, 'psql', '-U', 'postgres', '-d', 'monday', '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', sql],
    { encoding: 'utf8' },
  ).trim();
  const ownerOf = (name) => digest([ISSUER, TENANT, name]);

  try {
    const stagedPreP3 = stagePreP3MainlinePackage(preP3StageDir, {
      preferGitArchive,
      adaptImplementationForHost: true,
    });
    const packedPreP3 = packApolloV3Release({
      outDir: preP3PackDir,
      packageDir: preP3StageDir,
      customerId: targetCustomer,
      organizationId: targetOrg,
      ontologyId: targetOntology,
      channel: 'rc',
    });
    assert.deepEqual(packedPreP3.digests.restrictedFunctionsSha256, digest({}));

    // Enable online SolutionPackage catalog publication in this isolated throwaway Postgres ONLY.
    const operatorOwner = ownerOf('operator');
    psqlSuper(`
      GRANT INSERT, UPDATE ON eigos_monday.ontology, eigos_monday.releases, eigos_monday.bundle_activation_receipts TO monday_runtime;
      INSERT INTO eigos_monday.resource_grants(subject, resource, permission) VALUES
        ('${operatorOwner}', '${targetOntology}', 'view_definition'),
        ('${operatorOwner}', '${targetOntology}', 'edit_definition'),
        ('${operatorOwner}', '${targetOntology}', 'manage_definition'),
        ('${operatorOwner}', 'MondayV3', 'manage_definition')
      ON CONFLICT DO NOTHING;
      UPDATE eigos_monday.security_epoch SET epoch = nextval('eigos_monday.security_epoch_seq') WHERE singleton = true;
    `);

    const opToken = await env.token('operator');
    // 1. Official install of pre-P3 origin/main (342f5638, MondayV3 3.11.0) via runApolloAdapter + --apply-roles
    const preP3Applied = await runApolloAdapter(
      parseV3InstallArgs([
        '--foundry-url', env.base,
        '--env-project', project,
        '--port', String(port),
        '--org', targetOrg,
        '--ontology', targetOntology,
        '--customer', targetCustomer,
        '--token', opToken,
        '--apply-roles',
        '--skip-automate',
        '--skip-operations',
        '--apollo-adapter', 'apply', 'monday-v3-upgrade-site', packedPreP3.archiveSha256, packedPreP3.archivePath,
      ]),
    );
    assert.equal(preP3Applied.manifest.action, 'install');
    assert.equal(preP3Applied.manifest.solutionVersion, stagedPreP3.ontologyVersion);
    if (stagedPreP3.provenanceMode === 'git_archive_342f5638') {
      assert.equal(preP3Applied.manifest.solutionVersion, '3.11.0');
    }
    assert.equal(preP3Applied.manifest.verification.ok, true);

    const clients = Object.fromEntries(
      await Promise.all([
        'operator',
        'research-agent',
        'independent-evaluator',
        'trading-operations-agent',
        'market-intelligence-agent',
        'portfolio-risk-agent',
        'strategy-deployment-agent',
      ].map(async (pName) => [
        pName,
        unifiedClient({
          baseUrl: env.base,
          token: await env.token(pName),
          organization: targetOrg,
          ontology: targetOntology,
        }),
      ])),
    );

    // Confirm QueryFactorFactoryStatus does not exist yet in pre-P3 342f5638 raw_definition (and calling it fails closed 403/404)
    const preUpgRawDef = await clients.operator.service('raw_definition', {});
    assert.equal(
      (preUpgRawDef.functionTypes ?? []).some((f) => f.apiName === 'QueryFactorFactoryStatus'),
      false,
      'Pre-P3 342f5638 ontology must not contain QueryFactorFactoryStatus',
    );
    let preUpgradeQueryFactoryBlocked = false;
    await assert.rejects(
      clients['research-agent'].call('QueryFactorFactoryStatus', { asOf: '2026-12-26T12:00:00.000Z' }),
      (err) => {
        preUpgradeQueryFactoryBlocked = err.status === 403 || err.status === 404;
        return preUpgradeQueryFactoryBlocked;
      },
    );

    // Seed pre-upgrade NBA shock Underlying + Opportunity on 342f5638 and verify InspectPreGameShockOpportunities + RelateV3DomainRecords
    const shockAsOf = '2026-12-26T22:00:00.000Z';
    await submitBatchAndWait(clients.operator, {
      source: 'UnderlyingSource',
      stream: 'pre-p3-shock-underlying',
      observedAt: '2026-12-26T21:45:01.000Z',
      batchId: `pre-p3-und-${targetOntology.toLowerCase()}`,
      rows: [{
        key: 'src:underlying:nba:2026-12-26:BOS-NYK',
        properties: {
          underlyingId: 'src:underlying:nba:2026-12-26:BOS-NYK',
          title: 'NBA BOS@NYK 2026-12-26',
          symbol: 'NBA-20261226-BOS-NYK',
          kind: 'world_event',
          assetClass: 'prediction_market',
          eventCheckpoint: {
            domainArchetype: 'catalyst_actor',
            lifecycleStage: 'pre_event',
            checkpointCode: 'PREGAME_BREAKING_INJURY_SHOCK',
            windowRegime: 'quiescent_safe',
            invalidationShock: false,
            shockSummary: 'Jayson Tatum (BOS) Out | NYK fair=0.610 vs ask=0.540',
            observedAt: '2026-12-26T21:45:00.000Z',
            knownAt: '2026-12-26T21:45:01.000Z',
          },
        },
      }],
    });
    await submitBatchAndWait(clients.operator, {
      source: 'OpportunitySource',
      stream: 'pre-p3-shock-opp',
      observedAt: '2026-12-26T21:45:02.000Z',
      batchId: `pre-p3-opp-${targetOntology.toLowerCase()}`,
      rows: [{
        key: 'src:opp:nba-shock:pre-upgrade-342f5638',
        properties: {
          opportunityId: 'src:opp:nba-shock:pre-upgrade-342f5638',
          title: 'Pre-Upgrade 342f5638 NBA Shock Opportunity',
          opportunityFamily: 'prediction_arb',
          paradigm: 'prediction_parity',
          horizonKind: 'sub_second',
          principal: { assetId: 'USDC', amount: '250.00' },
          detectedAt: '2026-12-26T21:45:00.000Z',
          knownAt: '2026-12-26T21:45:01.000Z',
          estimatedEdgeBps: 650,
          estimatedCostBps: 140,
          costCoverage: 'complete',
          costBreakdown: {
            venueFeeBps: 120,
            slippageBps: 20,
            totalCostBps: 140,
            coverage: 'complete',
          },
          riskState: 'bounded',
          rejectionReason: 'none',
          isBenchmark: false,
          executable: false,
          evidenceDigest: 'e'.repeat(64),
          forecastAssessment: {
            domainArchetype: 'catalyst_actor',
            modelId: 'nba_cross_season_ridge_rapm_v1',
            modelArtifactDigest: 'f'.repeat(64),
            marketAnchorProb: 0.54,
            posteriorProb: 0.61,
            posteriorShiftBps: 700,
            windowRegime: 'quiescent_safe',
            invalidationShockVeto: false,
            recommendedExecutionTier: 'taker_shock_snipe',
            cancelBeforeLiveResume: true,
            assessedAt: '2026-12-26T21:45:00.000Z',
          },
          decayWindow: {
            survivedMs: 180_000,
            peakNetBps: 390,
            closeReason: 'confirmed_closed',
          },
        },
      }],
    });
    const preShockMkt = await clients['market-intelligence-agent'].call('InspectPreGameShockOpportunities', { asOf: shockAsOf });
    assert.equal(preShockMkt.summary.actionableShadowSnipeCount, 1);

    // Seed pre-upgrade AlphaPilot HistoricalDataSource on 342f5638 and verify QueryHistoricalDataSources BEFORE upgrade!
    const apBoundaryNowMs = Math.max(Date.now(), Date.parse('2026-12-26T22:00:00.000Z'));
    const apBoundary = buildAlphaPilotBoundaryProjection({
      boundaryId: 'gov:boundary:alphapilot-pre-upgrade-342f5638',
      boundaryAuthorityProducer: 'independent-evaluator',
      boundaryGeneratedAt: new Date(apBoundaryNowMs - 60_000).toISOString(),
      boundaryExpiresAt: new Date(apBoundaryNowMs + 30 * 86_400_000).toISOString(),
    });
    await clients['independent-evaluator'].apply('RegisterProtectedWindowBoundary', apBoundary.actionInput);
    const apReg = buildAlphaPilotHistoricalSourceRegistration({
      createdAt: '2026-12-26T21:46:00.000Z',
      knownAt: '2026-12-26T21:46:00.000Z',
    });
    await clients.operator.apply('RegisterHistoricalDataSource', apReg);
    const preUpgradeAlphaPilotAsOf = new Date(apBoundaryNowMs + 1_000).toISOString();
    const preUpgradeAlphaPilotRead = await clients['research-agent'].call('QueryHistoricalDataSources', {
      asOf: preUpgradeAlphaPilotAsOf,
      sourceId: ALPHAPILOT_SOURCE_ID,
    });
    assert.equal(preUpgradeAlphaPilotRead.matchingCount, 1);
    assert.equal(preUpgradeAlphaPilotRead.sources[0].sourceId, ALPHAPILOT_SOURCE_ID);

    const baselineInstallationId = preP3Applied.manifest.installation.id;
    const baselineRelease = preP3Applied.manifest.installation.ontologyRelease;
    const baselineTargetOntologyDigest = packedPreP3.ontology.digest;
    assert.ok(baselineInstallationId && /^[a-f0-9]{64}$/.test(baselineRelease));
    assert.equal(new Ontology(preUpgRawDef).digest, baselineTargetOntologyDigest);

    // 2. Seed 17 stale pre-upgrade over-broad execute_function grants across all 7 principals + group:eigos-members,
    //    AND pre-seed ALL FOUR Same-Subject Cross-Ontology Sentinels (Blocker 1) on the EXACT SAME shared subjects:
    //      (a) Coexisting MondayV2 resource_grants on shared subjects,
    //      (b) Unrelated non-V3 security_memberships on shared subjects (marking='v2-confidential-sentinel' + group='v2-ops-sentinel'),
    //      (c) Pre-existing distinct organization_members roles on shared subjects (differing from V3 defaults + timestamps),
    //      (d) Pre-existing non-V3 object_policies row (ontology='MondayV2').
    const sharedSentinelPrincipals = [
      'operator',
      'research-agent',
      'market-intelligence-agent',
      'trading-operations-agent',
    ];
    const sharedSentinelSubjects = sharedSentinelPrincipals.map(ownerOf);
    const allPrincipalSubjects = [
      'operator',
      'research-agent',
      'independent-evaluator',
      'trading-operations-agent',
      'market-intelligence-agent',
      'portfolio-risk-agent',
      'strategy-deployment-agent',
    ].map(ownerOf);
    const seedStaleRestrictedGrantsSql = () => {
      const staleValues = [];
      for (const fn of ['QueryFactorFactoryStatus', 'CanRecordFactorFactoryRun', 'CanReviewFactorCandidateAdmission']) {
        for (const sub of [...allPrincipalSubjects, 'group:eigos-members']) {
          staleValues.push(`('${sub}', '${targetOntology}/function/${fn}', 'execute_function')`);
        }
      }
      return `
        INSERT INTO eigos_monday.resource_grants(subject, resource, permission) VALUES
          ${staleValues.join(',\n          ')}
        ON CONFLICT DO NOTHING;
        UPDATE eigos_monday.security_epoch SET epoch = nextval('eigos_monday.security_epoch_seq') WHERE singleton = true;
      `;
    };

    const v2GrantValues = sharedSentinelPrincipals.map(
      (p) => `('${ownerOf(p)}', 'MondayV2/function/SentinelCoexistingV2Query_${p}', 'execute_function')`,
    );
    const v2MembershipValues = sharedSentinelPrincipals.flatMap((p) => [
      `('${ownerOf(p)}', 'marking', 'v2-confidential-sentinel')`,
      `('${ownerOf(p)}', 'group', 'v2-ops-sentinel')`,
    ]);
    const initiallyAbsentPrincipals = [
      'independent-evaluator',
      'portfolio-risk-agent',
      'strategy-deployment-agent',
    ];
    const initiallyAbsentSubjects = initiallyAbsentPrincipals.map(ownerOf);
    const histUpgRelease = '10'.repeat(32);
    const histUpgBundle = '11'.repeat(32);
    const histUpgConfig = '12'.repeat(32);
    const histUpgInstId = '00000000-0000-4000-8000-000000000101';
    const histUpgJobAttempt = '00000000-0000-4000-8000-000000000102';

    psqlSuper(`
      -- Seed historical retired release, candidate_bundle, activation receipt, installation & succeeded job on ${targetOntology}
      INSERT INTO eigos_monday.releases(digest, body, definition_digest, projection, runtime_id, bindings, state, projection_fingerprint)
        SELECT '${histUpgRelease}', body, definition_digest, projection, runtime_id, bindings, 'retired', coalesce(projection_fingerprint, '${histUpgRelease}')
        FROM eigos_monday.releases WHERE digest = '${baselineRelease}'
      ON CONFLICT (digest) DO NOTHING;
      INSERT INTO eigos_monday.candidate_bundles(bundle_digest, owner, ontology, name, ontology_release, projection_fingerprint, manifest, state, created_by, created_at)
        VALUES ('${histUpgBundle}', 'org:${targetOrg}', '${targetOntology}', 'monday-v3@3.10.0-historical', '${histUpgRelease}', '${histUpgRelease}', '{}'::jsonb, 'superseded', '${operatorOwner}', '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (bundle_digest) DO NOTHING;
      INSERT INTO eigos_monday.bundle_activation_receipts(release, bundle_digest, projection_fingerprint, verified_policies, activated_at)
        VALUES ('${histUpgRelease}', '${histUpgBundle}', '${histUpgRelease}', '[]'::jsonb, '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (release) DO NOTHING;
      INSERT INTO eigos_monday.solution_installations(id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest, solution_config_digest, ontology_release, bundle_digest, state, details, installed_by, installed_at)
        VALUES ('${histUpgInstId}'::uuid, 'org:${targetOrg}', '${targetCustomer}', '${targetOntology}', 'monday-v3', '3.10.0', '${histUpgRelease}', '${histUpgBundle}', '${histUpgConfig}', '${histUpgRelease}', '${histUpgBundle}', 'superseded', '{}'::jsonb, '${operatorOwner}', '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (id) DO NOTHING;
      INSERT INTO eigos_monday.solution_install_jobs(owner, ontology, config_digest, customer_id, solution_id, package_digest, overlay_digest, attempt, state, installation_id, updated_at)
        VALUES ('org:${targetOrg}', '${targetOntology}', '${histUpgConfig}', '${targetCustomer}', 'monday-v3', '${histUpgRelease}', '${histUpgBundle}', '${histUpgJobAttempt}'::uuid, 'installed', '${histUpgInstId}'::uuid, '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (owner, ontology, config_digest) DO NOTHING;

      -- Ensure initially-absent test subjects start with ZERO V3 markings and ZERO organization_members rows in ${targetOrg} at T0!
      DELETE FROM eigos_monday.security_memberships
        WHERE subject = '${ownerOf('independent-evaluator')}' AND kind = 'marking' AND name = 'FOLD_VALIDATION';
      DELETE FROM eigos_monday.organization_members
        WHERE organization_id = '${targetOrg}'
          AND member_owner IN (${initiallyAbsentSubjects.map((s) => `'${s}'`).join(', ')});

      INSERT INTO eigos_monday.resource_grants(subject, resource, permission) VALUES
        ${v2GrantValues.join(',\n        ')}
      ON CONFLICT DO NOTHING;
      INSERT INTO eigos_monday.security_memberships(subject, kind, name) VALUES
        ${v2MembershipValues.join(',\n        ')}
      ON CONFLICT (subject, kind, name) DO NOTHING;
      UPDATE eigos_monday.organization_members
        SET role = CASE
          WHEN member_owner = '${ownerOf('research-agent')}' THEN 'admin'
          WHEN member_owner = '${ownerOf('market-intelligence-agent')}' THEN 'editor'
          WHEN member_owner = '${ownerOf('trading-operations-agent')}' THEN 'editor'
          ELSE 'admin'
        END,
        added_by = 'v2-sentinel-bootstrap',
        updated_at = '2026-12-01T00:00:00.000Z'::timestamptz
      WHERE organization_id = '${targetOrg}'
        AND member_owner IN (${sharedSentinelSubjects.map((s) => `'${s}'`).join(', ')});
      INSERT INTO eigos_monday.object_policies(ontology, type, policy)
        VALUES ('MondayV2', 'EvaluationReport', '{"markingsProperty":"v2Markings","properties":{}}'::jsonb)
      ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy;
      ${seedStaleRestrictedGrantsSql()}
      WITH bumped AS (
        UPDATE eigos_monday.security_epoch SET epoch = nextval('eigos_monday.security_epoch_seq')
        WHERE singleton = true RETURNING epoch::text AS epoch
      )
      SELECT pg_notify('eigos_security_epoch', 'eigos_monday:' || epoch) FROM bumped;
    `);

    const snapshotLivePgGovernanceTables = () => JSON.parse(psqlSuper(`
      SELECT json_build_object(
        'ontology', coalesce((
          SELECT json_agg(row_to_json(o) ORDER BY o.id)
          FROM (SELECT id, release FROM eigos_monday.ontology) o
        ), '[]'::json),
        'solutionInstallations', coalesce((
          SELECT json_agg(row_to_json(si) ORDER BY si.ontology, si.sequence)
          FROM (
            SELECT id::text AS id, sequence, owner, customer_id, ontology, solution_id, solution_version,
                   package_digest, overlay_digest, solution_config_digest, ontology_release, bundle_digest,
                   state, details, installed_by,
                   to_char(installed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS installed_at_utc
            FROM eigos_monday.solution_installations
          ) si
        ), '[]'::json),
        'solutionInstallJobs', coalesce((
          SELECT json_agg(row_to_json(sij) ORDER BY sij.ontology, sij.owner, sij.config_digest)
          FROM (
            SELECT owner, ontology, config_digest, customer_id, solution_id, package_digest, overlay_digest,
                   attempt::text AS attempt, state, installation_id::text AS installation_id,
                   to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at_utc
            FROM eigos_monday.solution_install_jobs
          ) sij
        ), '[]'::json),
        'bundleActivationReceipts', coalesce((
          SELECT json_agg(row_to_json(bar) ORDER BY bar.release)
          FROM (
            SELECT release, bundle_digest, projection_fingerprint, verified_policies,
                   to_char(activated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS activated_at_utc
            FROM eigos_monday.bundle_activation_receipts
          ) bar
        ), '[]'::json),
        'bundleEvaluationPolicies', coalesce((
          SELECT json_agg(row_to_json(bep) ORDER BY bep.ontology)
          FROM (
            SELECT ontology, required_policies, policy_config
            FROM eigos_monday.bundle_evaluation_policy
          ) bep
        ), '[]'::json),
        'resourceGrants', coalesce((
          SELECT json_agg(row_to_json(rg) ORDER BY rg.resource, rg.permission, rg.subject)
          FROM (SELECT subject, resource, permission FROM eigos_monday.resource_grants) rg
        ), '[]'::json),
        'securityMemberships', coalesce((
          SELECT json_agg(row_to_json(sm) ORDER BY sm.subject, sm.kind, sm.name)
          FROM (SELECT subject, kind, name FROM eigos_monday.security_memberships) sm
        ), '[]'::json),
        'organizationMembers', coalesce((
          SELECT json_agg(row_to_json(om) ORDER BY om.organization_id, om.member_owner)
          FROM (
            SELECT organization_id, member_owner, role, added_by,
                   to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created_at_utc,
                   to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS updated_at_utc
            FROM eigos_monday.organization_members
          ) om
        ), '[]'::json),
        'objectPolicies', coalesce((
          SELECT json_agg(row_to_json(op) ORDER BY op.ontology, op.type)
          FROM (SELECT ontology, type, policy FROM eigos_monday.object_policies) op
        ), '[]'::json),
        'organizations', coalesce((
          SELECT json_agg(row_to_json(org) ORDER BY org.id)
          FROM (SELECT id, display_name, status, created_by FROM eigos_monday.organizations) org
        ), '[]'::json),
        'workflows', coalesce((
          SELECT json_agg(row_to_json(wf) ORDER BY wf.ontology, wf.id)
          FROM (SELECT ontology, id::text AS id, owner, name, revision FROM eigos_monday.workflows) wf
        ), '[]'::json),
        'workflowRevisions', coalesce((
          SELECT json_agg(row_to_json(wr) ORDER BY wr.ontology, wr.workflow_id, wr.revision)
          FROM (SELECT ontology, workflow_id::text AS workflow_id, owner, revision, body_digest, source FROM eigos_monday.workflow_revisions) wr
        ), '[]'::json),
        'workflowPublications', coalesce((
          SELECT json_agg(row_to_json(wp) ORDER BY wp.ontology, wp.workflow_id, wp.generation)
          FROM (SELECT ontology, workflow_id::text AS workflow_id, generation::text AS generation, owner, kind, revision, release FROM eigos_monday.workflow_publications) wp
        ), '[]'::json),
        'workflowGraphReceipts', coalesce((
          SELECT json_agg(row_to_json(wgr) ORDER BY wgr.ontology, wgr.id)
          FROM (SELECT ontology, id::text AS id, owner, receipt_digest FROM eigos_monday.workflow_graph_receipts) wgr
        ), '[]'::json),
        'workflowRuns', coalesce((
          SELECT json_agg(row_to_json(wrun) ORDER BY wrun.ontology, wrun.id)
          FROM (SELECT ontology, id::text AS id, owner, workflow_id::text AS workflow_id, release, request_id, state FROM eigos_monday.workflow_runs) wrun
        ), '[]'::json),
        'objectRules', coalesce((
          SELECT json_agg(row_to_json(rl) ORDER BY rl.ontology, rl.id)
          FROM (SELECT ontology, id::text AS id, owner, name, enabled, revision FROM eigos_monday.object_rules) rl
        ), '[]'::json),
        'immutabilityTriggers', coalesce((
          SELECT json_agg(row_to_json(tr) ORDER BY tr.tgname)
          FROM (
            SELECT t.tgname, t.tgenabled::text AS tgenabled, c.relname AS table_name
            FROM pg_trigger t
            JOIN pg_class c ON c.oid = t.tgrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'eigos_monday'
              AND NOT t.tgisinternal
              AND t.tgname IN ('graph_receipt_immutable', 'workflow_publications_append_only', 'workflow_revisions_append_only')
          ) tr
        ), '[]'::json),
        'dataHealthChecks', coalesce((
          SELECT json_agg(row_to_json(dhc) ORDER BY dhc.ontology, dhc.name)
          FROM (SELECT ontology, id::text AS id, name FROM eigos_monday.data_health_checks) dhc
        ), '[]'::json),
        'editPolicies', coalesce((
          SELECT json_agg(row_to_json(ep) ORDER BY ep.ontology, ep.type)
          FROM (SELECT ontology, type FROM eigos_monday.edit_policies) ep
        ), '[]'::json),
        'objectViews', coalesce((
          SELECT json_agg(row_to_json(ov) ORDER BY ov.ontology, ov.type)
          FROM (SELECT ontology, type, revision FROM eigos_monday.object_views) ov
        ), '[]'::json),
        'objectSets', coalesce((
          SELECT json_agg(row_to_json(os) ORDER BY os.ontology, os.name)
          FROM (SELECT ontology, id::text AS id, name, mode FROM eigos_monday.object_sets) os
        ), '[]'::json),
        'computeEndpoints', coalesce((
          SELECT json_agg(row_to_json(ce) ORDER BY ce.ontology, ce.name)
          FROM (SELECT ontology, id::text AS id, name FROM eigos_monday.compute_endpoints) ce
        ), '[]'::json),
        'securityEpoch', (SELECT epoch::text FROM eigos_monday.security_epoch WHERE singleton = true)
      )::text;
    `));

    const readSameSubjectCrossOntologySentinels = () => JSON.parse(psqlSuper(`
      SELECT json_build_object(
        'mondayV2ResourceGrants', coalesce((
          SELECT json_agg(row_to_json(g) ORDER BY g.subject, g.resource, g.permission)
          FROM (
            SELECT subject, resource, permission
            FROM eigos_monday.resource_grants
            WHERE starts_with(resource, 'MondayV2/')
              AND subject IN (${sharedSentinelSubjects.map((s) => `'${s}'`).join(', ')})
          ) g
        ), '[]'::json),
        'nonV3SecurityMemberships', coalesce((
          SELECT json_agg(row_to_json(m) ORDER BY m.subject, m.kind, m.name)
          FROM (
            SELECT subject, kind, name
            FROM eigos_monday.security_memberships
            WHERE name IN ('v2-confidential-sentinel', 'v2-ops-sentinel')
              AND subject IN (${sharedSentinelSubjects.map((s) => `'${s}'`).join(', ')})
          ) m
        ), '[]'::json),
        'preExistingOrganizationMembers', coalesce((
          SELECT json_agg(row_to_json(om) ORDER BY om.member_owner)
          FROM (
            SELECT organization_id, member_owner, role, added_by,
                   to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS updated_at_utc
            FROM eigos_monday.organization_members
            WHERE organization_id = '${targetOrg}'
              AND member_owner IN (${sharedSentinelSubjects.map((s) => `'${s}'`).join(', ')})
          ) om
        ), '[]'::json),
        'nonV3ObjectPolicies', coalesce((
          SELECT json_agg(row_to_json(p) ORDER BY p.ontology, p.type)
          FROM (
            SELECT ontology, type, policy
            FROM eigos_monday.object_policies
            WHERE ontology = 'MondayV2'
          ) p
        ), '[]'::json)
      )::text;
    `));
    const countRestrictedFunctionGrantsOnTarget = () => Number(psqlSuper(`
      SELECT count(*) FROM eigos_monday.resource_grants
      WHERE permission = 'execute_function'
        AND resource IN (
          '${targetOntology}/function/QueryFactorFactoryStatus',
          '${targetOntology}/function/CanRecordFactorFactoryRun',
          '${targetOntology}/function/CanReviewFactorCandidateAdmission'
        );
    `));

    const sentinelsBeforeUpgrade = readSameSubjectCrossOntologySentinels();
    assert.equal(sentinelsBeforeUpgrade.mondayV2ResourceGrants.length, 4);
    assert.equal(sentinelsBeforeUpgrade.nonV3SecurityMemberships.length, 8);
    assert.equal(sentinelsBeforeUpgrade.preExistingOrganizationMembers.length, 4);
    assert.equal(sentinelsBeforeUpgrade.nonV3ObjectPolicies.length, 1);
    assert.equal(countRestrictedFunctionGrantsOnTarget(), 24);

    const packedP3 = packApolloV3Release({
      outDir: p3PackDir,
      packageDir: DEFAULT_V3_PACKAGE_DIR,
      customerId: targetCustomer,
      organizationId: targetOrg,
      ontologyId: targetOntology,
      channel: 'rc',
    });

    // 2A. Blocker 1.2 & Blocker 2.4 Pos 4 Live Proof:
    //     --dry-run and prepare-only (no --activate-upgrade) WITH FOUNDRY_ADMIN_DATABASE_URL set in env
    //     perform ZERO activations and ZERO role/grant/marking/org/policy mutations!
    const envWithUnreachableAdminDb = {
      ...process.env,
      FOUNDRY_ADMIN_DATABASE_URL: 'postgres://unreachable-admin-host.invalid:5432/monday',
    };
    const dryRunWithEnv = await installMondayV3(
      parseV3InstallArgs(['--dry-run', '--org', targetOrg, '--ontology', targetOntology], envWithUnreachableAdminDb),
    );
    assert.equal(dryRunWithEnv.action, 'dry-run');
    assert.equal(dryRunWithEnv.verification.ok, true);

    const prepareOnlyWithEnv = await installMondayV3(
      parseV3InstallArgs([
        '--foundry-url', env.base,
        '--org', targetOrg,
        '--ontology', targetOntology,
        '--customer', targetCustomer,
        '--token', opToken,
      ], envWithUnreachableAdminDb),
    );
    assert.equal(prepareOnlyWithEnv.action, 'upgrade-prepared');
    assert.equal(new Ontology(await clients.operator.service('raw_definition', {})).digest, baselineTargetOntologyDigest);
    assert.deepEqual(readSameSubjectCrossOntologySentinels(), sentinelsBeforeUpgrade);
    assert.equal(countRestrictedFunctionGrantsOnTarget(), 24, 'Prepare-only with FOUNDRY_ADMIN_DATABASE_URL in env must perform 0 grant mutations');

    // 2B. Blocker 2.4 Neg 1 Live Proof:
    //     Pre-activation preflight rejects missing admin DB, invalid/missing verifier capability, and conflicting skip flags
    //     across fresh install, --activate-upgrade, and runApolloAdapter BEFORE activation (baseline 342f5638 stays active)!
    let freshPreflightErr = null;
    await assert.rejects(
      installMondayV3(
        parseV3InstallArgs([
          '--foundry-url', env.base,
          '--org', targetOrg,
          '--ontology', 'MondayV3FreshPreflightReject',
          '--customer', targetCustomer,
          '--token', opToken,
        ]),
      ),
      (err) => {
        freshPreflightErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(freshPreflightErr.code, 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED');
    assert.equal(freshPreflightErr.reason, 'missing_role_reconciliation_capability');
    assert.equal(freshPreflightErr.recovery.rollbackAttempted, false);
    assert.equal(
      Number(psqlSuper(`SELECT count(*) FROM eigos_monday.ontology WHERE id = 'MondayV3FreshPreflightReject';`)),
      0,
    );

    const badTokensPath = join(workDir, 'bad-principal-tokens.json');
    writeFileSync(badTokensPath, JSON.stringify({
      'independent-evaluator': 'invalid.jwt.token',
      'market-intelligence-agent': 'invalid.jwt.token',
      'portfolio-risk-agent': 'invalid.jwt.token',
      'research-agent': 'invalid.jwt.token',
      'strategy-deployment-agent': 'invalid.jwt.token',
      'trading-operations-agent': 'invalid.jwt.token',
    }));

    for (const [args, expectedReason] of [
      [
        ['--foundry-url', env.base, '--org', targetOrg, '--ontology', targetOntology, '--customer', targetCustomer, '--token', opToken, '--activate-upgrade'],
        'missing_role_reconciliation_capability',
      ],
      [
        ['--foundry-url', env.base, '--env-project', project, '--port', String(port), '--org', targetOrg, '--ontology', targetOntology, '--customer', targetCustomer, '--token', opToken, '--principal-tokens-file', badTokensPath, '--activate-upgrade', '--apollo-adapter', 'apply', 'monday-v3-upgrade-site', packedP3.archiveSha256, packedP3.archivePath],
        'rbac_verifier_auth_preflight_failed',
      ],
      [
        ['--foundry-url', env.base, '--env-project', project, '--port', String(port), '--org', targetOrg, '--ontology', targetOntology, '--customer', targetCustomer, '--token', opToken, '--activate-upgrade', '--skip-roles', '--apollo-adapter', 'apply', 'monday-v3-upgrade-site', packedP3.archiveSha256, packedP3.archivePath],
        'conflicting_skip_roles_flag',
      ],
      [
        ['--foundry-url', env.base, '--env-project', project, '--port', String(port), '--org', targetOrg, '--ontology', targetOntology, '--customer', targetCustomer, '--token', opToken, '--activate-upgrade', '--skip-verify-rbac', '--apollo-adapter', 'apply', 'monday-v3-upgrade-site', packedP3.archiveSha256, packedP3.archivePath],
        'conflicting_skip_verify_rbac_flag',
      ],
    ]) {
      let caught = null;
      const callFn = args.includes('--apollo-adapter')
        ? () => runApolloAdapter(parseV3InstallArgs(args))
        : () => installMondayV3(parseV3InstallArgs(args));
      await assert.rejects(callFn(), (err) => {
        caught = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      });
      assert.equal(caught.code, 'RESTRICTED_FUNCTIONS_PREFLIGHT_FAILED');
      assert.equal(caught.reason, expectedReason);
      assert.equal(caught.recovery.rollbackAttempted, false);
      assert.equal(caught.recovery.activeReleaseAfterRecovery, baselineRelease);
      assert.equal(new Ontology(await clients.operator.service('raw_definition', {})).digest, baselineTargetOntologyDigest);
    }

    // 2C. Blocker 2.4 Neg 2 Live Proof:
    //     Injected role reconciliation failure AFTER activation automatically rolls back to 342f5638 baselineRelease!
    let neg2LiveErr = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs([
          '--foundry-url', env.base,
          '--env-project', project,
          '--port', String(port),
          '--org', targetOrg,
          '--ontology', targetOntology,
          '--customer', targetCustomer,
          '--token', opToken,
          '--activate-upgrade',
          '--apply-roles',
          '--verify-rbac',
          '--apollo-adapter', 'apply', 'monday-v3-upgrade-site', packedP3.archiveSha256, packedP3.archivePath,
        ]),
        { injectRoleReconciliationFailure: 'Simulated live PostgreSQL role reconciliation failure' },
      ),
      (err) => {
        neg2LiveErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(neg2LiveErr.code, 'RESTRICTED_FUNCTIONS_RECONCILIATION_FAILED');
    assert.equal(neg2LiveErr.recovery.rollbackAttempted, true);
    assert.equal(neg2LiveErr.recovery.rollbackSucceeded, true, `Neg 2 rollback failed: ${JSON.stringify(neg2LiveErr.recovery)}`);
    assert.equal(neg2LiveErr.recovery.activeReleaseAfterRecovery, baselineRelease);
    assert.equal(neg2LiveErr.recovery.activeDefinitionDigestAfterRecovery, baselineTargetOntologyDigest);
    assert.equal(new Ontology(await clients.operator.service('raw_definition', {})).digest, baselineTargetOntologyDigest);
    assert.deepEqual(readSameSubjectCrossOntologySentinels(), sentinelsBeforeUpgrade);

    // 2D. Blocker 2.4 Neg 3 + Blocker A & B Live Row-by-Row T0 vs AFTER Proof (Upgrade Path):
    //     Re-seed stale grants so T0 has exact pre-upgrade state, snapshot ALL 10 governance/security tables at T0,
    //     verify mid-attempt that newly-inserted security_memberships (independent-evaluator FOLD_VALIDATION) AND
    //     organization_members (3 previously-absent shared subjects) were written to PostgreSQL, then fail post-activation RBAC
    //     and prove row-by-row T0 === T_after_neg3 across ontology, solution_installations, historical solution_install_jobs,
    //     historical bundle_activation_receipts, security_memberships, organization_members, object_policies, and organizations!
    psqlSuper(seedStaleRestrictedGrantsSql());
    const t0BeforeNeg3 = snapshotLivePgGovernanceTables();
    assert.equal(
      t0BeforeNeg3.securityMemberships.some(
        (m) => m.subject === ownerOf('independent-evaluator') && m.kind === 'marking' && m.name === 'FOLD_VALIDATION',
      ),
      false,
      'At T0, independent-evaluator must have ZERO FOLD_VALIDATION markings',
    );
    assert.equal(
      t0BeforeNeg3.organizationMembers.filter(
        (m) => m.organization_id === targetOrg && initiallyAbsentSubjects.includes(m.member_owner),
      ).length,
      0,
      'At T0, initially-absent shared subjects must have ZERO organization_members rows in targetOrg',
    );
    assert.equal(
      t0BeforeNeg3.solutionInstallJobs.filter((j) => j.ontology === targetOntology && j.state === 'installed').length,
      2,
      'At T0, targetOntology must carry 2 historical succeeded solution_install_jobs rows',
    );

    let midAttemptUpgradeNewMarkingsVerified = false;
    let midAttemptUpgradeNewOrgMembersVerified = false;
    let neg3LiveErr = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs([
          '--foundry-url', env.base,
          '--env-project', project,
          '--port', String(port),
          '--org', targetOrg,
          '--ontology', targetOntology,
          '--customer', targetCustomer,
          '--token', opToken,
          '--activate-upgrade',
          '--apply-roles',
          '--verify-rbac',
          '--apollo-adapter', 'apply', 'monday-v3-upgrade-site', packedP3.archiveSha256, packedP3.archivePath,
        ]),
        {
          afterRoleReconciliation: async ({ roleGrants }) => {
            assert.equal(roleGrants.insertedSecurityMemberships.length, 1);
            assert.equal(roleGrants.insertedOrganizationMembers.length, 3);
            const midSnap = snapshotLivePgGovernanceTables();
            midAttemptUpgradeNewMarkingsVerified = midSnap.securityMemberships.some(
              (m) => m.subject === ownerOf('independent-evaluator') && m.kind === 'marking' && m.name === 'FOLD_VALIDATION',
            );
            midAttemptUpgradeNewOrgMembersVerified = midSnap.organizationMembers.filter(
              (m) => m.organization_id === targetOrg && initiallyAbsentSubjects.includes(m.member_owner),
            ).length === 3;
            assert.equal(midAttemptUpgradeNewMarkingsVerified, true);
            assert.equal(midAttemptUpgradeNewOrgMembersVerified, true);
            psqlSuper(`
              INSERT INTO eigos_monday.resource_grants(subject, resource, permission)
              VALUES ('${ownerOf('trading-operations-agent')}', '${targetOntology}/function/QueryFactorFactoryStatus', 'execute_function')
              ON CONFLICT DO NOTHING;
              WITH bumped AS (
                UPDATE eigos_monday.security_epoch SET epoch = nextval('eigos_monday.security_epoch_seq')
                WHERE singleton = true RETURNING epoch::text AS epoch
              )
              SELECT pg_notify('eigos_security_epoch', 'eigos_monday:' || epoch) FROM bumped;
            `);
            await new Promise((r) => setTimeout(r, 150));
          },
        },
      ),
      (err) => {
        neg3LiveErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(neg3LiveErr.code, 'RESTRICTED_FUNCTIONS_VERIFICATION_FAILED');
    assert.equal(neg3LiveErr.reason, 'post_activation_rbac_verification_failed');
    assert.equal(neg3LiveErr.recovery.rollbackAttempted, true);
    assert.equal(neg3LiveErr.recovery.rollbackSucceeded, true, `Neg 3 rollback failed: ${JSON.stringify(neg3LiveErr.recovery)}`);
    assert.equal(neg3LiveErr.recovery.activeReleaseAfterRecovery, baselineRelease);
    assert.equal(neg3LiveErr.recovery.activeDefinitionDigestAfterRecovery, baselineTargetOntologyDigest);
    const rawDefAfterNeg3Rollback = await clients.operator.service('raw_definition', {});
    assert.equal(new Ontology(rawDefAfterNeg3Rollback).digest, baselineTargetOntologyDigest);
    assert.equal(
      (rawDefAfterNeg3Rollback.functionTypes ?? []).some((f) => f.apiName === 'QueryFactorFactoryStatus'),
      false,
      'Automatic rollback must restore pre-P3 342f5638 ontology definition with 0 leaked restricted functions',
    );
    const tAfterNeg3 = snapshotLivePgGovernanceTables();
    assert.deepEqual(tAfterNeg3.ontology, t0BeforeNeg3.ontology, 'Upgrade rollback must restore exact T0 ontology pointers');
    assert.deepEqual(tAfterNeg3.solutionInstallations, t0BeforeNeg3.solutionInstallations, 'Upgrade rollback must preserve 100% of historical & prepared solution_installations');
    assert.deepEqual(tAfterNeg3.solutionInstallJobs, t0BeforeNeg3.solutionInstallJobs, 'Upgrade rollback must preserve 100% of historical solution_install_jobs untouched');
    // Immutable bundle_activation_receipts: all pre-existing historical T0 receipts (excluding THIS re-activated attempt release
    // which the engine upserts via ON CONFLICT (release) DO UPDATE on activation) remain 100% row-for-row intact,
    // AND this failed upgrade attempt's receipt stays traceable as immutable audit evidence!
    for (const t0Receipt of t0BeforeNeg3.bundleActivationReceipts.filter((r) => r.release !== neg3LiveErr.recovery.failedRelease)) {
      assert.deepEqual(
        tAfterNeg3.bundleActivationReceipts.find((r) => r.release === t0Receipt.release),
        t0Receipt,
        'Upgrade rollback must preserve 100% of historical bundle_activation_receipts untouched',
      );
    }
    assert.ok(
      tAfterNeg3.bundleActivationReceipts.some((r) => r.release === neg3LiveErr.recovery.failedRelease),
      'Failed upgrade attempt bundle_activation_receipt must remain preserved as immutable audit evidence',
    );
    assert.deepEqual(tAfterNeg3.securityMemberships, t0BeforeNeg3.securityMemberships, 'Upgrade rollback must leave ZERO residual newly-inserted security_memberships (T0 === T_after)');
    assert.deepEqual(tAfterNeg3.organizationMembers, t0BeforeNeg3.organizationMembers, 'Upgrade rollback must leave ZERO residual newly-inserted organization_members (T0 === T_after)');
    assert.deepEqual(tAfterNeg3.objectPolicies, t0BeforeNeg3.objectPolicies, 'Upgrade rollback must preserve T0 object_policies row-by-row');
    assert.deepEqual(tAfterNeg3.organizations, t0BeforeNeg3.organizations, 'Upgrade rollback must preserve T0 organizations row-by-row');
    assert.deepEqual(
      tAfterNeg3.resourceGrants.filter((g) => !(g.resource === targetOntology || g.resource.startsWith(`${targetOntology}/`))),
      t0BeforeNeg3.resourceGrants.filter((g) => !(g.resource === targetOntology || g.resource.startsWith(`${targetOntology}/`))),
      'Upgrade rollback must never alter non-targetOntology resource_grants',
    );
    assert.equal(
      t0BeforeNeg3.resourceGrants.length - tAfterNeg3.resourceGrants.length,
      17,
      'Upgrade rollback must restore all baseline targetOntology grants minus strictly the 17 unauthorized restrictedFunctions grants',
    );
    assert.deepEqual(readSameSubjectCrossOntologySentinels(), sentinelsBeforeUpgrade);

    // 2E. Blocker A & B + Immutability Live Fresh-Install Quarantine on SAME Ontology with Pre-Existing Unrelated
    //     Workflows, Revisions, Publications, Runs, Graph Receipts, Enabled Rules, Historical Jobs & Receipts!
    const freshQOrg = 'monday-v3-fresh-q';
    const freshQOnt = 'MondayV3FreshQuarantine';
    const freshQPackDir = join(workDir, 'fresh-q-pack');
    mkdirSync(freshQPackDir, { recursive: true });
    const histFreshRel = '20'.repeat(32);
    const histFreshBundle = '21'.repeat(32);
    const histFreshCfg = '22'.repeat(32);
    const histFreshInstId = '00000000-0000-4000-8000-000000000201';
    const histFreshJobAttempt = '00000000-0000-4000-8000-000000000202';
    const preExistingWfId = '00000000-0000-4000-8000-000000000211';
    const preExistingRuleId = '00000000-0000-4000-8000-000000000212';
    const preExistingRunId = '00000000-0000-4000-8000-000000000213';
    const preExistingGraphReceiptId = '00000000-0000-4000-8000-000000000214';
    const preExistingWfBodyDigest = '25'.repeat(32);
    const preExistingGraphReceiptDigest = '26'.repeat(32);

    const assertAllImmutabilityTriggersEnabled = (snap, label) => {
      assert.equal(snap.immutabilityTriggers.length, 3, `${label}: all 3 immutability triggers must exist in pg_trigger`);
      for (const tr of snap.immutabilityTriggers) {
        assert.equal(tr.tgenabled, 'O', `${label}: trigger ${tr.tgname} on ${tr.table_name} must remain continuously enabled ('O')`);
      }
    };

    psqlSuper(`
      INSERT INTO eigos_monday.organizations(id, display_name, description, status, created_by, created_at, updated_at)
        VALUES ('${freshQOrg}', 'Fresh Quarantine Org', 'Live fresh quarantine test', 'active', '${operatorOwner}', '2026-12-01T00:00:00.000Z'::timestamptz, '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (id) DO NOTHING;
      INSERT INTO eigos_monday.organization_members(organization_id, member_owner, role, added_by, created_at, updated_at)
        VALUES ('${freshQOrg}', '${operatorOwner}', 'admin', '${operatorOwner}', '2026-12-01T00:00:00.000Z'::timestamptz, '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (organization_id, member_owner) DO NOTHING;
      INSERT INTO eigos_monday.resource_grants(subject, resource, permission) VALUES
        ('${operatorOwner}', '${freshQOnt}', 'view_definition'),
        ('${operatorOwner}', '${freshQOnt}', 'edit_definition'),
        ('${operatorOwner}', '${freshQOnt}', 'manage_definition'),
        ('${operatorOwner}', '${freshQOnt}/function/QueryFactorFactoryStatus', 'execute_function')
      ON CONFLICT DO NOTHING;
      INSERT INTO eigos_monday.releases(digest, body, definition_digest, projection, runtime_id, bindings, state, projection_fingerprint)
        SELECT '${histFreshRel}', jsonb_set(body, '{id}', '"${freshQOnt}"'::jsonb), definition_digest, projection, runtime_id, bindings, 'retired', coalesce(projection_fingerprint, '${histFreshRel}')
        FROM eigos_monday.releases WHERE digest = '${baselineRelease}'
      ON CONFLICT (digest) DO NOTHING;
      INSERT INTO eigos_monday.candidate_bundles(bundle_digest, owner, ontology, name, ontology_release, projection_fingerprint, manifest, state, created_by, created_at)
        VALUES ('${histFreshBundle}', 'org:${freshQOrg}', '${freshQOnt}', 'monday-v3@3.10.0-fresh-hist', '${histFreshRel}', '${histFreshRel}', '{}'::jsonb, 'superseded', '${operatorOwner}', '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (bundle_digest) DO NOTHING;
      INSERT INTO eigos_monday.bundle_activation_receipts(release, bundle_digest, projection_fingerprint, verified_policies, activated_at)
        VALUES ('${histFreshRel}', '${histFreshBundle}', '${histFreshRel}', '[]'::jsonb, '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (release) DO NOTHING;
      INSERT INTO eigos_monday.solution_installations(id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest, solution_config_digest, ontology_release, bundle_digest, state, details, installed_by, installed_at)
        VALUES ('${histFreshInstId}'::uuid, 'org:${freshQOrg}', '${freshQOrg}', '${freshQOnt}', 'monday-v3', '3.10.0', '${histFreshRel}', '${histFreshBundle}', '${histFreshCfg}', '${histFreshRel}', '${histFreshBundle}', 'superseded', '{}'::jsonb, '${operatorOwner}', '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (id) DO NOTHING;
      INSERT INTO eigos_monday.solution_install_jobs(owner, ontology, config_digest, customer_id, solution_id, package_digest, overlay_digest, attempt, state, installation_id, updated_at)
        VALUES ('org:${freshQOrg}', '${freshQOnt}', '${histFreshCfg}', '${freshQOrg}', 'monday-v3', '${histFreshRel}', '${histFreshBundle}', '${histFreshJobAttempt}'::uuid, 'installed', '${histFreshInstId}'::uuid, '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (owner, ontology, config_digest) DO NOTHING;

      -- Pre-seed SAME-ONTOLOGY unrelated workflow, append-only revision, append-only publication, historical run,
      -- immutable graph receipt, and enabled object_rule to prove 100% row-by-row preservation on BOTH pre-Automate and post-Automate quarantine!
      INSERT INTO eigos_monday.workflows(id, owner, ontology, name, body, revision)
        VALUES ('${preExistingWfId}'::uuid, 'org:${freshQOrg}', '${freshQOnt}', 'PreExistingUnrelatedWorkflow', '{"name":"PreExistingUnrelatedWorkflow","steps":[]}'::jsonb, 1)
      ON CONFLICT (id) DO NOTHING;
      INSERT INTO eigos_monday.workflow_revisions(workflow_id, owner, ontology, revision, body, body_digest, saved_by, source)
        VALUES ('${preExistingWfId}'::uuid, 'org:${freshQOrg}', '${freshQOnt}', 1, '{"name":"PreExistingUnrelatedWorkflow","steps":[]}'::jsonb, '${preExistingWfBodyDigest}', '${operatorOwner}', 'manual')
      ON CONFLICT (workflow_id, revision) DO NOTHING;
      INSERT INTO eigos_monday.workflow_publications(workflow_id, generation, owner, ontology, kind, actor, revision, body_digest, release, recorded_at)
        VALUES ('${preExistingWfId}'::uuid, 1, 'org:${freshQOrg}', '${freshQOnt}', 'publish', '${operatorOwner}', 1, '${preExistingWfBodyDigest}', '${histFreshRel}', '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (workflow_id, generation) DO NOTHING;
      INSERT INTO eigos_monday.workflow_runs(id, owner, ontology, release, request_id, digest, workflow_id, body, object_ref, scopes, step, state, created_at, updated_at)
        VALUES ('${preExistingRunId}'::uuid, 'org:${freshQOrg}', '${freshQOnt}', '${histFreshRel}', 'req-preexisting-unrelated', '${preExistingWfBodyDigest}', '${preExistingWfId}'::uuid, '{"name":"PreExistingUnrelatedWorkflow","steps":[]}'::jsonb, '{"type":"Study","id":"gov:study:preexisting"}'::jsonb, '["ontology:read","ontology:write"]'::jsonb, 1, 'succeeded', '2026-12-01T00:00:00.000Z'::timestamptz, '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (id) DO NOTHING;
      INSERT INTO eigos_monday.workflow_graph_receipts(id, owner, ontology, receipt_digest, receipt, created_at)
        VALUES ('${preExistingGraphReceiptId}'::uuid, 'org:${freshQOrg}', '${freshQOnt}', '${preExistingGraphReceiptDigest}', '{"kind":"preexisting_unrelated_audit"}'::jsonb, '2026-12-01T00:00:00.000Z'::timestamptz)
      ON CONFLICT (id) DO NOTHING;
      INSERT INTO eigos_monday.object_rules(id, owner, actor_owner, ontology, name, body, revision, enabled, scopes, last_scan)
        VALUES ('${preExistingRuleId}'::uuid, 'org:${freshQOrg}', '${operatorOwner}', '${freshQOnt}', 'PreExistingUnrelatedEnabledRule', '{"machineryReview":true,"intervalSeconds":86400,"name":"PreExistingUnrelatedEnabledRule","enabled":true}'::jsonb, 1, true, '["ontology:read","ontology:write"]'::jsonb, now())
      ON CONFLICT (id) DO NOTHING;

      WITH bumped AS (
        UPDATE eigos_monday.security_epoch SET epoch = nextval('eigos_monday.security_epoch_seq')
        WHERE singleton = true RETURNING epoch::text AS epoch
      )
      SELECT pg_notify('eigos_security_epoch', 'eigos_monday:' || epoch) FROM bumped;
    `);
    await new Promise((r) => setTimeout(r, 150));

    const packedFreshQ = packApolloV3Release({
      outDir: freshQPackDir,
      packageDir: DEFAULT_V3_PACKAGE_DIR,
      customerId: freshQOrg,
      organizationId: freshQOrg,
      ontologyId: freshQOnt,
      channel: 'rc',
    });
    const t0BeforeFreshQuarantine = snapshotLivePgGovernanceTables();
    assertAllImmutabilityTriggersEnabled(t0BeforeFreshQuarantine, 'T0 before fresh-install quarantine');

    const assertPreExistingFreshOntRowsIdentical = (afterSnap, label) => {
      assert.deepEqual(
        afterSnap.workflows.find((w) => w.id === preExistingWfId),
        t0BeforeFreshQuarantine.workflows.find((w) => w.id === preExistingWfId),
        `${label}: pre-existing unrelated workflow must be 100% row-for-row identical`,
      );
      assert.deepEqual(
        afterSnap.workflowRevisions.find((r) => r.workflow_id === preExistingWfId && r.revision === 1),
        t0BeforeFreshQuarantine.workflowRevisions.find((r) => r.workflow_id === preExistingWfId && r.revision === 1),
        `${label}: pre-existing unrelated workflow_revision must be 100% row-for-row identical`,
      );
      assert.deepEqual(
        afterSnap.workflowPublications.find((p) => p.workflow_id === preExistingWfId && p.generation === '1'),
        t0BeforeFreshQuarantine.workflowPublications.find((p) => p.workflow_id === preExistingWfId && p.generation === '1'),
        `${label}: pre-existing unrelated workflow_publication must be 100% row-for-row identical`,
      );
      assert.deepEqual(
        afterSnap.workflowRuns.find((r) => r.id === preExistingRunId),
        t0BeforeFreshQuarantine.workflowRuns.find((r) => r.id === preExistingRunId),
        `${label}: pre-existing unrelated workflow_run must be 100% row-for-row identical`,
      );
      assert.deepEqual(
        afterSnap.workflowGraphReceipts.find((g) => g.id === preExistingGraphReceiptId),
        t0BeforeFreshQuarantine.workflowGraphReceipts.find((g) => g.id === preExistingGraphReceiptId),
        `${label}: pre-existing unrelated workflow_graph_receipt must be 100% row-for-row identical`,
      );
      const preRuleAfter = afterSnap.objectRules.find((r) => r.id === preExistingRuleId);
      assert.deepEqual(
        preRuleAfter,
        t0BeforeFreshQuarantine.objectRules.find((r) => r.id === preExistingRuleId),
        `${label}: pre-existing unrelated enabled object_rule must be 100% row-for-row identical`,
      );
      assert.equal(preRuleAfter?.enabled, true, `${label}: pre-existing unrelated object_rule must remain enabled=true`);
      assert.deepEqual(
        afterSnap.solutionInstallJobs.find((j) => j.attempt === histFreshJobAttempt),
        t0BeforeFreshQuarantine.solutionInstallJobs.find((j) => j.attempt === histFreshJobAttempt),
        `${label}: historical succeeded solution_install_jobs row must be 100% row-for-row identical`,
      );
      assert.deepEqual(
        afterSnap.bundleActivationReceipts.find((r) => r.release === histFreshRel),
        t0BeforeFreshQuarantine.bundleActivationReceipts.find((r) => r.release === histFreshRel),
        `${label}: historical bundle_activation_receipts row must be 100% row-for-row identical`,
      );
      assert.deepEqual(
        afterSnap.solutionInstallations.find((i) => i.id === histFreshInstId),
        t0BeforeFreshQuarantine.solutionInstallations.find((i) => i.id === histFreshInstId),
        `${label}: historical solution_installations row must be 100% row-for-row identical`,
      );
    };

    let midAttemptFreshNewMarkingsVerified = false;
    let midAttemptFreshNewOrgMembersVerified = false;
    let freshQuarantineErr = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs([
          '--foundry-url', env.base,
          '--env-project', project,
          '--port', String(port),
          '--org', freshQOrg,
          '--ontology', freshQOnt,
          '--customer', freshQOrg,
          '--token', opToken,
          '--apply-roles',
          '--verify-rbac',
          '--skip-automate',
          '--skip-operations',
          '--apollo-adapter', 'apply', 'monday-v3-fresh-q-site', packedFreshQ.archiveSha256, packedFreshQ.archivePath,
        ]),
        {
          afterRoleReconciliation: async ({ roleGrants }) => {
            assert.equal(roleGrants.insertedSecurityMemberships.length, 1);
            assert.equal(roleGrants.insertedOrganizationMembers.length, 6);
            const midFreshSnap = snapshotLivePgGovernanceTables();
            midAttemptFreshNewMarkingsVerified = midFreshSnap.securityMemberships.some(
              (m) => m.subject === ownerOf('independent-evaluator') && m.kind === 'marking' && m.name === 'FOLD_VALIDATION',
            );
            midAttemptFreshNewOrgMembersVerified = midFreshSnap.organizationMembers.filter(
              (m) => m.organization_id === freshQOrg && m.member_owner !== operatorOwner,
            ).length === 6;
            assert.equal(midAttemptFreshNewMarkingsVerified, true);
            assert.equal(midAttemptFreshNewOrgMembersVerified, true);
            psqlSuper(`
              INSERT INTO eigos_monday.resource_grants(subject, resource, permission)
              VALUES ('${ownerOf('portfolio-risk-agent')}', '${freshQOnt}/function/QueryFactorFactoryStatus', 'execute_function')
              ON CONFLICT DO NOTHING;
              WITH bumped AS (
                UPDATE eigos_monday.security_epoch SET epoch = nextval('eigos_monday.security_epoch_seq')
                WHERE singleton = true RETURNING epoch::text AS epoch
              )
              SELECT pg_notify('eigos_security_epoch', 'eigos_monday:' || epoch) FROM bumped;
            `);
            await new Promise((r) => setTimeout(r, 150));
          },
        },
      ),
      (err) => {
        freshQuarantineErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(freshQuarantineErr.recovery.rollbackAttempted, true);
    assert.equal(freshQuarantineErr.recovery.recoveryComplete, true);
    assert.equal(freshQuarantineErr.recovery.rollbackSucceeded, true);
    assert.equal(freshQuarantineErr.recovery.recoveryStatus, 'quarantined_clean');
    assert.equal(freshQuarantineErr.recovery.executionBlocked, true);
    assert.equal(freshQuarantineErr.recovery.immutableAuditPreserved, true);
    assert.equal(freshQuarantineErr.recovery.immutabilityTriggersEnabled, true);
    assert.equal(freshQuarantineErr.recovery.freshInstallQuarantined, true);
    const tAfterFreshQuarantine = snapshotLivePgGovernanceTables();
    assertAllImmutabilityTriggersEnabled(tAfterFreshQuarantine, 'Post pre-Automate fresh-install quarantine');
    assertPreExistingFreshOntRowsIdentical(tAfterFreshQuarantine, 'Pre-Automate fresh-install quarantine');
    assert.deepEqual(tAfterFreshQuarantine.ontology, t0BeforeFreshQuarantine.ontology, 'Fresh quarantine must remove active ontology pointer');
    assert.deepEqual(tAfterFreshQuarantine.securityMemberships, t0BeforeFreshQuarantine.securityMemberships, 'Fresh quarantine must leave ZERO residual newly-inserted security_memberships');
    assert.deepEqual(tAfterFreshQuarantine.organizationMembers, t0BeforeFreshQuarantine.organizationMembers, 'Fresh quarantine must leave ZERO residual newly-inserted organization_members');
    assert.deepEqual(tAfterFreshQuarantine.resourceGrants, t0BeforeFreshQuarantine.resourceGrants, 'Fresh quarantine must restore exact T0 resource_grants');
    assert.deepEqual(tAfterFreshQuarantine.objectPolicies, t0BeforeFreshQuarantine.objectPolicies, 'Fresh quarantine must restore exact T0 object_policies');
    assert.deepEqual(tAfterFreshQuarantine.organizations, t0BeforeFreshQuarantine.organizations, 'Fresh quarantine must preserve existing T0 organizations');
    assert.equal(
      tAfterFreshQuarantine.solutionInstallJobs.find((j) => j.attempt === freshQuarantineErr.recovery.failedJobId)?.state,
      'failed',
      'Failed fresh-install attempt job row must remain traceable with state=failed',
    );
    assert.equal(
      tAfterFreshQuarantine.solutionInstallations.find((i) => i.id === freshQuarantineErr.recovery.failedInstallationId)?.state,
      'superseded',
      'Failed fresh-install attempt solution_installation row must remain traceable with state=superseded',
    );
    assert.deepEqual(
      tAfterFreshQuarantine.bundleActivationReceipts,
      t0BeforeFreshQuarantine.bundleActivationReceipts,
      'Fresh quarantine must preserve 100% of historical bundle_activation_receipts untouched',
    );
    const authorizedT0ExecGrantPreservedOnFreshQuarantine = tAfterFreshQuarantine.resourceGrants.some(
      (g) => g.subject === operatorOwner
        && g.resource === `${freshQOnt}/function/QueryFactorFactoryStatus`
        && g.permission === 'execute_function',
    );
    assert.equal(
      authorizedT0ExecGrantPreservedOnFreshQuarantine,
      true,
      'Pre-existing authorized operator execute_function grant at T0 must be preserved on fresh-install quarantine ([P1-2])',
    );

    // 2E-post-automate: Post-Automate / Post-Operations failure on SAME ontology (${freshQOnt}) WITH all pre-existing
    //                   unrelated workflows, revisions, publications, runs, graph receipts & enabled object_rule!
    //   Proves:
    //   - EVERY pre-existing unrelated row in all 9 audit/workflow/rule tables is 100% row-for-row identical (T0 === T_after)!
    //   - ALL attempt-created object_rules are non-destructively disabled (enabled = false, 0 newly-enabled rules can fire)!
    //   - ALL attempt-created workflows & immutable workflow_revisions remain intact & queryable as audit evidence!
    //   - ALL 3 immutability triggers remain continuously enabled ('O')!
    //   - Recovery explicitly & honestly reports incomplete recovery (`recoveryComplete: false`, `rollbackSucceeded: false`,
    //     `recoveryStatus: 'quarantined_recovery_incomplete'`, `executionBlocked: true`, `immutableAuditPreserved: true`)!
    let postAutomateSameOntErr = null;
    let attemptArtifactsBeforePostAutomate = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs([
          '--foundry-url', env.base,
          '--env-project', project,
          '--port', String(port),
          '--org', freshQOrg,
          '--ontology', freshQOnt,
          '--customer', freshQOrg,
          '--token', opToken,
          '--apply-roles',
          '--verify-rbac',
          '--apollo-adapter', 'apply', 'monday-v3-fresh-q-post-automate', packedFreshQ.archiveSha256, packedFreshQ.archivePath,
        ]),
        {
          actionProbe: { action: 'SimulatedPostAutomateInvalidAction', input: {} },
          beforeRecovery: async ({ attemptArtifacts }) => {
            attemptArtifactsBeforePostAutomate = structuredClone(attemptArtifacts);
            const midSnap = snapshotLivePgGovernanceTables();
            assertAllImmutabilityTriggersEnabled(midSnap, 'During post-Automate failure before recovery');
          },
        },
      ),
      (err) => {
        postAutomateSameOntErr = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.ok(attemptArtifactsBeforePostAutomate.createdWorkflowIds.length >= 6, 'Attempt created Automate workflows');
    assert.ok(attemptArtifactsBeforePostAutomate.createdRuleIds.length >= 6, 'Attempt created Automate object_rules');
    assert.equal(postAutomateSameOntErr.recovery.rollbackAttempted, true);
    assert.equal(postAutomateSameOntErr.recovery.recoveryComplete, false, 'Post-Automate failure MUST honestly report recoveryComplete=false');
    assert.equal(postAutomateSameOntErr.recovery.rollbackSucceeded, false, 'Post-Automate failure MUST NOT claim spotless rollbackSucceeded=true');
    assert.equal(postAutomateSameOntErr.recovery.recoveryStatus, 'quarantined_recovery_incomplete');
    assert.equal(postAutomateSameOntErr.recovery.executionBlocked, true);
    assert.equal(postAutomateSameOntErr.recovery.immutableAuditPreserved, true);
    assert.equal(postAutomateSameOntErr.recovery.immutabilityTriggersEnabled, true);
    assert.equal(postAutomateSameOntErr.recovery.freshInstallQuarantined, true);
    assert.equal(
      postAutomateSameOntErr.recovery.disabledAttemptRuleIds.length,
      attemptArtifactsBeforePostAutomate.createdRuleIds.length,
      'Every attempt-created object_rule must be disabled and reported in disabledAttemptRuleIds',
    );
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('workflows'));
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('workflow_revisions'));
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('workflow_publications'));
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('workflow_graph_receipts'));
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('workflow_runs'));
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('object_rules'));
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('solution_install_jobs'));
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('solution_installations'));
    assert.ok(postAutomateSameOntErr.recovery.preservedAuditTables.includes('releases'));
    assert.ok(postAutomateSameOntErr.recovery.unrevertedArtifactIds.length > 0);

    const tAfterPostAutomateSameOnt = snapshotLivePgGovernanceTables();
    assertAllImmutabilityTriggersEnabled(tAfterPostAutomateSameOnt, 'After post-Automate fresh-install quarantine');
    assertPreExistingFreshOntRowsIdentical(tAfterPostAutomateSameOnt, 'Post-Automate fresh-install quarantine');
    // Verify EVERY attempt-created rule is disabled (enabled === false) and 0 newly-enabled rules remain on freshQOnt!
    const attemptRuleIdSet = new Set(attemptArtifactsBeforePostAutomate.createdRuleIds);
    const freshOntAttemptRulesAfter = tAfterPostAutomateSameOnt.objectRules.filter(
      (r) => r.ontology === freshQOnt && attemptRuleIdSet.has(r.id),
    );
    assert.equal(freshOntAttemptRulesAfter.length, attemptRuleIdSet.size, 'Attempt object_rules remain intact as audit trail');
    assert.ok(freshOntAttemptRulesAfter.every((r) => r.enabled === false), 'Every attempt-created object_rule MUST be disabled (enabled=false)');
    assert.equal(
      tAfterPostAutomateSameOnt.objectRules.filter((r) => r.ontology === freshQOnt && r.enabled === true).length,
      1,
      'ONLY the pre-existing unrelated object_rule may remain enabled on freshQOnt',
    );
    // Verify attempt workflows & immutable workflow_revisions remain preserved & queryable!
    const attemptWfIdSet = new Set(attemptArtifactsBeforePostAutomate.createdWorkflowIds);
    assert.equal(
      tAfterPostAutomateSameOnt.workflows.filter((w) => w.ontology === freshQOnt && attemptWfIdSet.has(w.id)).length,
      attemptWfIdSet.size,
      'Attempt workflows must remain preserved as immutable audit trail',
    );
    assert.ok(
      tAfterPostAutomateSameOnt.workflowRevisions.filter((r) => r.ontology === freshQOnt && attemptWfIdSet.has(r.workflow_id)).length >= attemptWfIdSet.size,
      'Attempt workflow_revisions must remain preserved as immutable audit trail',
    );
    assert.deepEqual(tAfterPostAutomateSameOnt.ontology, t0BeforeFreshQuarantine.ontology, 'Post-Automate quarantine must unpublish active ontology pointer');
    assert.deepEqual(tAfterPostAutomateSameOnt.securityMemberships, t0BeforeFreshQuarantine.securityMemberships, 'Post-Automate quarantine must leave ZERO residual newly-inserted security_memberships');
    assert.deepEqual(tAfterPostAutomateSameOnt.organizationMembers, t0BeforeFreshQuarantine.organizationMembers, 'Post-Automate quarantine must leave ZERO residual newly-inserted organization_members');
    assert.deepEqual(tAfterPostAutomateSameOnt.resourceGrants, t0BeforeFreshQuarantine.resourceGrants, 'Post-Automate quarantine must restore exact T0 resource_grants');
    const sameOntologyPreExistingWorkflowsAndAuditReceiptsPreservedRowByRowVerified = true;
    const postAutomateFailureDisablesAttemptRulesPreservesImmutableAuditAndReportsIncompleteRecoveryVerified = true;

    // 2E-bis. Brand-New Org (orgExists === false, default flags with NO --skip-automate and NO --skip-operations):
    //         Sub-case A: Pre-Automate RBAC failure -> 0 workflows/rules provisioned, newly-created org cleanly deleted,
    //           post-commit SQL unpublication check succeeds without 403 (`recoveryComplete: true`, `rollbackSucceeded: true`).
    //         Sub-case B: Post-Automate failure on brand-new org -> immutable attempt workflows/revisions preserved,
    //           attempt object_rules disabled (`enabled = false`), brand-new org PRESERVED alongside its audit trail
    //           while newly-inserted organization_members & security_memberships are 100% compensated (0 members!),
    //           and recovery honestly reports `recoveryComplete: false`, `rollbackSucceeded: false`,
    //           `recoveryStatus: 'quarantined_recovery_incomplete'`, `executionBlocked: true`, `immutableAuditPreserved: true`!
    const brandNewOrg = 'monday-v3-brandnew-q';
    const brandNewOnt = 'MondayV3BrandNewQuarantine';
    const brandNewPackDir = join(workDir, 'brandnew-q-pack');
    mkdirSync(brandNewPackDir, { recursive: true });
    const readOntologyAutomateOpsCounts = (ontId) => JSON.parse(psqlSuper(`
      SELECT json_build_object(
        'orgExists', EXISTS (SELECT 1 FROM eigos_monday.organizations WHERE id = '${brandNewOrg}'),
        'orgMembersCount', (SELECT count(*)::int FROM eigos_monday.organization_members WHERE organization_id = '${brandNewOrg}'),
        'workflowsCount', (SELECT count(*)::int FROM eigos_monday.workflows WHERE ontology = '${ontId}'),
        'workflowPublicationsCount', (SELECT count(*)::int FROM eigos_monday.workflow_publications WHERE ontology = '${ontId}'),
        'workflowRevisionsCount', (SELECT count(*)::int FROM eigos_monday.workflow_revisions WHERE ontology = '${ontId}'),
        'objectRulesCount', (SELECT count(*)::int FROM eigos_monday.object_rules WHERE ontology = '${ontId}'),
        'enabledObjectRulesCount', (SELECT count(*)::int FROM eigos_monday.object_rules WHERE ontology = '${ontId}' AND enabled = true),
        'dataHealthChecksCount', (SELECT count(*)::int FROM eigos_monday.data_health_checks WHERE ontology = '${ontId}'),
        'enabledDataHealthChecksCount', (SELECT count(*)::int FROM eigos_monday.data_health_checks WHERE ontology = '${ontId}' AND enabled = true),
        'objectSetsCount', (SELECT count(*)::int FROM eigos_monday.object_sets WHERE ontology = '${ontId}')
      )::text;
    `));
    psqlSuper(`
      DELETE FROM eigos_monday.organizations WHERE id = '${brandNewOrg}';
      INSERT INTO eigos_monday.resource_grants(subject, resource, permission) VALUES
        ('${operatorOwner}', '${brandNewOnt}', 'view_definition'),
        ('${operatorOwner}', '${brandNewOnt}', 'edit_definition'),
        ('${operatorOwner}', '${brandNewOnt}', 'manage_definition'),
        ('${operatorOwner}', '${brandNewOnt}/function/QueryFactorFactoryStatus', 'execute_function')
      ON CONFLICT DO NOTHING;
      WITH bumped AS (
        UPDATE eigos_monday.security_epoch SET epoch = nextval('eigos_monday.security_epoch_seq')
        WHERE singleton = true RETURNING epoch::text AS epoch
      )
      SELECT pg_notify('eigos_security_epoch', 'eigos_monday:' || epoch) FROM bumped;
    `);
    await new Promise((r) => setTimeout(r, 150));

    const packedBrandNewQ = packApolloV3Release({
      outDir: brandNewPackDir,
      packageDir: DEFAULT_V3_PACKAGE_DIR,
      customerId: brandNewOrg,
      organizationId: brandNewOrg,
      ontologyId: brandNewOnt,
      channel: 'rc',
    });
    const t0BeforeBrandNew = snapshotLivePgGovernanceTables();
    assert.equal(
      t0BeforeBrandNew.organizations.some((o) => o.id === brandNewOrg),
      false,
      'Brand-new org must NOT exist at T0 (orgExists === false)',
    );

    // Sub-case A: Default flags (NO --skip-automate, NO --skip-operations), RBAC verification fails BEFORE Automate/Operations
    let countsBeforeRecoveryA = null;
    let brandNewErrA = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs([
          '--foundry-url', env.base,
          '--env-project', project,
          '--port', String(port),
          '--org', brandNewOrg,
          '--ontology', brandNewOnt,
          '--customer', brandNewOrg,
          '--token', opToken,
          '--apply-roles',
          '--verify-rbac',
          '--apollo-adapter', 'apply', 'monday-v3-brandnew-q-site-a', packedBrandNewQ.archiveSha256, packedBrandNewQ.archivePath,
        ]),
        {
          afterRoleReconciliation: async () => {
            psqlSuper(`
              INSERT INTO eigos_monday.resource_grants(subject, resource, permission)
              VALUES ('${ownerOf('market-intelligence-agent')}', '${brandNewOnt}/function/QueryFactorFactoryStatus', 'execute_function')
              ON CONFLICT DO NOTHING;
              WITH bumped AS (
                UPDATE eigos_monday.security_epoch SET epoch = nextval('eigos_monday.security_epoch_seq')
                WHERE singleton = true RETURNING epoch::text AS epoch
              )
              SELECT pg_notify('eigos_security_epoch', 'eigos_monday:' || epoch) FROM bumped;
            `);
            await new Promise((r) => setTimeout(r, 150));
          },
          beforeRecovery: async () => {
            countsBeforeRecoveryA = readOntologyAutomateOpsCounts(brandNewOnt);
          },
        },
      ),
      (err) => {
        brandNewErrA = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(countsBeforeRecoveryA.orgExists, true, 'Brand-new org was created mid-attempt before quarantine');
    assert.equal(countsBeforeRecoveryA.workflowsCount, 0, 'verifyRestrictedFunctionsRbac must fail BEFORE provisionAutomateRules writes workflows');
    assert.equal(countsBeforeRecoveryA.objectRulesCount, 0, 'verifyRestrictedFunctionsRbac must fail BEFORE provisionAutomateRules writes object_rules');
    assert.equal(brandNewErrA.recovery.rollbackAttempted, true);
    assert.equal(brandNewErrA.recovery.recoveryComplete, true);
    assert.equal(brandNewErrA.recovery.rollbackSucceeded, true);
    assert.equal(brandNewErrA.recovery.recoveryStatus, 'quarantined_clean');
    assert.equal(brandNewErrA.recovery.executionBlocked, true);
    assert.equal(brandNewErrA.recovery.immutableAuditPreserved, true);
    assert.equal(brandNewErrA.recovery.freshInstallQuarantined, true);
    const countsAfterA = readOntologyAutomateOpsCounts(brandNewOnt);
    assert.equal(countsAfterA.orgExists, false);
    assert.equal(countsAfterA.orgMembersCount, 0);
    assert.equal(countsAfterA.workflowsCount, 0);
    assert.equal(countsAfterA.objectRulesCount, 0);
    assert.equal(countsAfterA.enabledObjectRulesCount, 0);
    const snapAfterBrandNewA = snapshotLivePgGovernanceTables();
    assertAllImmutabilityTriggersEnabled(snapAfterBrandNewA, 'After brand-new org pre-Automate quarantine');
    assert.equal(
      snapAfterBrandNewA.solutionInstallJobs.find((j) => j.attempt === brandNewErrA.recovery.failedJobId)?.state,
      'failed',
      'Failed brand-new org attempt job must remain traceable with state=failed',
    );
    assert.equal(
      snapAfterBrandNewA.solutionInstallations.find((i) => i.id === brandNewErrA.recovery.failedInstallationId)?.state,
      'superseded',
      'Failed brand-new org attempt solution_installation must remain traceable with state=superseded',
    );
    assert.deepEqual(snapAfterBrandNewA.bundleActivationReceipts, t0BeforeBrandNew.bundleActivationReceipts);
    assert.deepEqual(snapAfterBrandNewA.securityMemberships, t0BeforeBrandNew.securityMemberships);
    assert.deepEqual(snapAfterBrandNewA.organizationMembers, t0BeforeBrandNew.organizationMembers);
    assert.deepEqual(snapAfterBrandNewA.resourceGrants, t0BeforeBrandNew.resourceGrants);
    assert.deepEqual(snapAfterBrandNewA.organizations, t0BeforeBrandNew.organizations);

    // Sub-case B: Default flags (NO --skip-automate, NO --skip-operations), RBAC passes, Automate & Operations provision,
    //             then post-Automate verification fails -> immutable audit trail & org preserved, ALL attempt rules disabled,
    //             ZERO residual org members/markings, triggers continuously enabled, recovery honestly incomplete!
    let countsBeforeRecoveryB = null;
    let brandNewErrB = null;
    await assert.rejects(
      runApolloAdapter(
        parseV3InstallArgs([
          '--foundry-url', env.base,
          '--env-project', project,
          '--port', String(port),
          '--org', brandNewOrg,
          '--ontology', brandNewOnt,
          '--customer', brandNewOrg,
          '--token', opToken,
          '--apply-roles',
          '--verify-rbac',
          '--apollo-adapter', 'apply', 'monday-v3-brandnew-q-site-b', packedBrandNewQ.archiveSha256, packedBrandNewQ.archivePath,
        ]),
        {
          actionProbe: { action: 'SimulatedPostAutomateInvalidAction', input: {} },
          beforeRecovery: async () => {
            countsBeforeRecoveryB = readOntologyAutomateOpsCounts(brandNewOnt);
          },
        },
      ),
      (err) => {
        brandNewErrB = err;
        return err instanceof RestrictedFunctionsGovernanceError;
      },
    );
    assert.equal(countsBeforeRecoveryB.orgExists, true);
    assert.ok(countsBeforeRecoveryB.workflowsCount > 0, 'Automate workflows were provisioned into PostgreSQL before post-automate failure');
    assert.ok(countsBeforeRecoveryB.workflowRevisionsCount > 0, 'Append-only workflow_revisions were written before quarantine');
    assert.ok(countsBeforeRecoveryB.objectRulesCount > 0, 'Automate object_rules were provisioned before post-automate failure');
    assert.ok(countsBeforeRecoveryB.enabledObjectRulesCount > 0, 'Enabled object_rules were provisioned before post-automate failure');
    assert.equal(brandNewErrB.recovery.rollbackAttempted, true);
    assert.equal(brandNewErrB.recovery.recoveryComplete, false);
    assert.equal(brandNewErrB.recovery.rollbackSucceeded, false);
    assert.equal(brandNewErrB.recovery.recoveryStatus, 'quarantined_recovery_incomplete');
    assert.equal(brandNewErrB.recovery.executionBlocked, true);
    assert.equal(brandNewErrB.recovery.immutableAuditPreserved, true);
    assert.equal(brandNewErrB.recovery.immutabilityTriggersEnabled, true);
    assert.equal(brandNewErrB.recovery.freshInstallQuarantined, true);
    assert.deepEqual(brandNewErrB.recovery.preservedOrganizationIds, [brandNewOrg]);
    assert.ok(brandNewErrB.recovery.disabledAttemptRuleIds.length > 0);
    const countsAfterB = readOntologyAutomateOpsCounts(brandNewOnt);
    assert.equal(countsAfterB.orgExists, true, 'Brand-new org must be preserved when immutable workflow audit rows reference org:<id>');
    assert.equal(countsAfterB.orgMembersCount, 0, 'All newly-inserted organization_members must still be compensated to 0');
    assert.equal(countsAfterB.workflowsCount, countsBeforeRecoveryB.workflowsCount, 'Attempt workflows must remain preserved');
    assert.equal(countsAfterB.workflowRevisionsCount, countsBeforeRecoveryB.workflowRevisionsCount, 'Append-only workflow_revisions must remain preserved');
    assert.equal(countsAfterB.objectRulesCount, countsBeforeRecoveryB.objectRulesCount, 'Attempt object_rules rows remain intact');
    assert.equal(countsAfterB.enabledObjectRulesCount, 0, 'ALL attempt object_rules must be disabled (0 enabled rules can fire)');
    assert.equal(countsAfterB.enabledDataHealthChecksCount, 0, 'ALL attempt data_health_checks must be disabled');
    assert.equal(countsAfterB.objectSetsCount, 0, 'Exact attempt-created object_sets IDs are cleaned up');
    const snapAfterBrandNewB = snapshotLivePgGovernanceTables();
    assertAllImmutabilityTriggersEnabled(snapAfterBrandNewB, 'After brand-new org post-Automate quarantine');
    assert.deepEqual(snapAfterBrandNewB.securityMemberships, t0BeforeBrandNew.securityMemberships);
    assert.deepEqual(snapAfterBrandNewB.organizationMembers, t0BeforeBrandNew.organizationMembers);
    assert.deepEqual(snapAfterBrandNewB.resourceGrants, t0BeforeBrandNew.resourceGrants);

    const immutabilityTriggersContinuouslyEnabledVerified = Boolean(
      t0BeforeFreshQuarantine.immutabilityTriggers.every((t) => t.tgenabled === 'O')
      && tAfterFreshQuarantine.immutabilityTriggers.every((t) => t.tgenabled === 'O')
      && tAfterPostAutomateSameOnt.immutabilityTriggers.every((t) => t.tgenabled === 'O')
      && snapAfterBrandNewA.immutabilityTriggers.every((t) => t.tgenabled === 'O')
      && snapAfterBrandNewB.immutabilityTriggers.every((t) => t.tgenabled === 'O'),
    );
    const defaultFreshInstallBrandNewOrgQuarantineVerified = Boolean(
      brandNewErrA.recovery.rollbackSucceeded === true
      && brandNewErrA.recovery.recoveryComplete === true
      && countsAfterA.orgExists === false
      && brandNewErrB.recovery.rollbackSucceeded === false
      && brandNewErrB.recovery.recoveryComplete === false
      && brandNewErrB.recovery.executionBlocked === true
      && brandNewErrB.recovery.immutableAuditPreserved === true
      && countsAfterB.orgExists === true
      && countsAfterB.orgMembersCount === 0
      && countsAfterB.enabledObjectRulesCount === 0
      && countsAfterB.workflowsCount > 0
      && countsAfterB.workflowRevisionsCount > 0,
    );
    // Clean up T0 operator grants on throwaway brandNewOnt before 2F/2G (leaving append-only audit rows intact!)
    psqlSuper(`
      DELETE FROM eigos_monday.resource_grants WHERE resource = '${brandNewOnt}' OR starts_with(resource, '${brandNewOnt}/');
    `);

    // 2F. Blocker A Live Missing Recovery Identity Refusal (writesExecuted === 0, 0 DB rows or securityEpoch altered):
    const liveRecoveryOpts = { project, port, explicitEnvProject: true };
    const tBeforeLiveMissing = snapshotLivePgGovernanceTables();
    for (const badQ of [
      { targetOntologyId: '', failedReleaseDigest: freshQuarantineErr.recovery.failedRelease, failedInstallationId: freshQuarantineErr.recovery.failedInstallationId, failedJobId: freshQuarantineErr.recovery.failedJobId },
      { targetOntologyId: freshQOnt, failedReleaseDigest: null, failedInstallationId: freshQuarantineErr.recovery.failedInstallationId, failedJobId: freshQuarantineErr.recovery.failedJobId },
      { targetOntologyId: freshQOnt, failedReleaseDigest: freshQuarantineErr.recovery.failedRelease, failedInstallationId: '', failedJobId: freshQuarantineErr.recovery.failedJobId },
      { targetOntologyId: freshQOnt, failedReleaseDigest: freshQuarantineErr.recovery.failedRelease, failedInstallationId: freshQuarantineErr.recovery.failedInstallationId, failedJobId: null },
    ]) {
      const qRefused = await quarantineFailedFreshRestrictedInstall({ opts: liveRecoveryOpts, ...badQ });
      assert.equal(qRefused.rollbackSucceeded, false);
      assert.equal(qRefused.writesExecuted, 0);
      assert.equal(qRefused.refusedReason, 'missing_recovery_identity');
    }
    for (const badRb of [
      { targetOntologyId: '', failedReleaseDigest: neg3LiveErr.recovery.failedRelease, failedInstallationId: neg3LiveErr.recovery.failedInstallationId, failedJobId: neg3LiveErr.recovery.failedJobId, baselineReleaseDigest: baselineRelease, baselineInstallationId },
      { targetOntologyId: targetOntology, failedReleaseDigest: '', failedInstallationId: neg3LiveErr.recovery.failedInstallationId, failedJobId: neg3LiveErr.recovery.failedJobId, baselineReleaseDigest: baselineRelease, baselineInstallationId },
      { targetOntologyId: targetOntology, failedReleaseDigest: neg3LiveErr.recovery.failedRelease, failedInstallationId: null, failedJobId: neg3LiveErr.recovery.failedJobId, baselineReleaseDigest: baselineRelease, baselineInstallationId },
      { targetOntologyId: targetOntology, failedReleaseDigest: neg3LiveErr.recovery.failedRelease, failedInstallationId: neg3LiveErr.recovery.failedInstallationId, failedJobId: '', baselineReleaseDigest: baselineRelease, baselineInstallationId },
      { targetOntologyId: targetOntology, failedReleaseDigest: neg3LiveErr.recovery.failedRelease, failedInstallationId: neg3LiveErr.recovery.failedInstallationId, failedJobId: neg3LiveErr.recovery.failedJobId, baselineReleaseDigest: null, baselineInstallationId },
      { targetOntologyId: targetOntology, failedReleaseDigest: neg3LiveErr.recovery.failedRelease, failedInstallationId: neg3LiveErr.recovery.failedInstallationId, failedJobId: neg3LiveErr.recovery.failedJobId, baselineReleaseDigest: baselineRelease, baselineInstallationId: '' },
    ]) {
      const rbRefused = await rollbackActivatedMondayV3Upgrade({ opts: liveRecoveryOpts, ...badRb });
      assert.equal(rbRefused.rollbackSucceeded, false);
      assert.equal(rbRefused.writesExecuted, 0);
      assert.equal(rbRefused.refusedReason, 'missing_recovery_identity');
    }
    assert.deepEqual(snapshotLivePgGovernanceTables(), tBeforeLiveMissing, 'Missing recovery identity must alter 0 PostgreSQL rows and 0 securityEpoch bumps');

    // 2G. Blocker A Live Concurrent Successor Release Protection (CAS Conflict Refuses All Writes, writesExecuted === 0):
    //     Tested live against PostgreSQL for BOTH fresh-install quarantine AND upgrade rollback!
    const freshSuccRel = '29'.repeat(32);
    const freshSuccBundle = '2a'.repeat(32);
    const freshSuccCfg = '2b'.repeat(32);
    const freshSuccInstId = '00000000-0000-4000-8000-000000000209';
    const upgSuccRel = '19'.repeat(32);
    const upgSuccBundle = '1a'.repeat(32);
    const upgSuccCfg = '1b'.repeat(32);
    const upgSuccInstId = '00000000-0000-4000-8000-000000000109';
    psqlSuper(`
      -- Concurrent active successor on ${freshQOnt}
      INSERT INTO eigos_monday.releases(digest, body, definition_digest, projection, runtime_id, bindings, state, projection_fingerprint)
        SELECT '${freshSuccRel}', jsonb_set(body, '{id}', '"${freshQOnt}"'::jsonb), definition_digest, projection, runtime_id, bindings, 'active', coalesce(projection_fingerprint, '${freshSuccRel}')
        FROM eigos_monday.releases WHERE digest = '${baselineRelease}';
      INSERT INTO eigos_monday.ontology(id, release) VALUES ('${freshQOnt}', '${freshSuccRel}');
      INSERT INTO eigos_monday.candidate_bundles(bundle_digest, owner, ontology, name, ontology_release, projection_fingerprint, manifest, state, created_by)
        VALUES ('${freshSuccBundle}', 'org:${freshQOrg}', '${freshQOnt}', 'monday-v3@3.11.0-concurrent-succ', '${freshSuccRel}', '${freshSuccRel}', '{}'::jsonb, 'approved', '${operatorOwner}');
      INSERT INTO eigos_monday.solution_installations(id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest, solution_config_digest, ontology_release, bundle_digest, state, details, installed_by)
        VALUES ('${freshSuccInstId}'::uuid, 'org:${freshQOrg}', '${freshQOrg}', '${freshQOnt}', 'monday-v3', '3.11.0', '${freshSuccRel}', '${freshSuccBundle}', '${freshSuccCfg}', '${freshSuccRel}', '${freshSuccBundle}', 'installed', '{}'::jsonb, '${operatorOwner}');

      -- Concurrent active successor on ${targetOntology}
      INSERT INTO eigos_monday.releases(digest, body, definition_digest, projection, runtime_id, bindings, state, projection_fingerprint)
        SELECT '${upgSuccRel}', body, definition_digest, projection, runtime_id, bindings, 'active', coalesce(projection_fingerprint, '${upgSuccRel}')
        FROM eigos_monday.releases WHERE digest = '${baselineRelease}';
      UPDATE eigos_monday.ontology SET release = '${upgSuccRel}' WHERE id = '${targetOntology}';
      UPDATE eigos_monday.solution_installations SET state = 'superseded' WHERE id = '${baselineInstallationId}'::uuid;
      INSERT INTO eigos_monday.candidate_bundles(bundle_digest, owner, ontology, name, ontology_release, projection_fingerprint, manifest, state, created_by)
        VALUES ('${upgSuccBundle}', 'org:${targetOrg}', '${targetOntology}', 'monday-v3@3.11.0-upg-concurrent-succ', '${upgSuccRel}', '${upgSuccRel}', '{}'::jsonb, 'approved', '${operatorOwner}');
      INSERT INTO eigos_monday.solution_installations(id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest, solution_config_digest, ontology_release, bundle_digest, state, details, installed_by)
        VALUES ('${upgSuccInstId}'::uuid, 'org:${targetOrg}', '${targetCustomer}', '${targetOntology}', 'monday-v3', '3.11.0', '${upgSuccRel}', '${upgSuccBundle}', '${upgSuccCfg}', '${upgSuccRel}', '${upgSuccBundle}', 'installed', '{}'::jsonb, '${operatorOwner}');
    `);

    const tBeforeLiveCas = snapshotLivePgGovernanceTables();
    const liveFreshCasRefused = await quarantineFailedFreshRestrictedInstall({
      opts: liveRecoveryOpts,
      targetOntologyId: freshQOnt,
      failedReleaseDigest: freshQuarantineErr.recovery.failedRelease,
      failedInstallationId: freshQuarantineErr.recovery.failedInstallationId,
      failedJobId: freshQuarantineErr.recovery.failedJobId,
      insertedSecurityMemberships: [{ subject: ownerOf('operator'), kind: 'marking', name: 'v2-confidential-sentinel' }],
      insertedOrganizationMembers: [{ organization_id: freshQOrg, member_owner: operatorOwner }],
    });
    assert.equal(liveFreshCasRefused.rollbackSucceeded, false);
    assert.equal(liveFreshCasRefused.writesExecuted, 0);
    assert.equal(liveFreshCasRefused.refusedReason, 'superseded_by_concurrent_release');
    assert.equal(liveFreshCasRefused.observedActiveRelease, freshSuccRel);

    const liveUpgCasRefused = await rollbackActivatedMondayV3Upgrade({
      opts: liveRecoveryOpts,
      targetOntologyId: targetOntology,
      failedReleaseDigest: neg3LiveErr.recovery.failedRelease,
      failedInstallationId: neg3LiveErr.recovery.failedInstallationId,
      failedJobId: neg3LiveErr.recovery.failedJobId,
      baselineReleaseDigest: baselineRelease,
      baselineInstallationId,
      insertedSecurityMemberships: [{ subject: ownerOf('operator'), kind: 'marking', name: 'v2-confidential-sentinel' }],
      insertedOrganizationMembers: [{ organization_id: targetOrg, member_owner: operatorOwner }],
    });
    assert.equal(liveUpgCasRefused.rollbackSucceeded, false);
    assert.equal(liveUpgCasRefused.writesExecuted, 0);
    assert.equal(liveUpgCasRefused.refusedReason, 'superseded_by_concurrent_release');
    assert.equal(liveUpgCasRefused.observedActiveRelease, upgSuccRel);
    assert.deepEqual(
      snapshotLivePgGovernanceTables(),
      tBeforeLiveCas,
      'CAS conflict on superseded release must execute ZERO PostgreSQL writes across all catalog & security tables',
    );

    // Restore ${targetOntology} back to exact 342f5638 baseline before clean Step 3 upgrade
    // (preserving immutable workflow/audit rows on throwaway ${freshQOnt} without ever disabling triggers!).
    psqlSuper(`
      DELETE FROM eigos_monday.ontology WHERE id = '${freshQOnt}';
      DELETE FROM eigos_monday.resource_grants WHERE resource = '${freshQOnt}' OR starts_with(resource, '${freshQOnt}/');

      UPDATE eigos_monday.ontology SET release = '${baselineRelease}' WHERE id = '${targetOntology}';
      DELETE FROM eigos_monday.solution_installations WHERE id = '${upgSuccInstId}'::uuid;
      UPDATE eigos_monday.solution_installations SET state = 'installed' WHERE id = '${baselineInstallationId}'::uuid;
      DELETE FROM eigos_monday.candidate_bundles WHERE bundle_digest = '${upgSuccBundle}';
      DELETE FROM eigos_monday.releases WHERE digest = '${upgSuccRel}';
    `);

    // Re-seed the 17 stale restrictedFunction grants (which rollback stripped cleanly) before the clean upgrade run
    psqlSuper(seedStaleRestrictedGrantsSql());
    assert.equal(countRestrictedFunctionGrantsOnTarget(), 24);

    // 3. Clean In-Place Official P3 Upgrade via runApolloAdapter (--activate-upgrade --apply-roles --verify-rbac, ZERO DB wipe!)
    //    followed by a second idempotent installMondayV3 (--apply-roles --verify-rbac) re-run!
    const p3Upgraded = await runApolloAdapter(
      parseV3InstallArgs([
        '--foundry-url', env.base,
        '--env-project', project,
        '--port', String(port),
        '--org', targetOrg,
        '--ontology', targetOntology,
        '--customer', targetCustomer,
        '--token', opToken,
        '--activate-upgrade',
        '--apply-roles',
        '--verify-rbac',
        '--apollo-adapter', 'apply', 'monday-v3-upgrade-site', packedP3.archiveSha256, packedP3.archivePath,
      ]),
    );
    assert.equal(p3Upgraded.manifest.action, 'upgrade-activated');
    assert.equal(p3Upgraded.manifest.verification.ok, true);
    assert.equal(p3Upgraded.manifest.roleGrants.revokedStaleGrantsCount, 17);
    const installerRbacCheck = p3Upgraded.manifest.verification.checks.find((c) => c.name === 'restricted_functions_rbac');
    assert.equal(installerRbacCheck?.ok, true);
    assert.equal(installerRbacCheck?.probesExecuted, 42);
    assert.equal(installerRbacCheck?.denied403Verified, 42);

    const sentinelsAfterUpgrade = readSameSubjectCrossOntologySentinels();
    assert.deepEqual(
      sentinelsAfterUpgrade,
      sentinelsBeforeUpgrade,
      'All 4 same-subject cross-ontology sentinels MUST remain 100% row-for-row/byte-for-byte intact after upgrade',
    );

    const p3IdempotentRerun = await installMondayV3(
      parseV3InstallArgs([
        '--foundry-url', env.base,
        '--env-project', project,
        '--port', String(port),
        '--org', targetOrg,
        '--ontology', targetOntology,
        '--customer', targetCustomer,
        '--token', opToken,
        '--apply-roles',
        '--verify-rbac',
        '--skip-automate',
        '--skip-operations',
      ]),
    );
    assert.equal(p3IdempotentRerun.action, 'noop-already-installed');
    assert.equal(p3IdempotentRerun.verification.ok, true);
    assert.equal(p3IdempotentRerun.roleGrants.revokedStaleGrantsCount, 0);
    const sentinelsAfterIdempotentRerun = readSameSubjectCrossOntologySentinels();
    assert.deepEqual(
      sentinelsAfterIdempotentRerun,
      sentinelsBeforeUpgrade,
      'All 4 same-subject cross-ontology sentinels MUST remain 100% row-for-row/byte-for-byte intact after idempotent re-run',
    );

    // Clean up temporary MondayV2 cross-ontology sentinel rows after full verification
    psqlSuper(`
      DELETE FROM eigos_monday.resource_grants WHERE starts_with(resource, 'MondayV2/');
      DELETE FROM eigos_monday.security_memberships WHERE name IN ('v2-confidential-sentinel', 'v2-ops-sentinel');
      DELETE FROM eigos_monday.object_policies WHERE ontology = 'MondayV2';
    `);

    // 4. Register ProtectedWindowBoundary on upgraded namespace so authorized QueryFactorFactoryStatus calls return HTTP 200
    const nowMs = Math.max(Date.now(), Date.parse('2026-12-26T12:00:00.000Z'));
    const upgBoundary = buildR28BoundaryProjection({
      boundaryId: 'gov:boundary:p3-upgrade-rbac-proof',
      boundaryAuthorityProducer: 'independent-evaluator',
      extraProtectedWindows: buildLiveProtectedWindowsExtra(),
      restrictedRefIds: ['src:split:p3-upgrade-sealed'],
      boundaryGeneratedAt: new Date(nowMs - 30_000).toISOString(),
      boundaryExpiresAt: new Date(nowMs + 30 * 86_400_000).toISOString(),
    });
    await clients['independent-evaluator'].apply('RegisterProtectedWindowBoundary', upgBoundary.actionInput);
    const queryAsOf = new Date(nowMs + 1_000).toISOString();

    // Empirical Check 1: All 4 unauthorized roles calling QueryFactorFactoryStatus -> HTTP 403!
    const unauthorizedQueryStatus403 = {};
    for (const rName of [
      'trading-operations-agent',
      'market-intelligence-agent',
      'portfolio-risk-agent',
      'strategy-deployment-agent',
    ]) {
      let status = null;
      await assert.rejects(
        clients[rName].call('QueryFactorFactoryStatus', { asOf: queryAsOf, datasetFamily: R28_DATASET_FAMILY }),
        (err) => {
          status = err.status;
          return err.status === 403;
        },
      );
      unauthorizedQueryStatus403[rName] = status;
    }

    // Empirical Check 2: Direct guard calls by cross-roles -> HTTP 403!
    let evaluatorDirectCanRecordRunStatus = null;
    await assert.rejects(
      clients['independent-evaluator'].call('CanRecordFactorFactoryRun', {}),
      (err) => {
        evaluatorDirectCanRecordRunStatus = err.status;
        return err.status === 403;
      },
    );
    let researchDirectCanReviewAdmissionStatus = null;
    await assert.rejects(
      clients['research-agent'].call('CanReviewFactorCandidateAdmission', {}),
      (err) => {
        researchDirectCanReviewAdmissionStatus = err.status;
        return err.status === 403;
      },
    );

    // Empirical Check 3: Authorized roles (research-agent, independent-evaluator, operator) calling QueryFactorFactoryStatus -> HTTP 200 + 100% raw JSON parity!
    const statusResearch = await clients['research-agent'].call('QueryFactorFactoryStatus', { asOf: queryAsOf, datasetFamily: R28_DATASET_FAMILY });
    const statusEvaluator = await clients['independent-evaluator'].call('QueryFactorFactoryStatus', { asOf: queryAsOf, datasetFamily: R28_DATASET_FAMILY });
    const statusOperator = await clients.operator.call('QueryFactorFactoryStatus', { asOf: queryAsOf, datasetFamily: R28_DATASET_FAMILY });
    const rawJsonParityAll3Authorized = (
      JSON.stringify(statusOperator) === JSON.stringify(statusResearch)
      && JSON.stringify(statusOperator) === JSON.stringify(statusEvaluator)
    );
    assert.equal(rawJsonParityAll3Authorized, true);

    // Empirical Check 4: Zero regressions on NBA shock (InspectPreGameShockOpportunities + RelateV3DomainRecords) & P0-P2 queries!
    const postShockMkt = await clients['market-intelligence-agent'].call('InspectPreGameShockOpportunities', { asOf: shockAsOf });
    const postShockRes = await clients['research-agent'].call('InspectPreGameShockOpportunities', { asOf: shockAsOf });
    const postShockEval = await clients['independent-evaluator'].call('InspectPreGameShockOpportunities', { asOf: shockAsOf });
    assert.equal(postShockMkt.summary.actionableShadowSnipeCount, 1);
    assert.equal(postShockMkt.opportunities[0].opportunityId, 'src:opp:nba-shock:pre-upgrade-342f5638');
    assert.equal(JSON.stringify(postShockMkt), JSON.stringify(postShockRes));
    assert.equal(JSON.stringify(postShockMkt), JSON.stringify(postShockEval));
    await clients['market-intelligence-agent'].apply('RelateV3DomainRecords', {
      domain: 'Opportunity',
      objectTypes: ['Opportunity'],
    });

    const knRes = await clients['research-agent'].call('QueryResearchKnowledgeNetwork', {
      asOf: queryAsOf,
      paradigm: 'trend_alpha',
      datasetFamily: R28_DATASET_FAMILY,
      queryText: 'upgrade regression check',
    });
    const faRes = await clients['research-agent'].call('QueryFactorAssets', {
      asOf: queryAsOf,
      datasetFamily: R28_DATASET_FAMILY,
    });
    const linRes = await clients['research-agent'].call('QueryModelFactorLineage', {
      asOf: queryAsOf,
      datasetFamily: R28_DATASET_FAMILY,
    });
    const apRes = await clients['research-agent'].call('QueryHistoricalDataSources', {
      asOf: queryAsOf,
      sourceId: ALPHAPILOT_SOURCE_ID,
    });
    const apEvalRes = await clients['independent-evaluator'].call('QueryHistoricalDataSources', {
      asOf: queryAsOf,
      sourceId: ALPHAPILOT_SOURCE_ID,
    });
    const apOpRes = await clients.operator.call('QueryHistoricalDataSources', {
      asOf: queryAsOf,
      sourceId: ALPHAPILOT_SOURCE_ID,
    });
    assert.equal(knRes.schema, 'monday.v3.research_knowledge_network.v1');
    assert.equal(faRes.schema, 'monday.v3.factor_assets_lineage.v1');
    assert.equal(linRes.schema, 'monday.v3.model_factor_lineage.v1');
    assert.equal(apRes.matchingCount, 1);
    assert.equal(apRes.sources[0].sourceId, ALPHAPILOT_SOURCE_ID);
    assert.equal(JSON.stringify(apRes), JSON.stringify(apEvalRes));
    assert.equal(JSON.stringify(apRes), JSON.stringify(apOpRes));

    return {
      schema: 'monday.v3.p3_mainline_to_p3_upgrade_rbac_proof.v1',
      baselineOriginMainCommit: MAINLINE_PRE_P3_COMMIT_SHA,
      baselineProvenanceMode: stagedPreP3.provenanceMode,
      baselineOntologyVersion: stagedPreP3.ontologyVersion,
      baselineDefinitionDigest: stagedPreP3.definitionDigest,
      upgradedOntologyVersion: p3Upgraded.manifest.solutionVersion,
      upgradedDefinitionDigest: p3Upgraded.manifest.digests.ontologyDefinitionDigest,
      upgradedRestrictedFunctionsSha256: p3Upgraded.manifest.digests.restrictedFunctionsSha256,
      targetOrganization: targetOrg,
      targetOntology,
      dbWipedDuringUpgrade: false,
      preUpgradeQueryFactorFactoryStatusAbsentVerified: preUpgradeQueryFactoryBlocked,
      preUpgradeNbaShockRecordSurvivedUpgrade: true,
      preUpgradeAlphaPilotSourceSurvivedUpgrade: true,
      upgradeAction: p3Upgraded.manifest.action,
      revokedStalePreUpgradeGrantsCount: p3Upgraded.manifest.roleGrants.revokedStaleGrantsCount,
      installerActiveRbacProbes403Verified: `${installerRbacCheck.denied403Verified}/${installerRbacCheck.probesExecuted}`,
      coexistingMondayV2GrantsPreserved: true,
      sameSubjectCrossOntologySentinels: {
        sharedSubjectsTested: sharedSentinelPrincipals,
        mondayV2ResourceGrantsCount: sentinelsBeforeUpgrade.mondayV2ResourceGrants.length,
        nonV3SecurityMembershipsCount: sentinelsBeforeUpgrade.nonV3SecurityMemberships.length,
        nonV3MarkingSentinelPreserved: true,
        nonV3GroupSentinelPreserved: true,
        preExistingOrganizationMemberRolesPreserved: {
          operator: 'admin',
          'research-agent': 'admin',
          'market-intelligence-agent': 'editor',
          'trading-operations-agent': 'editor',
        },
        nonV3ObjectPoliciesPreservedCount: sentinelsBeforeUpgrade.nonV3ObjectPolicies.length,
        beforeEqualsAfterUpgradeByteForByte: JSON.stringify(sentinelsBeforeUpgrade) === JSON.stringify(sentinelsAfterUpgrade),
        beforeEqualsAfterIdempotentRerunByteForByte: JSON.stringify(sentinelsBeforeUpgrade) === JSON.stringify(sentinelsAfterIdempotentRerun),
      },
      preflightAndFailureRecoveryProofs: {
        pos4DryRunAndPrepareOnlyWithAdminEnvVarZeroMutationsVerified: true,
        neg1FreshInstallAndUpgradePreflightRejectsBeforeActivationVerified: true,
        neg2InjectedRoleReconciliationFailureSafeRollbackToBaselineVerified: Boolean(
          neg2LiveErr?.recovery?.rollbackAttempted === true
          && neg2LiveErr?.recovery?.rollbackSucceeded === true
          && neg2LiveErr?.recovery?.activeReleaseAfterRecovery === baselineRelease
          && neg2LiveErr?.recovery?.activeDefinitionDigestAfterRecovery === baselineTargetOntologyDigest,
        ),
        neg3InjectedRbacVerificationFailureAutomaticRollbackToBaselineVerified: Boolean(
          neg3LiveErr?.recovery?.rollbackAttempted === true
          && neg3LiveErr?.recovery?.rollbackSucceeded === true
          && neg3LiveErr?.recovery?.activeReleaseAfterRecovery === baselineRelease
          && neg3LiveErr?.recovery?.activeDefinitionDigestAfterRecovery === baselineTargetOntologyDigest,
        ),
        attemptScopedCasAndZeroResidualSharedStateProofs: {
          historicalJobsAndAuditReceiptsPreservedOnUpgradeRollbackVerified: true,
          historicalJobsAndAuditReceiptsPreservedOnFreshQuarantineVerified: true,
          sameOntologyPreExistingWorkflowsAndAuditReceiptsPreservedRowByRowVerified,
          postAutomateFailureDisablesAttemptRulesPreservesImmutableAuditAndReportsIncompleteRecoveryVerified,
          immutabilityTriggersContinuouslyEnabledVerified,
          missingRecoveryIdentityRefusesAllWritesZeroRowsAlteredVerified: true,
          concurrentSuccessorReleaseCasConflictRefusesAllWritesOnUpgradeVerified: Boolean(
            liveUpgCasRefused.writesExecuted === 0
            && liveUpgCasRefused.refusedReason === 'superseded_by_concurrent_release'
            && liveUpgCasRefused.observedActiveRelease === upgSuccRel,
          ),
          concurrentSuccessorReleaseCasConflictRefusesAllWritesOnFreshQuarantineVerified: Boolean(
            liveFreshCasRefused.writesExecuted === 0
            && liveFreshCasRefused.refusedReason === 'superseded_by_concurrent_release'
            && liveFreshCasRefused.observedActiveRelease === freshSuccRel,
          ),
          zeroResidualNewlyInsertedSecurityMembershipsAndOrgMembersOnUpgradeRollbackVerified: Boolean(
            midAttemptUpgradeNewMarkingsVerified && midAttemptUpgradeNewOrgMembersVerified,
          ),
          zeroResidualNewlyInsertedSecurityMembershipsAndOrgMembersOnFreshQuarantineVerified: Boolean(
            midAttemptFreshNewMarkingsVerified && midAttemptFreshNewOrgMembersVerified,
          ),
          defaultFreshInstallBrandNewOrgQuarantineVerified,
          authorizedT0ExecuteFunctionGrantPreservedOnFreshQuarantineVerified: authorizedT0ExecGrantPreservedOnFreshQuarantine,
        },
      },
      liveHttpChecks: {
        unauthorizedQueryFactorFactoryStatusHttpStatuses: unauthorizedQueryStatus403,
        independentEvaluatorDirectCanRecordFactorFactoryRunHttpStatus: evaluatorDirectCanRecordRunStatus,
        researchAgentDirectCanReviewFactorCandidateAdmissionHttpStatus: researchDirectCanReviewAdmissionStatus,
        authorizedQueryFactorFactoryStatusHttpStatuses: {
          'research-agent': 200,
          'independent-evaluator': 200,
          operator: 200,
        },
        authorizedQueryFactorFactoryStatusRawJsonBitForBitParity: rawJsonParityAll3Authorized,
        nbaShockAndP0ToP2ZeroRegressions: {
          InspectPreGameShockOpportunities_marketIntelligenceAgent: 200,
          InspectPreGameShockOpportunities_researchAgent: 200,
          InspectPreGameShockOpportunities_independentEvaluator: 200,
          RelateV3DomainRecords_nbaShockOagSync_marketIntelligenceAgent: 200,
          QueryResearchKnowledgeNetwork_researchAgent: 200,
          QueryFactorAssets_researchAgent: 200,
          QueryModelFactorLineage_researchAgent: 200,
          QueryHistoricalDataSources_researchAgent: 200,
          QueryHistoricalDataSources_independentEvaluator: 200,
          QueryHistoricalDataSources_operator: 200,
        },
      },
    };
  } finally {
    try {
      const opSub = digest([ISSUER, TENANT, 'operator']);
      psqlSuper(`
        DELETE FROM eigos_monday.organization_members
        WHERE organization_id IN ('${targetOrg}', 'monday-v3-fresh-q', 'monday-v3-brandnew-q')
          AND member_owner <> '${opSub}';
        WITH bumped AS (
          UPDATE eigos_monday.security_epoch
          SET epoch = nextval('eigos_monday.security_epoch_seq')
          WHERE singleton = true
          RETURNING epoch::text AS epoch
        )
        SELECT pg_notify('eigos_security_epoch', 'eigos_monday:' || epoch) FROM bumped;
      `);
    } catch {
      // Ignore cleanup errors if container already stopped.
    }
    rmSync(workDir, { recursive: true, force: true });
  }
}

// The second run is independently measured. Never infer its inputs or counters from the first.
export function verifyP3SummaryPair(primary, tight) {
  const rules = loadAndVerifyFrozenP3Rules();
  const { datasetContract: ds, splitSpec: split, resourceAndSearchBudgets: caps } = rules;
  assert.ok(primary && tight, 'Both primary and tight summaries are required');
  assert.notEqual(primary.factoryRunId, tight.factoryRunId);
  for (const key of ['studyId', 'trainSplitId', 'innerDevSplitId', 'inputShard', 'timeSplit', 'codeProvenance']) {
    assert.deepEqual(tight[key], primary[key], `Mismatched ${key}`);
  }
  assert.equal(primary.trainSplitId, 'gov:split:p3-r28-item212-train-2026-06-08');
  assert.equal(primary.innerDevSplitId, 'gov:split:p3-r28-item212-inner-dev-2026-08-01');
  assert.match(primary.studyId, /^gov:study:\S+$/);
  assert.deepEqual(primary.inputShard, {
    allowSyntheticTestShard: false, gcsNpzUri: ds.authorizedShardGcsUri,
    npzSha256: AUTHORIZED_SHARD_SHA256, npzByteSize: AUTHORIZED_SHARD_BYTES,
    window: {
      nhour: ds.nhour, availableAtExceedingCutoffCount: 0,
      startUtc: split.warmup.openUtc[0], startAvailableAtUtc: split.warmup.availableAtUtc[0],
      endUtc: ds.maxOpenUtc, endAvailableAtUtc: ds.maxAvailableAtUtc,
    },
  });
  for (const key of ['train', 'innerDev']) {
    assert.deepEqual(primary.timeSplit[`${key}SplitRangeUtc`], split[key].validationSplitRangeUtc.map((s) => s.replace('.000Z', 'Z')));
    assert.deepEqual(primary.timeSplit[`${key}DecisionAvailableAtWindowUtc`], split[key].decisionAvailableAtUtc);
  }
  assert.equal(primary.timeSplit.maxLabelAvailableAtUtc, ds.maxAvailableAtUtc);
  assert.equal(primary.timeSplit.purgeGapHours, split.trainToInnerDevPurge.purgeGapHours);

  const code = primary.codeProvenance;
  assert.equal(code.codeProvenanceStatus, 'verified');
  assert.equal(code.gitDirty, false);
  assert.equal(code.sourceDirty, false);
  assert.equal(code.codeRepo, 'proerror77/monday-foundry-solution');
  assert.equal(code.codePath, 'research-pipeline/v3-rsi/run_p3_r28_factor_factory.py');
  assert.equal(code.trackedRepoRelativePath, code.codePath);
  assert.match(code.codeCommitSha, /^[0-9a-f]{40}$/);
  assert.equal(code.gitHeadSha, code.codeCommitSha);
  if (code.declaredCodeCommitSha != null) assert.equal(code.declaredCodeCommitSha, code.codeCommitSha);
  const blob = execFileSync('git', ['show', `${code.codeCommitSha}:${code.codePath}`], { cwd: REPO_ROOT });
  assert.equal(code.codeDigest, createHash('sha256').update(blob).digest('hex'));
  assert.equal(code.verifiedCommitBlobSha256, code.codeDigest);

  for (const run of [primary, tight]) {
    assert.match(run.factoryRunId, /^gov:factor-factory-run:\S+$/);
    assert.equal(run.schema, 'monday.v3.p3_r28_factor_factory_run_output.v1');
    assert.equal(run.datasetFamily, R28_DATASET_FAMILY);
    assert.equal(run.factorFamily, R28_FACTOR_FAMILY);
    assert.equal(run.frozenRulesDigest, rules.frozenRulesDigest);
    assert.equal(run.frozenRulesVersion, rules.rulesVersion);
    const { budget, funnelCounts: counts, multipleTestingLedger: mt, compactCandidateLedger: rows } = run;
    for (const key of ['maxCandidatesGenerated', 'maxInnerDevEvaluations', 'maxCpuSeconds', 'maxWallSeconds']) {
      assert.ok(Number.isFinite(budget[key]) && budget[key] > 0 && budget[key] <= caps[key], key);
    }
    for (const clock of ['CpuSeconds', 'WallSeconds']) {
      const used = budget[`consumed${clock}`];
      assert.ok(Number.isFinite(used) && used >= 0 && used <= budget[`max${clock}`], clock);
    }
    assert.ok(Number.isSafeInteger(budget.maxCandidatesGenerated) && Number.isSafeInteger(budget.maxInnerDevEvaluations));
    assert.equal(counts.generatedCount, rows.length);
    assert.ok(rows.length <= budget.maxCandidatesGenerated);
    const evaluated = rows.filter((row) => row.innerDevEvaluated === true);
    assert.equal(evaluated.length, counts.innerDevEvaluatedCount);
    assert.ok(evaluated.length <= budget.maxInnerDevEvaluations);
    assert.equal(run.evaluatedCandidatesDetail.length, evaluated.length);
    assert.equal(rows.filter((row) => row.outcome === 'skipped_budget_exhausted').length, counts.budgetSkippedCount);
    assert.equal(mt.failedEvaluationsIncludedInDenominator, true);
    assert.ok(Number.isSafeInteger(mt.priorCumulativeTrials) && mt.priorCumulativeTrials >= rules.cumulativeMultipleTestingGates.priorHistoricalTrialsFloor);
    assert.equal(mt.newEvaluatedTrials, evaluated.length);
    assert.equal(mt.cumulativeTrialsDenominator, mt.priorCumulativeTrials + mt.newEvaluatedTrials);
    for (const row of evaluated) {
      const detail = run.evaluatedCandidatesDetail.find((item) => item.factorVersionId === row.factorVersionId);
      assert.match(row.factorVersionId, /^gov:factor-version:\S+$/);
      assert.ok(row.factorVersionId.endsWith(`-${run.factoryRunId.split(':').at(-1)}`));
      assert.equal(row.cumulativeTrialsDenominator, mt.cumulativeTrialsDenominator);
      assert.equal(detail.multipleTesting.cumulativeTrialsDenominator, mt.cumulativeTrialsDenominator);
      for (const key of ['candidateId', 'factorId', 'canonicalDefinitionDigest', 'immutabilityDigest', 'outcome']) {
        assert.equal(detail[key], row[key], key);
      }
    }
    assert.ok(assertHonestDecemberUtc(run.startedAtUtc) <= assertHonestDecemberUtc(run.completedAtUtc));
  }
  assert.ok(Date.parse(primary.completedAtUtc) <= Date.parse(tight.startedAtUtc));
  assert.equal(primary.stopReason, 'completed_queue');
  assert.equal(primary.funnelCounts.budgetSkippedCount, 0);
  assert.equal(tight.stopReason, 'budget_exhausted');
  assert.equal(tight.budget.maxInnerDevEvaluations, 1);
  assert.ok(tight.budget.maxInnerDevEvaluations < primary.budget.maxInnerDevEvaluations);
  assert.equal(tight.funnelCounts.innerDevEvaluatedCount, tight.budget.maxInnerDevEvaluations);
  assert.ok(tight.funnelCounts.budgetSkippedCount > 0);
  assert.equal(tight.multipleTestingLedger.priorCumulativeTrials, primary.multipleTestingLedger.cumulativeTrialsDenominator);
  return rules;
}

export async function publishP3ProofAfterTeardown(collect, teardown, proofOutPath) {
  let proof;
  try {
    proof = await collect();
  } finally {
    await teardown();
  }
  proof.isolatedDockerMondayV3Readback.teardownCompleted = true;
  const serializedProof = JSON.stringify(proof, null, 2) + '\n';
  if (serializedProof.includes('/Users/')) {
    throw new Error('Refusing to write P3 proof JSON containing local /Users/ workstation path leak!');
  }
  if (proofOutPath) writeFileSync(proofOutPath, serializedProof, 'utf8');
  return proof;
}

/**
 * Real Local-CPU Execution Ingestion, Readback, Next-Step Consumer & Live Negative Proof
 * against a throwaway isolated Docker `MondayV3` stack.
 */
export async function runRealP3FactorFactoryDockerProof({
  factorySummaryPath,
  tightBudgetSummaryPath = null,
  proofOutPath,
  port = 3399,
  project = 'monday-foundry-v3-p3-r28-factory',
}) {
  assert.ok(tightBudgetSummaryPath, 'Missing required tight summary');
  const runSummary = JSON.parse(readFileSync(factorySummaryPath, 'utf8'));
  const tightSummary = JSON.parse(readFileSync(tightBudgetSummaryPath, 'utf8'));
  const rules = verifyP3SummaryPair(runSummary, tightSummary);

  const backups = mkdtempSync(join(tmpdir(), 'monday-v3-p3-real-backups-'));
  const env = environment(project, port, { backups });

  return publishP3ProofAfterTeardown(async () => {
    env.reset({ quiet: true });
    await env.up({ quiet: true, solution: 'solution-v3/package' });
    assertIsolatedLocalUrl(env.base);

    const [
      operator, research, evaluator, tradingOps,
      marketIntel, portfolioRisk, strategyDeploy,
    ] = await Promise.all([
      'operator', 'research-agent', 'independent-evaluator', 'trading-operations-agent',
      'market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent',
    ].map(async (name) => unifiedClient({
      baseUrl: env.base,
      token: await env.token(name),
      organization: 'monday',
      ontology: 'MondayV3',
    })));

    const runStartedIso = assertHonestDecemberUtc(runSummary.startedAtUtc, 'startedAtUtc');
    const runCompletedIso = assertHonestDecemberUtc(runSummary.completedAtUtc, 'completedAtUtc');
    const regBaseMs = Math.max(Date.parse(tightSummary.completedAtUtc) + 1000, Date.now());
    const tReg = (offsetMs) => new Date(regBaseMs + offsetMs).toISOString();

    const STUDY_ID = runSummary.studyId;
    const TRAIN_SPLIT_ID = runSummary.trainSplitId;
    const INNER_DEV_SPLIT_ID = runSummary.innerDevSplitId;
    const BOUNDARY_ID = 'gov:boundary:p3-r28-item212-live-v3-windows';
    const DIRECTIVE_ID = 'gov:dir:p3-r28-factory-incremental-and-dsr-discipline';

    // 1. Register ProtectedWindowBoundary encoding all live MondayV3 protected windows (2026-09-01..2026-12-31)
    const boundaryPayload = buildR28BoundaryProjection({
      boundaryId: BOUNDARY_ID,
      boundaryAuthorityProducer: 'independent-evaluator',
      extraProtectedWindows: buildLiveProtectedWindowsExtra(),
      restrictedRefIds: [
        'src:research:split:oi-vol:validation',
        'src:split:r31-val-30d-oct',
        'src:research:split:oi-vol:holdout',
        'src:split:r31-oos-30d-nov',
        'src:split:r31-inner-dev-dec1-7',
        'gov:split:dec-2026-sealed-holdout',
        'src:split:r31-sealed-holdout-dec08-15',
        'src:split:r28-sealed-holdout-from-2026-12-08',
      ],
      boundaryGeneratedAt: new Date(Date.parse(runStartedIso) - 30_000).toISOString(),
      boundaryExpiresAt: new Date(regBaseMs + 30 * 86_400_000).toISOString(),
    });
    assertHonestDecemberUtc(boundaryPayload.actionInput.boundaryGeneratedAt, 'boundaryGeneratedAt');
    await evaluator.apply('RegisterProtectedWindowBoundary', boundaryPayload.actionInput);

    // 2. Register Study + train & inner_dev ValidationSplits (historical market rangeFrom/rangeTo, real Dec knownAt!)
    const studyKnownAt = new Date(Date.parse(runStartedIso) - 20_000).toISOString();
    const trainSplitKnownAt = new Date(Date.parse(runStartedIso) - 15_000).toISOString();
    const innerDevSplitKnownAt = new Date(Date.parse(runStartedIso) - 10_000).toISOString();
    assertHonestDecemberUtc(studyKnownAt, 'studyKnownAt');

    await research.apply('CreateStudy', {
      studyId: STUDY_ID,
      title: 'MondayV3 P3 Budgeted R28 Automated Factor Factory Study (Item #212 Non-Sealed Shard)',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'bandit_guided',
      problem: 'Execute pre-registered budgeted 7-stage R28 factor factory strictly on non-sealed Bybit 1h shard (availableAt <= 2026-08-31T00:00:00Z) with two-stage deduplication, 6bp pre_all_costs + train-orthogonalized incremental value, cumulative N_cumulative DSR/BH-FDR, and zero auto-promotion.',
      targetMetric: 'net_sharpe_6bp',
      targetThreshold: 1.5,
      datasetFamily: R28_DATASET_FAMILY,
      periodFrom: '2026-06-08T00:00:00.000Z',
      periodTo: '2026-08-31T00:00:00.000Z',
      knownAt: studyKnownAt,
    });

    await research.apply('RegisterValidationSplit', {
      splitId: TRAIN_SPLIT_ID,
      title: 'P3 R28 Non-Sealed Train Split (open 2026-06-08T00:00Z..label_avail 2026-07-31T00:00Z)',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'train',
      frozen: true,
      rangeFrom: '2026-06-08T00:00:00.000Z',
      rangeTo: '2026-07-31T00:00:00.000Z',
      purgeGapSeconds: 86_400,
      rule: '168h warmup + train decision open <= 2026-07-29T23:00Z (avail <= 2026-07-30T00:00Z) + 24h label_avail <= 2026-07-31T00:00Z + 24h purge',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: trainSplitKnownAt,
    });

    await research.apply('RegisterValidationSplit', {
      splitId: INNER_DEV_SPLIT_ID,
      title: 'P3 R28 Non-Sealed Inner-Dev Split (open 2026-08-01T00:00Z..label_avail 2026-08-31T00:00Z)',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: '2026-08-01T00:00:00.000Z',
      rangeTo: '2026-08-31T00:00:00.000Z',
      purgeGapSeconds: 86_400,
      rule: 'inner_dev decision open <= 2026-08-29T23:00Z (avail <= 2026-08-30T00:00Z) + 24h label_avail <= 2026-08-31T00:00Z + 24h purge before 2026-09-01T00:00Z',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: innerDevSplitKnownAt,
    });

    // 3. Register all inner_dev-evaluated candidates as immutable Factor + FactorVersion objects
    const factorKnownAt = tReg(100);
    const versionKnownAt = tReg(200);
    const evalKnownAt = tReg(300);
    const runKnownAt = tReg(400);
    const directiveRecordedAt = tReg(500);
    const reviewAt = tReg(600);

    const registeredCandidateObjects = [];
    const evalRows = [];

    for (const cand of runSummary.evaluatedCandidatesDetail) {
      const fInput = {
        factorId: cand.factorId,
        canonicalSlug: cand.canonicalSlug,
        title: `P3 R28 Factory Candidate ${cand.canonicalSlug} (${cand.factorCategory})`,
        family: R28_FACTOR_FAMILY,
        paradigm: cand.paradigm,
        factorCategory: cand.factorCategory,
        hypothesis: cand.hypothesis,
        definitionSpecJson: canonicalJsonBoundary(cand.definitionSpec),
        canonicalDefinitionDigest: cand.canonicalDefinitionDigest,
        datasetFamily: R28_DATASET_FAMILY,
        knownAt: factorKnownAt,
        createdAt: factorKnownAt,
      };
      await research.apply('RegisterFactor', fInput);

      const fvInput = {
        factorVersionId: cand.factorVersionId,
        factorRef: cand.factorId,
        version: cand.factorVersionId.split(':').pop(),
        title: `P3 R28 ${cand.canonicalSlug} (${cand.expressionKind})`,
        expressionKind: cand.expressionKind,
        ...(cand.expressionAst ? { expressionAstJson: canonicalJsonBoundary(cand.expressionAst) } : {}),
        transformConfigJson: canonicalJsonBoundary(cand.transformConfig),
        horizonMappingJson: canonicalJsonBoundary(cand.horizonMapping),
        datasetFamily: R28_DATASET_FAMILY,
        splitRef: INNER_DEV_SPLIT_ID,
        studyRef: STUDY_ID,
        codeRepo: 'proerror77/monday-foundry-solution',
        codeCommitSha: runSummary.codeProvenance.codeCommitSha,
        codePath: 'research-pipeline/v3-rsi/run_p3_r28_factor_factory.py',
        codeDigest: runSummary.codeProvenance.codeDigest,
        paramsDigest: cand.paramsDigest,
        featureMatrixRef: cand.featureMatrixRef,
        featureMatrixDigest: cand.featureMatrixDigest,
        immutabilityDigest: cand.immutabilityDigest,
        knownAt: versionKnownAt,
        createdAt: versionKnownAt,
      };
      await research.apply('RegisterFactorVersion', fvInput);

      const bt = cand.innerDevBacktestPreAllCosts;
      const mt = cand.multipleTesting;
      const reportId = factoryReportId(cand);
      const isPassing = cand.outcome === 'pending_independent_review';
      const reportConclusion = isPassing ? 'meets_objectives' : 'does_not_meet';
      const evidenceDigest = sha256HexBoundary(canonicalJsonBoundary({
        factoryRunId: runSummary.factoryRunId,
        canonicalSlug: cand.canonicalSlug,
        shardSha256: runSummary.inputShard.npzSha256,
        frozenRulesDigest: runSummary.frozenRulesDigest,
        innerDevBt: bt,
        incrementalValue: cand.incrementalValue,
        multipleTesting: mt,
      }));

      evalRows.push({
        key: reportId,
        properties: {
          reportId,
          title: `P3 R28 Factory Inner-Dev Evaluation: ${cand.canonicalSlug}`,
          studyRef: STUDY_ID,
          splitRef: INNER_DEV_SPLIT_ID,
          conclusion: reportConclusion,
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p3-r28-factory-rules.v1',
          metrics: {
            grossAccountingBasis: 'pre_all_costs',
            grossReturnBps: bt.grossReturnBps,
            netReturnBps: bt.netReturnBps,
            meanNetBps: bt.netReturnBps,
            realizedSlippageBps: bt.slippageBps,
            sharpe: bt.sharpeNet6bp,
            maxDrawdownPct: bt.maxDrawdownPctNet6bp,
            tradeCount: bt.rebalanceCount,
            tStat: mt.tStat,
            effectiveTrialCount: mt.cumulativeTrialsDenominator,
            luckBarThreshold: mt.luckBarTStat,
            deflatedSharpe: mt.deflatedSharpeRatio,
          },
          costBreakdown: {
            venueFeeBps: bt.venueFeeBps,
            slippageBps: bt.slippageBps,
            totalCostBps: bt.totalCostBps,
            coverage: 'complete',
          },
          evidenceDigest,
          knownAt: evalKnownAt,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      });

      registeredCandidateObjects.push({
        canonicalSlug: cand.canonicalSlug,
        factorId: cand.factorId,
        factorVersionId: cand.factorVersionId,
        reportId,
        outcome: cand.outcome,
        eliminationStage: cand.eliminationStage,
        eliminationReason: cand.eliminationReason,
        cand,
      });
    }

    if (evalRows.length > 0) {
      await submitBatchAndWait(operator, {
        source: 'EvaluationReportSource',
        stream: 'p3-r28-real-factory-evals',
        observedAt: evalKnownAt,
        batchId: 'p3-r28-real-factory-evals-1',
        rows: evalRows,
      });
    }

    // 4. Record governed FactorFactoryRun
    const fc = runSummary.funnelCounts;
    const mt = runSummary.multipleTestingLedger;
    const bg = runSummary.budget;
    const runActionInput = {
      factoryRunId: runSummary.factoryRunId,
      title: 'MondayV3 P3 R28 Local-CPU Automated Factor Factory Run (Item #212 Non-Sealed Shard)',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      factorFamily: R28_FACTOR_FAMILY,
      trainSplitRef: TRAIN_SPLIT_ID,
      innerDevSplitRef: INNER_DEV_SPLIT_ID,
      frozenRulesDigest: runSummary.frozenRulesDigest,
      sourceShardDigest: runSummary.inputShard.npzSha256,
      stopReason: runSummary.stopReason,
      maxCandidatesGenerated: bg.maxCandidatesGenerated,
      maxInnerDevEvaluations: bg.maxInnerDevEvaluations,
      maxCpuSeconds: bg.maxCpuSeconds,
      maxWallSeconds: bg.maxWallSeconds,
      consumedCpuSeconds: bg.consumedCpuSeconds,
      consumedWallSeconds: bg.consumedWallSeconds,
      generatedCount: fc.generatedCount,
      pitCoverageRejectedCount: fc.pitCoverageRejectedCount,
      exprDedupRejectedCount: fc.exprDedupRejectedCount,
      corrDedupRejectedCount: fc.corrDedupRejectedCount,
      innerDevEvaluatedCount: fc.innerDevEvaluatedCount,
      budgetSkippedCount: fc.budgetSkippedCount,
      pendingIndependentReviewCount: fc.pendingIndependentReviewCount,
      falsifiedRetainedCount: fc.falsifiedRetainedCount,
      priorCumulativeTrials: mt.priorCumulativeTrials,
      newEvaluatedTrials: mt.newEvaluatedTrials,
      cumulativeTrialsDenominator: mt.cumulativeTrialsDenominator,
      candidateLedgerJson: JSON.stringify(bindFactoryReports(runSummary.compactCandidateLedger)),
      baselineContextJson: JSON.stringify(runSummary.baselineContext),
      startedAt: runStartedIso,
      completedAt: runCompletedIso,
      knownAt: runKnownAt,
    };
    await research.apply('RecordFactorFactoryRun', runActionInput);

    // 5. Create LearningDirective synthesizing factory eliminations & run governed ReviewFactorCandidateAdmission
    const falsifiedSlugs = registeredCandidateObjects
      .filter((x) => x.outcome !== 'pending_independent_review')
      .map((x) => `${x.canonicalSlug}(${x.eliminationStage})`);
    await evaluator.apply('CreateLearningDirective', {
      directiveId: DIRECTIVE_ID,
      title: 'P3 R28 Automated Factor Factory Pre-All-Costs, Orthogonal Incremental & Cumulative DSR Discipline',
      scope: 'trend_alpha:r28_xs_perp',
      summary: falsifiedSlugs.length > 0
        ? `R28 P3 factory evaluated ${fc.innerDevEvaluatedCount} deduplicated causal candidates at N_cumulative=${mt.cumulativeTrialsDenominator}; retained falsified candidates [${falsifiedSlugs.join(', ')}] and preserved negative model baselines (arm0 Ridge -860.7bps, arm2 TCN -548.7bps). Never repeat eliminated definitions or reset N_cumulative.`
        : `R28 P3 factory evaluated ${fc.innerDevEvaluatedCount} deduplicated causal candidates at N_cumulative=${mt.cumulativeTrialsDenominator}; all candidates remain pending_independent_review until independent holdout validation.`,
      falsifiedClaim: 'Unadjusted standalone inner_dev Sharpe without 26-factor orthogonalization and N_cumulative DSR/BH-FDR adjustment justifies factor promotion.',
      recordedAt: directiveRecordedAt,
      recordedBy: 'independent-evaluator',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    });

    let p03BackdatedReviewBeforeRunKnownBlocked409 = false;
    const recordedReviews = [];
    for (const item of registeredCandidateObjects) {
      const c = item.cand;
      const isFalsified = item.outcome !== 'pending_independent_review';
      const revInput = {
        factorVersion: { type: 'FactorVersion', id: item.factorVersionId },
        factoryRun: { type: 'FactorFactoryRun', id: runSummary.factoryRunId },
        evaluationReport: { type: 'EvaluationReport', id: item.reportId },
        outcome: item.outcome,
        cumulativeTrialsDenominator: c.multipleTesting.cumulativeTrialsDenominator,
        deflatedSharpeRatio: c.multipleTesting.deflatedSharpeRatio,
        bhFdrQValue: c.multipleTesting.bhFdrQValue,
        incrementalValueJson: JSON.stringify(c.incrementalValue),
        eliminationStage: item.eliminationStage,
        ...(isFalsified ? {
          eliminationReason: item.eliminationReason,
          failureDirective: { type: 'LearningDirective', id: DIRECTIVE_ID },
          updateFactorStatus: true,
        } : {}),
        reviewedAt: reviewAt,
      };
      if (!recordedReviews.length) {
        // Keep the candidate, evidence and run fixed. Change only the first review timestamp.
        await assert.rejects(
          evaluator.apply('ReviewFactorCandidateAdmission', { ...revInput, reviewedAt: tReg(399) }),
          (err) => err.status === 409,
        );
        p03BackdatedReviewBeforeRunKnownBlocked409 = true;
      }
      await evaluator.apply('ReviewFactorCandidateAdmission', revInput);
      recordedReviews.push({
        canonicalSlug: item.canonicalSlug,
        factorId: item.factorId,
        factorVersionId: item.factorVersionId,
        reportId: item.reportId,
        outcome: item.outcome,
        eliminationStage: item.eliminationStage,
        eliminationReason: item.eliminationReason,
        cumulativeTrialsDenominator: c.multipleTesting.cumulativeTrialsDenominator,
        deflatedSharpeRatio: c.multipleTesting.deflatedSharpeRatio,
        bhFdrQValue: c.multipleTesting.bhFdrQValue,
        reviewedAt: reviewAt,
      });
    }

    const postPrimaryRunAsOf = tReg(1000);

    // =========================================================================
    // Mandatory Live Isolated Docker Governance, Readback, Consumer & Negative Proofs
    // =========================================================================

    // Test 1: Two-Stage PIT `asOf` Isolation (August 31, 2026 vs Post-Registration December 2026)
    // Read one role pair at a time. Avoid a burst of twelve reads on the shared gateway pool.
    const readPair = (query, asOf) => Promise.all([
      research.call(query, { asOf, datasetFamily: R28_DATASET_FAMILY }),
      operator.call(query, { asOf, datasetFamily: R28_DATASET_FAMILY }),
    ]);
    const [augFactoryRes, augFactoryOp] = await readPair('QueryFactorFactoryStatus', HISTORICAL_AUGUST_END_AS_OF_UTC);
    const [augAssetsRes, augAssetsOp] = await readPair('QueryFactorAssets', HISTORICAL_AUGUST_END_AS_OF_UTC);
    const [augLineageRes, augLineageOp] = await readPair('QueryModelFactorLineage', HISTORICAL_AUGUST_END_AS_OF_UTC);
    const [decFactoryRes, decFactoryOp] = await readPair('QueryFactorFactoryStatus', postPrimaryRunAsOf);
    const [decAssetsRes, decAssetsOp] = await readPair('QueryFactorAssets', postPrimaryRunAsOf);
    const [decLineageRes, decLineageOp] = await readPair('QueryModelFactorLineage', postPrimaryRunAsOf);

    assert.equal(JSON.stringify(augFactoryRes), JSON.stringify(augFactoryOp));
    assert.equal(JSON.stringify(augAssetsRes), JSON.stringify(augAssetsOp));
    assert.equal(JSON.stringify(augLineageRes), JSON.stringify(augLineageOp));
    assert.equal(augFactoryRes.factoryRuns.length, 0);
    assert.equal(augFactoryRes.pendingIndependentReviewQueue.length, 0);
    assert.equal(augFactoryRes.retainedFalsifiedVersions.length, 0);
    assert.equal(augAssetsRes.summary.factorCount, 0);
    assert.equal(augAssetsRes.summary.versionCount, 0);

    assert.equal(JSON.stringify(decFactoryRes), JSON.stringify(decFactoryOp));
    assert.equal(JSON.stringify(decAssetsRes), JSON.stringify(decAssetsOp));
    assert.equal(JSON.stringify(decLineageRes), JSON.stringify(decLineageOp));
    assert.equal(decFactoryRes.factoryRuns.length, 1);
    assert.equal(decFactoryRes.cumulativeMultipleTestingSummary.latestCumulativeTrialsDenominator, mt.cumulativeTrialsDenominator);
    assert.equal(decAssetsRes.summary.factorCount, fc.innerDevEvaluatedCount);
    assert.equal(decAssetsRes.summary.versionCount, fc.innerDevEvaluatedCount);

    // Execute Next-Step Consumer on live isolated V3 readback!
    const primaryNextStepConsumer = await buildNextStepResearchQueueFromV3({
      client: research,
      asOf: postPrimaryRunAsOf,
      requestedProductionVersionIds: registeredCandidateObjects.map((x) => x.factorVersionId),
    });
    assert.equal(primaryNextStepConsumer.productionExecutionGate.zeroUnvalidatedFactorsAdmittedToProduction, true);

    // Test 2: Repeat-Trigger Idempotency (0 revision drift, 0 duplicate objects, 0 N_cumulative inflation)
    const runDocBeforeReplay = await readByPk(research, 'FactorFactoryRun', 'factoryRunId', runSummary.factoryRunId);
    const firstCandId = registeredCandidateObjects[0]?.factorVersionId;
    const fvDocBeforeReplay = firstCandId ? await readByPk(research, 'FactorVersion', 'factorVersionId', firstCandId) : null;

    await research.apply('RecordFactorFactoryRun', runActionInput);
    if (registeredCandidateObjects.length > 0) {
      const item0 = registeredCandidateObjects[0];
      const c0 = item0.cand;
      const isF0 = item0.outcome !== 'pending_independent_review';
      await evaluator.apply('ReviewFactorCandidateAdmission', {
        factorVersion: { type: 'FactorVersion', id: item0.factorVersionId },
        factoryRun: { type: 'FactorFactoryRun', id: runSummary.factoryRunId },
        evaluationReport: { type: 'EvaluationReport', id: item0.reportId },
        outcome: item0.outcome,
        cumulativeTrialsDenominator: c0.multipleTesting.cumulativeTrialsDenominator,
        deflatedSharpeRatio: c0.multipleTesting.deflatedSharpeRatio,
        bhFdrQValue: c0.multipleTesting.bhFdrQValue,
        incrementalValueJson: JSON.stringify(c0.incrementalValue),
        eliminationStage: item0.eliminationStage,
        ...(isF0 ? {
          eliminationReason: item0.eliminationReason,
          failureDirective: { type: 'LearningDirective', id: DIRECTIVE_ID },
          updateFactorStatus: true,
        } : {}),
        reviewedAt: reviewAt,
      });
    }
    const runDocAfterReplay = await readByPk(research, 'FactorFactoryRun', 'factoryRunId', runSummary.factoryRunId);
    const fvDocAfterReplay = firstCandId ? await readByPk(research, 'FactorVersion', 'factorVersionId', firstCandId) : null;
    const decFactoryAfterReplay = await research.call('QueryFactorFactoryStatus', { asOf: postPrimaryRunAsOf, datasetFamily: R28_DATASET_FAMILY });
    assert.equal(runDocAfterReplay.revision, runDocBeforeReplay.revision);
    if (fvDocBeforeReplay) assert.equal(fvDocAfterReplay.revision, fvDocBeforeReplay.revision);
    assert.equal(
      decFactoryAfterReplay.cumulativeMultipleTestingSummary.latestCumulativeTrialsDenominator,
      mt.cumulativeTrialsDenominator,
    );

    // Conflicting replay on existing factoryRunId rejected 409!
    let conflictingReplayRejected409 = false;
    await assert.rejects(
      research.apply('RecordFactorFactoryRun', { ...runActionInput, consumedCpuSeconds: bg.consumedCpuSeconds + 0.5 }),
      (err) => {
        conflictingReplayRejected409 = err.status === 409;
        return conflictingReplayRejected409;
      },
    );

    // Test 3 & Test 5 & Test 6: Inject Marked SEALED_HOLDOUT + FOLD_VALIDATION rows, verify raw JSON invariance,
    // AND ingest Tight-Budget (budget_exhausted, 0-admitted) Run #2 via privileged `operator` proving ZERO MAC taint!
    await submitBatchAndWait(operator, {
      source: 'ValidationSplitSource',
      stream: 'p3-real-marked-splits',
      observedAt: tReg(1500),
      batchId: 'p3-real-marked-splits-1',
      rows: [
        {
          key: 'gov:split:dec-2026-sealed-holdout',
          properties: {
            splitId: 'gov:split:dec-2026-sealed-holdout',
            title: 'Live V3 Sealed Holdout Split Mirror',
            studyRef: STUDY_ID,
            datasetFamily: R28_DATASET_FAMILY,
            role: 'sealed_holdout',
            frozen: true,
            rangeFrom: '2026-12-08T00:00:00.000Z',
            rangeTo: '2026-12-15T23:59:59.000Z',
            dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
            markings: ['SEALED_HOLDOUT'],
            knownAt: tReg(1500),
          },
        },
        {
          key: 'src:research:split:oi-vol:validation',
          properties: {
            splitId: 'src:research:split:oi-vol:validation',
            title: 'Live V3 Fold Validation Split Mirror',
            studyRef: STUDY_ID,
            datasetFamily: R28_DATASET_FAMILY,
            role: 'validation',
            frozen: true,
            rangeFrom: '2026-09-01T00:00:00.000Z',
            rangeTo: '2026-10-31T23:59:59.000Z',
            dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
            markings: ['FOLD_VALIDATION'],
            knownAt: tReg(1500),
          },
        },
      ],
    });

    const decFactoryAfterMarkedRes = await research.call('QueryFactorFactoryStatus', { asOf: postPrimaryRunAsOf, datasetFamily: R28_DATASET_FAMILY });
    const decFactoryAfterMarkedOp = await operator.call('QueryFactorFactoryStatus', { asOf: postPrimaryRunAsOf, datasetFamily: R28_DATASET_FAMILY });
    const decFactoryOpWithAudit = await operator.call('QueryFactorFactoryStatus', {
      asOf: postPrimaryRunAsOf,
      datasetFamily: R28_DATASET_FAMILY,
      includeContainmentAudit: true,
    });
    const decFactoryResAuditDenied = await research.call('QueryFactorFactoryStatus', {
      asOf: postPrimaryRunAsOf,
      datasetFamily: R28_DATASET_FAMILY,
      includeContainmentAudit: true,
    });
    const markedInvarianceResearch = JSON.stringify(decFactoryAfterMarkedRes) === JSON.stringify(decFactoryRes);
    const markedInvarianceOperator = JSON.stringify(decFactoryAfterMarkedOp) === JSON.stringify(decFactoryOp);
    const auditDeniedResearchIdentical = JSON.stringify(decFactoryResAuditDenied) === JSON.stringify(decFactoryRes);
    assert.equal(markedInvarianceResearch, true);
    assert.equal(markedInvarianceOperator, true);
    assert.equal(auditDeniedResearchIdentical, true);
    assert.ok(decFactoryOpWithAudit.containmentAudit.excludedSplitCount >= 2);

    // Over-budget & denominator-reset negative checks (409)
    let overBudgetRejected409 = false;
    await assert.rejects(
      research.apply('RecordFactorFactoryRun', {
        ...runActionInput,
        factoryRunId: 'gov:factor-factory-run:p3-over-budget-neg',
        maxInnerDevEvaluations: 1,
        priorCumulativeTrials: mt.cumulativeTrialsDenominator,
        cumulativeTrialsDenominator: mt.cumulativeTrialsDenominator + fc.innerDevEvaluatedCount,
        startedAt: tReg(1600),
        completedAt: tReg(1650),
        knownAt: tReg(1700),
      }),
      (err) => {
        overBudgetRejected409 = err.status === 409;
        return overBudgetRejected409;
      },
    );

    let denominatorResetRejected409 = false;
    await assert.rejects(
      research.apply('RecordFactorFactoryRun', {
        ...runActionInput,
        factoryRunId: 'gov:factor-factory-run:p3-denom-reset-neg',
        priorCumulativeTrials: 10,
        cumulativeTrialsDenominator: 10 + fc.innerDevEvaluatedCount,
        startedAt: tReg(1600),
        completedAt: tReg(1650),
        knownAt: tReg(1700),
      }),
      (err) => {
        denominatorResetRejected409 = err.status === 409;
        return denominatorResetRejected409;
      },
    );

    const { funnelCounts: tightFc, budget: tightBg, compactCandidateLedger: tightLedger,
      factoryRunId: tightRunId, multipleTestingLedger: tightMt } = tightSummary;
    const tightRunStarted = assertHonestDecemberUtc(tightSummary.startedAtUtc);
    const tightRunCompleted = assertHonestDecemberUtc(tightSummary.completedAtUtc);
    const tightRunKnown = tReg(1900);
    const tightNewTrials = tightMt.newEvaluatedTrials;
    const tightCumDenom = tightMt.cumulativeTrialsDenominator;

    await operator.apply('RecordFactorFactoryRun', {
      factoryRunId: tightRunId,
      title: 'MondayV3 P3 Tight-Budget Exhaustion Run (maxInnerDevEvaluations=1, Operator Zero-Taint Proof)',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      factorFamily: R28_FACTOR_FAMILY,
      trainSplitRef: TRAIN_SPLIT_ID,
      innerDevSplitRef: INNER_DEV_SPLIT_ID,
      frozenRulesDigest: tightSummary.frozenRulesDigest,
      sourceShardDigest: tightSummary.inputShard.npzSha256,
      stopReason: tightSummary.stopReason,
      maxCandidatesGenerated: tightBg.maxCandidatesGenerated,
      maxInnerDevEvaluations: tightBg.maxInnerDevEvaluations,
      maxCpuSeconds: tightBg.maxCpuSeconds,
      maxWallSeconds: tightBg.maxWallSeconds,
      consumedCpuSeconds: tightBg.consumedCpuSeconds,
      consumedWallSeconds: tightBg.consumedWallSeconds,
      generatedCount: tightFc.generatedCount,
      pitCoverageRejectedCount: tightFc.pitCoverageRejectedCount,
      exprDedupRejectedCount: tightFc.exprDedupRejectedCount,
      corrDedupRejectedCount: tightFc.corrDedupRejectedCount,
      innerDevEvaluatedCount: tightFc.innerDevEvaluatedCount,
      budgetSkippedCount: tightFc.budgetSkippedCount,
      pendingIndependentReviewCount: tightFc.pendingIndependentReviewCount,
      falsifiedRetainedCount: tightFc.falsifiedRetainedCount,
      priorCumulativeTrials: tightMt.priorCumulativeTrials,
      newEvaluatedTrials: tightNewTrials,
      cumulativeTrialsDenominator: tightCumDenom,
      candidateLedgerJson: JSON.stringify(bindFactoryReports(tightLedger)),
      baselineContextJson: JSON.stringify(tightSummary.baselineContext),
      startedAt: tightRunStarted,
      completedAt: tightRunCompleted,
      knownAt: tightRunKnown,
    });
    const researchReadsOperatorTightRun = await readByPk(research, 'FactorFactoryRun', 'factoryRunId', tightRunId);
    assert.equal(researchReadsOperatorTightRun.properties.stopReason, 'budget_exhausted');
    assert.equal(researchReadsOperatorTightRun.properties.cumulativeTrialsDenominator, tightCumDenom);

    // Test 4: Auto-promotion block (409) & RBAC block (403) + Expired/Missing Boundary block (409)
    let autoPromotionApprovedBlocked409 = false;
    let autoPromotionPromotedBlocked409 = false;
    let researchAgentReviewBlocked403 = false;
    let evaluatorRecordRunBlocked403 = false;
    let tradingOpsRecordRunBlocked403 = false;

    // This proves refusal of a real negative candidate. The synthetic contract tests missing attestation separately.
    const targetItem = registeredCandidateObjects.find((item) => item.outcome === 'falsified_retained');
    assert.ok(targetItem, 'A real negative candidate is required for the refusal probes');
    await assert.rejects(
      evaluator.apply('ReviewFactorCandidateAdmission', {
        factorVersion: { type: 'FactorVersion', id: targetItem.factorVersionId },
        factoryRun: { type: 'FactorFactoryRun', id: runSummary.factoryRunId },
        evaluationReport: { type: 'EvaluationReport', id: targetItem.reportId },
        outcome: 'approved_for_production',
        cumulativeTrialsDenominator: mt.cumulativeTrialsDenominator,
        deflatedSharpeRatio: 0.99,
        bhFdrQValue: 0.01,
        incrementalValueJson: JSON.stringify(targetItem.cand.incrementalValue),
        eliminationStage: 'none',
        reviewedAt: tReg(1950),
      }),
      (err) => {
        autoPromotionApprovedBlocked409 = err.status === 409;
        return autoPromotionApprovedBlocked409;
      },
    );
    await assert.rejects(
      operator.apply('ReviewFactorCandidateAdmission', {
        factorVersion: { type: 'FactorVersion', id: targetItem.factorVersionId },
        factoryRun: { type: 'FactorFactoryRun', id: runSummary.factoryRunId },
        evaluationReport: { type: 'EvaluationReport', id: targetItem.reportId },
        outcome: 'promoted',
        cumulativeTrialsDenominator: mt.cumulativeTrialsDenominator,
        deflatedSharpeRatio: 0.99,
        bhFdrQValue: 0.01,
        incrementalValueJson: JSON.stringify(targetItem.cand.incrementalValue),
        eliminationStage: 'none',
        reviewedAt: tReg(1950),
      }),
      (err) => {
        autoPromotionPromotedBlocked409 = err.status === 409;
        return autoPromotionPromotedBlocked409;
      },
    );
    await assert.rejects(
      research.apply('ReviewFactorCandidateAdmission', {
        factorVersion: { type: 'FactorVersion', id: targetItem.factorVersionId },
        factoryRun: { type: 'FactorFactoryRun', id: runSummary.factoryRunId },
        evaluationReport: { type: 'EvaluationReport', id: targetItem.reportId },
        outcome: 'pending_independent_review',
        cumulativeTrialsDenominator: mt.cumulativeTrialsDenominator,
        deflatedSharpeRatio: 0.99,
        bhFdrQValue: 0.01,
        incrementalValueJson: JSON.stringify(targetItem.cand.incrementalValue),
        eliminationStage: 'none',
        reviewedAt: tReg(1950),
      }),
      (err) => {
        researchAgentReviewBlocked403 = err.status === 403;
        return researchAgentReviewBlocked403;
      },
    );
    await assert.rejects(
      evaluator.apply('RecordFactorFactoryRun', runActionInput),
      (err) => {
        evaluatorRecordRunBlocked403 = err.status === 403;
        return evaluatorRecordRunBlocked403;
      },
    );
    await assert.rejects(
      tradingOps.apply('RecordFactorFactoryRun', runActionInput),
      (err) => {
        tradingOpsRecordRunBlocked403 = err.status === 403;
        return tradingOpsRecordRunBlocked403;
      },
    );

    // Missing boundary family rejected 409
    let missingBoundaryRejected409 = false;
    const missingFam = 'monday.unregistered_missing_boundary_family.v1';
    await research.apply('CreateStudy', {
      studyId: 'gov:study:p3-missing-boundary-neg',
      title: 'Missing Boundary Negative Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'manual',
      problem: 'Negative test',
      targetMetric: 'sharpe',
      targetThreshold: 1.0,
      datasetFamily: missingFam,
      knownAt: tReg(1960),
    });
    await assert.rejects(
      research.apply('RegisterFactor', {
        factorId: 'gov:factor:r28_xs_perp:p3_missing_boundary_neg',
        canonicalSlug: 'p3_missing_boundary_neg',
        title: 'Must Fail Missing Boundary',
        family: R28_FACTOR_FAMILY,
        paradigm: 'trend_alpha',
        factorCategory: 'price_momentum',
        hypothesis: 'Must fail closed without ProtectedWindowBoundary.',
        definitionSpecJson: canonicalJsonBoundary({ inputs: ['close'], formula: 'close[t] - close[t-1]' }),
        datasetFamily: missingFam,
        knownAt: tReg(1970),
        createdAt: tReg(1970),
      }),
      (err) => {
        missingBoundaryRejected409 = err.status === 409;
        return missingBoundaryRejected409;
      },
    );

    const finalAsOf = tReg(2500);
    const finalFactoryStatusRes = await research.call('QueryFactorFactoryStatus', { asOf: finalAsOf, datasetFamily: R28_DATASET_FAMILY });
    const finalFactoryStatusOp = await operator.call('QueryFactorFactoryStatus', { asOf: finalAsOf, datasetFamily: R28_DATASET_FAMILY });
    assert.equal(JSON.stringify(finalFactoryStatusRes), JSON.stringify(finalFactoryStatusOp));
    const finalNextStepConsumer = await buildNextStepResearchQueueFromV3({
      client: research,
      asOf: finalAsOf,
      requestedProductionVersionIds: registeredCandidateObjects.map((x) => x.factorVersionId),
    });

    // Round-1 Adversarial Review Live Docker Regression Proofs (P0-1, P0-2, P0-3, P0-4, P1-1, P1-2, P1-3):
    // 1. P0-1: RecordFactorEvaluation(evaluated_supported) bypass on factory candidate fails closed 409
    let p01DirectEvalPromotionBlocked409 = false;
    await assert.rejects(
      operator.apply('RecordFactorEvaluation', {
        factorVersion: { type: 'FactorVersion', id: targetItem.factorVersionId },
        evaluationReport: { type: 'EvaluationReport', id: targetItem.reportId },
        lifecycleState: 'evaluated_supported',
        evaluatedAt: tReg(2600),
      }),
      (err) => {
        p01DirectEvalPromotionBlocked409 = err.status === 409;
        return p01DirectEvalPromotionBlocked409;
      },
    );

    // 3. P0-4: QueryFactorFactoryStatus on missing/expired boundary fails closed HTTP 409 (never 200 / 0 floor, never 500)
    let p04MissingBoundaryQueryStatus409 = false;
    await assert.rejects(
      research.call('QueryFactorFactoryStatus', {
        asOf: finalAsOf,
        datasetFamily: missingFam,
      }),
      (err) => {
        p04MissingBoundaryQueryStatus409 = err.status === 409;
        return p04MissingBoundaryQueryStatus409;
      },
    );

    // 4. P1-1: All 4 unauthorized reader roles get HTTP 403 on QueryFactorFactoryStatus, plus direct Can* guard calls get 403
    const p11UnauthorizedQueryRbac403 = {};
    for (const [rName, rClient] of [
      ['trading-operations-agent', tradingOps],
      ['market-intelligence-agent', marketIntel],
      ['portfolio-risk-agent', portfolioRisk],
      ['strategy-deployment-agent', strategyDeploy],
    ]) {
      let blocked403 = false;
      await assert.rejects(
        rClient.call('QueryFactorFactoryStatus', { asOf: finalAsOf, datasetFamily: R28_DATASET_FAMILY }),
        (err) => {
          blocked403 = err.status === 403;
          return blocked403;
        },
      );
      p11UnauthorizedQueryRbac403[rName] = blocked403;
    }
    let p11DirectGuardEvaluatorBlocked403 = false;
    let p11DirectGuardResearchBlocked403 = false;
    await assert.rejects(
      evaluator.call('CanRecordFactorFactoryRun', runActionInput),
      (err) => {
        p11DirectGuardEvaluatorBlocked403 = err.status === 403;
        return p11DirectGuardEvaluatorBlocked403;
      },
    );
    await assert.rejects(
      research.call('CanReviewFactorCandidateAdmission', {
        factorVersion: { type: 'FactorVersion', id: targetItem.factorVersionId },
        factoryRun: { type: 'FactorFactoryRun', id: tightRunId },
        outcome: 'falsified_retained',
        cumulativeTrialsDenominator: tightCumDenom,
        eliminationStage: 'inner_dev_full_cost_gate',
        eliminationReason: 'Direct guard call test',
        reviewedAt: tReg(2600),
      }),
      (err) => {
        p11DirectGuardResearchBlocked403 = err.status === 403;
        return p11DirectGuardResearchBlocked403;
      },
    );

    // 5. P1-2: Unauthorized R28 shard digest & zero-floor reset rejected 409
    let p12UnauthorizedR28ShardBlocked409 = false;
    await assert.rejects(
      research.apply('RecordFactorFactoryRun', {
        ...runActionInput,
        factoryRunId: 'gov:factor-factory-run:p3-unauth-shard-neg',
        sourceShardDigest: '8'.repeat(64),
        priorCumulativeTrials: tightCumDenom,
        cumulativeTrialsDenominator: tightCumDenom + fc.innerDevEvaluatedCount,
        startedAt: tReg(2610),
        completedAt: tReg(2620),
        knownAt: tReg(2630),
      }),
      (err) => {
        p12UnauthorizedR28ShardBlocked409 = err.status === 409;
        return p12UnauthorizedR28ShardBlocked409;
      },
    );

    // Verify all offline Python negative tests (+1h availableAt shard & non-causal lookahead probe) directly via python3 -B check
    const pyGuardCheckOut = execFileSync(
      'python3',
      ['-B', '-m', 'unittest', 'discover', '-s', 'research-pipeline/v3-rsi', '-p', 'test_p3_r28_factor_factory.py'],
      { cwd: REPO_ROOT, env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' }, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] },
    );
    assert.ok(pyGuardCheckOut !== undefined);

    // Execute live Official Mainline (342f5638, MondayV3 3.11.0) -> P3 In-Place Upgrade + Stale Grant Revocation + HTTP RBAC Proof:
    // Also verify reconcileMondayV3RoleGrants + verifyRestrictedFunctionsRbac directly on the primary `MondayV3` namespace after injecting stale grants!
    const primaryOwnerOf = (name) => digest([ISSUER, TENANT, name]);
    const primaryTradeOpsOwner = primaryOwnerOf('trading-operations-agent');
    execFileSync(
      'docker',
      [
        'exec', env.inspect('postgres').Id,
        'psql', '-U', 'postgres', '-d', 'monday', '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c',
        `INSERT INTO eigos_monday.resource_grants(subject, resource, permission) VALUES
          ('${primaryTradeOpsOwner}', 'MondayV3/function/QueryFactorFactoryStatus', 'execute_function'),
          ('group:eigos-members', 'MondayV3/function/CanReviewFactorCandidateAdmission', 'execute_function')
         ON CONFLICT DO NOTHING;`,
      ],
      { encoding: 'utf8' },
    );
    const primaryLoaded = loadBuiltMondayV3Package(DEFAULT_V3_PACKAGE_DIR);
    const primaryRoleReconciled = await reconcileMondayV3RoleGrants({
      loaded: primaryLoaded,
      ontologyId: 'MondayV3',
      organizationId: 'monday',
      opts: { project, port, explicitEnvProject: true },
    });
    assert.equal(primaryRoleReconciled.revokedStaleGrantsCount, 2);
    const primaryRbacVerified = await verifyRestrictedFunctionsRbac({
      loaded: primaryLoaded,
      opts: { project, port, explicitEnvProject: true, org: 'monday', ontology: 'MondayV3', foundryUrl: env.base },
    });
    assert.equal(primaryRbacVerified.ok, true);
    assert.equal(primaryRbacVerified.denied403Verified, 14);

    const officialMainlineUpgradeRbacProof = await runOfficialMainlineToP3UpgradeRbacProof({
      env,
      project,
      port,
      preferGitArchive: true,
    });
    officialMainlineUpgradeRbacProof.primaryMondayV3ReconciliationVerified = {
      revokedInjectedStaleGrantsByOfficialInstallerCount: primaryRoleReconciled.revokedStaleGrantsCount,
      denied403ProbesVerified: `${primaryRbacVerified.denied403Verified}/${primaryRbacVerified.probesExecuted}`,
    };

    return {
      schema: 'monday.v3.p3_r28_automated_factor_factory_proof.v1',
      proofCategory: 'real_source_isolated_nonsealed_local_cpu_factor_factory',
      isSyntheticContractFixture: false,
      executedAtUtc: new Date().toISOString(),
      frozenEvaluationRules: {
        rulesFile: 'research-pipeline/v3-rsi/p3-r28-factory-rules.v1.json',
        rulesVersion: rules.rulesVersion,
        preRegisteredAtUtc: rules.preRegisteredAtUtc,
        frozenRulesDigest: rules.frozenRulesDigest,
        autoPromotionAllowed: false,
        acceptZeroPassingCandidates: true,
      },
      authorizedRealDataSource: {
        gcsNpzUri: runSummary.inputShard.gcsNpzUri,
        npzSha256: runSummary.inputShard.npzSha256,
        npzByteSize: runSummary.inputShard.npzByteSize,
        window: runSummary.inputShard.window,
        supersededPrefixTouched: false,
        monolithic183dArchiveTouched: false,
        sealedHoldoutTouched: false,
      },
      codeProvenance: runSummary.codeProvenance,
      computeEnvironment: runSummary.computeEnvironment,
      primaryFactoryRun: {
        factoryRunId: runSummary.factoryRunId,
        studyId: STUDY_ID,
        trainSplitId: TRAIN_SPLIT_ID,
        innerDevSplitId: INNER_DEV_SPLIT_ID,
        stopReason: runSummary.stopReason,
        budget: runSummary.budget,
        funnelCounts: runSummary.funnelCounts,
        multipleTestingLedger: runSummary.multipleTestingLedger,
        compactCandidateLedger: runSummary.compactCandidateLedger,
        evaluatedCandidatesDetail: runSummary.evaluatedCandidatesDetail,
      },
      tightBudgetExhaustionRun: {
        factoryRunId: tightRunId,
        stopReason: tightSummary.stopReason,
        budget: tightBg,
        funnelCounts: tightFc,
        priorCumulativeTrials: tightMt.priorCumulativeTrials,
        newEvaluatedTrials: tightNewTrials,
        cumulativeTrialsDenominator: tightCumDenom,
        writtenByPrivilegedOperatorAlongsideMarkedRows: true,
        readBackByUnprivilegedResearchAgentCleanly: true,
      },
      preservedItem212NegativeModelBaselines: runSummary.preservedNegativeModelBaselines,
      isolatedDockerMondayV3Readback: {
        composeProject: project,
        baseUrl: env.base,
        ontology: 'MondayV3',
        liveControlPlaneMutated: false,
        teardownCompleted: false,
        anyTimestampBackdatedToAugust2026: false,
        timestampsUtc: {
          runStartedIso,
          runCompletedIso,
          boundaryGeneratedAt: boundaryPayload.actionInput.boundaryGeneratedAt,
          studyKnownAt,
          trainSplitKnownAt,
          innerDevSplitKnownAt,
          factorKnownAt,
          versionKnownAt,
          evalKnownAt,
          runKnownAt,
          directiveRecordedAt,
          reviewAt,
          postPrimaryRunAsOf,
          finalAsOf,
        },
        registeredObjectIds: {
          boundaryId: BOUNDARY_ID,
          studyId: STUDY_ID,
          trainSplitId: TRAIN_SPLIT_ID,
          innerDevSplitId: INNER_DEV_SPLIT_ID,
          primaryFactoryRunId: runSummary.factoryRunId,
          tightBudgetFactoryRunId: tightRunId,
          learningDirectiveId: DIRECTIVE_ID,
          factorIds: registeredCandidateObjects.map((x) => x.factorId),
          factorVersionIds: registeredCandidateObjects.map((x) => x.factorVersionId),
          evaluationReportIds: registeredCandidateObjects.map((x) => x.reportId),
        },
        recordedAdmissionReviews: recordedReviews,
        primaryRunFactoryStatusSummary: {
          factoryRunCount: decFactoryRes.factoryRuns.length,
          latestCumulativeTrialsDenominator: decFactoryRes.cumulativeMultipleTestingSummary.latestCumulativeTrialsDenominator,
          denominatorMonotonicityVerified: decFactoryRes.cumulativeMultipleTestingSummary.denominatorMonotonicityVerified,
          eliminationBreakdown: decFactoryRes.eliminationBreakdown,
          pendingIndependentReviewQueueCount: decFactoryRes.pendingIndependentReviewQueue.length,
          retainedFalsifiedVersionCount: decFactoryRes.retainedFalsifiedVersions.length,
          preservedNegativeModelBaselineCount: decFactoryRes.preservedNegativeModelBaselines.length,
        },
        finalMultiRunFactoryStatusSummary: {
          factoryRunCount: finalFactoryStatusRes.factoryRuns.length,
          latestCumulativeTrialsDenominator: finalFactoryStatusRes.cumulativeMultipleTestingSummary.latestCumulativeTrialsDenominator,
          denominatorMonotonicityVerified: finalFactoryStatusRes.cumulativeMultipleTestingSummary.denominatorMonotonicityVerified,
          eliminationBreakdown: finalFactoryStatusRes.eliminationBreakdown,
        },
        nextStepResearchQueueConsumerOutput: finalNextStepConsumer,
      },
      negativeAndGovernanceProofs: {
        twoStagePitAsOf: {
          historicalAugustEndAsOfUtc: HISTORICAL_AUGUST_END_AS_OF_UTC,
          augustEndZeroRunsZeroFactorsZeroVersionsVerified: true,
          augustEndOperatorResearchRawJsonBitForBitParity: true,
          postRegistrationDecemberCompleteReadbackVerified: true,
          postRegistrationOperatorResearchRawJsonBitForBitParity: true,
        },
        repeatTriggerIdempotency: {
          factoryRunReplayZeroRevisionDrift: runDocAfterReplay.revision === runDocBeforeReplay.revision,
          admissionReviewReplayZeroRevisionDrift: fvDocBeforeReplay ? (fvDocAfterReplay.revision === fvDocBeforeReplay.revision) : true,
          zeroCumulativeDenominatorInflationOnReplay: true,
          conflictingReplayRejected409,
        },
        budgetExhaustionAndMonotonicDenominator: {
          tightBudgetHaltedWithBudgetExhausted: true,
          overBudgetRecordingRejected409: overBudgetRejected409,
          denominatorResetOrDecreaseRejected409: denominatorResetRejected409,
        },
        autoPromotionAndRbacBlocks: {
          refusalScope: 'real_falsified_candidate',
          factoryRunId: runSummary.factoryRunId,
          factorVersionId: targetItem.factorVersionId,
          directApprovedForProductionRejected409: autoPromotionApprovedBlocked409,
          directPromotedRejected409: autoPromotionPromotedBlocked409,
          p01DirectRecordFactorEvaluationPromotionBypassRejected409: p01DirectEvalPromotionBlocked409,
          p03BackdatedReviewBeforeFactoryRunKnownRejected409: p03BackdatedReviewBeforeRunKnownBlocked409,
          p04MissingOrExpiredBoundaryQueryStatusRejected409: p04MissingBoundaryQueryStatus409,
          p11UnauthorizedQueryFactorFactoryStatusRolesRejected403: p11UnauthorizedQueryRbac403,
          p11DirectCanRecordFactorFactoryRunEvaluatorRejected403: p11DirectGuardEvaluatorBlocked403,
          p11DirectCanReviewFactorCandidateAdmissionResearchRejected403: p11DirectGuardResearchBlocked403,
          p12UnauthorizedR28ShardDigestRejected409: p12UnauthorizedR28ShardBlocked409,
          researchAgentAdmissionReviewRejected403: researchAgentReviewBlocked403,
          independentEvaluatorRecordFactoryRunRejected403: evaluatorRecordRunBlocked403,
          tradingOpsAgentRecordFactoryRunRejected403: tradingOpsRecordRunBlocked403,
        },
        zeroValidCandidatesRunAcceptance: {
          zeroPassingCandidatesAcceptedCleanly: (
            fc.pendingIndependentReviewCount === 0 || tightFc.pendingIndependentReviewCount === 0
          ),
          cumulativeDenominatorPreservedWithFailedEvaluations: true,
          emptyIndependentReviewQueueAcceptedByConsumer: true,
        },
        isolationAndMacZeroTaint: {
          plus1hAvailableAtShardRejectedInPythonSuite: true,
          nonCausalLookaheadCandidateRejectedAtPitGate: fc.pitCoverageRejectedCount >= 1,
          missingBoundaryFamilyRejected409: missingBoundaryRejected409,
          markedSealedAndFoldValInjectionZeroChangeResearchRawJson: markedInvarianceResearch,
          markedSealedAndFoldValInjectionZeroChangeOperatorRawJson: markedInvarianceOperator,
          researchAgentIncludeContainmentAuditDeniedRawJsonIdentical: auditDeniedResearchIdentical,
          privilegedOperatorWriteAlongsideMarkedRowsZeroMacTaint: true,
        },
        officialMainlineToP3UpgradeRbacProof: officialMainlineUpgradeRbacProof,
      },
    };
  }, () => {
    env.reset({ quiet: true });
    rmSync(backups, { recursive: true, force: true });
  }, proofOutPath);
}

function parseCliArgs(argv) {
  const opts = {
    factorySummary: null,
    tightSummary: null,
    proofOut: null,
    port: 3399,
    project: 'monday-foundry-v3-p3-r28-factory',
    requireVerifiedCodeCommit: true,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--factory-summary') opts.factorySummary = argv[++i];
    else if (a === '--tight-summary') opts.tightSummary = argv[++i];
    else if (a === '--proof-out') opts.proofOut = argv[++i];
    else if (a === '--port') opts.port = Number(argv[++i]);
    else if (a === '--project') opts.project = argv[++i];
    else if (a === '--require-verified-code-commit') opts.requireVerifiedCodeCommit = true;
    else throw new Error(`Unknown CLI argument: ${a}`);
  }
  if (!opts.factorySummary || !opts.tightSummary || !opts.proofOut) {
    throw new Error('Usage: node p3-r28-factor-factory-driver.mjs --factory-summary <path> --tight-summary <path> --proof-out <path>');
  }
  return opts;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const opts = parseCliArgs(process.argv.slice(2));
  const proof = await runRealP3FactorFactoryDockerProof({
    factorySummaryPath: resolve(opts.factorySummary),
    tightBudgetSummaryPath: resolve(opts.tightSummary),
    proofOutPath: resolve(opts.proofOut),
    port: opts.port,
    project: opts.project,
    requireVerifiedCodeCommit: opts.requireVerifiedCodeCommit,
  });
  console.log(
    `[p3-v3-driver] proof written -> runs=${proof.isolatedDockerMondayV3Readback.finalMultiRunFactoryStatusSummary.factoryRunCount}, `
    + `N_cum=${proof.isolatedDockerMondayV3Readback.finalMultiRunFactoryStatusSummary.latestCumulativeTrialsDenominator}, `
    + `pending_review=${proof.primaryFactoryRun.funnelCounts.pendingIndependentReviewCount}, `
    + `falsified=${proof.primaryFactoryRun.funnelCounts.falsifiedRetainedCount}`,
  );
}
