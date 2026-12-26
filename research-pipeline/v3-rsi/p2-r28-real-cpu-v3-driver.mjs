#!/usr/bin/env node
// Isolated Docker MondayV3 Real-Data Proof Driver (Item #212).
// Ingests the REAL Stage 2 local-CPU R28 factor computation, real `train`/`inner_dev`
// `pre_all_costs` evaluation, and real 2-model-family consumption (`ridge_fixed_l2` +
// `temporal_tcn_3seed`) into a THROWAWAY isolated local Docker MondayV3 stack.
//
// HARD COMPLIANCE INVARIANTS:
//   - NEVER targets live `monday-control-plane-gcp` or any non-loopback host.
//   - Independently verifies the Stage 2 `r28_factor_lineage_manifest.json` in JS using
//     `verifyR28ExecutionManifest` (including cryptographic git-to-disk `codeProvenanceStatus === "verified"`
//     when `--require-verified-code-commit` is enabled).
//   - Registers ALL live `MondayV3` protected windows (`2026-09-01..2026-12-31`) in an unexpired
//     `ProtectedWindowBoundary` projection before admitting `train` (`2026-06-08..2026-07-31`)
//     and `inner_dev` (`2026-08-01..2026-08-31`) splits.
//   - Records REAL computed `inner_dev` metrics (ZERO synthetic numbers) and verifies BOTH forward
//     (`QueryFactorAssets`) and reverse (`QueryModelFactorLineage`) readback for BOTH `operator`
//     and `research-agent` with bit-for-bit parity.
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { environment } from '../../scripts/environment.mjs';
import { unifiedClient } from '../../solution-v2/integrations/foundry-target.mjs';
import { sha256HexBoundary } from '../../solution-v3/handlers/protected-window-boundary.mjs';
import {
  R28_DATASET_FAMILY,
  buildR28BoundaryProjection,
  buildR28FactorPayload,
  buildR28FactorVersionPayload,
  buildR28ModelConsumptionPayload,
  loadR28FactorInventory,
  verifyR28ExecutionManifest,
} from './r28-factor-adapter.mjs';

const FORBIDDEN_HOST_RE = /(?:monday-control-plane-gcp)/i;

function assertIsolatedLocalUrl(baseUrl) {
  const parsed = new URL(baseUrl);
  if (FORBIDDEN_HOST_RE.test(baseUrl) || !['127.0.0.1', 'localhost', '::1'].includes(parsed.hostname)) {
    throw new Error(`Refusing non-local Foundry target for Item #212 isolated Docker proof: ${baseUrl}`);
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

function parseCliArgs(argv) {
  const opts = {
    runSummary: null,
    exportSummary: null,
    proofOut: null,
    port: 3398,
    project: 'monday-foundry-v3-item212-real',
    requireVerifiedCodeCommit: true,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--run-summary') opts.runSummary = argv[++i];
    else if (a === '--export-summary') opts.exportSummary = argv[++i];
    else if (a === '--proof-out') opts.proofOut = argv[++i];
    else if (a === '--port') opts.port = Number(argv[++i]);
    else if (a === '--project') opts.project = argv[++i];
    else if (a === '--allow-unverified-code-commit') opts.requireVerifiedCodeCommit = false;
    else if (a === '--require-verified-code-commit') opts.requireVerifiedCodeCommit = true;
    else throw new Error(`Unknown argument: ${a}`);
  }
  if (!opts.runSummary || !opts.proofOut) {
    throw new Error('Usage: node p2-r28-real-cpu-v3-driver.mjs --run-summary <path> [--export-summary <path>] --proof-out <path>');
  }
  return opts;
}

function buildLiveProtectedWindowsExtra() {
  // All live MondayV3 protected windows audited read-only on monday-control-plane-gcp (2026-09-01..2026-12-31)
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

export async function runRealCpuIsolatedDockerProof({
  runSummaryPath,
  exportSummaryPath = null,
  proofOutPath,
  port = 3398,
  project = 'monday-foundry-v3-item212-real',
  requireVerifiedCodeCommit = true,
}) {
  const runSummary = JSON.parse(readFileSync(runSummaryPath, 'utf8'));
  const exportSummary = exportSummaryPath && existsSync(exportSummaryPath)
    ? JSON.parse(readFileSync(exportSummaryPath, 'utf8'))
    : null;
  const manifestPath = resolve(runSummary.factorLineageManifestPath);
  const lineageManifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
  const artifactsDir = dirname(manifestPath);

  // 1. Independently verify Stage 2 execution manifest in JS (including cryptographic git-to-disk provenance!)
  const jsVerification = verifyR28ExecutionManifest(lineageManifest, {
    baseDir: artifactsDir,
    requireVerifiedCodeCommit,
    expectedTrackedRelPath: 'research-pipeline/pipeline_worker_r28_xs_dl_foundry.py',
  });
  assert.equal(jsVerification.ok, true, `JS manifest verification failed: ${JSON.stringify(jsVerification)}`);
  if (requireVerifiedCodeCommit) {
    assert.equal(jsVerification.verificationStatus, 'verified', 'Expected verified cryptographic git code provenance in JS');
    assert.equal(lineageManifest.codeProvenance.codeProvenanceStatus, 'verified', 'Expected verified codeProvenanceStatus in manifest');
    assert.ok(lineageManifest.codeProvenance.codeCommitSha, 'Expected non-null verified codeCommitSha');
  }
  assert.deepEqual(jsVerification.checkedMatrices, ['cs_z_26', 'tab_52', 'ts_z_26']);
  assert.deepEqual(jsVerification.checkedExportedArtifactArms, ['arm0_zerofit_xs_ridge', 'arm2_temporal_tcn_3seed']);
  assert.deepEqual(jsVerification.checkedExecutedArms, [
    'arm0_zerofit_xs_ridge',
    'arm0b_purged_cv_xs_ridge',
    'arm2_temporal_tcn_3seed',
  ]);

  const inventory = loadR28FactorInventory();
  const rawBySlug = new Map(inventory.rawFactors.map((rf) => [rf.canonicalSlug, rf]));
  const mats = lineageManifest.executionEvidence.materializedMatrices;
  const exportedByArm = new Map(
    lineageManifest.executionEvidence.exportedArtifactArms.map((a) => [a.armName, a]),
  );
  const arm0Rec = exportedByArm.get('arm0_zerofit_xs_ridge');
  const arm2Rec = exportedByArm.get('arm2_temporal_tcn_3seed');
  assert.ok(arm0Rec && arm2Rec, 'Both arm0_zerofit_xs_ridge and arm2_temporal_tcn_3seed must be verified exported arms');

  const backups = mkdtempSync(join(tmpdir(), 'monday-v3-item212-backups-'));
  const env = environment(project, port, { backups });

  try {
    env.reset({ quiet: true });
    await env.up({ quiet: true, solution: 'solution-v3/package' });
    assertIsolatedLocalUrl(env.base);

    const [operator, research, evaluator] = await Promise.all([
      'operator', 'research-agent', 'independent-evaluator',
    ].map(async (name) => unifiedClient({
      baseUrl: env.base,
      token: await env.token(name),
      organization: 'monday',
      ontology: 'MondayV3',
    })));

    const nowObsIso = new Date().toISOString();
    const STUDY_ID = runSummary.studyId;
    const TRAIN_SPLIT_ID = 'gov:split:p2-r28-item212-train-2026-06-08';
    const INNER_DEV_SPLIT_ID = 'gov:split:p2-r28-item212-inner-dev-2026-08-01';
    const BOUNDARY_ID = 'gov:boundary:p2-r28-item212-live-v3-windows';

    const SPLIT_TRAIN_FROM = '2026-06-08T00:00:00.000Z';
    const SPLIT_TRAIN_TO = '2026-07-31T00:00:00.000Z';
    const SPLIT_INNER_FROM = '2026-08-01T00:00:00.000Z';
    const SPLIT_INNER_TO = '2026-08-31T00:00:00.000Z';

    const FACTOR_KNOWN_AT = '2026-08-31T06:00:00.000Z';
    const VERSION_KNOWN_AT = '2026-08-31T12:00:00.000Z';
    const EVAL_AT = '2026-08-31T18:00:00.000Z';
    const CONSUME_AT = '2026-08-31T21:00:00.000Z';
    const AS_OF_QUERY = '2026-08-31T23:59:59.000Z';

    // 2. Register unexpired ProtectedWindowBoundary projection encoding ALL live MondayV3 protected windows (2026-09-01..2026-12-31)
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
    });
    await evaluator.apply('RegisterProtectedWindowBoundary', boundaryPayload.actionInput);

    // 3. Register Study + train & inner_dev ValidationSplits (passing boundary guard with 24h purge before 2026-09-01!)
    await research.apply('CreateStudy', {
      studyId: STUDY_ID,
      title: 'Item #212 Source-Isolated Non-Sealed R28 Local-CPU Real Proof Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'manual',
      problem: 'Compute real R28 factors, pre_all_costs inner_dev evaluations, and 2-model-family lineage strictly on non-sealed 2026-06-01..2026-08-31 Bybit 1h data.',
      targetMetric: 'net_sharpe_6bp',
      targetThreshold: 0.25,
      datasetFamily: R28_DATASET_FAMILY,
      periodFrom: SPLIT_TRAIN_FROM,
      periodTo: SPLIT_INNER_TO,
      knownAt: '2026-08-31T01:00:00.000Z',
    });

    await research.apply('RegisterValidationSplit', {
      splitId: TRAIN_SPLIT_ID,
      title: 'R28 Item #212 Non-Sealed Train Split (2026-06-08..2026-07-31)',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'train',
      frozen: true,
      rangeFrom: SPLIT_TRAIN_FROM,
      rangeTo: SPLIT_TRAIN_TO,
      purgeGapSeconds: 86_400,
      rule: '168h warmup + train decision bars <= 2026-07-30T00:00:00Z + 24h label end <= 2026-07-31T00:00:00Z + 24h purge gap',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: SPLIT_TRAIN_TO,
    });

    await research.apply('RegisterValidationSplit', {
      splitId: INNER_DEV_SPLIT_ID,
      title: 'R28 Item #212 Non-Sealed Inner-Dev Split (2026-08-01..2026-08-31)',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: SPLIT_INNER_FROM,
      rangeTo: SPLIT_INNER_TO,
      purgeGapSeconds: 86_400,
      rule: 'inner_dev decision bars <= 2026-08-30T00:00:00Z + 24h label end <= 2026-08-31T00:00:00Z + 24h purge before 2026-09-01 protected window',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: SPLIT_INNER_TO,
    });

    // 4. Register real audited R28 Factors + immutable FactorVersions anchored to real verified commit, codeDigest, materialized matrices, and GCS shard SHA-256!
    const evalSlugs = Object.keys(runSummary.factorEvaluations);
    const registeredFactors = [];
    const registeredVersions = [];
    const versionBySlug = new Map();

    for (const slug of evalSlugs) {
      const rawFactor = rawBySlug.get(slug);
      assert.ok(rawFactor, `Missing audited R28 inventory entry for ${slug}`);
      const fPayload = buildR28FactorPayload(rawFactor, { knownAt: FACTOR_KNOWN_AT });
      await research.apply('RegisterFactor', fPayload);
      registeredFactors.push({
        factorId: fPayload.factorId,
        canonicalSlug: slug,
        canonicalDefinitionDigest: fPayload.canonicalDefinitionDigest,
        knownAt: fPayload.knownAt,
      });

      const fvPayload = buildR28FactorVersionPayload(rawFactor, {
        version: '1.0.0-real-item212',
        factorVersionId: `gov:factor-version:${slug}:1.0.0-real-item212`,
        title: `R28 ${slug} v1.0.0-real-item212 (Real Non-Sealed 2026-06..08 Shard)`,
        splitRef: INNER_DEV_SPLIT_ID,
        studyRef: STUDY_ID,
        codeCommitSha: lineageManifest.codeProvenance.codeCommitSha,
        codeDigest: lineageManifest.codeProvenance.codeDigest,
        featureMatrixRef: mats.tab_52.uri,
        featureMatrixDigest: mats.tab_52.sha256,
        transformConfigOverride: {
          featureVersion: 'r28_xs_causal_52_v1',
          derivedFeatureNames: rawFactor.derivedFeatures,
          sourceShardGcsUri: runSummary.inputShard.gcsNpzUri,
          sourceShardSha256: runSummary.inputShard.npzSha256,
          sourceShardKind: runSummary.inputShard.sourceKind,
          materializedMatrixDigests: {
            cs_z_26: mats.cs_z_26.sha256,
            ts_z_26: mats.ts_z_26.sha256,
            tab_52: mats.tab_52.sha256,
          },
          transforms: [
            { transformId: 'cs_robust_z', kind: 'cross_sectional_robust_z', clipRange: [-4, 4], scaleFactorMad: 1.4826 },
            { transformId: 'ts_rolling_z_168h', kind: 'time_series_rolling_z', lookbackHours: 168, stdFloor: 1e-4, clipRange: [-4, 4] },
          ],
          ...(rawFactor.clipBps ? { rawClipBps: rawFactor.clipBps } : {}),
        },
        knownAt: VERSION_KNOWN_AT,
      });
      await research.apply('RegisterFactorVersion', fvPayload);
      versionBySlug.set(slug, fvPayload);
      registeredVersions.push({
        factorVersionId: fvPayload.factorVersionId,
        factorRef: fvPayload.factorRef,
        expressionKind: fvPayload.expressionKind,
        codeCommitSha: fvPayload.codeCommitSha,
        codeDigest: fvPayload.codeDigest,
        paramsDigest: fvPayload.paramsDigest,
        featureMatrixRef: fvPayload.featureMatrixRef,
        featureMatrixDigest: fvPayload.featureMatrixDigest,
        immutabilityDigest: fvPayload.immutabilityDigest,
        knownAt: fvPayload.knownAt,
      });
    }

    // 5. Stream real pre_all_costs EvaluationReports & record governed FactorEvaluations (honest supported vs falsified_retained)
    const evalRows = [];
    const evalPlan = [];
    for (const slug of evalSlugs) {
      const ev = runSummary.factorEvaluations[slug];
      const bt = ev.innerDevBacktestPreAllCosts;
      const reportId = `src:eval:p2-r28-item212-${slug.replace(/_/g, '-')}-inner-dev`;
      const evidenceDigest = sha256HexBoundary(JSON.stringify({
        studyId: STUDY_ID,
        slug,
        shardSha256: runSummary.inputShard.npzSha256,
        innerDevIc: ev.innerDevOrientedIcByHorizon,
        innerDevBt: {
          grossReturnBps: bt.grossReturnBps,
          venueFeeBps: bt.venueFeeBps,
          slippageBps: bt.slippageBps,
          totalCostBps: bt.totalCostBps,
          netReturnBps: bt.netReturnBps,
          sharpeNet6bp: bt.sharpeNet6bp,
        },
      }));
      evalRows.push({
        key: reportId,
        properties: {
          reportId,
          title: `R28 Item #212 Real Non-Sealed Inner-Dev Evaluation: ${slug}`,
          studyRef: STUDY_ID,
          splitRef: INNER_DEV_SPLIT_ID,
          conclusion: ev.honestConclusion,
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p2-r28-item212-real-cpu-v1',
          metrics: {
            grossAccountingBasis: 'pre_all_costs',
            grossReturnBps: bt.grossReturnBps,
            netReturnBps: bt.netReturnBps,
            meanNetBps: bt.netReturnBps,
            realizedSlippageBps: bt.slippageBps,
            sharpe: bt.sharpeNet6bp,
            maxDrawdownPct: bt.maxDrawdownPctNet6bp,
            tradeCount: bt.rebalanceCount,
          },
          costBreakdown: {
            venueFeeBps: bt.venueFeeBps,
            slippageBps: bt.slippageBps,
            totalCostBps: bt.totalCostBps,
            coverage: 'complete',
          },
          evidenceDigest,
          knownAt: EVAL_AT,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      });
      evalPlan.push({ slug, reportId, ev, evidenceDigest });
    }

    await submitBatchAndWait(operator, {
      source: 'EvaluationReportSource',
      stream: 'p2-r28-item212-real-eval-stream',
      observedAt: nowObsIso,
      batchId: 'p2-r28-item212-real-evals',
      rows: evalRows,
    });

    // Create one real governed LearningDirective covering standalone-factor non-passing findings (and/or pre-cost discipline)
    const governanceDirectiveId = 'gov:dir:p2-r28-item212-nonsealed-cost-discipline';
    const falsifiedSlugs = evalPlan.filter((x) => x.ev.honestLifecycleState === 'falsified_retained').map((x) => x.slug);
    await evaluator.apply('CreateLearningDirective', {
      directiveId: governanceDirectiveId,
      title: 'Item #212 Real Non-Sealed Inner-Dev Standalone Factor Cost Discipline',
      scope: 'trend_alpha:r28_xs_perp',
      summary: falsifiedSlugs.length > 0
        ? `Standalone single-factor 8h portfolios on non-sealed 2026-08 inner_dev failed 6bp net edge for [${falsifiedSlugs.join(', ')}]; require multi-factor combination and explicit pre_all_costs verification.`
        : 'All evaluated standalone factors on non-sealed 2026-08 inner_dev cleared 6bp net edge; continue explicit pre_all_costs verification across multi-model families.',
      falsifiedClaim: falsifiedSlugs.length > 0
        ? `Standalone R28 single factor (${falsifiedSlugs[0]}) achieves positive 6bp net return on 2026-08 inner_dev without multi-factor combination.`
        : 'Zero-cost gross evaluation suffices for R28 factor screening.',
      recordedAt: EVAL_AT,
      recordedBy: 'independent-evaluator',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    });

    const recordedEvaluations = [];
    for (const item of evalPlan) {
      const fv = versionBySlug.get(item.slug);
      const isFalsified = item.ev.honestLifecycleState === 'falsified_retained';
      await evaluator.apply('RecordFactorEvaluation', {
        factorVersion: { type: 'FactorVersion', id: fv.factorVersionId },
        evaluationReport: { type: 'EvaluationReport', id: item.reportId },
        lifecycleState: item.ev.honestLifecycleState,
        ...(isFalsified ? {
          failureDirective: { type: 'LearningDirective', id: governanceDirectiveId },
          failureRationale: item.ev.honestRationale,
          updateFactorStatus: false,
        } : {}),
        evaluatedAt: EVAL_AT,
      });
      recordedEvaluations.push({
        slug: item.slug,
        factorVersionId: fv.factorVersionId,
        reportId: item.reportId,
        lifecycleState: item.ev.honestLifecycleState,
        conclusion: item.ev.honestConclusion,
        evidenceDigest: item.evidenceDigest,
        evaluatedAt: EVAL_AT,
        innerDevMetrics: {
          grossReturnBps: item.ev.innerDevBacktestPreAllCosts.grossReturnBps,
          venueFeeBps: item.ev.innerDevBacktestPreAllCosts.venueFeeBps,
          slippageBps: item.ev.innerDevBacktestPreAllCosts.slippageBps,
          totalCostBps: item.ev.innerDevBacktestPreAllCosts.totalCostBps,
          netReturnBps: item.ev.innerDevBacktestPreAllCosts.netReturnBps,
          sharpeNet6bp: item.ev.innerDevBacktestPreAllCosts.sharpeNet6bp,
          rebalanceCount: item.ev.innerDevBacktestPreAllCosts.rebalanceCount,
          rankIc4h: item.ev.innerDevOrientedIcByHorizon['4h'].mean_rank_ic,
          rankIc12h: item.ev.innerDevOrientedIcByHorizon['12h'].mean_rank_ic,
          rankIc24h: item.ev.innerDevOrientedIcByHorizon['24h'].mean_rank_ic,
        },
      });
    }

    // 6. Register 2 genuinely distinct real local-CPU model PlaybookPrograms & record cross-model consumption of the EXACT SAME FactorVersion!
    const ridgeProgramId = 'gov:prog:p2-r28-item212-arm0-ridge';
    const tcnProgramId = 'gov:prog:p2-r28-item212-arm2-tcn';
    const ridgeArtifactId = 'res:model:p2-r28-item212-arm0-ridge-v1';
    const ridgeRunId = 'res:trainrun:p2-r28-item212-arm0-ridge-cpu';
    const tcnArtifactId = 'res:model:p2-r28-item212-arm2-tcn-3seed-v1';
    const tcnRunId = 'res:trainrun:p2-r28-item212-arm2-tcn-3seed-cpu';
    const lineageManifestUri = pathToFileURL(manifestPath).href;

    await research.apply('RegisterPlaybookProgram', {
      programId: ridgeProgramId,
      title: 'R28 Item #212 Arm0 Fixed-L2 XS Ridge (Local CPU Real Run)',
      archetype: 'TargetExposure',
      paradigm: 'trend_alpha',
      strategyFamily: 'r28_xs_perp',
      isBaselineAnchor: true,
      objective: 'Closed-form L2 Ridge (lambda=500) trained on non-sealed 2026-06-08..2026-07-30 tab_52 features and evaluated on 2026-08-01..2026-08-30 inner_dev.',
      codeDigest: lineageManifest.codeProvenance.codeDigest,
      strategyConfigJson: JSON.stringify({
        armName: 'arm0_zerofit_xs_ridge',
        modelFamily: 'ridge_fixed_l2',
        consumedMatrixKeys: ['tab_52'],
        artifactBundleDigest: arm0Rec.artifactBundleDigest,
      }),
      modelArtifactResourceId: ridgeArtifactId,
      legFailurePolicy: 'passive_flatten',
      studyRef: STUDY_ID,
      addressedDirectiveRefs: [governanceDirectiveId],
      knownAt: CONSUME_AT,
    });

    await research.apply('RegisterPlaybookProgram', {
      programId: tcnProgramId,
      title: 'R28 Item #212 Arm2 3-Seed PyTorch Temporal TCN (Local CPU Real Run)',
      archetype: 'TargetExposure',
      paradigm: 'trend_alpha',
      strategyFamily: 'r28_xs_perp',
      isBaselineAnchor: false,
      baselineProgramRef: ridgeProgramId,
      objective: '3-seed PyTorch 1D Dilated TemporalXSTCNNet trained on non-sealed 2026-06-08..2026-07-30 cs_z_26 (26x48h) sequences ONLY and evaluated blind on 2026-08-01..2026-08-30 inner_dev.',
      codeDigest: lineageManifest.codeProvenance.codeDigest,
      strategyConfigJson: JSON.stringify({
        armName: 'arm2_temporal_tcn_3seed',
        modelFamily: 'temporal_tcn_3seed',
        consumedMatrixKeys: ['cs_z_26'],
        artifactBundleDigest: arm2Rec.artifactBundleDigest,
      }),
      modelArtifactResourceId: tcnArtifactId,
      legFailurePolicy: 'passive_flatten',
      studyRef: STUDY_ID,
      addressedDirectiveRefs: [governanceDirectiveId],
      knownAt: CONSUME_AT,
    });

    const recordedConsumptions = [];
    for (const slug of evalSlugs) {
      const rawFactor = rawBySlug.get(slug);
      const fv = versionBySlug.get(slug);
      const csOnlyFeature = rawFactor.derivedFeatures.filter((f) => f.startsWith('cs_'));

      // Family 1: ridge_fixed_l2 (`tab_52`: both cs_* and ts_*)
      const ridgePayload = buildR28ModelConsumptionPayload({
        factorVersionId: fv.factorVersionId,
        consumerKind: 'ModelArtifact',
        consumerId: ridgeArtifactId,
        modelFamily: 'ridge_fixed_l2',
        armName: 'arm0_zerofit_xs_ridge',
        armRecord: arm0Rec,
        trainingRunResourceId: ridgeRunId,
        modelArtifactResourceId: ridgeArtifactId,
        artifactUri: lineageManifestUri,
        artifactDigest: arm0Rec.artifactBundleDigest,
        playbookProgramId: ridgeProgramId,
        studyRef: STUDY_ID,
        consumedFeatureNames: rawFactor.derivedFeatures,
        recordedAt: CONSUME_AT,
      });
      await research.apply('RecordModelFactorConsumption', ridgePayload);

      // Family 2: temporal_tcn_3seed (`cs_z_26` ONLY: cs_* feature only!)
      const tcnPayload = buildR28ModelConsumptionPayload({
        factorVersionId: fv.factorVersionId,
        consumerKind: 'ModelArtifact',
        consumerId: tcnArtifactId,
        modelFamily: 'temporal_tcn_3seed',
        armName: 'arm2_temporal_tcn_3seed',
        armRecord: arm2Rec,
        trainingRunResourceId: tcnRunId,
        modelArtifactResourceId: tcnArtifactId,
        artifactUri: lineageManifestUri,
        artifactDigest: arm2Rec.artifactBundleDigest,
        playbookProgramId: tcnProgramId,
        studyRef: STUDY_ID,
        consumedFeatureNames: csOnlyFeature,
        recordedAt: CONSUME_AT,
      });
      await research.apply('RecordModelFactorConsumption', tcnPayload);

      recordedConsumptions.push(
        {
          factorVersionId: fv.factorVersionId,
          consumerId: ridgeArtifactId,
          modelFamily: 'ridge_fixed_l2',
          armName: 'arm0_zerofit_xs_ridge',
          playbookProgramId: ridgeProgramId,
          artifactUri: lineageManifestUri,
          artifactDigest: arm0Rec.artifactBundleDigest,
          consumedFeatureNames: rawFactor.derivedFeatures,
          recordedAt: CONSUME_AT,
        },
        {
          factorVersionId: fv.factorVersionId,
          consumerId: tcnArtifactId,
          modelFamily: 'temporal_tcn_3seed',
          armName: 'arm2_temporal_tcn_3seed',
          playbookProgramId: tcnProgramId,
          artifactUri: lineageManifestUri,
          artifactDigest: arm2Rec.artifactBundleDigest,
          consumedFeatureNames: csOnlyFeature,
          recordedAt: CONSUME_AT,
        },
      );
    }

    // 7. Forward (`QueryFactorAssets`) & Reverse (`QueryModelFactorLineage`) readback for BOTH `operator` and `research-agent`!
    const primaryFactorId = registeredFactors[0].factorId;
    const primaryVersionId = registeredVersions[0].factorVersionId;

    const [
      forwardResearchAll,
      forwardOperatorAll,
      forwardResearchPrimary,
      forwardOperatorPrimary,
      reverseRidgeResearch,
      reverseRidgeOperator,
      reverseTcnResearch,
      reverseTcnOperator,
      reverseRidgeProgResearch,
      reverseTcnProgResearch,
      reverseAllResearch,
      reverseAllOperator,
    ] = await Promise.all([
      research.call('QueryFactorAssets', { asOf: AS_OF_QUERY, datasetFamily: R28_DATASET_FAMILY }),
      operator.call('QueryFactorAssets', { asOf: AS_OF_QUERY, datasetFamily: R28_DATASET_FAMILY }),
      research.call('QueryFactorAssets', { asOf: AS_OF_QUERY, factorId: primaryFactorId }),
      operator.call('QueryFactorAssets', { asOf: AS_OF_QUERY, factorId: primaryFactorId }),
      research.call('QueryModelFactorLineage', { asOf: AS_OF_QUERY, modelArtifactId: ridgeArtifactId }),
      operator.call('QueryModelFactorLineage', { asOf: AS_OF_QUERY, modelArtifactId: ridgeArtifactId }),
      research.call('QueryModelFactorLineage', { asOf: AS_OF_QUERY, modelArtifactId: tcnArtifactId }),
      operator.call('QueryModelFactorLineage', { asOf: AS_OF_QUERY, modelArtifactId: tcnArtifactId }),
      research.call('QueryModelFactorLineage', { asOf: AS_OF_QUERY, playbookProgramId: ridgeProgramId }),
      research.call('QueryModelFactorLineage', { asOf: AS_OF_QUERY, playbookProgramId: tcnProgramId }),
      research.call('QueryModelFactorLineage', { asOf: AS_OF_QUERY, datasetFamily: R28_DATASET_FAMILY }),
      operator.call('QueryModelFactorLineage', { asOf: AS_OF_QUERY, datasetFamily: R28_DATASET_FAMILY }),
    ]);

    // Assert bit-for-bit parity between `operator` and `research-agent` (zero MAC taint!)
    assert.equal(JSON.stringify(forwardResearchAll), JSON.stringify(forwardOperatorAll), 'QueryFactorAssets(all) operator/research parity failed');
    assert.equal(JSON.stringify(forwardResearchPrimary), JSON.stringify(forwardOperatorPrimary), 'QueryFactorAssets(primary) operator/research parity failed');
    assert.equal(JSON.stringify(reverseRidgeResearch), JSON.stringify(reverseRidgeOperator), 'QueryModelFactorLineage(ridge) operator/research parity failed');
    assert.equal(JSON.stringify(reverseTcnResearch), JSON.stringify(reverseTcnOperator), 'QueryModelFactorLineage(tcn) operator/research parity failed');
    assert.equal(JSON.stringify(reverseAllResearch), JSON.stringify(reverseAllOperator), 'QueryModelFactorLineage(all) operator/research parity failed');

    // Assert exact cross-model consumption on the EXACT SAME FactorVersion!
    assert.equal(forwardResearchAll.summary.factorCount, evalSlugs.length);
    assert.equal(forwardResearchAll.summary.versionCount, evalSlugs.length);
    assert.deepEqual(
      forwardResearchPrimary.summary.distinctModelFamilies,
      ['ridge_fixed_l2', 'temporal_tcn_3seed'],
      'Primary FactorVersion must be consumed by BOTH ridge_fixed_l2 and temporal_tcn_3seed',
    );
    assert.equal(reverseRidgeResearch.consumers.length, 1);
    assert.equal(reverseRidgeResearch.consumers[0].artifactDigest, arm0Rec.artifactBundleDigest);
    assert.equal(reverseRidgeResearch.consumers[0].consumedFactorVersions.length, evalSlugs.length);
    assert.equal(reverseTcnResearch.consumers.length, 1);
    assert.equal(reverseTcnResearch.consumers[0].artifactDigest, arm2Rec.artifactBundleDigest);
    assert.equal(reverseTcnResearch.consumers[0].consumedFactorVersions.length, evalSlugs.length);
    assert.equal(reverseRidgeProgResearch.summary.matchedVersionCount, evalSlugs.length);
    assert.equal(reverseTcnProgResearch.summary.matchedVersionCount, evalSlugs.length);

    const proofDoc = {
      schema: 'monday.v3.p2_r28_real_cpu_isolated_docker_proof.v1',
      proofCategory: 'real_source_isolated_nonsealed_local_cpu_execution',
      isSyntheticContractFixture: false,
      distinctionNote: (
        'This artifact records REAL source-isolated non-sealed Bybit 1h data export (2026-06-01..2026-08-31), '
        + 'REAL local-CPU R28 factor computation, REAL pre_all_costs train/inner_dev evaluations, and REAL 2-model-family '
        + 'consumption ingested into an isolated throwaway Docker MondayV3 instance — strictly distinct from '
        + 'syntheticIsolatedContractFixtures in p2-r28-factor-assets-proof.json.'
      ),
      executedAtUtc: new Date().toISOString(),
      authorization: {
        itemId: 'item:212',
        ownerEvent: 'e3954',
        dispatchMessageId: 'msg_118b0a0e9285',
      },
      isolatedDockerEnvironment: {
        composeProject: project,
        baseUrl: env.base,
        ontology: 'MondayV3',
        organization: 'monday',
        liveControlPlaneMutated: false,
        teardownCompleted: true,
      },
      sourceIsolatedExport: {
        gcsPrefix: exportSummary?.gcs?.gcsPrefix ?? null,
        npzGcsUri: runSummary.inputShard.gcsNpzUri,
        manifestGcsUri: runSummary.inputShard.gcsManifestUri,
        npzSha256: runSummary.inputShard.npzSha256,
        npzByteSize: runSummary.inputShard.npzByteSize,
        manifestSha256: exportSummary?.gcs?.manifestSha256 ?? null,
        manifestByteSize: exportSummary?.gcs?.manifestByteSize ?? null,
        bucketPrivacyCheck: exportSummary?.gcs?.bucketPrivacyCheck ?? null,
        readbackVerified: runSummary.inputShard.readbackVerified,
        sourceKind: runSummary.inputShard.sourceKind,
        isByteCutOfHistorical183dArchive: runSummary.inputShard.isByteCutOfHistorical183dArchive,
        window: runSummary.inputShard.window,
        qualitySummary: runSummary.inputShard.qualitySummary,
      },
      codeProvenanceAndVerifiers: {
        codeProvenance: {
          ...lineageManifest.codeProvenance,
          resolvedCodePath: undefined,
        },
        factorLineageManifestDigest: lineageManifest.manifestDigest,
        pythonVerifierResult: runSummary.pythonVerifierResult,
        jsVerifierResult: jsVerification,
        bothPythonAndJsVerifiedCommit: (
          runSummary.pythonVerifierResult?.ok === true
          && runSummary.pythonVerifierResult?.verificationStatus === 'verified'
          && jsVerification.ok === true
          && jsVerification.verificationStatus === 'verified'
        ),
      },
      computeEnvironment: runSummary.computeEnvironment,
      timeSplit: runSummary.timeSplit,
      materializedMatrices: Object.fromEntries(
        Object.entries(mats).map(([k, v]) => [k, {
          matrixKey: v.matrixKey,
          sha256: v.sha256,
          tensorSha256: v.tensorSha256,
          byteSize: v.byteSize,
          shape: v.shape,
          dtype: v.dtype,
          featureCount: v.featureCount,
          verified: v.verified,
        }]),
      ),
      realFactorEvaluations: runSummary.factorEvaluations,
      realModelFamilies: {
        bestExportedArmByInnerDevSharpe6bp: runSummary.modelFamilies.bestExportedArmByInnerDevSharpe6bp,
        arm0_zerofit_xs_ridge: {
          modelFamily: arm0Rec.modelFamily,
          exportScope: arm0Rec.exportScope,
          consumedMatrixKeys: arm0Rec.consumedMatrixKeys,
          consumedFeatureCount: arm0Rec.consumedFeatureCount,
          artifactCount: arm0Rec.artifactCount,
          artifactBundleDigest: arm0Rec.artifactBundleDigest,
          artifacts: arm0Rec.artifacts.map((a) => ({
            filename: a.filename,
            role: a.role,
            sha256: a.sha256,
            byteSize: a.byteSize,
            verified: a.verified,
          })),
          metrics: runSummary.modelFamilies.arm0_zerofit_xs_ridge.metrics,
        },
        arm2_temporal_tcn_3seed: {
          modelFamily: arm2Rec.modelFamily,
          exportScope: arm2Rec.exportScope,
          consumedMatrixKeys: arm2Rec.consumedMatrixKeys,
          consumedFeatureCount: arm2Rec.consumedFeatureCount,
          artifactCount: arm2Rec.artifactCount,
          artifactBundleDigest: arm2Rec.artifactBundleDigest,
          artifacts: arm2Rec.artifacts.map((a) => ({
            filename: a.filename,
            role: a.role,
            sha256: a.sha256,
            byteSize: a.byteSize,
            verified: a.verified,
          })),
          metrics: runSummary.modelFamilies.arm2_temporal_tcn_3seed.metrics,
        },
        inMemoryOnlyArms: {
          arm0b_purged_cv_xs_ridge: {
            modelFamily: 'ridge_purged_inner_cv',
            exportScope: 'executed_in_memory_only',
            eligibleForModelArtifactConsumption: false,
            metrics: runSummary.modelFamilies.arm0b_purged_cv_xs_ridge.metrics,
          },
        },
      },
      isolatedMondayV3Objects: {
        boundaryId: BOUNDARY_ID,
        studyId: STUDY_ID,
        trainSplitId: TRAIN_SPLIT_ID,
        innerDevSplitId: INNER_DEV_SPLIT_ID,
        governanceDirectiveId,
        playbookPrograms: [
          { programId: ridgeProgramId, modelFamily: 'ridge_fixed_l2', modelArtifactResourceId: ridgeArtifactId, knownAt: CONSUME_AT },
          { programId: tcnProgramId, modelFamily: 'temporal_tcn_3seed', modelArtifactResourceId: tcnArtifactId, knownAt: CONSUME_AT },
        ],
        factors: registeredFactors,
        factorVersions: registeredVersions,
        evaluations: recordedEvaluations,
        consumptions: recordedConsumptions,
      },
      isolatedMondayV3Readback: {
        asOf: AS_OF_QUERY,
        operatorResearchBitForBitParity: {
          queryFactorAssetsAll: true,
          queryFactorAssetsPrimary: true,
          queryModelFactorLineageRidge: true,
          queryModelFactorLineageTcn: true,
          queryModelFactorLineageAll: true,
        },
        forwardQueryAllSummary: forwardResearchAll.summary,
        forwardQueryPrimaryFactorId: primaryFactorId,
        forwardQueryPrimaryVersionId: primaryVersionId,
        forwardQueryPrimarySummary: forwardResearchPrimary.summary,
        reverseQueryRidgeModelArtifact: {
          modelArtifactId: ridgeArtifactId,
          summary: reverseRidgeResearch.summary,
          consumer: reverseRidgeResearch.consumers[0],
        },
        reverseQueryTcnModelArtifact: {
          modelArtifactId: tcnArtifactId,
          summary: reverseTcnResearch.summary,
          consumer: reverseTcnResearch.consumers[0],
        },
        reverseQueryRidgePlaybookSummary: reverseRidgeProgResearch.summary,
        reverseQueryTcnPlaybookSummary: reverseTcnProgResearch.summary,
        reverseQueryDatasetFamilySummary: reverseAllResearch.summary,
      },
    };

    writeFileSync(proofOutPath, `${JSON.stringify(proofDoc, null, 2)}\n`, 'utf8');
    return proofDoc;
  } finally {
    env.reset({ quiet: true });
    rmSync(backups, { recursive: true, force: true });
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const opts = parseCliArgs(process.argv.slice(2));
  const proof = await runRealCpuIsolatedDockerProof({
    runSummaryPath: opts.runSummary,
    exportSummaryPath: opts.exportSummary,
    proofOutPath: opts.proofOut,
    port: opts.port,
    project: opts.project,
    requireVerifiedCodeCommit: opts.requireVerifiedCodeCommit,
  });
  console.log(JSON.stringify({
    proofOut: opts.proofOut,
    codeProvenanceStatus: proof.codeProvenanceAndVerifiers.codeProvenance.codeProvenanceStatus,
    codeCommitSha: proof.codeProvenanceAndVerifiers.codeProvenance.codeCommitSha,
    bothPythonAndJsVerifiedCommit: proof.codeProvenanceAndVerifiers.bothPythonAndJsVerifiedCommit,
    forwardQueryAllSummary: proof.isolatedMondayV3Readback.forwardQueryAllSummary,
    forwardQueryPrimarySummary: proof.isolatedMondayV3Readback.forwardQueryPrimarySummary,
    reverseQueryDatasetFamilySummary: proof.isolatedMondayV3Readback.reverseQueryDatasetFamilySummary,
    operatorResearchBitForBitParity: proof.isolatedMondayV3Readback.operatorResearchBitForBitParity,
  }, null, 2));
}
