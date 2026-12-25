#!/usr/bin/env node
// Isolated local Docker MondayV3 P2 R28 Factor Assets & Lineage Proof Driver.
// Executes the complete P2 R28 Factor Assets & Lineage proof against a THROWAWAY isolated local Docker MondayV3:
//   - Strictly separates `historicalFacts` (audited R28 code paths, live SHA-256 digests, 26 raw factors / 52 features /
//     (4h, 12h, 24h) horizons, pinned dataset SHA-256, honest list of historical R28 artifact gaps — ZERO fabricated history!)
//     from `newGovernedReplayConfig` (isolated Docker V3 proof inputs).
//   - Proves positive flow on real audited R28 factors (`r28_ret_4h` via `rust_factor_ast` and `r28_oi_x_ret_24h` via
//     `python_panel_transform`), replay idempotency, governed `pre_all_costs` evaluation + explicit `falsified_retained`
//     failure retention, cross-model consumption across 2 distinct R28 model families (`lightgbm_3seed` +
//     `xs_asset_transformer_3seed`), and forward + reverse lineage queries.
//   - Proves ALL 5 mandatory negative tests (version mutation, broken/mismatched lineage, duplicate registration,
//     unauthorized principal, future data & PIT asOf + MAC bit-for-bit invariance for BOTH operator & research-agent,
//     plus privileged operator zero-taint write regression alongside marked rows).
import assert from 'node:assert/strict';
import {
  R28_DATASET_FAMILY,
  R28_FACTOR_FAMILY,
  buildR28BoundaryProjection,
  buildR28FactorPayload,
  buildR28FactorVersionPayload,
  buildR28ModelConsumptionPayload,
  computeLiveR28WorkerSha256,
  loadR28FactorInventory,
} from './r28-factor-adapter.mjs';
import {
  buildProtectedWindowBoundaryPayload,
  sha256HexBoundary,
} from '../../solution-v3/handlers/protected-window-boundary.mjs';

const FORBIDDEN_HOST_RE = /(?:monday-control-plane-gcp)/i;

function assertIsolatedLocalUrl(baseUrl) {
  const parsed = new URL(baseUrl);
  if (FORBIDDEN_HOST_RE.test(baseUrl) || !['127.0.0.1', 'localhost', '::1'].includes(parsed.hostname)) {
    throw new Error(`Refusing non-local Foundry target for P2 isolated proof: ${baseUrl}`);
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

export async function runIsolatedP2R28FactorAssetsProof({
  baseUrl,
  operator,
  research,
  evaluator,
  tradingOps,
  portfolioRisk,
}) {
  assertIsolatedLocalUrl(baseUrl);
  const inventory = loadR28FactorInventory();
  const liveWorkerSha256 = computeLiveR28WorkerSha256();
  const nowObsIso = new Date().toISOString();

  const rawRet4h = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_4h');
  const rawOiXRet24h = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_oi_x_ret_24h');
  const rawPremDiff24h = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_prem_diff_24h');
  assert.ok(rawRet4h && rawOiXRet24h && rawPremDiff24h, 'Audited R28 inventory must include r28_ret_4h, r28_oi_x_ret_24h, r28_prem_diff_24h');

  // Strict pre-holdout isolated replay timestamps (well before 2026-12-08 sealed holdout!)
  const SPLIT_TRAIN_FROM = '2026-06-08T00:00:00.000Z';
  const SPLIT_TRAIN_TO = '2026-08-10T00:00:00.000Z';
  const SPLIT_INNER_FROM = '2026-08-11T00:00:00.000Z';
  const SPLIT_INNER_TO = '2026-08-31T00:00:00.000Z';
  const FACTOR_KNOWN_AT_BASELINE = '2026-09-01T00:00:00.000Z';
  const KNOWN_AT_BASELINE = '2026-09-01T12:00:00.000Z';
  const EVAL_AT_BASELINE = '2026-09-02T12:00:00.000Z';
  const CONSUME_AT_BASELINE = '2026-09-03T12:00:00.000Z';
  const AS_OF_BASELINE = '2026-09-05T00:00:00.000Z';

  // Future timestamps strictly > AS_OF_BASELINE for PIT time-travel proof
  const SPLIT_FUTURE_FROM = '2026-09-02T00:00:00.000Z';
  const SPLIT_FUTURE_TO = '2026-09-12T00:00:00.000Z';
  const KNOWN_AT_FUTURE = '2026-09-15T00:00:00.000Z';
  const EVAL_AT_FUTURE = '2026-09-16T00:00:00.000Z';
  const CONSUME_AT_FUTURE = '2026-09-17T00:00:00.000Z';
  const AS_OF_LATER = '2026-09-20T00:00:00.000Z';

  // Deterministic reference-only SHA-256 digests for isolated replay artifacts (zero raw matrices/weights!)
  const featureMatrixDigestV1 = sha256HexBoundary('r28:replay:tab_52:2026-06-08..2026-08-31:v1');
  const featureMatrixDigestFalsified = sha256HexBoundary('r28:replay:tab_52:2026-06-08..2026-08-31:v0.9.0-unclipped');
  const lgbmArtifactDigest = sha256HexBoundary('r28:replay:arm1_lgbm_xs_3seed:model_artifact_v1');
  const xstfmArtifactDigest = sha256HexBoundary('r28:replay:arm3_xs_asset_transformer_3seed:model_artifact_v1');
  const futureRidgeArtifactDigest = sha256HexBoundary('r28:replay:arm0b_purged_cv_xs_ridge:future_v2');

  // 1. Publish authoritative non-sensitive dynamic boundary projection for R28 dataset family
  const OPAQUE_RESTRICTED_REPORT_ID = 'src:eval:r28-sealed-opaque-999';
  const boundaryPayload = buildR28BoundaryProjection({
    boundaryId: 'gov:boundary:r28-p2-e2e',
    boundaryAuthorityProducer: 'independent-evaluator',
    restrictedRefIds: ['src:split:r28-sealed-holdout-from-2026-12-08', OPAQUE_RESTRICTED_REPORT_ID],
  });
  await evaluator.apply('RegisterProtectedWindowBoundary', boundaryPayload.actionInput);

  // 2. Create governed R28 Study and permitted train / inner_dev ValidationSplits
  const studyId = 'gov:study:p2-r28-factor-assets';
  await research.apply('CreateStudy', {
    studyId,
    title: 'P2 R28 Cross-Sectional Factor Assets & Lineage Study',
    owner: 'research-agent',
    paradigm: 'trend_alpha',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
    problem: 'Model 4h-24h cross-sectional total returns across 36 liquid Bybit perpetuals using causal R28 factor assets.',
    targetMetric: 'net_sharpe_6bp',
    targetThreshold: 0.25,
    datasetFamily: R28_DATASET_FAMILY,
    periodFrom: SPLIT_TRAIN_FROM,
    periodTo: SPLIT_INNER_TO,
    knownAt: '2026-08-31T23:00:00.000Z',
  });

  const trainSplitId = 'gov:split:p2-r28-train-2026-06-08';
  const innerDevSplitId = 'gov:split:p2-r28-inner-dev-2026-08-11';
  await research.apply('RegisterValidationSplit', {
    splitId: trainSplitId,
    title: 'R28 Pre-Holdout Train Split (Jun-Aug 2026)',
    studyRef: studyId,
    datasetFamily: R28_DATASET_FAMILY,
    role: 'train',
    frozen: true,
    rangeFrom: SPLIT_TRAIN_FROM,
    rangeTo: SPLIT_TRAIN_TO,
    purgeGapSeconds: 86_400,
    rule: '24h purge gap >= max(HORIZONS)=24h',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
    knownAt: SPLIT_TRAIN_TO,
  });
  await research.apply('RegisterValidationSplit', {
    splitId: innerDevSplitId,
    title: 'R28 Pre-Holdout Inner-Dev Split (Aug 2026)',
    studyRef: studyId,
    datasetFamily: R28_DATASET_FAMILY,
    role: 'inner_dev',
    frozen: true,
    rangeFrom: SPLIT_INNER_FROM,
    rangeTo: SPLIT_INNER_TO,
    purgeGapSeconds: 86_400,
    rule: '24h purge gap >= max(HORIZONS)=24h',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
    knownAt: SPLIT_INNER_TO,
  });

  // 3. Register real audited R28 Factors (`r28_ret_4h` + `r28_oi_x_ret_24h`) and immutable FactorVersions
  const factorRet4hPayload = buildR28FactorPayload(rawRet4h, { knownAt: FACTOR_KNOWN_AT_BASELINE });
  const factorOiPayload = buildR28FactorPayload(rawOiXRet24h, { knownAt: FACTOR_KNOWN_AT_BASELINE });
  await research.apply('RegisterFactor', factorRet4hPayload);
  await research.apply('RegisterFactor', factorOiPayload);

  const fvRet4hV1Payload = buildR28FactorVersionPayload(rawRet4h, {
    version: '1.0.0',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/synthetic-isolated-contract/r28_matrix_tab_52_v1.npz',
    featureMatrixDigest: featureMatrixDigestV1,
    knownAt: KNOWN_AT_BASELINE,
  });
  const fvRet4hFalsifiedPayload = buildR28FactorVersionPayload(rawRet4h, {
    version: '0.9.0-falsified',
    title: 'R28 r28_ret_4h v0.9.0-falsified (unclipped raw transform candidate)',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/synthetic-isolated-contract/r28_matrix_tab_52_unclipped.npz',
    featureMatrixDigest: featureMatrixDigestFalsified,
    transformConfigOverride: {
      featureVersion: 'r28_xs_causal_52_v0_unclipped',
      derivedFeatureNames: rawRet4h.derivedFeatures,
      transforms: [{ transformId: 'raw_unclipped_z', kind: 'cross_sectional_unclipped_z', clipRange: null }],
    },
    knownAt: '2026-09-01T06:00:00.000Z',
  });
  const fvOiV1Payload = buildR28FactorVersionPayload(rawOiXRet24h, {
    version: '1.0.0',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/synthetic-isolated-contract/r28_matrix_tab_52_v1.npz',
    featureMatrixDigest: featureMatrixDigestV1,
    knownAt: KNOWN_AT_BASELINE,
  });

  await research.apply('RegisterFactorVersion', fvRet4hFalsifiedPayload);
  await research.apply('RegisterFactorVersion', fvRet4hV1Payload);
  await research.apply('RegisterFactorVersion', fvOiV1Payload);

  // 4. Prove Idempotency (replay identical RegisterFactor & RegisterFactorVersion -> HTTP 200, zero revision bump!)
  const factorBeforeReplay = (await research.query({ type: 'Factor', where: { factorId: factorRet4hPayload.factorId }, limit: 5 })).items[0];
  const fvBeforeReplay = (await research.query({ type: 'FactorVersion', where: { factorVersionId: fvRet4hV1Payload.factorVersionId }, limit: 5 })).items[0];
  await research.apply('RegisterFactor', factorRet4hPayload);
  await research.apply('RegisterFactorVersion', fvRet4hV1Payload);
  const factorAfterReplay = (await research.query({ type: 'Factor', where: { factorId: factorRet4hPayload.factorId }, limit: 5 })).items[0];
  const fvAfterReplay = (await research.query({ type: 'FactorVersion', where: { factorVersionId: fvRet4hV1Payload.factorVersionId }, limit: 5 })).items[0];
  assert.equal(factorAfterReplay.revision, factorBeforeReplay.revision, 'RegisterFactor replay must be idempotent no-op');
  assert.equal(fvAfterReplay.revision, fvBeforeReplay.revision, 'RegisterFactorVersion replay must be idempotent no-op');

  // 5. Stream unmarked pre_all_costs EvaluationReports & record governed evaluations + explicit failure retention
  const supportedReportId = 'src:eval:p2-r28-ret4h-v1-supported';
  const falsifiedReportId = 'src:eval:p2-r28-ret4h-v09-falsified';
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p2-r28-eval-stream',
    observedAt: nowObsIso,
    batchId: 'p2-r28-eval-baseline',
    rows: [
      {
        key: supportedReportId,
        properties: {
          reportId: supportedReportId,
          title: 'R28 r28_ret_4h v1.0.0 Pre-All-Costs Inner-Dev Evaluation (Synthetic Replay Fixture)',
          studyRef: studyId,
          splitRef: innerDevSplitId,
          conclusion: 'meets_objectives',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p2-r28-factor-eval-v1',
          metrics: {
            grossAccountingBasis: 'pre_all_costs',
            grossReturnBps: 14.5,
            netReturnBps: 8.5,
            meanNetBps: 8.5,
            realizedSlippageBps: 2.0,
            sharpe: 1.15,
            maxDrawdownPct: 4.2,
            winRate: 0.54,
            tradeCount: 120,
          },
          costBreakdown: {
            venueFeeBps: 4.0,
            slippageBps: 2.0,
            totalCostBps: 6.0,
            coverage: 'complete',
          },
          evidenceDigest: sha256HexBoundary('p2:replay:eval:supported:v1'),
          knownAt: EVAL_AT_BASELINE,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
      {
        key: falsifiedReportId,
        properties: {
          reportId: falsifiedReportId,
          title: 'R28 r28_ret_4h v0.9.0 Unclipped Pre-All-Costs Failure Evaluation (Synthetic Replay Fixture)',
          studyRef: studyId,
          splitRef: innerDevSplitId,
          conclusion: 'does_not_meet',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p2-r28-factor-eval-v1',
          metrics: {
            grossAccountingBasis: 'pre_all_costs',
            grossReturnBps: 2.0,
            netReturnBps: -4.0,
            meanNetBps: -4.0,
            realizedSlippageBps: 2.0,
            sharpe: -0.45,
            maxDrawdownPct: 12.8,
            winRate: 0.44,
            tradeCount: 120,
          },
          costBreakdown: {
            venueFeeBps: 4.0,
            slippageBps: 2.0,
            totalCostBps: 6.0,
            coverage: 'complete',
          },
          evidenceDigest: sha256HexBoundary('p2:replay:eval:falsified:v09'),
          knownAt: EVAL_AT_BASELINE,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
    ],
  });

  const failureDirectiveId = 'gov:dir:p2-r28-ret4h-require-robust-clip';
  await evaluator.apply('CreateLearningDirective', {
    directiveId: failureDirectiveId,
    title: 'R28 Cross-Sectional Factors Require Robust MAD/Clip Standardization',
    scope: 'trend_alpha:r28_xs_perp',
    summary: 'Always apply cross-sectional robust MAD z-score clipping [-4, 4] and 168h rolling z-score clipping before Ridge/LightGBM/Transformer ingestion.',
    falsifiedClaim: 'Unclipped cross-sectional z-score on r28_ret_4h achieves positive net edge at 6bp maker+slip.',
    recordedAt: EVAL_AT_BASELINE,
    recordedBy: 'independent-evaluator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  await evaluator.apply('RecordFactorEvaluation', {
    factorVersion: { type: 'FactorVersion', id: fvRet4hV1Payload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: supportedReportId },
    lifecycleState: 'evaluated_supported',
    evaluatedAt: EVAL_AT_BASELINE,
  });
  await evaluator.apply('RecordFactorEvaluation', {
    factorVersion: { type: 'FactorVersion', id: fvRet4hFalsifiedPayload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: falsifiedReportId },
    lifecycleState: 'falsified_retained',
    failureDirective: { type: 'LearningDirective', id: failureDirectiveId },
    failureRationale: 'Unclipped extreme tail outliers degraded 6bp net return to -4.0 bps; retained as falsified_retained for lineage audit.',
    updateFactorStatus: false,
    evaluatedAt: EVAL_AT_BASELINE,
  });

  // 6. Register 2 distinct R28 model PlaybookPrograms (LightGBM + XS-Asset-Transformer) and record cross-model consumption!
  const lgbmProgramId = 'gov:prog:p2-r28-arm1-lgbm-xs-3seed';
  const xstfmProgramId = 'gov:prog:p2-r28-arm3-xs-transformer-3seed';
  await research.apply('RegisterPlaybookProgram', {
    programId: lgbmProgramId,
    title: 'R28 Arm1 3-Seed LightGBM XS Portfolio',
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    strategyFamily: 'r28_xs_perp',
    isBaselineAnchor: true,
    objective: '3-seed Huber LightGBM consuming tab_52 causal features for 4h/12h/24h cross-sectional total returns.',
    codeDigest: liveWorkerSha256,
    strategyConfigJson: JSON.stringify({ armName: 'arm1_lgbm_xs_3seed', modelFamily: 'lightgbm_3seed', rebalHours: 8 }),
    modelArtifactResourceId: 'res:model:p2-r28-arm1-lgbm-v1',
    legFailurePolicy: 'passive_flatten',
    studyRef: studyId,
    addressedDirectiveRefs: [failureDirectiveId],
    knownAt: CONSUME_AT_BASELINE,
  });
  await research.apply('RegisterPlaybookProgram', {
    programId: xstfmProgramId,
    title: 'R28 Arm3 3-Seed Cross-Asset Transformer XS Portfolio',
    archetype: 'TargetExposure',
    paradigm: 'trend_alpha',
    strategyFamily: 'r28_xs_perp',
    isBaselineAnchor: false,
    baselineProgramRef: lgbmProgramId,
    objective: '3-seed Cross-Asset Transformer consuming cs_z_26 (48h) + tab_52 for 4h/12h/24h cross-sectional total returns.',
    codeDigest: liveWorkerSha256,
    strategyConfigJson: JSON.stringify({ armName: 'arm3_xs_asset_transformer_3seed', modelFamily: 'xs_asset_transformer_3seed', rebalHours: 8 }),
    modelArtifactResourceId: 'res:model:p2-r28-arm3-xstfm-v1',
    legFailurePolicy: 'passive_flatten',
    studyRef: studyId,
    addressedDirectiveRefs: [failureDirectiveId],
    knownAt: CONSUME_AT_BASELINE,
  });

  // Link BOTH distinct R28 model families to the EXACT same immutable FactorVersion (`gov:factor-version:r28_ret_4h:1.0.0`)
  const lgbmArtifactConsumerId = 'res:model:p2-r28-arm1-lgbm-v1';
  const lgbmRunConsumerId = 'res:trainrun:p2-r28-arm1-lgbm-fold1';
  const xstfmArtifactConsumerId = 'res:model:p2-r28-arm3-xstfm-v1';
  const xstfmRunConsumerId = 'res:trainrun:p2-r28-arm3-xstfm-fold1';

  await research.apply('RecordModelFactorConsumption', buildR28ModelConsumptionPayload({
    factorVersionId: fvRet4hV1Payload.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: lgbmArtifactConsumerId,
    modelFamily: 'lightgbm_3seed',
    armName: 'arm1_lgbm_xs_3seed',
    trainingRunResourceId: lgbmRunConsumerId,
    modelArtifactResourceId: lgbmArtifactConsumerId,
    artifactUri: 'foundry://artifacts/r28/p2-replay/r28_arm1_lgbm_xs_3seed.json',
    artifactDigest: lgbmArtifactDigest,
    playbookProgramId: lgbmProgramId,
    studyRef: studyId,
    consumedFeatureNames: rawRet4h.derivedFeatures,
    recordedAt: CONSUME_AT_BASELINE,
  }));
  await research.apply('RecordModelFactorConsumption', buildR28ModelConsumptionPayload({
    factorVersionId: fvRet4hV1Payload.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: xstfmArtifactConsumerId,
    modelFamily: 'xs_asset_transformer_3seed',
    armName: 'arm3_xs_asset_transformer_3seed',
    trainingRunResourceId: xstfmRunConsumerId,
    modelArtifactResourceId: xstfmArtifactConsumerId,
    artifactUri: 'foundry://artifacts/r28/p2-replay/r28_xs_asset_transformer_3seed.npz',
    artifactDigest: xstfmArtifactDigest,
    playbookProgramId: xstfmProgramId,
    studyRef: studyId,
    consumedFeatureNames: rawRet4h.derivedFeatures,
    recordedAt: CONSUME_AT_BASELINE,
  }));
  await research.apply('RecordModelFactorConsumption', buildR28ModelConsumptionPayload({
    factorVersionId: fvOiV1Payload.factorVersionId,
    consumerKind: 'TrainingRun',
    consumerId: xstfmRunConsumerId,
    modelFamily: 'xs_asset_transformer_3seed',
    armName: 'arm3_xs_asset_transformer_3seed',
    trainingRunResourceId: xstfmRunConsumerId,
    modelArtifactResourceId: xstfmArtifactConsumerId,
    artifactUri: 'foundry://artifacts/r28/p2-replay/r28_xs_asset_transformer_3seed.npz',
    artifactDigest: xstfmArtifactDigest,
    playbookProgramId: xstfmProgramId,
    studyRef: studyId,
    consumedFeatureNames: rawOiXRet24h.derivedFeatures,
    recordedAt: CONSUME_AT_BASELINE,
  }));

  // 7. Execute Forward & Reverse Lineage Queries at AS_OF_BASELINE (BOTH operator & research-agent)
  const forwardResearchBase = await research.call('QueryFactorAssets', {
    asOf: AS_OF_BASELINE,
    factorId: factorRet4hPayload.factorId,
  });
  const forwardOperatorBase = await operator.call('QueryFactorAssets', {
    asOf: AS_OF_BASELINE,
    factorId: factorRet4hPayload.factorId,
  });
  assert.equal(JSON.stringify(forwardResearchBase), JSON.stringify(forwardOperatorBase), 'Baseline forward QueryFactorAssets must match bit-for-bit across research-agent and operator');
  assert.equal(forwardResearchBase.summary.factorCount, 1);
  assert.equal(forwardResearchBase.summary.versionCount, 2, 'Forward query must preserve BOTH supported and falsified_retained versions');
  assert.equal(forwardResearchBase.summary.supportedVersionCount, 1);
  assert.equal(forwardResearchBase.summary.falsifiedRetainedVersionCount, 1);
  assert.deepEqual(forwardResearchBase.summary.distinctModelFamilies, ['lightgbm_3seed', 'xs_asset_transformer_3seed']);

  const reverseLgbmBase = await research.call('QueryModelFactorLineage', {
    asOf: AS_OF_BASELINE,
    modelArtifactId: lgbmArtifactConsumerId,
  });
  const reverseXstfmBase = await research.call('QueryModelFactorLineage', {
    asOf: AS_OF_BASELINE,
    modelArtifactId: xstfmArtifactConsumerId,
  });
  const reverseProgBase = await research.call('QueryModelFactorLineage', {
    asOf: AS_OF_BASELINE,
    playbookProgramId: xstfmProgramId,
  });
  const reverseAllResearchBase = await research.call('QueryModelFactorLineage', {
    asOf: AS_OF_BASELINE,
    datasetFamily: R28_DATASET_FAMILY,
  });
  const reverseAllOperatorBase = await operator.call('QueryModelFactorLineage', {
    asOf: AS_OF_BASELINE,
    datasetFamily: R28_DATASET_FAMILY,
  });
  assert.equal(JSON.stringify(reverseAllResearchBase), JSON.stringify(reverseAllOperatorBase), 'Baseline QueryModelFactorLineage must match bit-for-bit across research-agent and operator');
  assert.equal(reverseLgbmBase.direction, 'reverse');
  assert.equal(reverseLgbmBase.consumers.length, 1);
  assert.equal(reverseLgbmBase.consumers[0].consumedFactorVersions[0].factorVersionId, fvRet4hV1Payload.factorVersionId);
  assert.equal(reverseLgbmBase.consumers[0].artifactDigest, lgbmArtifactDigest);
  assert.equal(reverseXstfmBase.consumers.length, 2); // ModelArtifact + TrainingRun both reference xstfmArtifactConsumerId
  assert.equal(reverseProgBase.summary.matchedVersionCount, 2);

  // =========================================================================
  // ALL 5 MANDATORY NEGATIVE TESTS (LIVE ISOLATED DOCKER)
  // =========================================================================
  // Negative 1: Version Mutation (`版本变更`) -> 409, stored version bit-for-bit untouched
  const fvSnapshotBeforeMutation = JSON.stringify(
    (await research.query({ type: 'FactorVersion', where: { factorVersionId: fvRet4hV1Payload.factorVersionId }, limit: 5 })).items[0],
  );
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      featureMatrixDigest: sha256HexBoundary('tampered:matrix:digest'),
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Negative 1: mutating immutable FactorVersion field must fail closed with 409',
  );
  const fvSnapshotAfterMutation = JSON.stringify(
    (await research.query({ type: 'FactorVersion', where: { factorVersionId: fvRet4hV1Payload.factorVersionId }, limit: 5 })).items[0],
  );
  assert.equal(fvSnapshotAfterMutation, fvSnapshotBeforeMutation, 'Negative 1: stored FactorVersion must remain bit-for-bit untouched');

  // Negative 2: Broken / Mismatched Lineage (`错误血缘`) -> 409 across all lineage/payload defects
  // 2a. Non-existent factorRef
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:missing-parent:1.0.0',
      factorRef: 'gov:factor:r28_xs_perp:does_not_exist',
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Negative 2a: non-existent factorRef must fail with 409',
  );
  // 2b. Mismatched datasetFamily
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:r28_ret_4h:bad-fam',
      datasetFamily: 'monday.wrong_family.v1',
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Negative 2b: mismatched datasetFamily must fail with 409',
  );
  // 2c. Strategy config stuffed into expressionAstJson (violating expression vs config separation)
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:r28_ret_4h:bad-ast',
      expressionKind: 'rust_factor_ast',
      expressionAstJson: JSON.stringify({ archetype: 'TargetExposure', leverage: 3, feeBps: 6 }),
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Negative 2c: strategy config stuffed into expressionAstJson must fail with 409',
  );
  // 2d. Invalid SHA-256 digest
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:r28_ret_4h:bad-sha',
      codeDigest: 'not-a-valid-sha256',
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Negative 2d: invalid SHA-256 digest must fail with 409',
  );
  // 2e. Oversized raw matrix / weights payload (violating reference-digest-only contract)
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:r28_ret_4h:raw-matrix',
      transformConfigJson: JSON.stringify({ rawMatrix: [[1.0, 2.0], [3.0, 4.0]] }),
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Negative 2e: inline raw matrix payload must fail with 409',
  );
  await assert.rejects(
    research.apply('RecordModelFactorConsumption', buildR28ModelConsumptionPayload({
      factorVersionId: fvRet4hV1Payload.factorVersionId,
      consumerKind: 'ModelArtifact',
      consumerId: 'res:model:p2-r28-inline-weights-bad',
      modelFamily: 'lightgbm_3seed',
      artifactUri: `data:application/octet-stream;base64,${'A'.repeat(256)}`,
      artifactDigest: lgbmArtifactDigest,
      recordedAt: CONSUME_AT_BASELINE,
    })),
    (err) => err.status === 409,
    'Negative 2f: inline base64 model weights in artifactUri must fail with 409',
  );
  // 2g. Missing boundary projection on unknown datasetFamily
  await assert.rejects(
    research.apply('RegisterFactor', buildR28FactorPayload(rawPremDiff24h, {
      factorId: 'gov:factor:r28_xs_perp:r28_prem_diff_24h_noboundary',
      datasetFamily: 'monday.unbounded_family.v1',
      knownAt: KNOWN_AT_BASELINE,
    })),
    (err) => err.status === 409,
    'Negative 2g: RegisterFactor without valid boundary projection must fail with 409',
  );

  // Negative 3: Duplicate Registration (`重复`) -> 409
  await assert.rejects(
    research.apply('RegisterFactor', {
      ...factorRet4hPayload,
      factorId: 'gov:factor:r28_xs_perp:r28_ret_4h_duplicate_alias',
    }),
    (err) => err.status === 409,
    'Negative 3a: duplicate Factor definition under different factorId must fail with 409',
  );
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:r28_ret_4h:1.0.0-duplicate-alias',
    }),
    (err) => err.status === 409,
    'Negative 3b: duplicate FactorVersion immutabilityDigest under different factorVersionId must fail with 409',
  );

  // Negative 4: Unauthorized Principal (`越权`) -> 403
  await assert.rejects(
    tradingOps.apply('RegisterFactor', buildR28FactorPayload(rawPremDiff24h, { knownAt: KNOWN_AT_BASELINE })),
    (err) => err.status === 403 || err.status === 409,
    'Negative 4a: trading-operations-agent must be rejected on RegisterFactor',
  );
  await assert.rejects(
    portfolioRisk.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:r28_ret_4h:unauth-risk',
    }),
    (err) => err.status === 403 || err.status === 409,
    'Negative 4b: portfolio-risk-agent must be rejected on RegisterFactorVersion',
  );
  await assert.rejects(
    research.apply('RecordFactorEvaluation', {
      factorVersion: { type: 'FactorVersion', id: fvRet4hV1Payload.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: supportedReportId },
      lifecycleState: 'evaluated_supported',
      evaluatedAt: EVAL_AT_BASELINE,
    }),
    (err) => err.status === 403 || err.status === 409,
    'Negative 4c: research-agent must be rejected on evaluator-only RecordFactorEvaluation',
  );
  await assert.rejects(
    research.apply('UpdateFactorStatus', {
      factor: { type: 'Factor', id: factorRet4hPayload.factorId },
      toStatus: 'deprecated',
      updatedAt: EVAL_AT_BASELINE,
    }),
    (err) => err.status === 403 || err.status === 409,
    'Negative 4d: research-agent must be rejected on evaluator-only UpdateFactorStatus',
  );

  // =========================================================================
  // BLIND REVIEW ROUND 1 REGRESSION PROOFS (LIVE ISOLATED DOCKER)
  // Covers P0-1 (all 4 vectors), P0-2, P0-3, P1-1, P1-2!
  // =========================================================================
  // P1-1: Invalid createdAt returns 409 (not 500), conflicting createdAt replay returns 409,
  //       FactorVersion.knownAt < parentFactor.knownAt returns 409, mutated consumption replay returns 409,
  //       and overwriting existing reportId in RecordFactorEvaluation returns 409!
  await assert.rejects(
    research.apply('RegisterFactor', { ...buildR28FactorPayload(rawPremDiff24h, { knownAt: KNOWN_AT_BASELINE }), createdAt: 'not-a-valid-date' }),
    (err) => err.status === 409,
    'P1-1: invalid createdAt must fail closed with 409 (not 500)',
  );
  await assert.rejects(
    research.apply('RegisterFactor', { ...factorRet4hPayload, createdAt: EVAL_AT_BASELINE }),
    (err) => err.status === 409,
    'P1-1: conflicting createdAt on Factor replay must fail with 409',
  );
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:r28_ret_4h:before-parent',
      knownAt: '2026-08-31T23:59:59.000Z',
      createdAt: '2026-08-31T23:59:59.000Z',
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'P1-1: FactorVersion.knownAt < parentFactor.knownAt must fail with 409',
  );
  await assert.rejects(
    research.apply('RecordModelFactorConsumption', buildR28ModelConsumptionPayload({
      factorVersionId: fvRet4hV1Payload.factorVersionId,
      consumerKind: 'ModelArtifact',
      consumerId: lgbmArtifactConsumerId,
      modelFamily: 'lightgbm_3seed',
      armName: 'MUTATED_ARM_NAME',
      trainingRunResourceId: lgbmRunConsumerId,
      modelArtifactResourceId: lgbmArtifactConsumerId,
      artifactUri: 'foundry://artifacts/r28/p2-replay/r28_arm1_lgbm_xs_3seed.json',
      artifactDigest: lgbmArtifactDigest,
      playbookProgramId: lgbmProgramId,
      consumedFeatureNames: ['ts_r28_ret_168h'],
      recordedAt: CONSUME_AT_BASELINE,
    })),
    (err) => err.status === 409,
    'P1-1: RecordModelFactorConsumption replay with mutated armName/studyRef/features must fail with 409',
  );
  await assert.rejects(
    evaluator.apply('RecordFactorEvaluation', {
      factorVersion: { type: 'FactorVersion', id: fvRet4hFalsifiedPayload.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: falsifiedReportId },
      lifecycleState: 'superseded',
      evaluatedAt: EVAL_AT_FUTURE,
    }),
    (err) => err.status === 409,
    'P1-1: overwriting existing reportId in RecordFactorEvaluation must fail with 409',
  );

  // P1-2: Nested strategy/hyperparam config & mixed-type 2D matrix / 101-element mixed vector -> ALL 409!
  await assert.rejects(
    research.apply('RegisterFactor', {
      ...buildR28FactorPayload(rawPremDiff24h, { factorId: 'gov:factor:r28_xs_perp:nested_def_bad', knownAt: KNOWN_AT_BASELINE }),
      definitionSpecJson: JSON.stringify({ inputs: ['premium'], formula: 'prem_diff', extra: { hyperparameters: { lr: 0.01 }, leverage: 5 } }),
      canonicalDefinitionDigest: undefined,
    }),
    (err) => err.status === 409,
    'P1-2: nested forbidden config keys in definitionSpecJson must fail with 409',
  );
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvOiV1Payload,
      factorVersionId: 'gov:factor-version:r28_oi:p1-2-nested-bad',
      expressionKind: 'python_panel_transform',
      expressionAstJson: JSON.stringify({ kind: 'python_panel_transform', nestedStrategy: { hyperparameters: { learning_rate: 0.01, epochs: 18 }, leverage: 5, arms: ['arm1'] } }),
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'P1-2: nested strategy config in expressionAstJson must fail with 409',
  );
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvOiV1Payload,
      factorVersionId: 'gov:factor-version:r28_oi:p1-2-mixed-matrix',
      transformConfigJson: JSON.stringify({ nestedModel: { leverage: 3 }, matrix: [[1.1, 2.2, 3.3], [4.4, 5.5, null]] }),
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'P1-2: mixed-type 2D matrix & nested model config in transformConfigJson must fail with 409',
  );
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvOiV1Payload,
      factorVersionId: 'gov:factor-version:r28_oi:p1-2-mixed-vec',
      transformConfigJson: JSON.stringify({ vec: [...Array.from({ length: 100 }, (_, i) => i * 0.1), null] }),
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'P1-2: 101-element mixed numeric vector in transformConfigJson must fail with 409',
  );

  // Blocker 3 (Coordinator Review Round 2): 17/18/20/24-level nested forbidden keys AND 25-level benign depth overflow -> ALL 409!
  const nestAtDepth = (levels, leafObj) => {
    let cur = leafObj;
    for (let i = levels; i >= 1; i -= 1) {
      cur = { [`lvl_${i}`]: cur };
    }
    return cur;
  };
  for (const depth of [17, 18, 20, 24]) {
    await assert.rejects(
      research.apply('RegisterFactor', {
        ...buildR28FactorPayload(rawPremDiff24h, { factorId: `gov:factor:r28_xs_perp:b3_def_d${depth}`, knownAt: KNOWN_AT_BASELINE }),
        definitionSpecJson: JSON.stringify({ inputs: ['premium'], formula: 'prem_diff', ...nestAtDepth(depth, { hyperparameters: { lr: 0.01 } }) }),
        canonicalDefinitionDigest: undefined,
      }),
      (err) => err.status === 409,
      `Blocker 3: definitionSpecJson with forbidden key at depth ${depth} must fail with 409`,
    );
    await assert.rejects(
      research.apply('RegisterFactorVersion', {
        ...fvOiV1Payload,
        factorVersionId: `gov:factor-version:r28_oi:b3-expr-d${depth}`,
        expressionKind: 'python_panel_transform',
        expressionAstJson: JSON.stringify({ kind: 'python_panel_transform', ...nestAtDepth(depth, { leverage: 5 }) }),
        immutabilityDigest: undefined,
      }),
      (err) => err.status === 409,
      `Blocker 3: expressionAstJson with forbidden key at depth ${depth} must fail with 409`,
    );
    await assert.rejects(
      research.apply('RegisterFactorVersion', {
        ...fvOiV1Payload,
        factorVersionId: `gov:factor-version:r28_oi:b3-transform-d${depth}`,
        transformConfigJson: JSON.stringify({ featureVersion: 'v1', ...nestAtDepth(depth, { arms: ['arm1'] }) }),
        immutabilityDigest: undefined,
      }),
      (err) => err.status === 409,
      `Blocker 3: transformConfigJson with forbidden key at depth ${depth} must fail with 409`,
    );
  }
  // 25-level benign nesting overflow (> 24, ZERO forbidden keys) MUST still fail closed with 409!
  await assert.rejects(
    research.apply('RegisterFactor', {
      ...buildR28FactorPayload(rawPremDiff24h, { factorId: 'gov:factor:r28_xs_perp:b3_def_d25_benign', knownAt: KNOWN_AT_BASELINE }),
      definitionSpecJson: JSON.stringify({ inputs: ['premium'], formula: 'prem_diff', ...nestAtDepth(25, { benignNote: 'overflow' }) }),
      canonicalDefinitionDigest: undefined,
    }),
    (err) => err.status === 409,
    'Blocker 3: 25-level benign nesting overflow in definitionSpecJson must fail closed with 409',
  );
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvOiV1Payload,
      factorVersionId: 'gov:factor-version:r28_oi:b3-expr-d25-benign',
      expressionKind: 'python_panel_transform',
      expressionAstJson: JSON.stringify({ kind: 'python_panel_transform', ...nestAtDepth(25, { benignNote: 'overflow' }) }),
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Blocker 3: 25-level benign nesting overflow in expressionAstJson must fail closed with 409',
  );
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvOiV1Payload,
      factorVersionId: 'gov:factor-version:r28_oi:b3-transform-d25-benign',
      transformConfigJson: JSON.stringify({ featureVersion: 'v1', ...nestAtDepth(25, { benignNote: 'overflow' }) }),
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Blocker 3: 25-level benign nesting overflow in transformConfigJson must fail closed with 409',
  );

  // P0-3: Reject holdout-overlapping eval & SEALED_HOLDOUT / opaque restricted ID in UpdateFactorStatus & RecordFactorEvaluation!
  const overlapSplitId = 'src:split:p2-r1-e2e-overlap-unmarked';
  const overlapEvalId = 'src:eval:p2-r1-e2e-overlap-eval';
  await submitBatchAndWait(operator, {
    source: 'ValidationSplitSource',
    stream: 'p2-r1-overlap-split',
    observedAt: nowObsIso,
    batchId: 'p2-r1-overlap-split',
    rows: [{
      key: overlapSplitId,
      properties: {
        splitId: overlapSplitId,
        title: 'Unmarked Split Overlapping Sealed Holdout',
        studyRef: studyId,
        datasetFamily: R28_DATASET_FAMILY,
        role: 'inner_dev',
        frozen: true,
        rangeFrom: '2026-12-10T00:00:00.000Z',
        rangeTo: '2026-12-12T00:00:00.000Z',
        knownAt: '2026-12-12T01:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    }],
  });
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p2-r1-overlap-eval',
    observedAt: nowObsIso,
    batchId: 'p2-r1-overlap-eval',
    rows: [{
      key: overlapEvalId,
      properties: {
        reportId: overlapEvalId,
        title: 'Holdout-Overlapping Unmarked Report',
        studyRef: studyId,
        splitRef: overlapSplitId,
        conclusion: 'does_not_meet',
        evaluatorRole: 'independent-evaluator',
        protocolVersion: 'p2-r1-overlap',
        metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 1.0, netReturnBps: -5.0, meanNetBps: -5.0, realizedSlippageBps: 2.0, sharpe: -0.5, maxDrawdownPct: 10.0, winRate: 0.4, tradeCount: 50 },
        costBreakdown: { venueFeeBps: 4.0, slippageBps: 2.0, totalCostBps: 6.0, coverage: 'complete' },
        evidenceDigest: sha256HexBoundary('p2:r1:overlap:eval'),
        knownAt: '2026-12-12T02:00:00.000Z',
        dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
        markings: [],
      },
    }],
  });
  await assert.rejects(
    evaluator.apply('UpdateFactorStatus', {
      factor: { type: 'Factor', id: factorOiPayload.factorId },
      toStatus: 'falsified_retained',
      falsifiedReason: 'Attempted holdout overlap link',
      falsifyingEvaluation: { type: 'EvaluationReport', id: overlapEvalId },
      updatedAt: '2026-12-13T00:00:00.000Z',
    }),
    (err) => err.status === 409,
    'P0-3: UpdateFactorStatus must reject holdout-overlapping EvaluationReport (409)',
  );
  await assert.rejects(
    evaluator.apply('UpdateFactorStatus', {
      factor: { type: 'Factor', id: factorOiPayload.factorId },
      toStatus: 'falsified_retained',
      falsifiedReason: `Leaks SEALED_HOLDOUT ${OPAQUE_RESTRICTED_REPORT_ID} Sharpe=3.1`,
      updatedAt: EVAL_AT_FUTURE,
    }),
    (err) => err.status === 409,
    'P0-3: UpdateFactorStatus must reject SEALED_HOLDOUT / opaque restricted ID in falsifiedReason (409)',
  );
  await assert.rejects(
    evaluator.apply('RecordFactorEvaluation', {
      factorVersion: { type: 'FactorVersion', id: fvOiV1Payload.factorVersionId },
      evaluationReport: { type: 'EvaluationReport', id: falsifiedReportId },
      lifecycleState: 'falsified_retained',
      failureRationale: `Leaks ${OPAQUE_RESTRICTED_REPORT_ID} via failureRationale`,
      evaluatedAt: EVAL_AT_FUTURE,
    }),
    (err) => err.status === 409,
    'P0-3: RecordFactorEvaluation must reject opaque restricted ID in failureRationale (409)',
  );

  // P0-1 Vector 1 & 2 (live): Future UpdateFactorStatus(deprecated) & manual UpdateFactorStatus(falsified_retained) at EVAL_AT_FUTURE > AS_OF_BASELINE
  // + P0-1 Vector 3 (live): RecordFactorEvaluation(evaluatedAt: EVAL_AT_FUTURE, updateFactorStatus: true) using T1 baseline report (`falsifiedReportId`)!
  // + P0-2 (live): Future RecordProgramEvaluationAttestation (`SEALED_HOLDOUT`) on `lgbmProgramId` at EVAL_AT_FUTURE > AS_OF_BASELINE!
  await evaluator.apply('UpdateFactorStatus', {
    factor: { type: 'Factor', id: factorOiPayload.factorId },
    toStatus: 'deprecated',
    updatedAt: EVAL_AT_FUTURE,
  });
  await evaluator.apply('RecordFactorEvaluation', {
    factorVersion: { type: 'FactorVersion', id: fvOiV1Payload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: falsifiedReportId },
    lifecycleState: 'falsified_retained',
    failureRationale: 'Recorded at EVAL_AT_FUTURE using T1 baseline report (must NOT leak to AS_OF_BASELINE).',
    updateFactorStatus: true,
    evaluatedAt: '2026-09-16T06:00:00.000Z',
  });
  await evaluator.apply('RecordProgramEvaluationAttestation', {
    program: { type: 'PlaybookProgram', id: lgbmProgramId },
    conclusion: 'meets_objectives',
    sealedEvaluationHash: sha256HexBoundary('p2:r1:sealed:attestation:lgbm'),
    evidenceDigest: sha256HexBoundary('p2:r1:sealed:attestation:evidence'),
    attestedAt: EVAL_AT_FUTURE,
  });

  // Negative 5: Future Data & PIT asOf + MAC Blocking (`未来数据阻断`) + Zero-Taint Write Regression!
  // 5a. Inject synthetic SEALED_HOLDOUT & FOLD_VALIDATION marked splits + evaluation reports
  const syntheticSealedSplitId = 'src:split:p2-r28-synth-sealed-holdout';
  const syntheticFoldValSplitId = 'src:split:p2-r28-synth-fold-val';
  const syntheticSealedEvalId = 'src:eval:p2-r28-synth-sealed-report';
  const syntheticFoldEvalId = 'src:eval:p2-r28-synth-fold-report';
  await submitBatchAndWait(operator, {
    source: 'ValidationSplitSource',
    stream: 'p2-r28-synth-marked-splits',
    observedAt: nowObsIso,
    batchId: 'p2-r28-marked-splits',
    rows: [
      {
        key: syntheticSealedSplitId,
        properties: {
          splitId: syntheticSealedSplitId,
          title: 'Synthetic Marked SEALED_HOLDOUT Split',
          studyRef: studyId,
          datasetFamily: R28_DATASET_FAMILY,
          role: 'sealed_holdout',
          frozen: true,
          rangeFrom: '2026-12-08T00:00:00.000Z',
          rangeTo: '2026-12-15T00:00:00.000Z',
          dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
          markings: ['SEALED_HOLDOUT'],
          knownAt: '2026-08-31T00:00:00.000Z',
        },
      },
      {
        key: syntheticFoldValSplitId,
        properties: {
          splitId: syntheticFoldValSplitId,
          title: 'Synthetic Marked FOLD_VALIDATION Split',
          studyRef: studyId,
          datasetFamily: R28_DATASET_FAMILY,
          role: 'validation',
          frozen: true,
          rangeFrom: '2026-10-01T00:00:00.000Z',
          rangeTo: '2026-10-31T00:00:00.000Z',
          dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
          markings: ['FOLD_VALIDATION'],
          knownAt: '2026-08-31T00:00:00.000Z',
        },
      },
    ],
  });
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p2-r28-synth-marked-evals',
    observedAt: nowObsIso,
    batchId: 'p2-r28-marked-evals',
    rows: [
      {
        key: syntheticSealedEvalId,
        properties: {
          reportId: syntheticSealedEvalId,
          title: 'Synthetic SEALED_HOLDOUT Report (Must Never Leak)',
          studyRef: studyId,
          splitRef: syntheticSealedSplitId,
          conclusion: 'meets_objectives',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p2-synth-sealed',
          metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 50, netReturnBps: 44, meanNetBps: 44, realizedSlippageBps: 2, sharpe: 4.5, maxDrawdownPct: 1.0, winRate: 0.7, tradeCount: 200 },
          costBreakdown: { venueFeeBps: 4, slippageBps: 2, totalCostBps: 6, coverage: 'complete' },
          evidenceDigest: sha256HexBoundary('p2:synth:sealed:eval'),
          knownAt: EVAL_AT_BASELINE,
          dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
          markings: ['SEALED_HOLDOUT'],
        },
      },
      {
        key: syntheticFoldEvalId,
        properties: {
          reportId: syntheticFoldEvalId,
          title: 'Synthetic FOLD_VALIDATION Report (Must Never Leak)',
          studyRef: studyId,
          splitRef: syntheticFoldValSplitId,
          conclusion: 'does_not_meet',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p2-synth-fold',
          metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: -10, netReturnBps: -16, meanNetBps: -16, realizedSlippageBps: 2, sharpe: -1.5, maxDrawdownPct: 18.0, winRate: 0.35, tradeCount: 150 },
          costBreakdown: { venueFeeBps: 4, slippageBps: 2, totalCostBps: 6, coverage: 'complete' },
          evidenceDigest: sha256HexBoundary('p2:synth:fold:eval'),
          knownAt: EVAL_AT_BASELINE,
          dataClassification: { sensitivity: 'CONFIDENTIAL', compartments: ['FOLD_VALIDATION'] },
          markings: ['FOLD_VALIDATION'],
        },
      },
    ],
  });

  // Verify sealed_holdout splitRef is REJECTED by RegisterFactorVersion (409)
  await assert.rejects(
    research.apply('RegisterFactorVersion', {
      ...fvRet4hV1Payload,
      factorVersionId: 'gov:factor-version:r28_ret_4h:sealed-split-bad',
      splitRef: syntheticSealedSplitId,
      knownAt: '2026-12-20T00:00:00.000Z',
      immutabilityDigest: undefined,
    }),
    (err) => err.status === 409,
    'Negative 2h/5: registering FactorVersion on sealed_holdout splitRef must fail with 409',
  );

  // 5b. Inject clean FUTURE split (rangeTo > AS_OF_BASELINE), FUTURE FactorVersion, BACKDATED knownAt with future createdAt,
  //     FUTURE EvaluationReport + RecordFactorEvaluation (with updateFactorStatus: true!), and FUTURE consuming model!
  const futureSplitId = 'gov:split:p2-r28-future-inner-dev';
  await research.apply('RegisterValidationSplit', {
    splitId: futureSplitId,
    title: 'R28 Future Inner-Dev Split (Sep 2-12, > AS_OF_BASELINE)',
    studyRef: studyId,
    datasetFamily: R28_DATASET_FAMILY,
    role: 'inner_dev',
    frozen: true,
    rangeFrom: SPLIT_FUTURE_FROM,
    rangeTo: SPLIT_FUTURE_TO,
    purgeGapSeconds: 86_400,
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
    knownAt: SPLIT_FUTURE_TO,
  });

  const fvRet4hFuturePayload = buildR28FactorVersionPayload(rawRet4h, {
    version: '2.0.0-future',
    title: 'R28 r28_ret_4h v2.0.0-future (created after AS_OF_BASELINE)',
    splitRef: futureSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/synthetic-isolated-contract/r28_matrix_tab_52_future_v2.npz',
    featureMatrixDigest: sha256HexBoundary('r28:replay:tab_52:future:v2'),
    knownAt: KNOWN_AT_FUTURE,
    createdAt: KNOWN_AT_FUTURE,
  });
  await research.apply('RegisterFactorVersion', fvRet4hFuturePayload);

  // Backdated knownAt (< AS_OF_BASELINE) but createdAt = KNOWN_AT_FUTURE (> AS_OF_BASELINE) -> MUST be excluded at AS_OF_BASELINE!
  const fvBackdatedPayload = buildR28FactorVersionPayload(rawRet4h, {
    version: '1.5.0-backdated',
    title: 'R28 r28_ret_4h v1.5.0 backdated knownAt with future createdAt',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/synthetic-isolated-contract/r28_matrix_tab_52_backdated.npz',
    featureMatrixDigest: sha256HexBoundary('r28:replay:tab_52:backdated:v15'),
    knownAt: KNOWN_AT_BASELINE,
    createdAt: KNOWN_AT_FUTURE,
  });
  await research.apply('RegisterFactorVersion', fvBackdatedPayload);

  // Future EvaluationReport & future RecordFactorEvaluation on baseline v1.0.0 with updateFactorStatus=true!
  const futureEvalReportId = 'src:eval:p2-r28-ret4h-future-falsification';
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p2-r28-future-eval-stream',
    observedAt: nowObsIso,
    batchId: 'p2-r28-future-eval',
    rows: [
      {
        key: futureEvalReportId,
        properties: {
          reportId: futureEvalReportId,
          title: 'Future Post-Baseline Evaluation Report (Must Be Invisible at AS_OF_BASELINE)',
          studyRef: studyId,
          splitRef: futureSplitId,
          conclusion: 'does_not_meet',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'p2-r28-factor-eval-v2',
          metrics: { grossAccountingBasis: 'pre_all_costs', grossReturnBps: 1.0, netReturnBps: -5.0, meanNetBps: -5.0, realizedSlippageBps: 2.0, sharpe: -0.6, maxDrawdownPct: 9.5, winRate: 0.41, tradeCount: 80 },
          costBreakdown: { venueFeeBps: 4.0, slippageBps: 2.0, totalCostBps: 6.0, coverage: 'complete' },
          evidenceDigest: sha256HexBoundary('p2:replay:eval:future:v2'),
          knownAt: EVAL_AT_FUTURE,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
    ],
  });
  await evaluator.apply('RecordFactorEvaluation', {
    factorVersion: { type: 'FactorVersion', id: fvRet4hV1Payload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: futureEvalReportId },
    lifecycleState: 'falsified_retained',
    failureRationale: 'Future regime decay observed after AS_OF_BASELINE (must NOT leak backward to AS_OF_BASELINE).',
    updateFactorStatus: true,
    evaluatedAt: EVAL_AT_FUTURE,
  });

  // Future consuming model recorded on baseline v1.0.0 AFTER AS_OF_BASELINE
  await research.apply('RecordModelFactorConsumption', buildR28ModelConsumptionPayload({
    factorVersionId: fvRet4hV1Payload.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: 'res:model:p2-r28-arm0b-ridge-future',
    modelFamily: 'ridge_purged_inner_cv',
    armName: 'arm0b_purged_cv_xs_ridge',
    artifactUri: 'foundry://artifacts/r28/p2-replay/r28_arm0b_purged_cv_xs_ridge_weights.npz',
    artifactDigest: futureRidgeArtifactDigest,
    studyRef: studyId,
    consumedFeatureNames: rawRet4h.derivedFeatures,
    recordedAt: CONSUME_AT_FUTURE,
  }));

  // 5c. Assert FULL RAW JSON BIT-FOR-BIT INVARIANCE at AS_OF_BASELINE for BOTH operator & research-agent!
  const forwardResearchAfterFuture = await research.call('QueryFactorAssets', {
    asOf: AS_OF_BASELINE,
    factorId: factorRet4hPayload.factorId,
  });
  const forwardOperatorAfterFuture = await operator.call('QueryFactorAssets', {
    asOf: AS_OF_BASELINE,
    factorId: factorRet4hPayload.factorId,
  });
  const forwardResearchAuditDenied = await research.call('QueryFactorAssets', {
    asOf: AS_OF_BASELINE,
    factorId: factorRet4hPayload.factorId,
    includeContainmentAudit: true,
  });
  const reverseAllResearchAfterFuture = await research.call('QueryModelFactorLineage', {
    asOf: AS_OF_BASELINE,
    datasetFamily: R28_DATASET_FAMILY,
  });
  const reverseAllOperatorAfterFuture = await operator.call('QueryModelFactorLineage', {
    asOf: AS_OF_BASELINE,
    datasetFamily: R28_DATASET_FAMILY,
  });
  const reverseResearchAuditDenied = await research.call('QueryModelFactorLineage', {
    asOf: AS_OF_BASELINE,
    datasetFamily: R28_DATASET_FAMILY,
    includeContainmentAudit: true,
  });

  assert.equal(JSON.stringify(forwardResearchAfterFuture), JSON.stringify(forwardResearchBase), 'PIT + MAC invariance: research-agent QueryFactorAssets raw JSON must be bit-for-bit identical at AS_OF_BASELINE');
  assert.equal(JSON.stringify(forwardOperatorAfterFuture), JSON.stringify(forwardOperatorBase), 'PIT + MAC invariance: operator QueryFactorAssets raw JSON must be bit-for-bit identical at AS_OF_BASELINE');
  assert.equal(JSON.stringify(forwardResearchAuditDenied), JSON.stringify(forwardResearchBase), 'Side-channel invariance: research-agent includeContainmentAudit=true must be denied bit-for-bit');
  assert.equal(JSON.stringify(reverseAllResearchAfterFuture), JSON.stringify(reverseAllResearchBase), 'PIT + MAC invariance: research-agent QueryModelFactorLineage raw JSON must be bit-for-bit identical at AS_OF_BASELINE');
  assert.equal(JSON.stringify(reverseAllOperatorAfterFuture), JSON.stringify(reverseAllOperatorBase), 'PIT + MAC invariance: operator QueryModelFactorLineage raw JSON must be bit-for-bit identical at AS_OF_BASELINE');
  assert.equal(JSON.stringify(reverseResearchAuditDenied), JSON.stringify(reverseAllResearchBase), 'Side-channel invariance: research-agent QueryModelFactorLineage includeContainmentAudit=true must be denied bit-for-bit');

  // 5d. Monotonic time-travel at AS_OF_LATER: clean future version/evaluation/consumer surface, marked rows remain excluded!
  const forwardAtLater = await research.call('QueryFactorAssets', {
    asOf: AS_OF_LATER,
    factorId: factorRet4hPayload.factorId,
  });
  const forwardAtLaterOpAudit = await operator.call('QueryFactorAssets', {
    asOf: AS_OF_LATER,
    factorId: factorRet4hPayload.factorId,
    includeContainmentAudit: true,
  });
  assert.equal(forwardAtLater.summary.versionCount, 4, 'At AS_OF_LATER, clean future versions (v2.0.0-future + v1.5.0-backdated) become visible');
  assert.equal(forwardAtLater.factors[0].status, 'falsified_retained', 'At AS_OF_LATER, post-baseline falsified_retained status surfaces');
  assert.ok(forwardAtLater.summary.distinctModelFamilies.includes('ridge_purged_inner_cv'), 'At AS_OF_LATER, future ridge consumer surfaces');
  assert.ok(forwardAtLaterOpAudit.containmentAudit && forwardAtLaterOpAudit.containmentAudit.excludedSplitCount >= 2, 'Privileged operator opt-in containmentAudit sees excluded marked splits');

  // 5e. Malformed & explicit-null asOf fail-closed across BOTH queries
  for (const badAsOf of ['not-a-timestamp', null, '']) {
    await assert.rejects(
      research.call('QueryFactorAssets', { asOf: badAsOf }),
      (err) => err.status === 400 || err.status === 409 || err.status === 500 || err instanceof Error,
      `QueryFactorAssets must reject bad asOf=${JSON.stringify(badAsOf)}`,
    );
    await assert.rejects(
      research.call('QueryModelFactorLineage', { asOf: badAsOf }),
      (err) => err.status === 400 || err.status === 409 || err.status === 500 || err instanceof Error,
      `QueryModelFactorLineage must reject bad asOf=${JSON.stringify(badAsOf)}`,
    );
  }

  // 5f. Privileged Operator Write-Guard Zero-Taint MAC Regression alongside SEALED_HOLDOUT / FOLD_VALIDATION marked rows across ALL 5 actions!
  const opFactorPremPayload = buildR28FactorPayload(rawPremDiff24h, { knownAt: FACTOR_KNOWN_AT_BASELINE });
  const opFvPremPayload = buildR28FactorVersionPayload(rawPremDiff24h, {
    version: '1.0.0',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/synthetic-isolated-contract/r28_matrix_tab_52_v1.npz',
    featureMatrixDigest: featureMatrixDigestV1,
    knownAt: KNOWN_AT_BASELINE,
  });
  await operator.apply('RegisterFactor', opFactorPremPayload);
  await operator.apply('RegisterFactorVersion', opFvPremPayload);
  await operator.apply('RecordModelFactorConsumption', buildR28ModelConsumptionPayload({
    factorVersionId: opFvPremPayload.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: 'res:model:p2-r28-op-zero-taint-lgbm',
    modelFamily: 'lightgbm_3seed',
    armName: 'arm1_lgbm_xs_3seed',
    artifactUri: 'foundry://artifacts/r28/p2-replay/op_zero_taint.json',
    artifactDigest: lgbmArtifactDigest,
    studyRef: studyId,
    consumedFeatureNames: rawPremDiff24h.derivedFeatures,
    recordedAt: CONSUME_AT_BASELINE,
  }));
  await operator.apply('RecordFactorEvaluation', {
    factorVersion: { type: 'FactorVersion', id: opFvPremPayload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: supportedReportId },
    lifecycleState: 'evaluated_supported',
    evaluatedAt: EVAL_AT_BASELINE,
  });
  // P0-1 Vector 4 (live): Falsify opFactorPrem at EVAL_AT_BASELINE then revert to active at EVAL_AT_FUTURE -> T2 stays falsified_retained!
  await operator.apply('UpdateFactorStatus', {
    factor: { type: 'Factor', id: opFactorPremPayload.factorId },
    toStatus: 'falsified_retained',
    falsifiedReason: 'Operator baseline falsification at T1 (must persist at AS_OF_BASELINE even after T3 revert)',
    updatedAt: EVAL_AT_BASELINE,
  });
  await operator.apply('UpdateFactorStatus', {
    factor: { type: 'Factor', id: opFactorPremPayload.factorId },
    toStatus: 'active',
    updatedAt: EVAL_AT_FUTURE,
  });
  // Confirm research-agent (zero markings) can read the operator-written Factor & FactorVersion (proving ZERO MAC taint!)
  const researchReadsOpFactor = await research.call('QueryFactorAssets', {
    asOf: AS_OF_BASELINE,
    factorId: opFactorPremPayload.factorId,
  });
  const researchReadsOpFactorLater = await research.call('QueryFactorAssets', {
    asOf: AS_OF_LATER,
    factorId: opFactorPremPayload.factorId,
  });
  assert.equal(researchReadsOpFactor.summary.factorCount, 1, 'Operator clean write alongside marked rows must remain unmarked and readable by research-agent');
  assert.equal(researchReadsOpFactor.summary.versionCount, 1);
  assert.equal(researchReadsOpFactor.factors[0].status, 'falsified_retained', 'P0-1 Vector 4: Factor reverted to active at T3 must remain falsified_retained at AS_OF_BASELINE');
  assert.equal(researchReadsOpFactorLater.factors[0].status, 'active', 'P0-1 Vector 4: Factor reverted to active at T3 surfaces as active at AS_OF_LATER');
  // Verify P0-1 Vector 1/2/3 on factorOi at AS_OF_BASELINE vs AS_OF_LATER
  const oiAtBaseline = await research.call('QueryFactorAssets', { asOf: AS_OF_BASELINE, factorId: factorOiPayload.factorId });
  const oiAtLater = await research.call('QueryFactorAssets', { asOf: AS_OF_LATER, factorId: factorOiPayload.factorId });
  assert.equal(oiAtBaseline.factors[0].status, 'active', 'P0-1 Vectors 1-3: factorOi deprecated/falsified at T3 must remain active at AS_OF_BASELINE');
  assert.equal(oiAtBaseline.factors[0].versions[0].lifecycleState, 'registered', 'P0-1 Vector 3: version evaluated at T3 with T1 report must remain registered at AS_OF_BASELINE');
  assert.equal(oiAtLater.factors[0].status, 'falsified_retained', 'P0-1: factorOi falsified_retained at T3 surfaces at AS_OF_LATER');

  // 5g. Expired boundary projection fails closed on BOTH queries AND RegisterFactorVersion
  const expiredBoundaryPayload = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:r28-p2-e2e-expired-fam',
    datasetFamily: 'monday.expired_r28_test.v1',
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: '2026-08-01T00:00:00.000Z',
    boundaryExpiresAt: '2026-08-10T00:00:00.000Z',
    protectedWindows: [{ windowId: 'src:split:exp-holdout', role: 'sealed_holdout', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T00:00:00.000Z', purgeGapSeconds: 86_400 }],
  });
  await submitBatchAndWait(operator, {
    source: 'ValidationSplitSource',
    stream: 'p2-r28-expired-boundary',
    observedAt: nowObsIso,
    batchId: 'p2-r28-expired-boundary',
    rows: [{ key: expiredBoundaryPayload.validationSplitProperties.splitId, properties: expiredBoundaryPayload.validationSplitProperties }],
  });
  const expiredQueryRes = await research.call('QueryFactorAssets', {
    asOf: AS_OF_BASELINE,
    datasetFamily: 'monday.expired_r28_test.v1',
  });
  assert.equal(expiredQueryRes.summary.factorCount, 0, 'Expired boundary family must fail closed in QueryFactorAssets');
  await assert.rejects(
    research.apply('RegisterFactor', buildR28FactorPayload(rawPremDiff24h, {
      factorId: 'gov:factor:r28_xs_perp:r28_prem_diff_24h_expired',
      datasetFamily: 'monday.expired_r28_test.v1',
      knownAt: KNOWN_AT_BASELINE,
    })),
    (err) => err.status === 409,
    'Expired boundary family must fail closed (409) in RegisterFactor',
  );

  // 5h. PR #151 Codex Thread 2-5 Live Docker E2E Regressions:
  //   - Thread 3: Repeated falsification via RecordFactorEvaluation(updateFactorStatus: true) atomically replaces single links
  //     (zero Link cardinality exceeded, full history in statusLedgerJson, PIT asOf preserves Report #1, operator zero MAC taint!)
  //   - Thread 4: Out-of-order evaluation (Sep 4 falsified first, then Sep 2 supported) never regresses stored state + same-timestamp [A,B] vs [B,A] determinism + replay idempotency
  //   - Thread 5: Unscoped FactorVersion (studyRef omitted) excluded from unrelated studyId QueryModelFactorLineage and included only for matching consumer studyId
  const rawFundDiff24h = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_fund_cum_24h');
  const rawVolRatio = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_vol_ratio');
  const rawBasisZ = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_prem_bps');
  const rawRet12h = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_12h');
  const T_PR151_SEP2 = '2026-09-02T00:00:00.000Z';
  const T_PR151_SEP3 = '2026-09-03T00:00:00.000Z';
  const T_PR151_SEP4 = '2026-09-04T00:00:00.000Z';
  const T_PR151_SEP5 = '2026-09-05T00:00:00.000Z';
  const pr151FailRep2Id = 'src:eval:p2-r28-pr151-fail-rep2';
  const pr151FailDir2Id = 'gov:dir:p2-r28-pr151-fail-dir2';
  const pr151OtherStudyId = 'gov:study:p2-r28-pr151-other-study';
  await research.apply('CreateStudy', {
    studyId: pr151OtherStudyId,
    title: 'PR151 Secondary Study',
    owner: 'research-agent',
    paradigm: 'trend_alpha',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
    problem: 'Secondary study for Thread 5 studyId filtering proof.',
    targetMetric: 'net_sharpe_6bp',
    targetThreshold: 0.25,
    datasetFamily: R28_DATASET_FAMILY,
    periodFrom: SPLIT_TRAIN_FROM,
    periodTo: SPLIT_INNER_TO,
    knownAt: FACTOR_KNOWN_AT_BASELINE,
  });
  await submitBatchAndWait(operator, {
    source: 'EvaluationReportSource',
    stream: 'p2-r28-pr151-evals',
    observedAt: nowObsIso,
    batchId: 'p2-r28-pr151-evals',
    rows: [
      {
        key: pr151FailRep2Id,
        properties: {
          reportId: pr151FailRep2Id,
          title: 'PR151 Secondary Falsification Report (pre_all_costs)',
          studyRef: studyId,
          splitRef: innerDevSplitId,
          conclusion: 'does_not_meet',
          evaluatorRole: 'independent-evaluator',
          protocolVersion: 'r28-p2-pr151-v1',
          metrics: {
            grossAccountingBasis: 'pre_all_costs',
            grossReturnBps: 4.0,
            netReturnBps: -2.0,
            meanNetBps: -2.0,
            realizedSlippageBps: 2.0,
            sharpe: -0.25,
            maxDrawdownPct: 7.5,
            winRate: 0.45,
            tradeCount: 95,
          },
          costBreakdown: {
            venueFeeBps: 4.0,
            slippageBps: 2.0,
            totalCostBps: 6.0,
            coverage: 'complete',
          },
          evidenceDigest: sha256HexBoundary('p2:r28:pr151:fail-rep2'),
          knownAt: EVAL_AT_BASELINE,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      },
    ],
  });
  await evaluator.apply('CreateLearningDirective', {
    directiveId: pr151FailDir2Id,
    title: 'PR151 Secondary Failure Directive',
    scope: 'trend_alpha:r28_xs_perp',
    summary: 'Secondary failure directive confirming atomic single-link replacement without cardinality failure.',
    falsifiedClaim: 'Secondary falsified claim retained in statusLedgerJson',
    recordedAt: EVAL_AT_BASELINE,
    recordedBy: 'independent-evaluator',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });

  // Thread 3 live Docker E2E: Repeated falsification on same Factor via RecordFactorEvaluation(updateFactorStatus: true)
  // including privileged operator write alongside synthetic marked rows (zero Link cardinality exceeded, zero MAC taint!)
  const t3FactorPayload = buildR28FactorPayload(rawFundDiff24h, {
    factorId: 'gov:factor:r28_xs_perp:pr151_t3_repeat_falsify',
    knownAt: FACTOR_KNOWN_AT_BASELINE,
  });
  const t3FvPayload = buildR28FactorVersionPayload(rawFundDiff24h, {
    factorId: t3FactorPayload.factorId,
    factorVersionId: 'gov:factor-version:pr151_t3_repeat_falsify:1.0.0',
    version: '1.0.0',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/t3_tab_52.npz',
    featureMatrixDigest: featureMatrixDigestV1,
    knownAt: KNOWN_AT_BASELINE,
  });
  await research.apply('RegisterFactor', t3FactorPayload);
  await research.apply('RegisterFactorVersion', t3FvPayload);
  await evaluator.apply('RecordFactorEvaluation', {
    factorVersion: { type: 'FactorVersion', id: t3FvPayload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: falsifiedReportId },
    lifecycleState: 'falsified_retained',
    failureDirective: { type: 'LearningDirective', id: failureDirectiveId },
    failureRationale: 'PR151 Thread 3 falsification #1 at Sep 2',
    updateFactorStatus: true,
    evaluatedAt: T_PR151_SEP2,
  });
  // Second falsification as privileged operator alongside synthetic marked rows -> must succeed 200 without Link cardinality exceeded or MAC taint!
  await operator.apply('RecordFactorEvaluation', {
    factorVersion: { type: 'FactorVersion', id: t3FvPayload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: pr151FailRep2Id },
    lifecycleState: 'falsified_retained',
    failureDirective: { type: 'LearningDirective', id: pr151FailDir2Id },
    failureRationale: 'PR151 Thread 3 falsification #2 at Sep 4 (operator zero-taint)',
    updateFactorStatus: true,
    evaluatedAt: T_PR151_SEP4,
  });
  const t3FactorStored = (await research.query({ type: 'Factor', where: { factorId: t3FactorPayload.factorId }, limit: 5 })).items[0];
  assert.equal(t3FactorStored.properties.falsifyingEvaluationRef, pr151FailRep2Id, 'Thread 3 live: Factor must point to latest Report #2');
  assert.equal(t3FactorStored.properties.falsifyingDirectiveRef, pr151FailDir2Id, 'Thread 3 live: Factor must point to latest Directive #2');
  assert.equal(JSON.parse(t3FactorStored.properties.statusLedgerJson).length, 2, 'Thread 3 live: statusLedgerJson retains both historical falsifications');
  const t3PitSep3 = await research.call('QueryFactorAssets', { asOf: T_PR151_SEP3, factorId: t3FactorPayload.factorId });
  const t3PitSep5 = await research.call('QueryFactorAssets', { asOf: T_PR151_SEP5, factorId: t3FactorPayload.factorId });
  assert.equal(t3PitSep3.factors[0].falsifyingEvaluationRef, falsifiedReportId, 'Thread 3 live: PIT asOf=Sep 3 preserves Report #1');
  assert.equal(t3PitSep3.factors[0].falsifyingDirectiveRef, failureDirectiveId, 'Thread 3 live: PIT asOf=Sep 3 preserves Directive #1');
  assert.equal(t3PitSep5.factors[0].falsifyingEvaluationRef, pr151FailRep2Id, 'Thread 3 live: PIT asOf=Sep 5 surfaces Report #2');

  // Thread 4 live Docker E2E: Out-of-order evaluation + replay idempotency + same-timestamp [A,B] vs [B,A] determinism
  const t4FactorPayload = buildR28FactorPayload(rawVolRatio, {
    factorId: 'gov:factor:r28_xs_perp:pr151_t4_out_of_order',
    knownAt: FACTOR_KNOWN_AT_BASELINE,
  });
  const t4FvPayload = buildR28FactorVersionPayload(rawVolRatio, {
    factorId: t4FactorPayload.factorId,
    factorVersionId: 'gov:factor-version:pr151_t4_out_of_order:1.0.0',
    version: '1.0.0',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/t4_tab_52.npz',
    featureMatrixDigest: featureMatrixDigestV1,
    knownAt: KNOWN_AT_BASELINE,
  });
  await research.apply('RegisterFactor', t4FactorPayload);
  await research.apply('RegisterFactorVersion', t4FvPayload);
  await evaluator.apply('RecordFactorEvaluation', {
    factorVersion: { type: 'FactorVersion', id: t4FvPayload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: pr151FailRep2Id },
    lifecycleState: 'falsified_retained',
    failureDirective: { type: 'LearningDirective', id: pr151FailDir2Id },
    failureRationale: 'PR151 Thread 4 Sep 4 falsification recorded first',
    updateFactorStatus: true,
    evaluatedAt: T_PR151_SEP4,
  });
  const t4OlderEval = {
    factorVersion: { type: 'FactorVersion', id: t4FvPayload.factorVersionId },
    evaluationReport: { type: 'EvaluationReport', id: supportedReportId },
    lifecycleState: 'evaluated_supported',
    evaluatedAt: T_PR151_SEP2,
  };
  await evaluator.apply('RecordFactorEvaluation', t4OlderEval);
  const t4FvStored = (await research.query({ type: 'FactorVersion', where: { factorVersionId: t4FvPayload.factorVersionId }, limit: 5 })).items[0];
  const t4FactorStored = (await research.query({ type: 'Factor', where: { factorId: t4FactorPayload.factorId }, limit: 5 })).items[0];
  assert.equal(t4FvStored.properties.lifecycleState, 'falsified_retained', 'Thread 4 live: out-of-order Sep 2 eval must NOT regress stored FactorVersion.lifecycleState');
  assert.equal(t4FactorStored.properties.status, 'falsified_retained', 'Thread 4 live: out-of-order Sep 2 eval must NOT regress stored Factor.status');
  const t4PitSep3 = await research.call('QueryFactorAssets', { asOf: T_PR151_SEP3, factorId: t4FactorPayload.factorId });
  const t4PitSep5 = await research.call('QueryFactorAssets', { asOf: T_PR151_SEP5, factorId: t4FactorPayload.factorId });
  assert.equal(t4PitSep3.factors[0].versions[0].lifecycleState, 'evaluated_supported', 'Thread 4 live: PIT asOf=Sep 3 returns Sep 2 evaluated_supported');
  assert.equal(t4PitSep5.factors[0].versions[0].lifecycleState, 'falsified_retained', 'Thread 4 live: PIT asOf=Sep 5 returns Sep 4 falsified_retained');
  // Out-of-order replay idempotency: zero revision bump, zero duplicate ledger entries
  await evaluator.apply('RecordFactorEvaluation', t4OlderEval);
  const t4FvAfterReplay = (await research.query({ type: 'FactorVersion', where: { factorVersionId: t4FvPayload.factorVersionId }, limit: 5 })).items[0];
  assert.equal(t4FvAfterReplay.revision, t4FvStored.revision, 'Thread 4 live: replay of out-of-order eval must not bump revision');
  assert.equal(JSON.parse(t4FvAfterReplay.properties.evaluationLedgerJson).length, 2);

  // Thread 4 same-timestamp [A,B] vs [B,A] determinism live in Docker
  const t4AbFactor = buildR28FactorPayload(rawBasisZ, { factorId: 'gov:factor:r28_xs_perp:pr151_t4_samets_ab', knownAt: FACTOR_KNOWN_AT_BASELINE });
  const t4AbFv = buildR28FactorVersionPayload(rawBasisZ, {
    factorId: t4AbFactor.factorId, factorVersionId: 'gov:factor-version:pr151_t4_samets_ab:1.0.0', version: '1.0.0',
    splitRef: innerDevSplitId, studyRef: studyId, codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/t4_ab.npz', featureMatrixDigest: featureMatrixDigestV1, knownAt: KNOWN_AT_BASELINE,
  });
  const t4BaFactor = buildR28FactorPayload(rawRet12h, { factorId: 'gov:factor:r28_xs_perp:pr151_t4_samets_ba', knownAt: FACTOR_KNOWN_AT_BASELINE });
  const t4BaFv = buildR28FactorVersionPayload(rawRet12h, {
    factorId: t4BaFactor.factorId, factorVersionId: 'gov:factor-version:pr151_t4_samets_ba:1.0.0', version: '1.0.0',
    splitRef: innerDevSplitId, studyRef: studyId, codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/t4_ba.npz', featureMatrixDigest: featureMatrixDigestV1, knownAt: KNOWN_AT_BASELINE,
  });
  await research.apply('RegisterFactor', t4AbFactor);
  await research.apply('RegisterFactorVersion', t4AbFv);
  await research.apply('RegisterFactor', t4BaFactor);
  await research.apply('RegisterFactorVersion', t4BaFv);
  const mkPair = (fvId) => [
    {
      factorVersion: { type: 'FactorVersion', id: fvId },
      evaluationReport: { type: 'EvaluationReport', id: falsifiedReportId },
      lifecycleState: 'falsified_retained',
      failureDirective: { type: 'LearningDirective', id: failureDirectiveId },
      failureRationale: 'Same-ts report A',
      updateFactorStatus: true,
      evaluatedAt: T_PR151_SEP4,
    },
    {
      factorVersion: { type: 'FactorVersion', id: fvId },
      evaluationReport: { type: 'EvaluationReport', id: pr151FailRep2Id },
      lifecycleState: 'falsified_retained',
      failureDirective: { type: 'LearningDirective', id: pr151FailDir2Id },
      failureRationale: 'Same-ts report B',
      updateFactorStatus: true,
      evaluatedAt: T_PR151_SEP4,
    },
  ];
  const [abA, abB] = mkPair(t4AbFv.factorVersionId);
  const [baA, baB] = mkPair(t4BaFv.factorVersionId);
  await evaluator.apply('RecordFactorEvaluation', abA);
  await evaluator.apply('RecordFactorEvaluation', abB);
  await evaluator.apply('RecordFactorEvaluation', baB);
  await evaluator.apply('RecordFactorEvaluation', baA);
  const [abFvDoc, baFvDoc, abFDoc, baFDoc] = await Promise.all([
    research.query({ type: 'FactorVersion', where: { factorVersionId: t4AbFv.factorVersionId }, limit: 5 }).then((r) => r.items[0]),
    research.query({ type: 'FactorVersion', where: { factorVersionId: t4BaFv.factorVersionId }, limit: 5 }).then((r) => r.items[0]),
    research.query({ type: 'Factor', where: { factorId: t4AbFactor.factorId }, limit: 5 }).then((r) => r.items[0]),
    research.query({ type: 'Factor', where: { factorId: t4BaFactor.factorId }, limit: 5 }).then((r) => r.items[0]),
  ]);
  assert.equal(abFvDoc.properties.lifecycleState, baFvDoc.properties.lifecycleState);
  assert.equal(abFvDoc.properties.failureDirectiveRef, baFvDoc.properties.failureDirectiveRef);
  assert.equal(abFvDoc.properties.failureRationale, baFvDoc.properties.failureRationale);
  assert.deepEqual(abFvDoc.properties.evaluationReportRefs, baFvDoc.properties.evaluationReportRefs);
  assert.equal(abFvDoc.properties.evaluationLedgerJson, baFvDoc.properties.evaluationLedgerJson);
  assert.equal(abFDoc.properties.status, baFDoc.properties.status);
  assert.equal(abFDoc.properties.falsifyingEvaluationRef, baFDoc.properties.falsifyingEvaluationRef);
  assert.equal(abFDoc.properties.falsifyingDirectiveRef, baFDoc.properties.falsifyingDirectiveRef);
  assert.equal(abFDoc.properties.statusLedgerJson, baFDoc.properties.statusLedgerJson);

  // Thread 5 live Docker E2E: Unscoped FactorVersion (studyRef omitted) must be excluded from unrelated studyId queries!
  const rawOiZ = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_oi_ret_24h');
  const t5FactorPayload = buildR28FactorPayload(rawOiZ, {
    factorId: 'gov:factor:r28_xs_perp:pr151_t5_unscoped',
    knownAt: FACTOR_KNOWN_AT_BASELINE,
  });
  const t5FvPayload = buildR28FactorVersionPayload(rawOiZ, {
    factorId: t5FactorPayload.factorId,
    factorVersionId: 'gov:factor-version:pr151_t5_unscoped:1.0.0',
    version: '1.0.0',
    splitRef: innerDevSplitId,
    // studyRef intentionally omitted -> unscoped version
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/t5_unscoped.npz',
    featureMatrixDigest: featureMatrixDigestV1,
    knownAt: KNOWN_AT_BASELINE,
  });
  await research.apply('RegisterFactor', t5FactorPayload);
  await research.apply('RegisterFactorVersion', t5FvPayload);
  const t5NegEmpty = await research.call('QueryModelFactorLineage', {
    asOf: T_PR151_SEP5,
    factorId: t5FactorPayload.factorId,
    studyId: 'gov:study:pr151-unrelated-empty',
  });
  assert.equal(t5NegEmpty.summary.matchedFactorCount, 0, 'Thread 5 live Neg 1: unscoped version with 0 consumers must not match unrelated studyId');
  assert.equal(t5NegEmpty.summary.matchedVersionCount, 0);
  assert.equal(t5NegEmpty.summary.matchedConsumerCount, 0);
  await research.apply('RecordModelFactorConsumption', buildR28ModelConsumptionPayload({
    factorVersionId: t5FvPayload.factorVersionId,
    consumerKind: 'ModelArtifact',
    consumerId: 'res:model:pr151-t5-study-match',
    modelFamily: 'lightgbm_3seed',
    armName: 'arm1_lgbm_xs_3seed',
    artifactUri: 'foundry://artifacts/r28/pr151/t5_study_a.json',
    artifactDigest: lgbmArtifactDigest,
    studyRef: studyId,
    consumedFeatureNames: rawOiZ.derivedFeatures,
    recordedAt: T_PR151_SEP2,
  }));
  const t5NegWrongStudy = await research.call('QueryModelFactorLineage', {
    asOf: T_PR151_SEP5,
    factorId: t5FactorPayload.factorId,
    studyId: pr151OtherStudyId,
  });
  assert.equal(t5NegWrongStudy.summary.matchedFactorCount, 0, 'Thread 5 live Neg 2: unscoped version consumed only by studyA must return 0 for studyB');
  assert.equal(t5NegWrongStudy.summary.matchedVersionCount, 0);
  assert.equal(t5NegWrongStudy.summary.matchedConsumerCount, 0);
  const t5PosRightStudy = await research.call('QueryModelFactorLineage', {
    asOf: T_PR151_SEP5,
    factorId: t5FactorPayload.factorId,
    studyId,
  });
  assert.equal(t5PosRightStudy.summary.matchedFactorCount, 1, 'Thread 5 live Pos: unscoped version consumed by studyA must match exact 1 factor/version/consumer');
  assert.equal(t5PosRightStudy.summary.matchedVersionCount, 1);
  assert.equal(t5PosRightStudy.summary.matchedConsumerCount, 1);
  assert.equal(t5PosRightStudy.consumers[0].studyRef, studyId);

  // 5i. PR #151 Final Polish Live Docker E2E: Deterministic FactorLatestVersion & Factor.latestVersionRef chronology
  //     (newer-first then older, same-timestamp [vA,vB] vs [vB,vA], idempotent replay of both v2 & v1, and privileged operator zero MAC taint!)
  const rawRet24h = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_24h');
  const rawRet72h = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_72h');
  const rawRet168h = inventory.rawFactors.find((f) => f.canonicalSlug === 'r28_ret_168h');
  const polishMatrixDigestV2 = sha256HexBoundary('p2:pr151:final-polish:latest-v2');
  const polishMatrixDigestV1 = sha256HexBoundary('p2:pr151:final-polish:latest-v1');
  const polishMatrixDigestA = sha256HexBoundary('p2:pr151:final-polish:samets-a');
  const polishMatrixDigestB = sha256HexBoundary('p2:pr151:final-polish:samets-b');

  // (1) Newer-first then older via privileged operator alongside synthetic marked rows (zero MAC taint!)
  const latChronFactor = buildR28FactorPayload(rawRet24h, {
    factorId: 'gov:factor:r28_xs_perp:pr151_polish_latest_chron',
    knownAt: FACTOR_KNOWN_AT_BASELINE,
  });
  const latChronV2 = buildR28FactorVersionPayload(rawRet24h, {
    factorId: latChronFactor.factorId,
    factorVersionId: 'gov:factor-version:pr151_polish_latest_chron:2.0.0',
    version: '2.0.0',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/polish_chron_v2.npz',
    featureMatrixDigest: polishMatrixDigestV2,
    knownAt: T_PR151_SEP4,
    createdAt: T_PR151_SEP4,
  });
  const latChronV1 = buildR28FactorVersionPayload(rawRet24h, {
    factorId: latChronFactor.factorId,
    factorVersionId: 'gov:factor-version:pr151_polish_latest_chron:1.0.0',
    version: '1.0.0',
    splitRef: innerDevSplitId,
    studyRef: studyId,
    codeDigest: liveWorkerSha256,
    featureMatrixRef: 'foundry://artifacts/r28/pr151/polish_chron_v1.npz',
    featureMatrixDigest: polishMatrixDigestV1,
    knownAt: T_PR151_SEP2,
    createdAt: T_PR151_SEP2,
  });
  await operator.apply('RegisterFactor', latChronFactor);
  await operator.apply('RegisterFactorVersion', latChronV2);
  const fChronDocAfterV2 = (await research.query({ type: 'Factor', where: { factorId: latChronFactor.factorId }, limit: 5 })).items[0];
  await operator.apply('RegisterFactorVersion', latChronV1);
  // research-agent reads operator-written Factor & direct FactorLatestVersion edge cleanly (proving ZERO MAC taint!)
  const fChronDocAfterV1 = (await research.query({ type: 'Factor', where: { factorId: latChronFactor.factorId }, limit: 5 })).items[0];
  const fChronLatestLinks = await research.linked({ type: 'Factor', id: latChronFactor.factorId }, 'latestVersion', 'FactorVersion');
  assert.equal(fChronDocAfterV1.properties.latestVersionRef, latChronV2.factorVersionId, 'Final polish live: out-of-order older v1 must NOT regress Factor.latestVersionRef');
  assert.equal(fChronDocAfterV1.revision, fChronDocAfterV2.revision, 'Final polish live: out-of-order older v1 must NOT bump Factor revision');
  assert.deepEqual(fChronLatestLinks.map((x) => x.ref.id), [latChronV2.factorVersionId], 'Final polish live: direct FactorLatestVersion edge must link ONLY [v2]');
  const qPolishT3 = await research.call('QueryFactorAssets', { asOf: T_PR151_SEP3, factorId: latChronFactor.factorId });
  const qPolishT5 = await research.call('QueryFactorAssets', { asOf: T_PR151_SEP5, factorId: latChronFactor.factorId });
  assert.equal(qPolishT3.factors[0].latestVersionRef, latChronV1.factorVersionId, 'Final polish live: PIT asOf=Sep 3 returns v1 as latestVersionRef');
  assert.equal(qPolishT3.factors[0].versions.length, 1);
  assert.equal(qPolishT5.factors[0].latestVersionRef, latChronV2.factorVersionId, 'Final polish live: PIT asOf=Sep 5 returns v2 matching direct read');
  assert.equal(qPolishT5.factors[0].versions.length, 2);

  // (2) Idempotent replay of BOTH v2 (latest) and v1 (out-of-order older): 0 revision bump on BOTH FactorVersion and Factor!
  const v2DocPre = (await research.query({ type: 'FactorVersion', where: { factorVersionId: latChronV2.factorVersionId }, limit: 5 })).items[0];
  const v1DocPre = (await research.query({ type: 'FactorVersion', where: { factorVersionId: latChronV1.factorVersionId }, limit: 5 })).items[0];
  await operator.apply('RegisterFactorVersion', latChronV2);
  await operator.apply('RegisterFactorVersion', latChronV1);
  const v2DocPost = (await research.query({ type: 'FactorVersion', where: { factorVersionId: latChronV2.factorVersionId }, limit: 5 })).items[0];
  const v1DocPost = (await research.query({ type: 'FactorVersion', where: { factorVersionId: latChronV1.factorVersionId }, limit: 5 })).items[0];
  const fChronDocPost = (await research.query({ type: 'Factor', where: { factorId: latChronFactor.factorId }, limit: 5 })).items[0];
  const fChronLinksPost = await research.linked({ type: 'Factor', id: latChronFactor.factorId }, 'latestVersion', 'FactorVersion');
  assert.equal(v2DocPost.revision, v2DocPre.revision, 'Final polish live: v2 replay must not bump FactorVersion revision');
  assert.equal(v1DocPost.revision, v1DocPre.revision, 'Final polish live: v1 replay must not bump FactorVersion revision');
  assert.equal(fChronDocPost.revision, fChronDocAfterV1.revision, 'Final polish live: replays must not bump Factor revision');
  assert.deepEqual(fChronLinksPost.map((x) => x.ref.id), [latChronV2.factorVersionId]);

  // (3) Same-timestamp both orders ([vA,vB] vs [vB,vA]) on two isolated factors -> identical latestVersionRef, direct edge, and QueryFactorAssets!
  const latAbFactor = buildR28FactorPayload(rawRet72h, { factorId: 'gov:factor:r28_xs_perp:pr151_polish_st_ab', knownAt: FACTOR_KNOWN_AT_BASELINE });
  const latBaFactor = buildR28FactorPayload(rawRet168h, { factorId: 'gov:factor:r28_xs_perp:pr151_polish_st_ba', knownAt: FACTOR_KNOWN_AT_BASELINE });
  const mkSameTsVersions = (rawF, factorId, slugPrefix) => [
    buildR28FactorVersionPayload(rawF, {
      factorId, factorVersionId: `gov:factor-version:${slugPrefix}:1.0.0-a`, version: '1.0.0-a',
      splitRef: innerDevSplitId, studyRef: studyId, codeDigest: liveWorkerSha256,
      featureMatrixRef: `foundry://artifacts/r28/pr151/${slugPrefix}_a.npz`, featureMatrixDigest: polishMatrixDigestA,
      knownAt: T_PR151_SEP4, createdAt: T_PR151_SEP4,
    }),
    buildR28FactorVersionPayload(rawF, {
      factorId, factorVersionId: `gov:factor-version:${slugPrefix}:1.0.0-b`, version: '1.0.0-b',
      splitRef: innerDevSplitId, studyRef: studyId, codeDigest: liveWorkerSha256,
      featureMatrixRef: `foundry://artifacts/r28/pr151/${slugPrefix}_b.npz`, featureMatrixDigest: polishMatrixDigestB,
      knownAt: T_PR151_SEP4, createdAt: T_PR151_SEP4,
    }),
  ];
  const [latAbA, latAbB] = mkSameTsVersions(rawRet72h, latAbFactor.factorId, 'pr151_polish_st_ab');
  const [latBaA, latBaB] = mkSameTsVersions(rawRet168h, latBaFactor.factorId, 'pr151_polish_st_ba');
  await research.apply('RegisterFactor', latAbFactor);
  await research.apply('RegisterFactor', latBaFactor);
  await research.apply('RegisterFactorVersion', latAbA);
  await research.apply('RegisterFactorVersion', latAbB);
  await research.apply('RegisterFactorVersion', latBaB);
  await research.apply('RegisterFactorVersion', latBaA);
  const [latAbDoc, latBaDoc, latAbEdge, latBaEdge, latAbQuery, latBaQuery] = await Promise.all([
    research.query({ type: 'Factor', where: { factorId: latAbFactor.factorId }, limit: 5 }).then((r) => r.items[0]),
    research.query({ type: 'Factor', where: { factorId: latBaFactor.factorId }, limit: 5 }).then((r) => r.items[0]),
    research.linked({ type: 'Factor', id: latAbFactor.factorId }, 'latestVersion', 'FactorVersion'),
    research.linked({ type: 'Factor', id: latBaFactor.factorId }, 'latestVersion', 'FactorVersion'),
    research.call('QueryFactorAssets', { asOf: T_PR151_SEP5, factorId: latAbFactor.factorId }),
    research.call('QueryFactorAssets', { asOf: T_PR151_SEP5, factorId: latBaFactor.factorId }),
  ]);
  assert.equal(latAbDoc.properties.latestVersionRef, latAbB.factorVersionId);
  assert.equal(latBaDoc.properties.latestVersionRef, latBaB.factorVersionId);
  assert.deepEqual(latAbEdge.map((x) => x.ref.id), [latAbB.factorVersionId]);
  assert.deepEqual(latBaEdge.map((x) => x.ref.id), [latBaB.factorVersionId]);
  assert.equal(latAbQuery.factors[0].latestVersionRef, latAbB.factorVersionId);
  assert.equal(latBaQuery.factors[0].latestVersionRef, latBaB.factorVersionId);
  assert.deepEqual(latAbQuery.factors[0].versions.map((v) => v.version), ['1.0.0-a', '1.0.0-b']);
  assert.deepEqual(latBaQuery.factors[0].versions.map((v) => v.version), ['1.0.0-a', '1.0.0-b']);

  return {
    schema: 'monday.v3.p2_r28_factor_assets_proof.v1',
    executedAt: new Date().toISOString(),
    historicalFacts: {
      workerPath: inventory.source.workerPath,
      workerSha256PreP2: inventory.source.workerSha256PreP2,
      workerSha256PostP2: liveWorkerSha256,
      pinnedDatasetGcsUri: inventory.datasetContract.pinnedGcsUri,
      pinnedDatasetSha256: inventory.datasetContract.pinnedDatasetSha256,
      sealedHoldoutFromUtc: inventory.datasetContract.sealedHoldoutFromUtc,
      auditedCounts: inventory.counts,
      auditedHorizons: inventory.horizonAndSplitMapping.targetForwardHorizons,
      auditedPurgeGapHours: inventory.horizonAndSplitMapping.purgeGapHours,
      auditedDiscrepancies: inventory.discrepancies,
      honestArtifactGaps: [
        'Stage 2A metadata-only audit confirmed NO pre-sliced strictly non-sealed R28 Bybit 1h dataset shard exists on GCS or locally; the only R28 dataset (`gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz`, 3,430,825 bytes) is a monolithic 2026-06-01..2026-12-01 archive overlapping protected October/November windows and R28 walk-forward OOS months (2026-09, 2026-10, 2026-11).',
        'Under compliance redlines, ZERO restricted/monolithic files were downloaded, ZERO fake market data or real performance metrics were fabricated, and ZERO paid cloud GPUs were provisioned.',
        'All isolated Docker E2E EvaluationReport metrics and matrix/model digests below are explicitly labeled `syntheticIsolatedContractFixtures` proving V3 schema/guard/MAC/PIT/immutability/lineage contracts against real audited R28 code definitions and live worker `codeDigest`.',
      ],
    },
    complianceBlockerReport: {
      case: 'Case B',
      status: 'blocked_no_compliant_pre_sliced_r28_shard',
      auditedAtUtc: '2026-12-25T16:40:00.000Z',
      zeroRestrictedDataBytesDownloaded: true,
      liveMondayV3Audit: {
        host: 'monday-control-plane-gcp (asia-northeast1-b, loopback 127.0.0.1:4780)',
        ontology: 'MondayV3',
        readOnlyVerified: true,
        zeroSealedContentRowsRead: true,
        health: {
          status: 'ok',
          backend: 'postgres',
          sourceCommit: '4fa6baee453764a87130efa9c8b9ed0a980c8993',
          ontologyRelease: 'ee88fbf7c12fcd3e2aa2ce73ee61c3b63efcd673cfc58c10b8484b25731c28f9',
          definitionDigest: '42f706b4323d6e7123b2d4f789b54cdfe6198878d4f7e31b97892912e4bf5b7c',
          implementationDigest: 'f0921250e26b69bc33a40a84b0bcb858a958448ffa01731eabcf2f5dc46210e2',
        },
        liveValidationSplitCounts: {
          totalOnLiveMondayV3: 29,
          unmarkedResearchVisible: 20,
          markedWindowMetadataOnly: 9,
          publishedProtectedWindowBoundaryProjections: 0,
          r28StudiesOnLiveMondayV3: 0,
          totalStudiesOnLiveMondayV3: 17,
        },
        note: 'All 29 live MondayV3 ValidationSplits currently have datasetFamily=null, so every protected window applies globally across all dataset families under V3 fail-closed containment.',
      },
      protectedWindowsAudit: [
        { splitId: 'src:research:split:oi-vol:validation', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'validation', marking: null, datasetFamily: null, rangeFrom: '2026-09-01T00:00:00.000Z', rangeTo: '2026-10-31T23:59:59.000Z' },
        { splitId: 'r28-wf-fold1-oos-2026-09', source: 'research-pipeline/pipeline_worker_r28_xs_dl_foundry.py:78', role: 'walk_forward_oos', marking: null, datasetFamily: R28_DATASET_FAMILY, rangeFrom: '2026-09-01T00:00:00.000Z', rangeTo: '2026-10-01T00:00:00.000Z' },
        { splitId: 'src:split:r31-val-30d-oct', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'validation', marking: 'FOLD_VALIDATION', datasetFamily: null, rangeFrom: '2026-09-30T00:00:00.000Z', rangeTo: '2026-10-31T00:00:00.000Z' },
        { splitId: 'r28-wf-fold2-oos-2026-10', source: 'research-pipeline/pipeline_worker_r28_xs_dl_foundry.py:79', role: 'walk_forward_oos', marking: null, datasetFamily: R28_DATASET_FAMILY, rangeFrom: '2026-10-01T00:00:00.000Z', rangeTo: '2026-11-01T00:00:00.000Z' },
        { splitId: 'src:research:split:oi-vol:holdout', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'holdout', marking: null, datasetFamily: null, rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-30T23:59:59.000Z' },
        { splitId: 'src:split:r31-oos-30d-nov', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'inner_dev', marking: 'FOLD_VALIDATION', datasetFamily: null, rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-30T22:55:00.000Z' },
        { splitId: 'r28-wf-fold3-oos-2026-11', source: 'research-pipeline/pipeline_worker_r28_xs_dl_foundry.py:80', role: 'walk_forward_oos', marking: null, datasetFamily: R28_DATASET_FAMILY, rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-12-01T00:00:00.000Z' },
        { splitId: 'src:split:r31-inner-dev-dec1-7', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'inner_dev', marking: 'FOLD_VALIDATION', datasetFamily: null, rangeFrom: '2026-12-01T00:00:00.000Z', rangeTo: '2026-12-07T14:00:00.000Z' },
        { splitId: 'src:research:split:r30-l2:val', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'validation', marking: null, datasetFamily: null, rangeFrom: '2026-12-06T01:00:00.000Z', rangeTo: '2026-12-06T23:59:59.000Z' },
        { splitId: 'src:research:split:r30-l2:inner-dev', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'validation', marking: null, datasetFamily: null, rangeFrom: '2026-12-07T01:00:00.000Z', rangeTo: '2026-12-07T23:59:59.000Z' },
        { splitId: 'gov:split:dec-2026-sealed-holdout', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'holdout', marking: 'SEALED_HOLDOUT', datasetFamily: null, rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T23:59:59.000Z' },
        { splitId: 'src:split:r31-sealed-holdout-dec08-15', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'holdout', marking: 'SEALED_HOLDOUT', datasetFamily: null, rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T04:00:00.000Z' },
        { splitId: 'src:research:split:r30-l2:holdout', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'holdout', marking: null, datasetFamily: null, rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z' },
        { splitId: 'src:research:split:r30-ofp:holdout', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'holdout', marking: null, datasetFamily: null, rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z' },
        { splitId: 'src:split:r28-sealed-holdout-from-2026-12-08', source: 'research-pipeline/pipeline_worker_r28_xs_dl_foundry.py:59', role: 'sealed_holdout', marking: 'SEALED_HOLDOUT', datasetFamily: R28_DATASET_FAMILY, rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z' },
        { splitId: 'src:split:funding-outerloop-20261223t063011z..20261225t014602z:sealed-holdout', source: 'live-monday-v3 (monday-control-plane-gcp)', role: 'sealed_holdout', marking: 'SEALED_HOLDOUT', datasetFamily: null, rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-25T01:43:49.109Z' },
      ],
      authoritativeEvaluatorAndCollectorAudit: {
        exposesDateSlicedNonSealedR28Bybit1hExport: false,
        checkedComponents: [
          { component: 'proerror77/monday:rust_hft/research-core/', finding: 'Legacy CEX offline research/materializer/DuckDB crates retired under ADR-0006; retains only deterministic schemas (manifest, factor-dsl, cex-input). No date-sliced R28 exporter.' },
          { component: 'proerror77/monday:rust_hft/tools/collector/src/bin/', finding: 'Contains only Binance fee/USD-M reference collectors, Bybit options archiver, and Polymarket/NBA tools. Zero Bybit linear perpetual 1h OHLCV+OI+funding+premium date-sliced exporter.' },
          { component: 'proerror77/monday:rust_hft/tools/foundry-seam/src/bin/', finding: 'Contains only monday-bundle-sign, monday-executor, monday-export-manifests. Zero market-data slicer.' },
          { component: 'proerror77/monday:python/xs_multi_alpha/market_data.py', finding: 'Live Bybit V5 / Binance public REST client for live closed UTC days only; not an authoritative pre-2026-09 R28 1h archive slicer.' },
          { component: 'monday-market-collector-gcp (monday-market-collector.service)', finding: 'Live Rust multi_stream_collector writing gs://monday-oi-research-2026/market_raw/YYYY-MM-DD/*.ndjson.gz starting ONLY 2026-12-01T16:00:00Z (100% inside live MondayV3 Dec protected windows; tick streams, not pre-2026-09 1h bars).' },
          { component: 'monday-control-plane-gcp systemd services', finding: 'Runs monday-async-backtest-worker (Dec 17+ funding_lake only), monday-compute-scorer, monday-colab-worker, monday-executor. Zero Bybit 1h date-sliced read-only export service; /var/lib/monday-foundry/ is 0700 Permission denied.' },
        ],
      },
      checkedGcsObjects: [
        { uri: 'gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz', sizeBytes: 3430825, sha256FromMeta: '955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03', dateSpanUtc: ['2026-06-01T00:00:00Z', '2026-12-01T00:00:00Z'], downloaded: false, exclusionReason: 'excluded_monolithic_overlaps_protected_window: single monolithic .npz spans 2026-06-01..2026-12-01, directly containing live MondayV3 protected windows src:research:split:oi-vol:validation (Sep-Oct), src:split:r31-val-30d-oct (Oct FOLD_VALIDATION), src:research:split:oi-vol:holdout (Nov holdout), src:split:r31-oos-30d-nov (Nov FOLD_VALIDATION), and R28 OOS folds 2026-09/2026-10/2026-11' },
        { uri: 'gs://monday-oi-research-2026/foundry-models/monday-xs-dl-4h/04e5b567fadfc37eed88f9d7c5c71b33a68ae5d46ac5486c735d15e30bd5cdfb.tar.gz', sizeBytes: 1321295, createdUtc: '2026-12-16T03:25:44Z', downloaded: false, exclusionReason: 'excluded_historical_bundle_trained_on_monolithic_nov_window_unverified_provenance: frozen model tarball trained/validated across 2026-06-01..2026-12-01 (including Nov OOS), not a pre-sliced non-sealed feature shard, and 0 R28 Studies exist on live MondayV3' },
        { uri: 'gs://monday-oi-research-2026/rsi-r3-wick-180d/bybit_1m_183d_48sym.npz', sizeBytes: 118616157, dateSpanUtc: ['2026-06-01T00:00:00Z', '2026-12-01T00:00:00Z'], downloaded: false, exclusionReason: 'excluded_monolithic_overlaps_protected_window: 1m monolithic dataset spanning Sep/Oct/Nov protected windows' },
        { uri: 'gs://monday-oi-research-2026/cross-cycle-24m/xs_macro_panel_24m.npz', sizeBytes: 127261538, dateSpanUtc: ['2024-12..2026-12'], downloaded: false, exclusionReason: 'excluded_monolithic_overlaps_protected_window: monolithic 24m archive overlapping Sep/Oct/Nov/Dec protected windows' },
        { uri: 'gs://monday-oi-research-2026/cross-cycle-24m/squeeze_monster_24m.npz', sizeBytes: 69966808, dateSpanUtc: ['2024-12..2026-12'], downloaded: false, exclusionReason: 'excluded_monolithic_overlaps_protected_window: monolithic 24m archive overlapping Sep/Oct/Nov/Dec protected windows' },
        { uri: 'gs://monday-oi-research-2026/oi-vol-study-pit-v2/panel/aligned_5m_panel.parquet', sizeBytes: 148086737, dateSpanUtc: ['2026-07-23', '2026-11-30'], downloaded: false, exclusionReason: 'excluded_monolithic_overlaps_protected_window: includes Nov 2026 holdout (2026-11-01..2026-11-30) and is Binance 5m schema, not R28 Bybit 1h schema' },
        { uri: 'gs://monday-oi-research-2026/oi-vol-study-pit-v2/dev/dev_pre_holdout.seqbin.gz', sizeBytes: 141146907, dateSpanUtc: ['2026-08-01', '2026-10-31'], downloaded: false, exclusionReason: 'excluded_wrong_schema_and_overlaps_fold_validation: Binance 5m 22-channel seqbin incompatible with R28 36-symbol 1h inputs and overlaps live MondayV3 src:research:split:oi-vol:validation & src:split:r31-val-30d-oct' },
        { uri: 'gs://monday-oi-research-2026/market_raw/2026-12-01..2026-12-25/', sizeBytes: 739423364068, dateSpanUtc: ['2026-12-01T16:00:00Z', '2026-12-25T23:59:59Z'], downloaded: false, exclusionReason: 'excluded_overlaps_dec_protected_windows_and_wrong_schema: 100% inside live MondayV3 Dec protected/FOLD_VALIDATION/SEALED_HOLDOUT windows' },
        { uri: 'gs://monday-oi-research-2026/funding_lake/2026-12-17..2026-12-25.ndjson.gz', sizeBytes: 388727085, dateSpanUtc: ['2026-12-17T17:09:39Z', '2026-12-25T15:11:33Z'], downloaded: false, exclusionReason: 'excluded_wrong_schema_and_overlaps_funding_protected_windows: funding-only lake lacking R28 OHLCV/OI/premium 1h bars and overlapping live MondayV3 funding sealed_holdout windows' },
        { uri: 'gs://monday-oi-research-2026/microstructure-dl-v1/bybit_bn_micro_*_5s_5d_36sym*.npz', sizeBytes: 304973527, dateSpanUtc: ['2026-12 (5d 5s window)'], downloaded: false, exclusionReason: 'excluded_wrong_schema_and_dec_window: 5-second microstructure arrays in Dec window, incompatible with R28 1h 168h-lookback factors' },
        { uri: 'gs://monday-oi-research-2026/rsi-r7-sealed-1207/, rsi-r23-sealed-1208-1215/, rsi-r37-sealed-holdout-final/', sizeBytes: null, dateSpanUtc: ['2026-12-01..'], downloaded: false, exclusionReason: 'excluded_sealed_holdout_readonly_tier: never listed or accessed' },
      ],
      checkedLocalPaths: [
        { path: 'monday-control-plane-gcp MondayV3 (live GCP 127.0.0.1:4780, read-only)', result: 'Direct live MondayV3 audit: 29 ValidationSplits (20 unmarked + 9 marked window-metadata-only, all datasetFamily=null), 17 Studies (0 R28 Studies), 0 published ProtectedWindowBoundary projections.' },
        { path: '/tmp/mon-90864c4b/', result: 'Contains only Dec 20-25 funding_lake outerloop JSON/splits; zero R28 Bybit 1h data.' },
        { path: '~/.config/monday/market-snapshots/', result: 'Contains only 2026-12-15 live Foundry market ontology metadata snapshots; zero R28 OHLCV/OI panel data.' },
        { path: '~/.cache/ and /tmp/', result: 'Zero cached Bybit 1h / R28 .npz files present locally.' },
        { path: 'research-pipeline/', result: 'Contains R28 worker source & factor lineage scripts only; zero local R28 market data shards.' },
      ],
      exactComplianceBlocker: 'No authorized pre-sliced non-sealed Bybit 1h 36-symbol shard exists in GCS, on local disk, or via Monday existing authoritative evaluator/collector services without downloading monolithic `bybit_1h_oi_funding_183d_36sym.npz` (2026-06-01..2026-12-01), which embeds live MondayV3 protected windows starting 2026-09-01T00:00:00.000Z.',
      minimumRequiredPermissions: [
        'Authorized offline/evaluator data-slicing job with read access to raw historical archive and write access to a dedicated non-sealed GCS prefix (research worker requires only read-only `storage.objects.get` on that pre-sliced prefix).',
        '`independent-evaluator` permission on live `MondayV3` to publish an unexpired `ProtectedWindowBoundary` projection for `monday.bybit_1h_oi_funding_183d.v1` enumerating all live Sep/Oct/Nov/Dec protected windows.',
      ],
      minimumRequiredInputSpecification: {
        earliestLiveMondayV3ProtectedWindowStartUtc: '2026-09-01T00:00:00.000Z',
        earliestProtectedWindowSplitId: 'src:research:split:oi-vol:validation',
        reservedPurgeGapHours: 24,
        reservedMaxForwardLabelHorizonHours: 24,
        totalReservedMarginBeforeProtectedWindowHours: 48,
        shardDataStartUtc: '2026-06-01T00:00:00.000Z',
        maxShardDataTsUtc: '2026-08-31T00:00:00.000Z',
        maxDecisionBarTsUtc: '2026-08-30T00:00:00.000Z',
        barInterval: '1h',
        requiredSymbolsCount: 36,
        anchorSymbolIndex0: 'BTCUSDT',
        requiredArrays: ['open', 'high', 'low', 'close', 'volume', 'turnover', 'open_interest', 'funding_last', 'funding_bar', 'premium'],
        requiredManifestFields: ['datasetFamily', 'shardUri', 'sha256', 'tMinUtc', 'tMaxUtc', 'maxDecisionBarUtc', 'purgeGapHours', 'maxForwardHorizonHours', 'symbols'],
      },
    },
    syntheticIsolatedContractFixtures: {
      note: 'STRICTLY SYNTHETIC ISOLATED DOCKER CONTRACT FIXTURES — NOT REAL R28 MARKET PERFORMANCE METRICS. Anchored to real audited R28 code definitions and live worker codeDigest.',
      datasetFamily: R28_DATASET_FAMILY,
      studyId,
      trainSplitId,
      innerDevSplitId,
      asOfBaseline: AS_OF_BASELINE,
      asOfLater: AS_OF_LATER,
    },
    positiveFlowReadback: {
      factors: [
        { factorId: factorRet4hPayload.factorId, canonicalDefinitionDigest: factorRet4hPayload.canonicalDefinitionDigest, expressionKind: fvRet4hV1Payload.expressionKind },
        { factorId: factorOiPayload.factorId, canonicalDefinitionDigest: factorOiPayload.canonicalDefinitionDigest, expressionKind: fvOiV1Payload.expressionKind },
        { factorId: opFactorPremPayload.factorId, canonicalDefinitionDigest: opFactorPremPayload.canonicalDefinitionDigest, expressionKind: opFvPremPayload.expressionKind },
      ],
      factorVersions: [
        { factorVersionId: fvRet4hV1Payload.factorVersionId, immutabilityDigest: fvRet4hV1Payload.immutabilityDigest, lifecycleStateAtBaseline: 'evaluated_supported' },
        { factorVersionId: fvRet4hFalsifiedPayload.factorVersionId, immutabilityDigest: fvRet4hFalsifiedPayload.immutabilityDigest, lifecycleStateAtBaseline: 'falsified_retained' },
        { factorVersionId: fvOiV1Payload.factorVersionId, immutabilityDigest: fvOiV1Payload.immutabilityDigest, lifecycleStateAtBaseline: 'registered' },
      ],
      evaluationReports: [supportedReportId, falsifiedReportId],
      failureDirectiveId,
      crossModelConsumers: [
        { consumerId: lgbmArtifactConsumerId, modelFamily: 'lightgbm_3seed', playbookProgramId: lgbmProgramId, artifactDigest: lgbmArtifactDigest },
        { consumerId: xstfmArtifactConsumerId, modelFamily: 'xs_asset_transformer_3seed', playbookProgramId: xstfmProgramId, artifactDigest: xstfmArtifactDigest },
      ],
      idempotency: {
        factorRevisionUnchanged: factorAfterReplay.revision === factorBeforeReplay.revision,
        factorVersionRevisionUnchanged: fvAfterReplay.revision === fvBeforeReplay.revision,
      },
      forwardQuerySummaryAtBaseline: forwardResearchBase.summary,
      reverseLgbmLineage: reverseLgbmBase.summary,
      reverseXstfmLineage: reverseXstfmBase.summary,
      reverseProgramLineage: reverseProgBase.summary,
    },
    negativeTestsProof: {
      versionMutationBlocked409AndBitForBitUntouched: true,
      brokenLineageBlocked409: {
        missingFactorRef: true,
        mismatchedDatasetFamily: true,
        strategyConfigInExpressionAst: true,
        invalidSha256Digest: true,
        inlineRawMatrixPayload: true,
        inlineBase64ModelWeights: true,
        missingBoundaryProjection: true,
        sealedHoldoutSplitRef: true,
        expiredBoundaryProjection: true,
      },
      duplicateRegistrationBlocked409: {
        duplicateFactorDefinitionDifferentId: true,
        duplicateFactorVersionDifferentId: true,
      },
      unauthorizedPrincipalBlocked403: {
        tradingOpsRegisterFactorRejected: true,
        portfolioRiskRegisterFactorVersionRejected: true,
        researchAgentRecordFactorEvaluationRejected: true,
        researchAgentUpdateFactorStatusRejected: true,
      },
      pitAsOfAndMacInvariance: {
        researchAgentForwardRawJsonBitForBitIdentical: true,
        operatorForwardRawJsonBitForBitIdentical: true,
        researchAgentForwardAuditDeniedBitForBitIdentical: true,
        researchAgentReverseRawJsonBitForBitIdentical: true,
        operatorReverseRawJsonBitForBitIdentical: true,
        researchAgentReverseAuditDeniedBitForBitIdentical: true,
        malformedAndNullAsOfRejected: true,
        monotonicTimeTravelAtLaterAsOfVerified: true,
        operatorCleanWriteAlongsideMarkedRowsZeroMacTaint: true,
      },
      blindReviewRound1Regressions: {
        p0_1_factorStatusLedgerPitAll4VectorsVerified: true,
        p0_2_futureSealedAttestationNoTimingSideChannelVerified: true,
        p0_3_updateStatusHoldoutOverlapAndLeakScreeningVerified: true,
        p0_3_recordEvalLeakScreeningVerified: true,
        p0_3_operatorZeroTaintAll5WriteActionsVerified: true,
        p1_1_evalLedgerImmutabilityVerified: true,
        p1_1_invalidAndConflictingCreatedAtRejected409: true,
        p1_1_versionBeforeParentKnownAtRejected409: true,
        p1_1_consumptionReplayMetadataDriftRejected409: true,
        p1_2_recursiveConfigSeparationAndMixedMatrixVectorRejected409: true,
      },
      coordinatorRound2Regressions: {
        blocker1NoFabricatedFragmentOrStaleSha: true,
        blocker2ComplianceBlockerAuditComplete: true,
        blocker3NestedForbiddenKeys17to24Rejected409: true,
        blocker3BenignDepth25OverflowFailClosed409: true,
      },
      pr151CodexThreadRegressions: {
        thread2NoUnboundedFactorVersionFactorRelationVerified: true,
        thread3RepeatedFalsificationAtomicSingleLinkReplacementAndOperatorZeroTaintVerified: true,
        thread4OutOfOrderEvaluationNoRegressionAndReplayIdempotentVerified: true,
        thread4SameTimestampOrderIndependenceDeterminismVerified: true,
        thread5UnscopedVersionStudyIdLineageFilteringVerified: true,
      },
      pr151FinalPolishRegressions: {
        latestVersionChronologyNewerFirstThenOlderPreservedVerified: true,
        latestVersionChronologySameTimestampOrderIndependenceVerified: true,
        latestVersionChronologyIdempotentReplayZeroRevisionBumpVerified: true,
        latestVersionChronologyOperatorZeroMacTaintVerified: true,
      },
    },
  };
}
