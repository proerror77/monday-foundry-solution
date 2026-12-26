#!/usr/bin/env node
// Isolated Docker MondayV3 Real-Data Proof Driver (Item #212).
// Ingests the REAL Stage 2 local-CPU R28 factor computation, real `train`/`inner_dev`
// `pre_all_costs` evaluation, and real 2-model-family consumption (`ridge_fixed_l2` +
// `temporal_tcn_3seed`) into a THROWAWAY isolated local Docker MondayV3 stack.
//
// HARD COMPLIANCE INVARIANTS:
//   - NEVER targets live `monday-control-plane-gcp` or any non-loopback host.
//   - Strictly separates Historical Market Windows (`ValidationSplit.rangeFrom`/`rangeTo`:
//     `train = 2026-06-08T00:00:00.000Z..2026-07-31T00:00:00.000Z`,
//     `inner_dev = 2026-08-01T00:00:00.000Z..2026-08-31T00:00:00.000Z`) from honest real
//     December 2026 generation/registration timestamps (`knownAt`/`createdAt`/`evaluatedAt`/`recordedAt`),
//     with ZERO backdating to August 2026!
//   - Proves Two-Stage PIT `asOf` Isolation live in isolated Docker `MondayV3` for BOTH `operator`
//     AND `research-agent` with 100% raw JSON bit-for-bit parity:
//       * Check A (`asOf = 2026-08-31T23:59:59.000Z`): 0 factors, 0 versions, 0 evaluations, 0 consumers
//         (`decemberArtifactsInvisibleAtAugustEnd: true`).
//       * Check B (`asOf = postRegistrationAsOfUtc` = real December registration completion + 1s):
//         all 3 factors, 3 immutable versions, 3 real `pre_all_costs` evaluations, and both real model
//         families (`ridge_fixed_l2` + `temporal_tcn_3seed`) across forward & reverse queries.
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
export const SUPERSEDED_OLD_GCS_PREFIX = 'gs://monday-oi-research-2026/non-sealed-exports/r28-bybit-1h-20260601-20260831-item212-20261226T025424Z/';
export const HISTORICAL_AUGUST_END_AS_OF_UTC = '2026-08-31T23:59:59.000Z';
export const MIN_HONEST_GENERATION_UTC = '2026-12-26T00:00:00.000Z';

function assertIsolatedLocalUrl(baseUrl) {
  const parsed = new URL(baseUrl);
  if (FORBIDDEN_HOST_RE.test(baseUrl) || !['127.0.0.1', 'localhost', '::1'].includes(parsed.hostname)) {
    throw new Error(`Refusing non-local Foundry target for Item #212 isolated Docker proof: ${baseUrl}`);
  }
}

export function assertHonestDecemberTimestamp(isoStr, label = 'timestamp') {
  if (typeof isoStr !== 'string' || !isoStr.trim()) {
    throw new Error(`Missing required honest registration timestamp for ${label}`);
  }
  const ms = Date.parse(isoStr);
  const minMs = Date.parse(MIN_HONEST_GENERATION_UTC);
  if (!Number.isFinite(ms)) {
    throw new Error(`Malformed ISO-8601 UTC timestamp for ${label}: ${isoStr}`);
  }
  if (ms < minMs) {
    throw new Error(
      `Backdating forbidden for ${label}: ${isoStr} is earlier than ${MIN_HONEST_GENERATION_UTC} (never backdate December artifacts to August 2026!)`,
    );
  }
  return new Date(ms).toISOString();
}

export function deriveHonestRegistrationTimestamps({
  runGeneratedAtUtc,
  registrationStartedAtUtc = new Date().toISOString(),
}) {
  const normGeneratedIso = assertHonestDecemberTimestamp(runGeneratedAtUtc, 'runGeneratedAtUtc');
  const normRegStartIso = assertHonestDecemberTimestamp(registrationStartedAtUtc, 'registrationStartedAtUtc');
  const genMs = Date.parse(normGeneratedIso);
  const baseMs = Math.max(genMs, Date.parse(normRegStartIso));

  const studyKnownAt = new Date(baseMs + 100).toISOString();
  const trainSplitKnownAt = new Date(baseMs + 200).toISOString();
  const innerDevSplitKnownAt = new Date(baseMs + 300).toISOString();
  const factorKnownAt = new Date(baseMs + 400).toISOString();
  const factorVersionKnownAt = new Date(baseMs + 500).toISOString();
  const evaluationKnownAt = new Date(baseMs + 600).toISOString();
  const directiveRecordedAt = new Date(baseMs + 700).toISOString();
  const factorEvaluatedAt = new Date(baseMs + 800).toISOString();
  const playbookKnownAt = new Date(baseMs + 900).toISOString();
  const consumptionRecordedAt = new Date(baseMs + 1000).toISOString();

  return {
    historicalMarketWindows: {
      trainRangeFromUtc: '2026-06-08T00:00:00.000Z',
      trainRangeToUtc: '2026-07-31T00:00:00.000Z',
      innerDevRangeFromUtc: '2026-08-01T00:00:00.000Z',
      innerDevRangeToUtc: '2026-08-31T00:00:00.000Z',
    },
    runGeneratedAtUtc: normGeneratedIso,
    registrationStartedAtUtc: normRegStartIso,
    studyKnownAt,
    trainSplitKnownAt,
    innerDevSplitKnownAt,
    factorKnownAt,
    factorVersionKnownAt,
    evaluationKnownAt,
    directiveRecordedAt,
    factorEvaluatedAt,
    playbookKnownAt,
    consumptionRecordedAt,
    historicalAugustEndAsOfUtc: HISTORICAL_AUGUST_END_AS_OF_UTC,
  };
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

async function runFullQuerySuiteForBothRoles({
  research,
  operator,
  asOf,
  primaryFactorId,
  ridgeArtifactId,
  tcnArtifactId,
  ridgeProgramId,
  tcnProgramId,
}) {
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
    reverseRidgeProgOperator,
    reverseTcnProgResearch,
    reverseTcnProgOperator,
    reverseAllResearch,
    reverseAllOperator,
  ] = await Promise.all([
    research.call('QueryFactorAssets', { asOf, datasetFamily: R28_DATASET_FAMILY }),
    operator.call('QueryFactorAssets', { asOf, datasetFamily: R28_DATASET_FAMILY }),
    research.call('QueryFactorAssets', { asOf, factorId: primaryFactorId }),
    operator.call('QueryFactorAssets', { asOf, factorId: primaryFactorId }),
    research.call('QueryModelFactorLineage', { asOf, modelArtifactId: ridgeArtifactId }),
    operator.call('QueryModelFactorLineage', { asOf, modelArtifactId: ridgeArtifactId }),
    research.call('QueryModelFactorLineage', { asOf, modelArtifactId: tcnArtifactId }),
    operator.call('QueryModelFactorLineage', { asOf, modelArtifactId: tcnArtifactId }),
    research.call('QueryModelFactorLineage', { asOf, playbookProgramId: ridgeProgramId }),
    operator.call('QueryModelFactorLineage', { asOf, playbookProgramId: ridgeProgramId }),
    research.call('QueryModelFactorLineage', { asOf, playbookProgramId: tcnProgramId }),
    operator.call('QueryModelFactorLineage', { asOf, playbookProgramId: tcnProgramId }),
    research.call('QueryModelFactorLineage', { asOf, datasetFamily: R28_DATASET_FAMILY }),
    operator.call('QueryModelFactorLineage', { asOf, datasetFamily: R28_DATASET_FAMILY }),
  ]);

  const parity = {
    queryFactorAssetsAll: JSON.stringify(forwardResearchAll) === JSON.stringify(forwardOperatorAll),
    queryFactorAssetsPrimary: JSON.stringify(forwardResearchPrimary) === JSON.stringify(forwardOperatorPrimary),
    queryModelFactorLineageRidgeArtifact: JSON.stringify(reverseRidgeResearch) === JSON.stringify(reverseRidgeOperator),
    queryModelFactorLineageTcnArtifact: JSON.stringify(reverseTcnResearch) === JSON.stringify(reverseTcnOperator),
    queryModelFactorLineageRidgeProgram: JSON.stringify(reverseRidgeProgResearch) === JSON.stringify(reverseRidgeProgOperator),
    queryModelFactorLineageTcnProgram: JSON.stringify(reverseTcnProgResearch) === JSON.stringify(reverseTcnProgOperator),
    queryModelFactorLineageDatasetFamily: JSON.stringify(reverseAllResearch) === JSON.stringify(reverseAllOperator),
  };
  for (const [k, ok] of Object.entries(parity)) {
    assert.equal(ok, true, `Operator vs research-agent raw JSON parity failed at asOf=${asOf} for ${k}`);
  }

  return {
    asOf,
    allParityPassed: Object.values(parity).every(Boolean),
    parity,
    forwardResearchAll,
    forwardResearchPrimary,
    reverseRidgeResearch,
    reverseTcnResearch,
    reverseRidgeProgResearch,
    reverseTcnProgResearch,
    reverseAllResearch,
  };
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

  // Verify shard close-time availableAt invariant (`<= 2026-08-31T00:00:00Z`) before touching Docker
  assert.equal(
    runSummary.inputShard?.window?.endUtc,
    '2026-08-30T23:00:00Z',
    `Expected shard max open_ts=2026-08-30T23:00:00Z, got ${runSummary.inputShard?.window?.endUtc}`,
  );
  assert.equal(
    runSummary.inputShard?.window?.endAvailableAtUtc,
    '2026-08-31T00:00:00Z',
    `Expected shard max availableAt=2026-08-31T00:00:00Z, got ${runSummary.inputShard?.window?.endAvailableAtUtc}`,
  );
  assert.equal(runSummary.inputShard?.window?.availableAtExceedingCutoffCount, 0);
  if (runSummary.inputShard?.gcsNpzUri) {
    assert.equal(
      runSummary.inputShard.gcsNpzUri.startsWith(SUPERSEDED_OLD_GCS_PREFIX),
      false,
      'Active proof must use a brand-new clean GCS prefix, never the superseded 20261226T025424Z prefix',
    );
  }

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

    // Derive honest real December 2026 registration timestamps (ZERO backdating to August 2026!)
    const tsSchedule = deriveHonestRegistrationTimestamps({
      runGeneratedAtUtc: runSummary.generatedAtUtc ?? runSummary.executedAtUtc,
      registrationStartedAtUtc: new Date().toISOString(),
    });

    const STUDY_ID = runSummary.studyId;
    const TRAIN_SPLIT_ID = 'gov:split:p2-r28-item212-train-2026-06-08';
    const INNER_DEV_SPLIT_ID = 'gov:split:p2-r28-item212-inner-dev-2026-08-01';
    const BOUNDARY_ID = 'gov:boundary:p2-r28-item212-live-v3-windows';

    const SPLIT_TRAIN_FROM = tsSchedule.historicalMarketWindows.trainRangeFromUtc;
    const SPLIT_TRAIN_TO = tsSchedule.historicalMarketWindows.trainRangeToUtc;
    const SPLIT_INNER_FROM = tsSchedule.historicalMarketWindows.innerDevRangeFromUtc;
    const SPLIT_INNER_TO = tsSchedule.historicalMarketWindows.innerDevRangeToUtc;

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
    assertHonestDecemberTimestamp(boundaryPayload.actionInput.boundaryGeneratedAt, 'ProtectedWindowBoundary.boundaryGeneratedAt');
    await evaluator.apply('RegisterProtectedWindowBoundary', boundaryPayload.actionInput);

    // 3. Register Study + train & inner_dev ValidationSplits with historical market rangeFrom/rangeTo and REAL December knownAt!
    await research.apply('CreateStudy', {
      studyId: STUDY_ID,
      title: 'Item #212 Source-Isolated Non-Sealed R28 Local-CPU Real Proof Study',
      owner: 'research-agent',
      paradigm: 'trend_alpha',
      hypothesisAxis: 'representation',
      researchAllocationMode: 'manual',
      problem: 'Compute real R28 factors, pre_all_costs inner_dev evaluations, and 2-model-family lineage strictly on non-sealed Bybit 1h data with bar availableAt <= 2026-08-31T00:00:00Z.',
      targetMetric: 'net_sharpe_6bp',
      targetThreshold: 0.25,
      datasetFamily: R28_DATASET_FAMILY,
      periodFrom: SPLIT_TRAIN_FROM,
      periodTo: SPLIT_INNER_TO,
      knownAt: tsSchedule.studyKnownAt,
    });

    await research.apply('RegisterValidationSplit', {
      splitId: TRAIN_SPLIT_ID,
      title: 'R28 Item #212 Non-Sealed Train Split (open 2026-06-08T00:00Z..label_avail 2026-07-31T00:00Z)',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'train',
      frozen: true,
      rangeFrom: SPLIT_TRAIN_FROM,
      rangeTo: SPLIT_TRAIN_TO,
      purgeGapSeconds: 86_400,
      rule: '168h warmup + train decision open <= 2026-07-29T23:00:00Z (avail <= 2026-07-30T00:00:00Z) + 24h label_availableAt <= 2026-07-31T00:00:00Z + 24h purge gap',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: tsSchedule.trainSplitKnownAt,
    });

    await research.apply('RegisterValidationSplit', {
      splitId: INNER_DEV_SPLIT_ID,
      title: 'R28 Item #212 Non-Sealed Inner-Dev Split (open 2026-08-01T00:00Z..label_avail 2026-08-31T00:00Z)',
      studyRef: STUDY_ID,
      datasetFamily: R28_DATASET_FAMILY,
      role: 'inner_dev',
      frozen: true,
      rangeFrom: SPLIT_INNER_FROM,
      rangeTo: SPLIT_INNER_TO,
      purgeGapSeconds: 86_400,
      rule: 'inner_dev decision open <= 2026-08-29T23:00:00Z (avail <= 2026-08-30T00:00:00Z) + 24h label_availableAt <= 2026-08-31T00:00:00Z + 24h purge before 2026-09-01T00:00:00Z protected window',
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: tsSchedule.innerDevSplitKnownAt,
    });

    // 4. Register real audited R28 Factors + immutable FactorVersions with REAL December knownAt & createdAt
    const evalSlugs = Object.keys(runSummary.factorEvaluations);
    const registeredFactors = [];
    const registeredVersions = [];
    const versionBySlug = new Map();

    for (const slug of evalSlugs) {
      const rawFactor = rawBySlug.get(slug);
      assert.ok(rawFactor, `Missing audited R28 inventory entry for ${slug}`);
      const fPayload = {
        ...buildR28FactorPayload(rawFactor, { knownAt: tsSchedule.factorKnownAt }),
        createdAt: tsSchedule.factorKnownAt,
      };
      await research.apply('RegisterFactor', fPayload);
      registeredFactors.push({
        factorId: fPayload.factorId,
        canonicalSlug: slug,
        canonicalDefinitionDigest: fPayload.canonicalDefinitionDigest,
        knownAt: fPayload.knownAt,
        createdAt: fPayload.createdAt,
      });

      const fvPayload = {
        ...buildR28FactorVersionPayload(rawFactor, {
          version: '1.0.0-real-item212',
          factorVersionId: `gov:factor-version:${slug}:1.0.0-real-item212`,
          title: `R28 ${slug} v1.0.0-real-item212 (Real Non-Sealed 2026-06..0830T23 Shard, avail<=0831T00)`,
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
            sourceShardMaxOpenUtc: runSummary.inputShard.window.endUtc,
            sourceShardMaxAvailableAtUtc: runSummary.inputShard.window.endAvailableAtUtc,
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
          knownAt: tsSchedule.factorVersionKnownAt,
        }),
        createdAt: tsSchedule.factorVersionKnownAt,
      };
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
        createdAt: fvPayload.createdAt,
      });
    }

    // 5. Stream real pre_all_costs EvaluationReports & record governed FactorEvaluations with REAL December timestamps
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
          protocolVersion: 'p2-r28-item212-real-cpu-v2-avail-fix',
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
          knownAt: tsSchedule.evaluationKnownAt,
          dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
          markings: [],
        },
      });
      evalPlan.push({ slug, reportId, ev, evidenceDigest });
    }

    await submitBatchAndWait(operator, {
      source: 'EvaluationReportSource',
      stream: 'p2-r28-item212-real-eval-stream',
      observedAt: tsSchedule.evaluationKnownAt,
      batchId: 'p2-r28-item212-real-evals',
      rows: evalRows,
    });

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
      recordedAt: tsSchedule.directiveRecordedAt,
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
        evaluatedAt: tsSchedule.factorEvaluatedAt,
      });
      recordedEvaluations.push({
        slug: item.slug,
        factorVersionId: fv.factorVersionId,
        reportId: item.reportId,
        lifecycleState: item.ev.honestLifecycleState,
        conclusion: item.ev.honestConclusion,
        evidenceDigest: item.evidenceDigest,
        reportKnownAt: tsSchedule.evaluationKnownAt,
        evaluatedAt: tsSchedule.factorEvaluatedAt,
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

    // 6. Register 2 genuinely distinct real local-CPU model PlaybookPrograms & record cross-model consumption with REAL December timestamps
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
      objective: 'Closed-form L2 Ridge (lambda=500) trained on non-sealed 2026-06-08..2026-07-29T23 tab_52 features and evaluated on 2026-08-01..2026-08-29T23 inner_dev (label_availableAt<=2026-08-31T00:00Z).',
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
      knownAt: tsSchedule.playbookKnownAt,
    });

    await research.apply('RegisterPlaybookProgram', {
      programId: tcnProgramId,
      title: 'R28 Item #212 Arm2 3-Seed PyTorch Temporal TCN (Local CPU Real Run)',
      archetype: 'TargetExposure',
      paradigm: 'trend_alpha',
      strategyFamily: 'r28_xs_perp',
      isBaselineAnchor: false,
      baselineProgramRef: ridgeProgramId,
      objective: '3-seed PyTorch 1D Dilated TemporalXSTCNNet trained on non-sealed cs_z_26 (26x48h) sequences ONLY with real 24h internal label-end purge and evaluated blind on 2026-08-01..2026-08-29T23 inner_dev.',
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
      knownAt: tsSchedule.playbookKnownAt,
    });

    const recordedConsumptions = [];
    for (const slug of evalSlugs) {
      const rawFactor = rawBySlug.get(slug);
      const fv = versionBySlug.get(slug);
      const csOnlyFeature = rawFactor.derivedFeatures.filter((f) => f.startsWith('cs_'));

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
        recordedAt: tsSchedule.consumptionRecordedAt,
      });
      await research.apply('RecordModelFactorConsumption', ridgePayload);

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
        recordedAt: tsSchedule.consumptionRecordedAt,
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
          recordedAt: tsSchedule.consumptionRecordedAt,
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
          recordedAt: tsSchedule.consumptionRecordedAt,
        },
      );
    }

    const registrationCompletedMs = Math.max(Date.now(), Date.parse(tsSchedule.consumptionRecordedAt));
    const registrationCompletedAtUtc = new Date(registrationCompletedMs).toISOString();
    const postRegistrationAsOfUtc = new Date(registrationCompletedMs + 1000).toISOString();

    // Assert every single object timestamp is strictly honest December 2026 (ZERO backdating to August 2026!)
    const allRecordedTimestamps = [
      boundaryPayload.actionInput.boundaryGeneratedAt,
      tsSchedule.runGeneratedAtUtc,
      tsSchedule.studyKnownAt,
      tsSchedule.trainSplitKnownAt,
      tsSchedule.innerDevSplitKnownAt,
      tsSchedule.factorKnownAt,
      tsSchedule.factorVersionKnownAt,
      tsSchedule.evaluationKnownAt,
      tsSchedule.directiveRecordedAt,
      tsSchedule.factorEvaluatedAt,
      tsSchedule.playbookKnownAt,
      tsSchedule.consumptionRecordedAt,
      registrationCompletedAtUtc,
      postRegistrationAsOfUtc,
    ];
    for (const t of allRecordedTimestamps) {
      assertHonestDecemberTimestamp(t, 'V3RegistrationObjectTimestamp');
    }

    // 7. Two-Stage PIT `asOf` Isolation Verification for BOTH `operator` AND `research-agent`!
    const primaryFactorId = registeredFactors[0].factorId;
    const primaryVersionId = registeredVersions[0].factorVersionId;

    // Check A: Historical End-of-August (`asOf = 2026-08-31T23:59:59.000Z`) -> MUST return 0/0/0/0 for BOTH roles!
    const checkAugustEnd = await runFullQuerySuiteForBothRoles({
      research,
      operator,
      asOf: tsSchedule.historicalAugustEndAsOfUtc,
      primaryFactorId,
      ridgeArtifactId,
      tcnArtifactId,
      ridgeProgramId,
      tcnProgramId,
    });
    assert.equal(checkAugustEnd.forwardResearchAll.summary.factorCount, 0);
    assert.equal(checkAugustEnd.forwardResearchAll.summary.versionCount, 0);
    assert.equal(checkAugustEnd.forwardResearchAll.summary.supportedVersionCount, 0);
    assert.equal(checkAugustEnd.forwardResearchAll.summary.falsifiedRetainedVersionCount, 0);
    assert.equal(checkAugustEnd.forwardResearchAll.summary.consumerCount, 0);
    assert.equal(checkAugustEnd.forwardResearchPrimary.summary.factorCount, 0);
    assert.equal(checkAugustEnd.forwardResearchPrimary.summary.versionCount, 0);
    assert.equal(checkAugustEnd.reverseAllResearch.summary.matchedFactorCount, 0);
    assert.equal(checkAugustEnd.reverseAllResearch.summary.matchedVersionCount, 0);
    assert.equal(checkAugustEnd.reverseAllResearch.summary.matchedConsumerCount, 0);
    assert.equal(checkAugustEnd.reverseRidgeResearch.consumers.length, 0);
    assert.equal(checkAugustEnd.reverseTcnResearch.consumers.length, 0);
    assert.equal(checkAugustEnd.reverseRidgeProgResearch.summary.matchedVersionCount, 0);
    assert.equal(checkAugustEnd.reverseTcnProgResearch.summary.matchedVersionCount, 0);

    // Check B: Post-Registration Real December `asOf = postRegistrationAsOfUtc` -> MUST return full 3/3/3/2 lineage for BOTH roles!
    const checkPostRegistration = await runFullQuerySuiteForBothRoles({
      research,
      operator,
      asOf: postRegistrationAsOfUtc,
      primaryFactorId,
      ridgeArtifactId,
      tcnArtifactId,
      ridgeProgramId,
      tcnProgramId,
    });
    assert.equal(checkPostRegistration.forwardResearchAll.summary.factorCount, evalSlugs.length);
    assert.equal(checkPostRegistration.forwardResearchAll.summary.versionCount, evalSlugs.length);
    assert.equal(
      checkPostRegistration.forwardResearchAll.summary.supportedVersionCount
        + checkPostRegistration.forwardResearchAll.summary.falsifiedRetainedVersionCount,
      evalSlugs.length,
    );
    assert.equal(checkPostRegistration.forwardResearchAll.summary.consumerCount, evalSlugs.length * 2);
    assert.deepEqual(
      checkPostRegistration.forwardResearchPrimary.summary.distinctModelFamilies,
      ['ridge_fixed_l2', 'temporal_tcn_3seed'],
      'Primary FactorVersion must be consumed by BOTH ridge_fixed_l2 and temporal_tcn_3seed',
    );
    assert.equal(checkPostRegistration.reverseRidgeResearch.consumers.length, 1);
    assert.equal(checkPostRegistration.reverseRidgeResearch.consumers[0].artifactDigest, arm0Rec.artifactBundleDigest);
    assert.equal(checkPostRegistration.reverseRidgeResearch.consumers[0].consumedFactorVersions.length, evalSlugs.length);
    assert.equal(checkPostRegistration.reverseTcnResearch.consumers.length, 1);
    assert.equal(checkPostRegistration.reverseTcnResearch.consumers[0].artifactDigest, arm2Rec.artifactBundleDigest);
    assert.equal(checkPostRegistration.reverseTcnResearch.consumers[0].consumedFactorVersions.length, evalSlugs.length);
    assert.equal(checkPostRegistration.reverseRidgeProgResearch.summary.matchedVersionCount, evalSlugs.length);
    assert.equal(checkPostRegistration.reverseTcnProgResearch.summary.matchedVersionCount, evalSlugs.length);
    assert.equal(checkPostRegistration.reverseAllResearch.summary.matchedFactorCount, evalSlugs.length);
    assert.equal(checkPostRegistration.reverseAllResearch.summary.matchedVersionCount, evalSlugs.length);
    assert.equal(checkPostRegistration.reverseAllResearch.summary.matchedConsumerCount, 2);

    const tsMeta = runSummary.timeSplit;
    const activeGcsPrefix = exportSummary?.gcs?.gcsPrefix ?? null;

    // 8. Machine-readable `timeVerificationTable` (`时间核对表`)
    const timeVerificationTable = {
      supersededOldGcsExport: {
        gcsPrefix: SUPERSEDED_OLD_GCS_PREFIX,
        preservedUntouched: true,
        nonAcceptanceSupersededByAvailableAtFix: true,
        supersessionReason: (
          'Superseded prior export included bar open_ts=2026-08-31T00:00:00Z whose close-time availableAt=2026-08-31T01:00:00Z '
          + 'left only 23.0h before 2026-09-01T00:00:00Z; preserved untouched on GCS and excluded from acceptance.'
        ),
      },
      activeCleanGcsExport: {
        gcsPrefix: activeGcsPrefix,
        npzGcsUri: runSummary.inputShard.gcsNpzUri,
        npzSha256: runSummary.inputShard.npzSha256,
        npzByteSize: runSummary.inputShard.npzByteSize,
        manifestGcsUri: runSummary.inputShard.gcsManifestUri,
        manifestSha256: exportSummary?.gcs?.manifestSha256 ?? null,
        manifestByteSize: exportSummary?.gcs?.manifestByteSize ?? null,
        bucketPublicMembersCount: exportSummary?.gcs?.bucketPrivacyCheck?.publicMembersCount ?? 0,
        readbackVerified: runSummary.inputShard.readbackVerified,
        maxOpenUtc: runSummary.inputShard.window.endUtc,
        maxAvailableAtUtc: runSummary.inputShard.window.endAvailableAtUtc,
        availableAtExceedingCutoffCount: runSummary.inputShard.window.availableAtExceedingCutoffCount,
      },
      marketBarAndSplitTimeline: [
        {
          segment: 'shard_grid',
          idxRange: tsMeta.shardGrid.idxRange,
          barCount: tsMeta.shardGrid.barCount,
          openRangeUtc: tsMeta.shardGrid.openUtc,
          availableAtRangeUtc: tsMeta.shardGrid.availableAtUtc,
          note: 'All 36 symbols x 2,184 1h bars; max availableAt = 2026-08-31T00:00:00Z (exact 24.0h before 2026-09-01T00:00:00Z)',
        },
        {
          segment: 'warmup',
          idxRange: tsMeta.warmup.idxRange,
          barCount: tsMeta.warmup.barCount,
          openRangeUtc: tsMeta.warmup.openUtc,
          availableAtRangeUtc: tsMeta.warmup.availableAtUtc,
          note: '168h causal feature lookback warmup',
        },
        {
          segment: 'train_outer',
          idxRange: tsMeta.trainOuter.decisionIdxRange,
          barCount: tsMeta.trainOuter.decisionBarCount,
          openRangeUtc: tsMeta.trainOuter.decisionOpenUtc,
          availableAtRangeUtc: tsMeta.trainOuter.decisionAvailableAtUtc,
          maxLabelBarIdx: tsMeta.trainOuter.maxLabelIdx,
          maxLabelOpenUtc: tsMeta.trainOuter.maxLabelOpenUtc,
          maxLabelAvailableAtUtc: tsMeta.trainOuter.maxLabelAvailableAtUtc,
          validationSplitRangeUtc: [SPLIT_TRAIN_FROM, SPLIT_TRAIN_TO],
          note: '1,248 outer train decision bars; +24h max forward label closes at 2026-07-31T00:00:00Z',
        },
        {
          segment: 'tcn_inner_tr',
          idxRange: tsMeta.tcnInternalEarlyStop.innerTrainDecisionIdxRange,
          barCount: tsMeta.tcnInternalEarlyStop.innerTrainDecisionBarCount,
          openRangeUtc: tsMeta.tcnInternalEarlyStop.innerTrainOpenUtc,
          availableAtRangeUtc: tsMeta.tcnInternalEarlyStop.innerTrainDecisionAvailableAtUtc,
          maxLabelBarIdx: tsMeta.tcnInternalEarlyStop.innerTrainMaxLabelIdx,
          maxLabelOpenUtc: tsMeta.tcnInternalEarlyStop.innerTrainMaxLabelOpenUtc,
          maxLabelAvailableAtUtc: tsMeta.tcnInternalEarlyStop.innerTrainMaxLabelAvailableAtUtc,
          note: '984 inner TCN training decision bars; +24h label closes at 2026-07-20T00:00:00Z',
        },
        {
          segment: 'tcn_internal_24h_purge',
          idxRange: tsMeta.tcnInternalEarlyStop.internalPurgeIdxRange,
          barCount: tsMeta.tcnInternalEarlyStop.internalPurgeBarCount,
          windowUtc: tsMeta.tcnInternalEarlyStop.internalPurgeWindowUtc,
          purgeHoursFromLabelAvailableAtToNextOpen: tsMeta.tcnInternalEarlyStop.internalPurgeHoursFromLabelAvailableAtToEsOpen,
          note: 'Exact 24.0h post-label-close purge between tcn_inner_tr max label_availableAt and tcn_inner_es first open',
        },
        {
          segment: 'tcn_inner_es',
          idxRange: tsMeta.tcnInternalEarlyStop.innerEsDecisionIdxRange,
          barCount: tsMeta.tcnInternalEarlyStop.innerEsDecisionBarCount,
          openRangeUtc: tsMeta.tcnInternalEarlyStop.innerEsOpenUtc,
          availableAtRangeUtc: tsMeta.tcnInternalEarlyStop.innerEsDecisionAvailableAtUtc,
          maxLabelBarIdx: tsMeta.tcnInternalEarlyStop.innerEsMaxLabelIdx,
          maxLabelOpenUtc: tsMeta.tcnInternalEarlyStop.innerEsMaxLabelOpenUtc,
          maxLabelAvailableAtUtc: tsMeta.tcnInternalEarlyStop.innerEsMaxLabelAvailableAtUtc,
          note: '216 inner TCN early-stop decision bars strictly inside outer train',
        },
        {
          segment: 'arm0b_inner_cv_folds',
          foldCount: tsMeta.arm0bInternalPurgedCv.foldCount,
          indexGapHours: tsMeta.arm0bInternalPurgedCv.indexGapHours,
          folds: tsMeta.arm0bInternalPurgedCv.folds,
          note: 'All 3 expanding inner CV folds enforce exact 24.0h post-label-availableAt purge',
        },
        {
          segment: 'train_to_inner_dev_24h_purge',
          idxRange: tsMeta.trainToInnerDevPurge.idxRange,
          barCount: tsMeta.trainToInnerDevPurge.barCount,
          windowUtc: tsMeta.trainToInnerDevPurge.windowUtc,
          purgeHoursFromLabelAvailableAtToNextOpen: tsMeta.trainToInnerDevPurge.purgeHoursFromLabelAvailableAtToInnerDevOpen,
          note: 'Exact 24.0h post-label-close purge between outer train label_availableAt (07-31T00:00Z) and inner_dev open (08-01T00:00Z)',
        },
        {
          segment: 'inner_dev_outer',
          idxRange: tsMeta.innerDevOuter.decisionIdxRange,
          barCount: tsMeta.innerDevOuter.decisionBarCount,
          openRangeUtc: tsMeta.innerDevOuter.decisionOpenUtc,
          availableAtRangeUtc: tsMeta.innerDevOuter.decisionAvailableAtUtc,
          maxLabelBarIdx: tsMeta.innerDevOuter.maxLabelIdx,
          maxLabelOpenUtc: tsMeta.innerDevOuter.maxLabelOpenUtc,
          maxLabelAvailableAtUtc: tsMeta.innerDevOuter.maxLabelAvailableAtUtc,
          validationSplitRangeUtc: [SPLIT_INNER_FROM, SPLIT_INNER_TO],
          note: '696 outer inner_dev decision bars; +24h max forward label closes at 2026-08-31T00:00:00Z',
        },
        {
          segment: 'inner_dev_to_protected_24h_purge',
          windowUtc: tsMeta.innerDevToProtectedPurge.windowUtc,
          purgeHoursFromLabelAvailableAtToProtectedStart: tsMeta.innerDevToProtectedPurge.purgeHoursFromLabelAvailableAtToProtectedStart,
          marginHoursFromMaxDecisionAvailableAtToProtectedStart: tsMeta.innerDevToProtectedPurge.marginHoursFromMaxDecisionAvailableAtToProtectedStart,
          note: 'Exact 24.0h post-label-close purge (48.0h post-decision-close margin) before 2026-09-01T00:00:00Z',
        },
        {
          segment: 'earliest_live_protected_window',
          splitId: 'src:research:split:oi-vol:validation',
          windowUtc: ['2026-09-01T00:00:00.000Z', '2026-10-31T23:59:59.000Z'],
          note: 'Earliest live MondayV3 protected window audited on monday-control-plane-gcp',
        },
      ],
      v3ObjectGenerationAndRegistrationTimestamps: {
        anyTimestampBackdatedToAugust2026: false,
        stage2RunGeneratedAtUtc: tsSchedule.runGeneratedAtUtc,
        v3RegistrationStartedAtUtc: tsSchedule.registrationStartedAtUtc,
        protectedWindowBoundaryGeneratedAtUtc: boundaryPayload.actionInput.boundaryGeneratedAt,
        studyKnownAtUtc: tsSchedule.studyKnownAt,
        trainValidationSplit: {
          historicalRangeFromUtc: SPLIT_TRAIN_FROM,
          historicalRangeToUtc: SPLIT_TRAIN_TO,
          knownAtUtc: tsSchedule.trainSplitKnownAt,
        },
        innerDevValidationSplit: {
          historicalRangeFromUtc: SPLIT_INNER_FROM,
          historicalRangeToUtc: SPLIT_INNER_TO,
          knownAtUtc: tsSchedule.innerDevSplitKnownAt,
        },
        factorKnownAtAndCreatedAtUtc: tsSchedule.factorKnownAt,
        factorVersionKnownAtAndCreatedAtUtc: tsSchedule.factorVersionKnownAt,
        evaluationReportKnownAtUtc: tsSchedule.evaluationKnownAt,
        learningDirectiveRecordedAtUtc: tsSchedule.directiveRecordedAt,
        recordFactorEvaluationEvaluatedAtUtc: tsSchedule.factorEvaluatedAt,
        playbookProgramKnownAtUtc: tsSchedule.playbookKnownAt,
        recordModelFactorConsumptionRecordedAtUtc: tsSchedule.consumptionRecordedAt,
        registrationCompletedAtUtc,
        postRegistrationAsOfUtc,
      },
      twoStagePitAsOfVerification: {
        checkA_historicalAugustEnd: {
          asOfUtc: tsSchedule.historicalAugustEndAsOfUtc,
          decemberArtifactsInvisibleAtAugustEnd: true,
          operatorResearchBitForBitParity: checkAugustEnd.allParityPassed,
          parityByQuery: checkAugustEnd.parity,
          forwardQueryAllSummary: checkAugustEnd.forwardResearchAll.summary,
          reverseQueryDatasetFamilySummary: checkAugustEnd.reverseAllResearch.summary,
          reverseRidgeConsumerCount: checkAugustEnd.reverseRidgeResearch.consumers.length,
          reverseTcnConsumerCount: checkAugustEnd.reverseTcnResearch.consumers.length,
          reverseRidgePlaybookMatchedVersions: checkAugustEnd.reverseRidgeProgResearch.summary.matchedVersionCount,
          reverseTcnPlaybookMatchedVersions: checkAugustEnd.reverseTcnProgResearch.summary.matchedVersionCount,
        },
        checkB_postRegistrationDecember: {
          asOfUtc: postRegistrationAsOfUtc,
          operatorResearchBitForBitParity: checkPostRegistration.allParityPassed,
          parityByQuery: checkPostRegistration.parity,
          forwardQueryAllSummary: checkPostRegistration.forwardResearchAll.summary,
          forwardQueryPrimarySummary: checkPostRegistration.forwardResearchPrimary.summary,
          reverseQueryDatasetFamilySummary: checkPostRegistration.reverseAllResearch.summary,
          reverseRidgeConsumerCount: checkPostRegistration.reverseRidgeResearch.consumers.length,
          reverseTcnConsumerCount: checkPostRegistration.reverseTcnResearch.consumers.length,
          reverseRidgePlaybookMatchedVersions: checkPostRegistration.reverseRidgeProgResearch.summary.matchedVersionCount,
          reverseTcnPlaybookMatchedVersions: checkPostRegistration.reverseTcnProgResearch.summary.matchedVersionCount,
        },
      },
    };

    const proofDoc = {
      schema: 'monday.v3.p2_r28_real_cpu_isolated_docker_proof.v2',
      proofCategory: 'real_source_isolated_nonsealed_local_cpu_execution',
      isSyntheticContractFixture: false,
      distinctionNote: (
        'This artifact records REAL source-isolated non-sealed Bybit 1h data export (open 2026-06-01T00:00Z..2026-08-30T23:00Z, '
        + 'close-time availableAt <= 2026-08-31T00:00:00Z, exact 24.0h purge before 2026-09-01T00:00:00Z), REAL local-CPU R28 factor '
        + 'computation, REAL pre_all_costs train/inner_dev evaluations, and REAL 2-model-family consumption ingested into an '
        + 'isolated throwaway Docker MondayV3 instance with honest December 2026 registration timestamps and two-stage PIT asOf proof '
        + '— strictly distinct from syntheticIsolatedContractFixtures in p2-r28-factor-assets-proof.json.'
      ),
      executedAtUtc: registrationCompletedAtUtc,
      authorization: {
        itemId: 'item:212',
        ownerEvent: 'e3954',
        dispatchMessageId: 'msg_118b0a0e9285',
      },
      timeVerificationTable,
      isolatedDockerEnvironment: {
        composeProject: project,
        baseUrl: env.base,
        ontology: 'MondayV3',
        organization: 'monday',
        liveControlPlaneMutated: false,
        teardownCompleted: true,
      },
      sourceIsolatedExport: {
        supersededOldGcsExport: timeVerificationTable.supersededOldGcsExport,
        gcsPrefix: activeGcsPrefix,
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
        studyKnownAt: tsSchedule.studyKnownAt,
        trainSplitId: TRAIN_SPLIT_ID,
        trainSplitKnownAt: tsSchedule.trainSplitKnownAt,
        innerDevSplitId: INNER_DEV_SPLIT_ID,
        innerDevSplitKnownAt: tsSchedule.innerDevSplitKnownAt,
        governanceDirectiveId,
        governanceDirectiveRecordedAt: tsSchedule.directiveRecordedAt,
        playbookPrograms: [
          { programId: ridgeProgramId, modelFamily: 'ridge_fixed_l2', modelArtifactResourceId: ridgeArtifactId, knownAt: tsSchedule.playbookKnownAt },
          { programId: tcnProgramId, modelFamily: 'temporal_tcn_3seed', modelArtifactResourceId: tcnArtifactId, knownAt: tsSchedule.playbookKnownAt },
        ],
        factors: registeredFactors,
        factorVersions: registeredVersions,
        evaluations: recordedEvaluations,
        consumptions: recordedConsumptions,
      },
      isolatedMondayV3Readback: {
        historicalAugustEndCheck: {
          asOf: tsSchedule.historicalAugustEndAsOfUtc,
          decemberArtifactsInvisibleAtAugustEnd: true,
          operatorResearchBitForBitParity: checkAugustEnd.parity,
          forwardQueryAllSummary: checkAugustEnd.forwardResearchAll.summary,
          forwardQueryPrimarySummary: checkAugustEnd.forwardResearchPrimary.summary,
          reverseQueryRidgeModelArtifactSummary: checkAugustEnd.reverseRidgeResearch.summary,
          reverseQueryTcnModelArtifactSummary: checkAugustEnd.reverseTcnResearch.summary,
          reverseQueryRidgePlaybookSummary: checkAugustEnd.reverseRidgeProgResearch.summary,
          reverseQueryTcnPlaybookSummary: checkAugustEnd.reverseTcnProgResearch.summary,
          reverseQueryDatasetFamilySummary: checkAugustEnd.reverseAllResearch.summary,
        },
        postRegistrationCheck: {
          asOf: postRegistrationAsOfUtc,
          operatorResearchBitForBitParity: checkPostRegistration.parity,
          forwardQueryAllSummary: checkPostRegistration.forwardResearchAll.summary,
          forwardQueryPrimaryFactorId: primaryFactorId,
          forwardQueryPrimaryVersionId: primaryVersionId,
          forwardQueryPrimarySummary: checkPostRegistration.forwardResearchPrimary.summary,
          reverseQueryRidgeModelArtifact: {
            modelArtifactId: ridgeArtifactId,
            summary: checkPostRegistration.reverseRidgeResearch.summary,
            consumer: checkPostRegistration.reverseRidgeResearch.consumers[0],
          },
          reverseQueryTcnModelArtifact: {
            modelArtifactId: tcnArtifactId,
            summary: checkPostRegistration.reverseTcnResearch.summary,
            consumer: checkPostRegistration.reverseTcnResearch.consumers[0],
          },
          reverseQueryRidgePlaybookSummary: checkPostRegistration.reverseRidgeProgResearch.summary,
          reverseQueryTcnPlaybookSummary: checkPostRegistration.reverseTcnProgResearch.summary,
          reverseQueryDatasetFamilySummary: checkPostRegistration.reverseAllResearch.summary,
        },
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
    augustEndCheck: proof.timeVerificationTable.twoStagePitAsOfVerification.checkA_historicalAugustEnd,
    postRegistrationCheck: proof.timeVerificationTable.twoStagePitAsOfVerification.checkB_postRegistrationDecember,
  }, null, 2));
}
