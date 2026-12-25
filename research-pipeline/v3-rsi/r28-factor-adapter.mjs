// MondayV3 P2 R28 Factor Assets & Cross-Model Lineage Adapter.
// Reads the empirically audited `r28-factor-inventory.json` and real R28 worker bytes
// to build governed `RegisterFactor`, `RegisterFactorVersion`, and `RecordModelFactorConsumption`
// payloads strictly separating logical definitions, executable ASTs, transforms, and reference digests.
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import {
  canonicalJsonBoundary,
  sha256HexBoundary,
  buildProtectedWindowBoundaryPayload,
} from '../../solution-v3/handlers/protected-window-boundary.mjs';
import {
  computeCanonicalFactorDefinitionDigest,
  computeFactorVersionImmutabilityDigest,
} from '../../solution-v3/handlers/factor-assets-validator.mjs';

export const R28_INVENTORY_URL = new URL('./r28-factor-inventory.json', import.meta.url);
export const R28_WORKER_URL = new URL('../pipeline_worker_r28_xs_dl_foundry.py', import.meta.url);
export const R28_DATASET_FAMILY = 'monday.bybit_1h_oi_funding_183d.v1';
export const R28_FACTOR_FAMILY = 'r28_xs_perp';

export function loadR28FactorInventory() {
  return JSON.parse(readFileSync(R28_INVENTORY_URL, 'utf8'));
}

export function computeLiveR28WorkerSha256() {
  const bytes = readFileSync(R28_WORKER_URL);
  return createHash('sha256').update(bytes).digest('hex');
}

/**
 * Authoritative non-sensitive protected-window boundary projection for R28's 183d dataset
 * (`SEALED_HOLDOUT_FROM = 2026-12-08T00:00:00Z`; ZERO sealed holdout data read!).
 */
export function buildR28BoundaryProjection({
  boundaryId = 'gov:boundary:monday.bybit_1h_oi_funding_183d.v1',
  boundaryAuthorityProducer = 'proerror77/monday',
  extraProtectedWindows = [],
  restrictedRefIds = [],
  boundaryGeneratedAt = new Date(Date.now() - 60_000).toISOString(),
  boundaryExpiresAt = new Date(Date.now() + 30 * 86_400_000).toISOString(),
} = {}) {
  return buildProtectedWindowBoundaryPayload({
    boundaryId,
    title: 'Authoritative Protected-Window Boundary Projection (monday.bybit_1h_oi_funding_183d.v1)',
    datasetFamily: R28_DATASET_FAMILY,
    boundaryAuthorityProducer,
    boundaryGeneratedAt,
    boundaryExpiresAt,
    protectedWindows: [
      {
        windowId: 'src:split:r28-sealed-holdout-from-2026-12-08',
        role: 'sealed_holdout',
        rangeFrom: '2026-12-08T00:00:00.000Z',
        rangeTo: '2026-12-31T23:59:59.000Z',
        purgeGapSeconds: 86_400,
      },
      ...extraProtectedWindows,
    ],
    restrictedRefIds,
  });
}

/**
 * Builds canonical Rust `FactorAst` (`Terminal`/`Call`) for Rust-DSL-compatible R28 raw factors.
 */
export function buildRustFactorAstForR28Slug(canonicalSlug) {
  const logRetMatch = /^r28_ret_(\d+)h$/.exec(canonicalSlug);
  if (logRetMatch) {
    const lag = logRetMatch[1];
    return {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Constant: '10000' } },
          {
            Call: {
              operator: 'Delta',
              args: [
                { Call: { operator: 'Log', args: [{ Terminal: { Field: 'close' } }] } },
                { Terminal: { Constant: lag } },
              ],
            },
          },
        ],
      },
    };
  }
  const oiRetMatch = /^r28_oi_ret_(\d+)h$/.exec(canonicalSlug);
  if (oiRetMatch) {
    const lag = oiRetMatch[1];
    return {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Constant: '10000' } },
          {
            Call: {
              operator: 'Delta',
              args: [
                { Call: { operator: 'Log', args: [{ Terminal: { Field: 'open_interest' } }] } },
                { Terminal: { Constant: lag } },
              ],
            },
          },
        ],
      },
    };
  }
  if (canonicalSlug === 'r28_prem_diff_24h') {
    const premBps = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Field: 'premium' } },
          { Terminal: { Constant: '10000' } },
        ],
      },
    };
    return {
      Call: {
        operator: 'Sub',
        args: [
          premBps,
          { Call: { operator: 'Mean', args: [premBps, { Terminal: { Constant: '24' } }] } },
        ],
      },
    };
  }
  return null;
}

const DEFAULT_HYPOTHESIS_BY_CATEGORY = {
  price_momentum: 'Short-to-medium horizon cross-sectional perpetual return captures liquidity-provision mean reversion vs momentum drift across 36 liquid Bybit contracts net of funding.',
  cross_sectional_macro: 'Idiosyncratic return residual relative to BTCUSDT isolates altcoin-specific positioning pressure without market-beta exposure.',
  volatility: 'Realized volatility regime and intrabar range compression modulate cross-sectional return dispersion and risk-adjusted carry.',
  funding_carry: 'Realized and current funding rate imbalances create predictable cross-sectional total-return carry and crowding unwinds over 4h-24h.',
  basis_premium: 'Perpetual mark-index premium deviation from its 24h mean measures short-horizon directional crowding and impending basis reversion.',
  open_interest: 'Open-interest expansion interacting with price return distinguishes fresh leverage entry from short-covering or liquidation cascades.',
  liquidity_microstructure: '24h turnover depth and 4h/72h turnover surges capture attention-driven liquidity inflows and transient price impact.',
};

export function buildR28FactorPayload(
  rawFactor,
  {
    factorId = `gov:factor:${R28_FACTOR_FAMILY}:${rawFactor.canonicalSlug}`,
    family = R28_FACTOR_FAMILY,
    paradigm = 'trend_alpha',
    datasetFamily = R28_DATASET_FAMILY,
    hypothesis = null,
    knownAt,
    createdAt = knownAt,
  },
) {
  const definitionSpec = {
    inputs: rawFactor.inputs,
    formula: rawFactor.formula,
    lookbackHours: rawFactor.lookbackHours,
    variable: rawFactor.variable,
    unit: rawFactor.clipBps ? 'bps' : 'dimensionless',
  };
  const definitionSpecJson = canonicalJsonBoundary(definitionSpec);
  const canonicalDefinitionDigest = computeCanonicalFactorDefinitionDigest({
    family,
    factorCategory: rawFactor.category,
    definitionSpec,
  });
  return {
    factorId,
    canonicalSlug: rawFactor.canonicalSlug,
    title: `R28 ${rawFactor.canonicalSlug} (${rawFactor.category})`,
    family,
    paradigm,
    factorCategory: rawFactor.category,
    hypothesis: hypothesis ?? DEFAULT_HYPOTHESIS_BY_CATEGORY[rawFactor.category] ?? `Audited R28 factor ${rawFactor.canonicalSlug}.`,
    definitionSpecJson,
    canonicalDefinitionDigest,
    datasetFamily,
    knownAt,
    createdAt,
  };
}

export function buildR28FactorVersionPayload(
  rawFactor,
  {
    factorId = `gov:factor:${R28_FACTOR_FAMILY}:${rawFactor.canonicalSlug}`,
    version = '1.0.0',
    factorVersionId = `gov:factor-version:${rawFactor.canonicalSlug}:${version}`,
    title = `R28 ${rawFactor.canonicalSlug} v${version}`,
    splitRef,
    studyRef = undefined,
    datasetFamily = R28_DATASET_FAMILY,
    codeRepo = 'proerror77/monday-foundry-solution',
    codeCommitSha = '848598a996ccd7b863bbca06b51c13620575d12f',
    codePath = 'research-pipeline/pipeline_worker_r28_xs_dl_foundry.py',
    codeDigest = computeLiveR28WorkerSha256(),
    featureMatrixRef = 'gs://monday-oi-research-2026/rsi-r5-dirA-180d/bybit_1h_oi_funding_183d_36sym.npz#tab_52',
    featureMatrixDigest,
    expressionKind = null,
    expressionAstOverride = undefined,
    transformConfigOverride = null,
    horizonMappingOverride = null,
    knownAt,
    createdAt = knownAt,
  },
) {
  const rustAst = buildRustFactorAstForR28Slug(rawFactor.canonicalSlug);
  const effExpressionKind = expressionKind ?? (rustAst ? 'rust_factor_ast' : 'python_panel_transform');
  const exprObj = expressionAstOverride !== undefined
    ? expressionAstOverride
    : (effExpressionKind === 'rust_factor_ast'
      ? rustAst
      : {
        kind: 'python_panel_transform',
        sourceFunction: 'build_causal_xs_features_and_targets',
        variable: rawFactor.variable,
        inputs: rawFactor.inputs,
        formula: rawFactor.formula,
      });
  const expressionAstJson = exprObj === null ? undefined : canonicalJsonBoundary(exprObj);

  const transformConfig = transformConfigOverride ?? {
    featureVersion: 'r28_xs_causal_52_v1',
    derivedFeatureNames: rawFactor.derivedFeatures,
    transforms: [
      { transformId: 'cs_robust_z', kind: 'cross_sectional_robust_z', clipRange: [-4.0, 4.0], scaleFactorMad: 1.4826 },
      { transformId: 'ts_rolling_z_168h', kind: 'time_series_rolling_z', lookbackHours: 168, stdFloor: 1e-4, clipRange: [-4.0, 4.0] },
    ],
    ...(rawFactor.clipBps ? { rawClipBps: rawFactor.clipBps } : {}),
  };
  const horizonMapping = horizonMappingOverride ?? {
    barInterval: '1h',
    lookbackHours: [rawFactor.lookbackHours, 48, 168],
    sequenceLookbackHours: 48,
    targetHorizons: ['4h', '12h', '24h'],
    purgeGapHours: 24,
    rebalanceCadenceCandidatesHours: [4, 8, 12],
  };

  const transformConfigJson = canonicalJsonBoundary(transformConfig);
  const horizonMappingJson = canonicalJsonBoundary(horizonMapping);
  const paramsDigest = sha256HexBoundary(canonicalJsonBoundary({ transformConfig, horizonMapping }));
  const immutabilityDigest = computeFactorVersionImmutabilityDigest({
    factorRef: factorId,
    expressionKind: effExpressionKind,
    expressionAstJson: exprObj,
    transformConfigJson: transformConfig,
    horizonMappingJson: horizonMapping,
    datasetFamily,
    splitRef,
    codeRepo,
    codeCommitSha,
    codePath,
    codeDigest,
    paramsDigest,
    featureMatrixRef,
    featureMatrixDigest,
  });

  return {
    factorVersionId,
    factorRef: factorId,
    version,
    title,
    expressionKind: effExpressionKind,
    ...(expressionAstJson !== undefined ? { expressionAstJson } : {}),
    transformConfigJson,
    horizonMappingJson,
    datasetFamily,
    splitRef,
    ...(studyRef ? { studyRef } : {}),
    codeRepo,
    codeCommitSha,
    codePath,
    codeDigest,
    paramsDigest,
    featureMatrixRef,
    featureMatrixDigest,
    immutabilityDigest,
    knownAt,
    createdAt,
  };
}

export function buildR28ModelConsumptionPayload({
  factorVersionId,
  consumerKind,
  consumerId,
  modelFamily,
  armName,
  trainingRunResourceId,
  modelArtifactResourceId,
  artifactUri,
  artifactDigest,
  playbookProgramId,
  studyRef,
  datasetFamily = R28_DATASET_FAMILY,
  consumedFeatureNames,
  recordedAt,
}) {
  return {
    factorVersion: { type: 'FactorVersion', id: factorVersionId },
    consumerKind,
    consumerId,
    modelFamily,
    ...(armName ? { armName } : {}),
    ...(trainingRunResourceId ? { trainingRunResourceId } : {}),
    ...(modelArtifactResourceId ? { modelArtifactResourceId } : {}),
    ...(artifactUri ? { artifactUri } : {}),
    ...(artifactDigest ? { artifactDigest } : {}),
    ...(playbookProgramId ? { playbookProgram: { type: 'PlaybookProgram', id: playbookProgramId } } : {}),
    ...(studyRef ? { studyRef } : {}),
    datasetFamily,
    ...(consumedFeatureNames ? { consumedFeatureNames } : {}),
    recordedAt,
  };
}
