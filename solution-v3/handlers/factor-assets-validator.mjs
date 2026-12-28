// Pure, zero-import JavaScript validators and deterministic RFC-4634 SHA-256 digest helpers
// for MondayV3 P2 Factor Assets & Lineage (`Factor`, `FactorVersion`, cross-model consumption).
//
// Invariants:
//   - Zero Node imports, zero external I/O (bundled verbatim into `solution-v3/package/implementation.mjs`).
//   - Strict expression vs transform vs strategy config separation (`表达式与配置分离`).
//   - Reference-digest-only storage (`矩阵和模型仅存引用摘要`): rejects raw numeric matrices, serialized
//     model weights, base64 tensors, or oversized inline blobs.
//   - Deterministic canonical JSON SHA-256 digests (`canonicalDefinitionDigest`, `immutabilityDigest`).
import r28ProductionProfile from '../../research-pipeline/v3-rsi/r28-production-contract.v1.json' with { type: 'json' };
import { buildRustFactorAstForR28Slug } from './r28-factor-ast.mjs';
import { validateFactorAst } from './factor-ast-validator.mjs';
import { canonicalJsonBoundary, sha256HexBoundary } from './protected-window-boundary.mjs';

export const FACTOR_CATEGORIES = new Set([
  'price_momentum',
  'volatility',
  'funding_carry',
  'basis_premium',
  'open_interest',
  'liquidity_microstructure',
  'cross_sectional_macro',
]);

export const FACTOR_STATUSES = new Set([
  'active',
  'deprecated',
  'falsified_retained',
]);

export const FACTOR_EXPRESSION_KINDS = new Set([
  'rust_factor_ast',
  'python_panel_transform',
]);

export const FACTOR_VERSION_LIFECYCLE_STATES = new Set([
  'registered',
  'pending_independent_review',
  'evaluated_supported',
  'falsified_retained',
  'superseded',
]);

export const FACTORY_RUN_STOP_REASONS = new Set([
  'completed_queue',
  'budget_exhausted',
  'zero_candidates_after_filters',
  'aborted_safety',
]);

export const FACTORY_ADMISSION_OUTCOMES = new Set([
  'pending_independent_review',
  'falsified_retained',
  'rejected_retained',
  'approved_for_production',
  'promoted',
]);

export const FACTORY_ELIMINATION_STAGES = new Set([
  'none',
  'pit_causality_or_coverage',
  'stage1_expression_dedup',
  'stage2_train_rank_corr_dedup',
  'inner_dev_full_cost_gate',
  'inner_dev_incremental_value_gate',
  'cumulative_multiple_testing_gate',
  'budget_exhausted',
  'independent_review_rejection',
]);

export const FORBIDDEN_MONOLITHIC_SHARD_DIGESTS = new Set([
  '955cf242620bc18fe600392940ec04f72b0c7d9cd1fb46d7d59138a967d76e03',
]);

export const R28_DATASET_FAMILY_CONTRACT = 'monday.bybit_1h_oi_funding_183d.v1';
export const R28_FACTOR_FAMILY_CONTRACT = 'r28_xs_perp';
export const R28_AUTHORIZED_SHARD_SHA256 = 'ab8290ad87b251ad3ad3adec840b4511794772938a7376db4c6be8fa9efb3ba1';
export const R28_FROZEN_FACTORY_RULES_SHA256 = 'e22037f158cd6fde1741b22c7b72088dd342d18d70988cb991d3b9481181c892';
export const R28_PRIOR_CUMULATIVE_TRIALS_FLOOR = 32;
export const R28_FACTORY_PASSING_GATES = Object.freeze({
  minNetReturnBps6bp: 0,
  minSharpeNet6bp: 1.5,
  minDeflatedSharpeRatioProb: 0.95,
  maxBhFdrQValue: 0.10,
  minIncrementalRankIc24h: 0.005,
  minIncrementalNetReturnBps6bp: 0,
});

export const FACTOR_CONSUMER_KINDS = new Set([
  'TrainingRun',
  'ModelArtifact',
  'PlaybookProgram',
]);

export const FACTOR_SHA256_RE = /^[a-f0-9]{64}$/;
export const FACTOR_COMMIT_SHA_RE = /^[a-f0-9]{7,64}$/;
export const FACTOR_REF_URI_RE = /^(?:(?:gs|s3|file|foundry|artifact):\/\/[^\s]{3,500}|sha256:[a-f0-9]{64}|[A-Za-z0-9._/-][A-Za-z0-9._:/-]{1,499})$/;

const MAX_DEFINITION_SPEC_BYTES = 16_384;
const MAX_EXPRESSION_AST_BYTES = 16_384;
const MAX_TRANSFORM_CONFIG_BYTES = 16_384;
const MAX_HORIZON_MAPPING_BYTES = 8_192;
const MAX_REF_URI_LEN = 512;
const MAX_INLINE_NUMERIC_ARRAY_LEN = 32;
export const MAX_FACTOR_JSON_NESTING_DEPTH = 24;
const BASE64_BLOB_RE = /(?:data:[^;]+;base64,[A-Za-z0-9+/=]{32,}|^[A-Za-z0-9+/]{256,}={0,2}$)/;

const FORBIDDEN_RAW_BLOB_KEYS = new Set([
  'weights',
  'modelWeights',
  'model_weights',
  'stateDict',
  'state_dict',
  'tensor',
  'tensors',
  'rawMatrix',
  'raw_matrix',
  'featureMatrix',
  'feature_matrix',
  'matrixValues',
  'matrix_values',
  'rawData',
  'raw_data',
  'modelBytes',
  'model_bytes',
  'pickle',
  'npzBase64',
  'parquetBase64',
  'boosterString',
  'booster_string',
]);

const DEFINITION_FORBIDDEN_CONFIG_KEYS = new Set([
  'modelFamily',
  'model_family',
  'hyperparameters',
  'learningRate',
  'learning_rate',
  'nEstimators',
  'n_estimators',
  'epochs',
  'lambdaGrid',
  'lambda_grid',
  'rebalHours',
  'rebal_hours',
  'allocation',
  'allocatedCapital',
  'leverage',
  'riskPolicyRef',
  'transformKind',
  'transforms',
  'csRobustZClip',
  'tsZLookbackHours',
  'feeBps',
  'slippageBps',
  'arms',
]);

const PYTHON_EXPR_FORBIDDEN_STRATEGY_KEYS = new Set([
  'hyperparameters',
  'learningRate',
  'learning_rate',
  'nEstimators',
  'n_estimators',
  'epochs',
  'leverage',
  'allocation',
  'allocatedCapital',
  'riskPolicyRef',
  'strategyFamily',
  'arms',
  'armName',
  'feeBps',
  'slippageBps',
  'rebalHours',
  'rebal_hours',
  'maxWeight',
  'max_weight',
  'legFailurePolicy',
  'toxicityGuardMode',
  'catastrophic_sl_bps',
]);

const TRANSFORM_FORBIDDEN_MODEL_KEYS = new Set([
  'hyperparameters',
  'learningRate',
  'learning_rate',
  'nEstimators',
  'n_estimators',
  'epochs',
  'leverage',
  'allocation',
  'allocatedCapital',
  'riskPolicyRef',
  'legFailurePolicy',
  'toxicityGuardMode',
  'arms',
]);

function isPlainObjectFactor(val) {
  return val !== null && typeof val === 'object' && !Array.isArray(val);
}

function parseJsonObjectBounded(raw, maxLen, fieldName) {
  if (typeof raw !== 'string') {
    return { ok: false, code: `invalid_${fieldName}_type`, error: `${fieldName} must be a JSON string`, value: null };
  }
  const trimmed = raw.trim();
  if (!trimmed || trimmed.length > maxLen) {
    return { ok: false, code: `invalid_${fieldName}_length`, error: `${fieldName} must be 2..${maxLen} chars`, value: null };
  }
  let parsed;
  try {
    parsed = JSON.parse(trimmed);
  } catch (err) {
    return { ok: false, code: `malformed_${fieldName}_json`, error: `${fieldName} is not valid JSON: ${err.message}`, value: null };
  }
  if (!isPlainObjectFactor(parsed) || Object.keys(parsed).length === 0) {
    return { ok: false, code: `invalid_${fieldName}_object`, error: `${fieldName} must be a non-empty JSON object`, value: null };
  }
  return { ok: true, code: 'ok', error: null, value: parsed };
}

export function findForbiddenKeyRecursive(value, forbiddenSet, depth = 0, maxDepth = MAX_FACTOR_JSON_NESTING_DEPTH) {
  if (value === null || value === undefined || typeof value !== 'object') return null;
  if (depth > maxDepth) {
    return { kind: 'nesting_depth_exceeded', depth, maxDepth };
  }
  if (Array.isArray(value)) {
    for (const item of value) {
      const hit = findForbiddenKeyRecursive(item, forbiddenSet, depth + 1, maxDepth);
      if (hit) return hit;
    }
    return null;
  }
  for (const [k, v] of Object.entries(value)) {
    if (forbiddenSet.has(k)) return { kind: 'forbidden_key', key: k, depth };
    const hit = findForbiddenKeyRecursive(v, forbiddenSet, depth + 1, maxDepth);
    if (hit) return hit;
  }
  return null;
}

export function detectInlineMatrixOrWeightBlob(value, depth = 0, maxDepth = MAX_FACTOR_JSON_NESTING_DEPTH) {
  if (typeof value === 'string') {
    if (value.length > 4096) return 'oversized_inline_string';
    if (BASE64_BLOB_RE.test(value.trim())) return 'base64_blob_forbidden';
    return null;
  }
  if (value === null || value === undefined || typeof value !== 'object') return null;
  if (depth > maxDepth) return 'nesting_depth_exceeded';
  if (Array.isArray(value)) {
    const numericCount = value.filter((x) => typeof x === 'number').length;
    if (numericCount > MAX_INLINE_NUMERIC_ARRAY_LEN) {
      return 'inline_numeric_vector_forbidden';
    }
    const numericSubArrayCount = value.filter(
      (x) => Array.isArray(x) && x.filter((n) => typeof n === 'number').length >= 2,
    ).length;
    if (numericSubArrayCount >= 2) {
      return 'inline_numeric_matrix_forbidden';
    }
    if (value.length > 128) return 'oversized_inline_array_forbidden';
    for (const item of value) {
      const found = detectInlineMatrixOrWeightBlob(item, depth + 1, maxDepth);
      if (found) return found;
    }
    return null;
  }
  if (isPlainObjectFactor(value)) {
    for (const [k, v] of Object.entries(value)) {
      if (FORBIDDEN_RAW_BLOB_KEYS.has(k)) return `forbidden_raw_payload_key:${k}`;
      const found = detectInlineMatrixOrWeightBlob(v, depth + 1, maxDepth);
      if (found) return found;
    }
  }
  return null;
}

export function validateReferenceUriOnly(raw, fieldName = 'ref') {
  if (typeof raw !== 'string') {
    return { ok: false, code: `invalid_${fieldName}`, error: `${fieldName} must be a string` };
  }
  const trimmed = raw.trim();
  if (!trimmed || trimmed.length > MAX_REF_URI_LEN) {
    return { ok: false, code: `invalid_${fieldName}_length`, error: `${fieldName} must be 1..${MAX_REF_URI_LEN} chars` };
  }
  if (BASE64_BLOB_RE.test(trimmed) || trimmed.startsWith('data:') || /\s/.test(trimmed)) {
    return { ok: false, code: `forbidden_inline_blob_in_${fieldName}`, error: `${fieldName} must be a clean URI/path reference, never raw data/base64` };
  }
  if (!FACTOR_REF_URI_RE.test(trimmed)) {
    return { ok: false, code: `invalid_${fieldName}_format`, error: `${fieldName} must be a valid URI or repository path` };
  }
  return { ok: true, code: 'ok', error: null, value: trimmed };
}

export function validateFactorDefinitionSpecJson(raw) {
  const parsed = parseJsonObjectBounded(raw, MAX_DEFINITION_SPEC_BYTES, 'definitionSpecJson');
  if (!parsed.ok) return parsed;
  const forbiddenDefHit = findForbiddenKeyRecursive(
    parsed.value,
    DEFINITION_FORBIDDEN_CONFIG_KEYS,
    0,
    MAX_FACTOR_JSON_NESTING_DEPTH,
  );
  if (forbiddenDefHit) {
    if (forbiddenDefHit.kind === 'nesting_depth_exceeded') {
      return {
        ok: false,
        code: 'nesting_depth_exceeded',
        error: `definitionSpecJson exceeds max nesting depth ${forbiddenDefHit.maxDepth} (depth=${forbiddenDefHit.depth})`,
        value: null,
      };
    }
    return {
      ok: false,
      code: 'transform_or_model_config_in_definition',
      error: `Logical Factor definitionSpecJson must not contain transform/model config key "${forbiddenDefHit.key}"`,
      value: null,
    };
  }
  const blobErr = detectInlineMatrixOrWeightBlob(parsed.value, 0, MAX_FACTOR_JSON_NESTING_DEPTH);
  if (blobErr) return { ok: false, code: blobErr, error: `definitionSpecJson rejected: ${blobErr}`, value: null };
  if (Object.keys(parsed.value).length === 1 && (Object.hasOwn(parsed.value, 'Terminal') || Object.hasOwn(parsed.value, 'Call'))) {
    return {
      ok: false,
      code: 'executable_ast_in_logical_definition',
      error: 'Place executable FactorAst in FactorVersion.expressionAstJson, not Factor.definitionSpecJson',
      value: null,
    };
  }
  if (!Array.isArray(parsed.value.inputs) || parsed.value.inputs.length === 0
    || !parsed.value.inputs.every((x) => typeof x === 'string' && x.trim().length > 0 && x.length <= 120)) {
    return {
      ok: false,
      code: 'missing_definition_inputs',
      error: 'definitionSpecJson.inputs must be a non-empty array of input field names',
      value: null,
    };
  }
  if (typeof parsed.value.formula !== 'string' || !parsed.value.formula.trim() || parsed.value.formula.length > 2000) {
    return {
      ok: false,
      code: 'missing_definition_formula',
      error: 'definitionSpecJson.formula must be a non-empty logical formula string',
      value: null,
    };
  }
  return { ok: true, code: 'ok', error: null, value: parsed.value };
}

export function validateFactorExpressionAstJson(expressionKind, expressionAstJson) {
  if (!FACTOR_EXPRESSION_KINDS.has(expressionKind)) {
    return { ok: false, code: 'invalid_expression_kind', error: `Unsupported expressionKind: ${expressionKind}`, value: null };
  }
  if (expressionKind === 'rust_factor_ast') {
    if (typeof expressionAstJson !== 'string' || !expressionAstJson.trim()) {
      return { ok: false, code: 'missing_rust_factor_ast', error: 'expressionAstJson is required when expressionKind=rust_factor_ast', value: null };
    }
    if (expressionAstJson.length > MAX_EXPRESSION_AST_BYTES) {
      return { ok: false, code: 'oversized_expression_ast', error: 'expressionAstJson exceeds max length', value: null };
    }
    const astVerdict = validateFactorAst(expressionAstJson);
    if (!astVerdict.ok) {
      return { ok: false, code: astVerdict.code, error: astVerdict.error, value: null };
    }
    const parsed = JSON.parse(expressionAstJson);
    const blobErr = detectInlineMatrixOrWeightBlob(parsed, 0, 200);
    if (blobErr) return { ok: false, code: blobErr, error: `expressionAstJson rejected: ${blobErr}`, value: null };
    return { ok: true, code: 'ok', error: null, value: parsed };
  }

  // python_panel_transform: expressionAstJson is optional; when present, must be clean transform descriptor (no strategy config/weights)
  if (expressionAstJson === undefined || expressionAstJson === null) {
    return { ok: true, code: 'omitted', error: null, value: null };
  }
  const parsed = parseJsonObjectBounded(expressionAstJson, MAX_EXPRESSION_AST_BYTES, 'expressionAstJson');
  if (!parsed.ok) return parsed;
  const forbiddenExprHit = findForbiddenKeyRecursive(
    parsed.value,
    PYTHON_EXPR_FORBIDDEN_STRATEGY_KEYS,
    0,
    MAX_FACTOR_JSON_NESTING_DEPTH,
  );
  if (forbiddenExprHit) {
    if (forbiddenExprHit.kind === 'nesting_depth_exceeded') {
      return {
        ok: false,
        code: 'nesting_depth_exceeded',
        error: `expressionAstJson exceeds max nesting depth ${forbiddenExprHit.maxDepth} (depth=${forbiddenExprHit.depth})`,
        value: null,
      };
    }
    return {
      ok: false,
      code: 'strategy_config_in_expression_ast',
      error: `Strategy/model config key "${forbiddenExprHit.key}" cannot be placed in expressionAstJson`,
      value: null,
    };
  }
  const blobErr = detectInlineMatrixOrWeightBlob(parsed.value, 0, MAX_FACTOR_JSON_NESTING_DEPTH);
  if (blobErr) return { ok: false, code: blobErr, error: `expressionAstJson rejected: ${blobErr}`, value: null };
  return { ok: true, code: 'ok', error: null, value: parsed.value };
}

export function validateFactorTransformConfigJson(raw) {
  const parsed = parseJsonObjectBounded(raw, MAX_TRANSFORM_CONFIG_BYTES, 'transformConfigJson');
  if (!parsed.ok) return parsed;
  const keys = Object.keys(parsed.value);
  if (keys.length === 1 && (keys[0] === 'Terminal' || keys[0] === 'Call')) {
    return {
      ok: false,
      code: 'factor_ast_in_transform_config',
      error: 'Executable FactorAst node must be placed in expressionAstJson, not transformConfigJson',
      value: null,
    };
  }
  const forbiddenTransformHit = findForbiddenKeyRecursive(
    parsed.value,
    TRANSFORM_FORBIDDEN_MODEL_KEYS,
    0,
    MAX_FACTOR_JSON_NESTING_DEPTH,
  );
  if (forbiddenTransformHit) {
    if (forbiddenTransformHit.kind === 'nesting_depth_exceeded') {
      return {
        ok: false,
        code: 'nesting_depth_exceeded',
        error: `transformConfigJson exceeds max nesting depth ${forbiddenTransformHit.maxDepth} (depth=${forbiddenTransformHit.depth})`,
        value: null,
      };
    }
    return {
      ok: false,
      code: 'model_or_strategy_config_in_transform_config',
      error: `transformConfigJson must not contain model/strategy config key "${forbiddenTransformHit.key}"`,
      value: null,
    };
  }
  const blobErr = detectInlineMatrixOrWeightBlob(parsed.value, 0, MAX_FACTOR_JSON_NESTING_DEPTH);
  if (blobErr) return { ok: false, code: blobErr, error: `transformConfigJson rejected: ${blobErr}`, value: null };
  return { ok: true, code: 'ok', error: null, value: parsed.value };
}

function parseHorizonHoursToken(token) {
  if (typeof token !== 'string') return Number.NaN;
  const m = /^(\d+(?:\.\d+)?)(m|h|d)$/i.exec(token.trim());
  if (!m) return Number.NaN;
  const n = Number(m[1]);
  if (!Number.isFinite(n) || n <= 0) return Number.NaN;
  const unit = m[2].toLowerCase();
  if (unit === 'm') return n / 60;
  if (unit === 'h') return n;
  return n * 24;
}

export function validateFactorHorizonMappingJson(raw) {
  const parsed = parseJsonObjectBounded(raw, MAX_HORIZON_MAPPING_BYTES, 'horizonMappingJson');
  if (!parsed.ok) return parsed;
  const forbiddenHorizonHit = findForbiddenKeyRecursive(
    parsed.value,
    TRANSFORM_FORBIDDEN_MODEL_KEYS,
    0,
    MAX_FACTOR_JSON_NESTING_DEPTH,
  );
  if (forbiddenHorizonHit) {
    if (forbiddenHorizonHit.kind === 'nesting_depth_exceeded') {
      return {
        ok: false,
        code: 'nesting_depth_exceeded',
        error: `horizonMappingJson exceeds max nesting depth ${forbiddenHorizonHit.maxDepth} (depth=${forbiddenHorizonHit.depth})`,
        value: null,
      };
    }
    return {
      ok: false,
      code: 'model_or_strategy_config_in_horizon_mapping',
      error: `horizonMappingJson must not contain model/strategy config key "${forbiddenHorizonHit.key}"`,
      value: null,
    };
  }
  const blobErr = detectInlineMatrixOrWeightBlob(parsed.value, 0, MAX_FACTOR_JSON_NESTING_DEPTH);
  if (blobErr) return { ok: false, code: blobErr, error: `horizonMappingJson rejected: ${blobErr}`, value: null };
  const obj = parsed.value;
  if (typeof obj.barInterval !== 'string' || !Number.isFinite(parseHorizonHoursToken(obj.barInterval))) {
    return { ok: false, code: 'invalid_bar_interval', error: 'horizonMappingJson.barInterval must be a valid duration token (e.g. "1h")', value: null };
  }
  if (!Array.isArray(obj.targetHorizons) || obj.targetHorizons.length === 0 || obj.targetHorizons.length > 16) {
    return { ok: false, code: 'invalid_target_horizons', error: 'horizonMappingJson.targetHorizons must be a non-empty array of duration tokens', value: null };
  }
  let maxTargetHours = 0;
  for (const tok of obj.targetHorizons) {
    const hrs = parseHorizonHoursToken(tok);
    if (!Number.isFinite(hrs) || hrs <= 0) {
      return { ok: false, code: 'invalid_target_horizon_token', error: `Invalid targetHorizon token: ${JSON.stringify(tok)}`, value: null };
    }
    if (hrs > maxTargetHours) maxTargetHours = hrs;
  }
  if (obj.purgeGapHours !== undefined) {
    if (typeof obj.purgeGapHours !== 'number' || !Number.isFinite(obj.purgeGapHours) || obj.purgeGapHours < maxTargetHours) {
      return {
        ok: false,
        code: 'insufficient_purge_gap_hours',
        error: `horizonMappingJson.purgeGapHours (${obj.purgeGapHours}) must be >= max targetHorizon (${maxTargetHours}h)`,
        value: null,
      };
    }
  }
  if (obj.lookbackHours !== undefined) {
    const lbs = Array.isArray(obj.lookbackHours) ? obj.lookbackHours : [obj.lookbackHours];
    if (lbs.length === 0 || !lbs.every((x) => typeof x === 'number' && Number.isFinite(x) && x > 0)) {
      return { ok: false, code: 'invalid_lookback_hours', error: 'horizonMappingJson.lookbackHours must contain positive numbers', value: null };
    }
  }
  return { ok: true, code: 'ok', error: null, value: obj };
}

// Keep the declaration inside the canonical horizon mapping so formula, implementation,
// label, input columns and clocks share the same immutable, cross-language identity.
export function r28ProductionContract(names, transform) {
  return {
    ...r28ProductionProfile.contract,
    inputs: names.map(name => ({ name, dtype: 'float64', unit: r28ProductionProfile.columns[name] })),
    availability: transform.sourceShardMaxAvailableAtUtc ? 'bar_close' : 'unknown',
  };
}

function validProductionContract(mapping, transform, definition, datasetFamily, knownAt) {
  const c = mapping.productionContract;
  const exact = (o, keys) => isPlainObjectFactor(o) && Object.keys(o).length === keys.length
    && keys.every(k => Object.hasOwn(o, k));
  const equal = (a, b) => canonicalJsonBoundary(a) === canonicalJsonBoundary(b);
  const token = s => typeof s === 'string' && /^[a-z][a-z0-9_]{0,79}$/.test(s);
  const column = s => typeof s === 'string' && /^[A-Za-z][A-Za-z0-9_]{0,63}(?:\[[A-Z0-9]{1,32}\])?$/.test(s);
  const precision = s => ['float32', 'float64'].includes(s);
  const keys = ['schema', 'inputs', 'eventClock', 'availability', 'nullPolicy', 'outputPrecision', 'outputUnit', 'label'];
  if (c?.parityEvidence !== undefined) keys.push('parityEvidence');
  if (!exact(c, keys) || c.schema !== 'monday.feature_production.v1'
      || c.eventClock !== 'bar_open_utc' || !['unknown', 'bar_close'].includes(c.availability)
      || !token(c.nullPolicy) || !precision(c.outputPrecision) || !token(c.outputUnit)
      || !Array.isArray(c.inputs) || !c.inputs.length || c.inputs.length > 32
      || !c.inputs.every(i => exact(i, ['name', 'dtype', 'unit']) && column(i.name) && precision(i.dtype) && token(i.unit))
      || new Set(c.inputs.map(i => i.name)).size !== c.inputs.length
      || !Array.isArray(definition.inputs) || !equal(c.inputs.map(i => i.name), definition.inputs)
      || !exact(c.label, ['inputs', 'method', 'execution', 'costBasis', 'unit'])
      || ![c.label.method, c.label.execution, c.label.costBasis, c.label.unit].every(token)
      || !Array.isArray(c.label.inputs) || !c.label.inputs.length || c.label.inputs.length > 32
      || !c.label.inputs.every(column) || !Number.isFinite(mapping.purgeGapHours)
      || new Set(mapping.targetHorizons).size !== mapping.targetHorizons.length
      || ![mapping.lookbackHours].flat().includes(definition.lookbackHours)
      || !Number.isFinite(definition.lookbackHours)) return false;
  // An attached comparison is a reference only. The producer cannot certify parity.
  if (Object.hasOwn(c, 'parityEvidence') && (!exact(c.parityEvidence, ['rustBuildSha256', 'comparisonSha256'])
      || !Object.values(c.parityEvidence).every(v => typeof v === 'string' && FACTOR_SHA256_RE.test(v)))) return false;
  if (datasetFamily === R28_DATASET_FAMILY_CONTRACT) {
    const { parityEvidence, ...profile } = c;
    if (mapping.barInterval !== '1h' || !equal(mapping.targetHorizons, ['4h', '12h', '24h'])
        || !equal(profile, r28ProductionContract(definition.inputs, transform))) return false;
  }
  const { sourceShardMaxOpenUtc: opened, sourceShardMaxAvailableAtUtc: available } = transform;
  if (c.availability === 'unknown') return opened === undefined && available === undefined;
  const utc = s => typeof s === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z$/.test(s)
    && Number.isFinite(Date.parse(s)) && new Date(Date.parse(s)).toISOString() === (s.includes('.') ? s : s.replace('Z', '.000Z'));
  return utc(opened) && utc(available) && Date.parse(available) <= Date.parse(knownAt)
    && Date.parse(available) - Date.parse(opened) === parseHorizonHoursToken(mapping.barInterval) * 3600000
    && typeof transform.sourceShardSha256 === 'string' && FACTOR_SHA256_RE.test(transform.sourceShardSha256);
}

export function factorProductionFields(mapping) {
  const c = mapping.productionContract;
  return {
    productionSchema: c.schema,
    eventClock: c.eventClock,
    nullPolicy: c.nullPolicy,
    inputColumns: c.inputs.map(i => i.name),
    availabilityBasis: c.availability,
    outputPrecision: c.outputPrecision,
    labelHorizons: mapping.targetHorizons,
    labelCostBasis: c.label.costBasis,
    labelExecution: c.label.execution,
    purgeGapHours: mapping.purgeGapHours,
    ...(c.parityEvidence ? { parityEvidenceDigest: c.parityEvidence.comparisonSha256 } : {}),
  };
}

function factorExpressionMatches(definition, mapping, family, slug, kind, expression) {
  if (!expression) return false;
  const expected = family === R28_DATASET_FAMILY_CONTRACT ? buildRustFactorAstForR28Slug(slug) : null;
  if (expected && (kind !== 'rust_factor_ast'
      || canonicalJsonBoundary(expression) !== canonicalJsonBoundary(expected))) return false;
  if (kind === 'python_panel_transform') {
    if (JSON.stringify(expression.inputs) !== JSON.stringify(definition.inputs)) return false;
    if (expression.lookbackHours !== undefined) {
      const windows = [expression.lookbackHours].flat();
      return expression.descriptorKind === kind && typeof expression.operator === 'string'
        && windows.every(w => Number.isFinite(w) && w > 0) && Math.max(...windows) === definition.lookbackHours;
    }
    return expression.kind === kind && expression.variable === definition.variable
      && expression.formula === definition.formula;
  }
  // Syntax, arity and depth have already passed validateFactorAst. Derive the
  // source set and longest rolling dependency path from the actual expression.
  const fields = new Set();
  function history(node) {
    if (node.Terminal) {
      if (node.Terminal.Field) fields.add(node.Terminal.Field);
      return 0;
    }
    const { operator, args } = node.Call;
    if (['Delta', 'Mean', 'ZScore', 'Std'].includes(operator)) {
      const raw = args[1]?.Terminal?.Constant;
      if (typeof raw !== 'string' || !/^[1-9]\d*$/.test(raw) || Number(raw) > 10000) return NaN;
      return history(args[0]) + Number(raw);
    }
    return Math.max(...args.map(history));
  }
  const hours = Math.max(1, history(expression)) * parseHorizonHoursToken(mapping.barInterval);
  return hours === definition.lookbackHours && fields.size === definition.inputs.length
    && definition.inputs.every(name => fields.has(name));
}

export function validateFactorProduction(mapping, transform, factor, family, knownAt, paramsDigest, kind, expression) {
  const definition = validateFactorDefinitionSpecJson(factor.definitionSpecJson);
  return definition.ok && validProductionContract(mapping, transform, definition.value, family, knownAt)
    && factorExpressionMatches(definition.value, mapping, family, factor.canonicalSlug, kind, expression)
    && paramsDigest === sha256HexBoundary(canonicalJsonBoundary({ transformConfig: transform, horizonMapping: mapping }));
}

export function computeCanonicalFactorDefinitionDigest({ family, factorCategory, definitionSpec }) {
  const parsedSpec = typeof definitionSpec === 'string' ? JSON.parse(definitionSpec) : definitionSpec;
  return sha256HexBoundary(canonicalJsonBoundary({
    family: String(family ?? '').trim(),
    factorCategory: String(factorCategory ?? '').trim(),
    definitionSpec: parsedSpec,
  }));
}

export function computeFactorVersionImmutabilityDigest({
  factorRef,
  expressionKind,
  expressionAstJson = null,
  transformConfigJson,
  horizonMappingJson,
  datasetFamily,
  splitRef,
  codeRepo,
  codeCommitSha,
  codePath,
  codeDigest,
  paramsDigest,
  featureMatrixRef,
  featureMatrixDigest,
}) {
  const expressionAst = expressionAstJson === undefined || expressionAstJson === null
    ? null
    : (typeof expressionAstJson === 'string' ? JSON.parse(expressionAstJson) : expressionAstJson);
  const transformConfig = typeof transformConfigJson === 'string'
    ? JSON.parse(transformConfigJson)
    : transformConfigJson;
  const horizonMapping = typeof horizonMappingJson === 'string'
    ? JSON.parse(horizonMappingJson)
    : horizonMappingJson;
  return sha256HexBoundary(canonicalJsonBoundary({
    factorRef: String(factorRef ?? '').trim(),
    expressionKind: String(expressionKind ?? '').trim(),
    expressionAst,
    transformConfig,
    horizonMapping,
    datasetFamily: String(datasetFamily ?? '').trim(),
    splitRef: String(splitRef ?? '').trim(),
    codeRepo: String(codeRepo ?? '').trim(),
    codeCommitSha: String(codeCommitSha ?? '').trim().toLowerCase(),
    codePath: String(codePath ?? '').trim(),
    codeDigest: String(codeDigest ?? '').trim().toLowerCase(),
    paramsDigest: String(paramsDigest ?? '').trim().toLowerCase(),
    featureMatrixRef: String(featureMatrixRef ?? '').trim(),
    featureMatrixDigest: String(featureMatrixDigest ?? '').trim().toLowerCase(),
  }));
}

export function canonicalizeJsonStringFactor(raw) {
  if (raw === undefined || raw === null) return null;
  const parsed = typeof raw === 'string' ? JSON.parse(raw) : raw;
  return canonicalJsonBoundary(parsed);
}

export function cmpCodepointFactor(a, b) {
  const sa = String(a ?? '');
  const sb = String(b ?? '');
  return sa < sb ? -1 : (sa > sb ? 1 : 0);
}

export function compareFactorEvaluationLedgerEntries(a, b) {
  const aMs = Date.parse(a?.evaluatedAt ?? '');
  const bMs = Date.parse(b?.evaluatedAt ?? '');
  if (Number.isFinite(aMs) && Number.isFinite(bMs)) {
    if (aMs !== bMs) return aMs - bMs;
  } else {
    const rawCmp = cmpCodepointFactor(a?.evaluatedAt, b?.evaluatedAt);
    if (rawCmp !== 0) return rawCmp;
  }
  return cmpCodepointFactor(a?.reportId, b?.reportId)
    || cmpCodepointFactor(a?.lifecycleState, b?.lifecycleState);
}

export function compareFactorStatusLedgerEntries(a, b) {
  const aMs = Date.parse(a?.updatedAt ?? '');
  const bMs = Date.parse(b?.updatedAt ?? '');
  if (Number.isFinite(aMs) && Number.isFinite(bMs)) {
    if (aMs !== bMs) return aMs - bMs;
  } else {
    const rawCmp = cmpCodepointFactor(a?.updatedAt, b?.updatedAt);
    if (rawCmp !== 0) return rawCmp;
  }
  return cmpCodepointFactor(a?.falsifyingEvaluationRef, b?.falsifyingEvaluationRef)
    || cmpCodepointFactor(a?.falsifyingDirectiveRef, b?.falsifyingDirectiveRef)
    || cmpCodepointFactor(a?.status, b?.status)
    || cmpCodepointFactor(a?.reason, b?.reason);
}

export function compareFactorVersionChronology(a, b) {
  const aKnownMs = Date.parse(a?.knownAt ?? '');
  const bKnownMs = Date.parse(b?.knownAt ?? '');
  if (Number.isFinite(aKnownMs) && Number.isFinite(bKnownMs)) {
    if (aKnownMs !== bKnownMs) return aKnownMs - bKnownMs;
  } else if (Number.isFinite(aKnownMs) !== Number.isFinite(bKnownMs)) {
    return Number.isFinite(aKnownMs) ? 1 : -1;
  } else {
    const knownCmp = cmpCodepointFactor(a?.knownAt, b?.knownAt);
    if (knownCmp !== 0) return knownCmp;
  }
  const aCreatedRaw = a?.createdAt ?? a?.knownAt ?? '';
  const bCreatedRaw = b?.createdAt ?? b?.knownAt ?? '';
  const aCreatedMs = Date.parse(aCreatedRaw);
  const bCreatedMs = Date.parse(bCreatedRaw);
  if (Number.isFinite(aCreatedMs) && Number.isFinite(bCreatedMs)) {
    if (aCreatedMs !== bCreatedMs) return aCreatedMs - bCreatedMs;
  } else if (Number.isFinite(aCreatedMs) !== Number.isFinite(bCreatedMs)) {
    return Number.isFinite(aCreatedMs) ? 1 : -1;
  } else {
    const createdCmp = cmpCodepointFactor(aCreatedRaw, bCreatedRaw);
    if (createdCmp !== 0) return createdCmp;
  }
  return cmpCodepointFactor(a?.factorVersionId, b?.factorVersionId);
}

const MAX_FACTORY_CANDIDATE_LEDGER_BYTES = 65_536;
const MAX_FACTORY_BASELINE_CONTEXT_BYTES = 32_768;
const MAX_INCREMENTAL_VALUE_BYTES = 16_384;
const ALLOWED_LEDGER_CANDIDATE_OUTCOMES = new Set([
  'pending_independent_review',
  'falsified_retained',
  'rejected_retained',
  'eliminated_pre_eval',
  'skipped_budget_exhausted',
]);

export function validateFactorFactoryCandidateLedgerJson(raw, expectedCounts = null) {
  if (typeof raw !== 'string') {
    return { ok: false, code: 'invalid_candidate_ledger_type', error: 'candidateLedgerJson must be a JSON string', value: null };
  }
  const trimmed = raw.trim();
  if (trimmed.length < 2 || trimmed.length > MAX_FACTORY_CANDIDATE_LEDGER_BYTES) {
    return { ok: false, code: 'invalid_candidate_ledger_length', error: 'candidateLedgerJson length out of bounds', value: null };
  }
  let parsed;
  try {
    parsed = JSON.parse(trimmed);
  } catch (err) {
    return { ok: false, code: 'malformed_candidate_ledger_json', error: `Invalid candidateLedgerJson: ${err.message}`, value: null };
  }
  if (!Array.isArray(parsed) || parsed.length > 256) {
    return { ok: false, code: 'invalid_candidate_ledger_array', error: 'candidateLedgerJson must be a JSON array (<= 256 entries)', value: null };
  }
  for (const item of parsed) {
    const blobErr = detectInlineMatrixOrWeightBlob(item, 0, MAX_FACTOR_JSON_NESTING_DEPTH);
    if (blobErr) {
      return { ok: false, code: blobErr, error: `candidateLedgerJson entry rejected: ${blobErr}`, value: null };
    }
  }

  const seenCandidateIds = new Set();
  const evaluatedVersions = new Set();
  const evaluatedReports = new Set();
  let pitRejected = 0;
  let exprRejected = 0;
  let corrRejected = 0;
  let budgetSkipped = 0;
  let evaluated = 0;
  let pendingReview = 0;
  let falsified = 0;

  for (const item of parsed) {
    if (!isPlainObjectFactor(item)) {
      return { ok: false, code: 'invalid_candidate_entry', error: 'Each candidateLedgerJson entry must be a JSON object', value: null };
    }
    const cid = typeof item.candidateId === 'string' ? item.candidateId.trim() : '';
    const slug = typeof item.canonicalSlug === 'string' ? item.canonicalSlug.trim() : '';
    if (!cid || !slug || seenCandidateIds.has(cid)) {
      return { ok: false, code: 'duplicate_or_missing_candidate_id', error: 'Each candidate entry requires unique candidateId and canonicalSlug', value: null };
    }
    seenCandidateIds.add(cid);
    if (!FACTORY_ELIMINATION_STAGES.has(item.eliminationStage)) {
      return { ok: false, code: 'invalid_elimination_stage', error: `Unsupported eliminationStage: ${item.eliminationStage}`, value: null };
    }
    if (!ALLOWED_LEDGER_CANDIDATE_OUTCOMES.has(item.outcome)) {
      return {
        ok: false,
        code: 'forbidden_or_auto_promoted_candidate_outcome',
        error: `Factory candidate outcome "${item.outcome}" is forbidden (auto-promotion prohibited)`,
        value: null,
      };
    }
    if (item.autoPromoted === true || item.promoted === true) {
      return { ok: false, code: 'auto_promotion_forbidden', error: 'Factory run cannot mark any candidate autoPromoted/promoted', value: null };
    }

    if (item.eliminationStage === 'pit_causality_or_coverage') {
      pitRejected += 1;
      if (item.innerDevEvaluated === true || item.outcome === 'pending_independent_review') {
        return { ok: false, code: 'inconsistent_pit_rejection', error: 'PIT-rejected candidate cannot be evaluated on inner_dev', value: null };
      }
    } else if (item.eliminationStage === 'stage1_expression_dedup') {
      exprRejected += 1;
      if (item.innerDevEvaluated === true || item.outcome === 'pending_independent_review') {
        return { ok: false, code: 'inconsistent_expr_dedup_rejection', error: 'Expression-dedup rejected candidate cannot be evaluated on inner_dev', value: null };
      }
    } else if (item.eliminationStage === 'stage2_train_rank_corr_dedup') {
      corrRejected += 1;
      if (item.innerDevEvaluated === true || item.outcome === 'pending_independent_review') {
        return { ok: false, code: 'inconsistent_corr_dedup_rejection', error: 'Correlation-dedup rejected candidate cannot be evaluated on inner_dev', value: null };
      }
    } else if (item.eliminationStage === 'budget_exhausted') {
      budgetSkipped += 1;
      if (item.innerDevEvaluated === true || item.outcome !== 'skipped_budget_exhausted') {
        return { ok: false, code: 'inconsistent_budget_skipped', error: 'Budget-skipped candidate cannot be evaluated on inner_dev', value: null };
      }
    } else {
      // Each evaluated version and its report must identify exactly one candidate.
      if (item.innerDevEvaluated !== true
        || ![item.factorId, item.factorVersionId, item.reportId].every((id) => typeof id === 'string' && id.trim() && id.trim() === id)
        || ![item.canonicalDefinitionDigest, item.immutabilityDigest].every((d) => typeof d === 'string' && FACTOR_SHA256_RE.test(d))
        || evaluatedVersions.has(item.factorVersionId) || evaluatedReports.has(item.reportId)) {
        return { ok: false, code: 'invalid_candidate_binding', error: 'Missing or ambiguous evaluated candidate identity', value: null };
      }
      evaluatedVersions.add(item.factorVersionId);
      evaluatedReports.add(item.reportId);
      evaluated += 1;
      if (item.outcome === 'pending_independent_review') {
        if (item.eliminationStage !== 'none') {
          return { ok: false, code: 'pending_review_with_elimination', error: 'pending_independent_review candidate must have eliminationStage="none"', value: null };
        }
        pendingReview += 1;
      } else if (item.outcome === 'falsified_retained' || item.outcome === 'rejected_retained') {
        if (item.eliminationStage === 'none') {
          return { ok: false, code: 'falsified_missing_elimination_stage', error: 'Falsified candidate must record non-none eliminationStage', value: null };
        }
        falsified += 1;
      } else {
        return { ok: false, code: 'invalid_inner_dev_candidate_outcome', error: `Evaluated candidate has invalid outcome ${item.outcome}`, value: null };
      }
    }
  }

  if (expectedCounts) {
    if (
      parsed.length !== expectedCounts.generatedCount
      || pitRejected !== expectedCounts.pitCoverageRejectedCount
      || exprRejected !== expectedCounts.exprDedupRejectedCount
      || corrRejected !== expectedCounts.corrDedupRejectedCount
      || budgetSkipped !== expectedCounts.budgetSkippedCount
      || evaluated !== expectedCounts.innerDevEvaluatedCount
      || pendingReview !== expectedCounts.pendingIndependentReviewCount
      || falsified !== expectedCounts.falsifiedRetainedCount
    ) {
      return {
        ok: false,
        code: 'candidate_ledger_funnel_count_mismatch',
        error: 'candidateLedgerJson stage counts do not reconcile with declared factory funnel counts',
        value: null,
      };
    }
  }

  return { ok: true, code: 'ok', error: null, value: parsed };
}

export function validateFactorFactoryBaselineContextJson(raw) {
  if (raw === undefined || raw === null) return { ok: true, code: 'omitted', error: null, value: null };
  const parsed = parseJsonObjectBounded(raw, MAX_FACTORY_BASELINE_CONTEXT_BYTES, 'baselineContextJson');
  if (!parsed.ok) return parsed;
  const blobErr = detectInlineMatrixOrWeightBlob(parsed.value, 0, MAX_FACTOR_JSON_NESTING_DEPTH);
  if (blobErr) return { ok: false, code: blobErr, error: `baselineContextJson rejected: ${blobErr}`, value: null };
  return { ok: true, code: 'ok', error: null, value: parsed.value };
}

export function validateFactorIncrementalValueJson(raw, { requireComplete = false } = {}) {
  if (raw === undefined || raw === null) {
    if (requireComplete) {
      return { ok: false, code: 'missing_incremental_value_json', error: 'incrementalValueJson is required for evaluated candidate admission review', value: null };
    }
    return { ok: true, code: 'omitted', error: null, value: null };
  }
  const parsed = parseJsonObjectBounded(raw, MAX_INCREMENTAL_VALUE_BYTES, 'incrementalValueJson');
  if (!parsed.ok) return parsed;
  const blobErr = detectInlineMatrixOrWeightBlob(parsed.value, 0, MAX_FACTOR_JSON_NESTING_DEPTH);
  if (blobErr) return { ok: false, code: blobErr, error: `incrementalValueJson rejected: ${blobErr}`, value: null };
  const obj = parsed.value;
  if (requireComplete) {
    if (obj.fitSplit !== 'train' || obj.evaluateSplit !== 'inner_dev') {
      return { ok: false, code: 'invalid_incremental_splits', error: 'incrementalValueJson must fit strictly on train and evaluate on inner_dev', value: null };
    }
    if (typeof obj.incrementalRankIc24h !== 'number' || !Number.isFinite(obj.incrementalRankIc24h)
      || typeof obj.incrementalNetReturnBps6bp !== 'number' || !Number.isFinite(obj.incrementalNetReturnBps6bp)) {
      return { ok: false, code: 'missing_incremental_metrics', error: 'incrementalValueJson must include finite incrementalRankIc24h and incrementalNetReturnBps6bp', value: null };
    }
  }
  return { ok: true, code: 'ok', error: null, value: obj };
}

export function computeFactorFactoryRunDigest({
  factoryRunId,
  studyRef,
  datasetFamily,
  factorFamily,
  trainSplitRef,
  innerDevSplitRef,
  frozenRulesDigest,
  sourceShardDigest,
  stopReason,
  maxCandidatesGenerated,
  maxInnerDevEvaluations,
  maxCpuSeconds,
  maxWallSeconds = null,
  consumedCpuSeconds,
  consumedWallSeconds = null,
  generatedCount,
  pitCoverageRejectedCount,
  exprDedupRejectedCount,
  corrDedupRejectedCount,
  innerDevEvaluatedCount,
  budgetSkippedCount = 0,
  pendingIndependentReviewCount,
  falsifiedRetainedCount,
  priorCumulativeTrials,
  newEvaluatedTrials,
  cumulativeTrialsDenominator,
  candidateLedger,
  baselineContext = null,
  startedAt,
  completedAt,
  knownAt,
}) {
  const parsedLedger = typeof candidateLedger === 'string' ? JSON.parse(candidateLedger) : candidateLedger;
  const parsedBaseline = baselineContext === undefined || baselineContext === null
    ? null
    : (typeof baselineContext === 'string' ? JSON.parse(baselineContext) : baselineContext);
  return sha256HexBoundary(canonicalJsonBoundary({
    factoryRunId: String(factoryRunId ?? '').trim(),
    studyRef: String(studyRef ?? '').trim(),
    datasetFamily: String(datasetFamily ?? '').trim(),
    factorFamily: String(factorFamily ?? '').trim(),
    trainSplitRef: String(trainSplitRef ?? '').trim(),
    innerDevSplitRef: String(innerDevSplitRef ?? '').trim(),
    frozenRulesDigest: String(frozenRulesDigest ?? '').trim().toLowerCase(),
    sourceShardDigest: String(sourceShardDigest ?? '').trim().toLowerCase(),
    stopReason: String(stopReason ?? '').trim(),
    maxCandidatesGenerated: Number(maxCandidatesGenerated),
    maxInnerDevEvaluations: Number(maxInnerDevEvaluations),
    maxCpuSeconds: Number(Number(maxCpuSeconds).toFixed(6)),
    maxWallSeconds: maxWallSeconds === null || maxWallSeconds === undefined ? null : Number(Number(maxWallSeconds).toFixed(6)),
    consumedCpuSeconds: Number(Number(consumedCpuSeconds).toFixed(6)),
    consumedWallSeconds: consumedWallSeconds === null || consumedWallSeconds === undefined ? null : Number(Number(consumedWallSeconds).toFixed(6)),
    generatedCount: Number(generatedCount),
    pitCoverageRejectedCount: Number(pitCoverageRejectedCount),
    exprDedupRejectedCount: Number(exprDedupRejectedCount),
    corrDedupRejectedCount: Number(corrDedupRejectedCount),
    innerDevEvaluatedCount: Number(innerDevEvaluatedCount),
    budgetSkippedCount: Number(budgetSkippedCount ?? 0),
    pendingIndependentReviewCount: Number(pendingIndependentReviewCount),
    falsifiedRetainedCount: Number(falsifiedRetainedCount),
    priorCumulativeTrials: Number(priorCumulativeTrials),
    newEvaluatedTrials: Number(newEvaluatedTrials),
    cumulativeTrialsDenominator: Number(cumulativeTrialsDenominator),
    candidateLedger: parsedLedger,
    baselineContext: parsedBaseline,
    startedAt: String(startedAt ?? '').trim(),
    completedAt: String(completedAt ?? '').trim(),
    knownAt: String(knownAt ?? '').trim(),
  }));
}

export function normalizeAdmissionOutcomeToLifecycleState(outcome) {
  if (outcome === 'pending_independent_review') return 'pending_independent_review';
  if (outcome === 'falsified_retained' || outcome === 'rejected_retained') return 'falsified_retained';
  if (outcome === 'approved_for_production' || outcome === 'promoted') return 'evaluated_supported';
  return 'falsified_retained';
}

export function compareFactorAdmissionReviewEntries(a, b) {
  const aMs = Date.parse(a?.reviewedAt ?? '');
  const bMs = Date.parse(b?.reviewedAt ?? '');
  if (Number.isFinite(aMs) && Number.isFinite(bMs)) {
    if (aMs !== bMs) return aMs - bMs;
  } else {
    const rawCmp = cmpCodepointFactor(a?.reviewedAt, b?.reviewedAt);
    if (rawCmp !== 0) return rawCmp;
  }
  return cmpCodepointFactor(a?.factoryRunId, b?.factoryRunId)
    || cmpCodepointFactor(a?.reportId, b?.reportId)
    || cmpCodepointFactor(a?.lifecycleState, b?.lifecycleState)
    || cmpCodepointFactor(a?.outcome, b?.outcome);
}

export function compareFactorCombinedStateEvents(a, b) {
  const aMs = Date.parse(a?.timestamp ?? '');
  const bMs = Date.parse(b?.timestamp ?? '');
  if (Number.isFinite(aMs) && Number.isFinite(bMs)) {
    if (aMs !== bMs) return aMs - bMs;
  } else {
    const rawCmp = cmpCodepointFactor(a?.timestamp, b?.timestamp);
    if (rawCmp !== 0) return rawCmp;
  }
  return cmpCodepointFactor(a?.eventKind, b?.eventKind)
    || cmpCodepointFactor(a?.anchorId, b?.anchorId)
    || cmpCodepointFactor(a?.lifecycleState, b?.lifecycleState);
}
