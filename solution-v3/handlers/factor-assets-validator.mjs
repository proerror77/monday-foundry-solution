// Pure, zero-import JavaScript validators and deterministic RFC-4634 SHA-256 digest helpers
// for MondayV3 P2 Factor Assets & Lineage (`Factor`, `FactorVersion`, cross-model consumption).
//
// Invariants:
//   - Zero Node imports, zero external I/O (bundled verbatim into `solution-v3/package/implementation.mjs`).
//   - Strict expression vs transform vs strategy config separation (`表达式与配置分离`).
//   - Reference-digest-only storage (`矩阵和模型仅存引用摘要`): rejects raw numeric matrices, serialized
//     model weights, base64 tensors, or oversized inline blobs.
//   - Deterministic canonical JSON SHA-256 digests (`canonicalDefinitionDigest`, `immutabilityDigest`).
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
  'evaluated_supported',
  'falsified_retained',
  'superseded',
]);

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
