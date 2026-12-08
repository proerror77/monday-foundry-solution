import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { MANIFEST_INDEX_SCHEMA_VERSION, verifyManifestIndex } from '../solution-v2/integrations/domain-collectors.mjs';
import { DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCE_TYPES } from '../solution-v2/resources/domains.mjs';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const CONTRACTS_DIR = join(REPO_ROOT, 'contracts');
const PIPELINE_DIR = join(REPO_ROOT, 'research-pipeline');
const ARCHITECTURE_MD = join(REPO_ROOT, 'ARCHITECTURE.md');
const SHA256_RE = /^[a-f0-9]{64}$/;
const EXPECTED_PARITY_SPEC_SHA256 = '85064ca4eb9854e17fead1ff3be4df60de17e1c6cd55dd002963c6dd0416bc7b';
const EXPECTED_LAYER1_GZ_SHA256 = '2c1f4fe6240af9b12e3dffc7360a48a8dc5dd688aba2f14746939eaf00086660';

function walkFiles(dir) {
  const out = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === '.git' || entry.name === 'node_modules') continue;
    const full = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...walkFiles(full));
    else if (entry.isFile()) out.push(full);
  }
  return out.sort();
}

function sha256File(path) {
  return createHash('sha256').update(readFileSync(path)).digest('hex');
}

function isPublicIpv4(candidate) {
  const parts = candidate.split('.').map(Number);
  if (parts.length !== 4 || parts.some(n => !Number.isInteger(n) || n < 0 || n > 255)) return false;
  const [a, b] = parts;
  if (a === 127 || a === 0 || a === 10) return false;
  if (a === 172 && b >= 16 && b <= 31) return false;
  if (a === 192 && b === 168) return false;
  if (a === 169 && b === 254) return false;
  if (a === 100 && b >= 64 && b <= 127) return false;
  // Exclude RFC 5737 documentation ranges
  if ((a === 192 && b === 0 && parts[2] === 2) || (a === 198 && b === 51 && parts[2] === 100) || (a === 203 && b === 0 && parts[2] === 113)) {
    return false;
  }
  return true;
}

const RFC3339_DATE_TIME_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;
const SUPPORTED_SCHEMA_KEYWORDS = new Set([
  '$schema', '$id', '$defs', '$ref', 'title', 'description', 'default',
  'type', 'const', 'enum',
  'required', 'properties', 'additionalProperties', 'minProperties',
  'items', 'minItems', 'maxItems', 'uniqueItems', 'contains',
  'minLength', 'maxLength', 'pattern', 'format',
  'minimum', 'maximum', 'exclusiveMinimum', 'exclusiveMaximum',
  'oneOf', 'anyOf', 'not',
]);

function deepEqualJson(a, b) {
  if (a === b) return true;
  if (a === null || b === null || typeof a !== typeof b) return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    return a.every((v, i) => deepEqualJson(v, b[i]));
  }
  if (typeof a === 'object') {
    const ka = Object.keys(a).sort();
    const kb = Object.keys(b).sort();
    if (ka.length !== kb.length || !ka.every((k, i) => k === kb[i])) return false;
    return ka.every(k => deepEqualJson(a[k], b[k]));
  }
  return false;
}

function resolveJsonPointer(rootSchema, ref) {
  if (ref === '#') return rootSchema;
  if (!ref.startsWith('#/')) {
    throw new Error(`Unsupported external $ref: ${ref}`);
  }
  let cur = rootSchema;
  for (const part of ref.slice(2).split('/')) {
    const key = part.replace(/~1/g, '/').replace(/~0/g, '~');
    if (cur === null || typeof cur !== 'object' || !Object.hasOwn(cur, key)) {
      throw new Error(`Unresolvable $ref: ${ref}`);
    }
    cur = cur[key];
  }
  return cur;
}

function assertOnlySupportedKeywords(schema, pointer = '#') {
  if (!schema || typeof schema !== 'object' || Array.isArray(schema)) return;
  for (const key of Object.keys(schema)) {
    if (!SUPPORTED_SCHEMA_KEYWORDS.has(key)) {
      throw new Error(`Unsupported JSON Schema keyword "${key}" at ${pointer}`);
    }
  }
  if (schema.$defs) {
    for (const [k, v] of Object.entries(schema.$defs)) {
      assertOnlySupportedKeywords(v, `${pointer}/$defs/${k}`);
    }
  }
  if (schema.properties) {
    for (const [k, v] of Object.entries(schema.properties)) {
      assertOnlySupportedKeywords(v, `${pointer}/properties/${k}`);
    }
  }
  if (schema.additionalProperties && typeof schema.additionalProperties === 'object') {
    assertOnlySupportedKeywords(schema.additionalProperties, `${pointer}/additionalProperties`);
  }
  if (schema.items && typeof schema.items === 'object') {
    assertOnlySupportedKeywords(schema.items, `${pointer}/items`);
  }
  if (schema.contains) assertOnlySupportedKeywords(schema.contains, `${pointer}/contains`);
  if (schema.not) assertOnlySupportedKeywords(schema.not, `${pointer}/not`);
  if (Array.isArray(schema.oneOf)) {
    schema.oneOf.forEach((s, i) => assertOnlySupportedKeywords(s, `${pointer}/oneOf/${i}`));
  }
  if (Array.isArray(schema.anyOf)) {
    schema.anyOf.forEach((s, i) => assertOnlySupportedKeywords(s, `${pointer}/anyOf/${i}`));
  }
}

function matchesJsonType(value, expected) {
  if (expected === 'null') return value === null;
  if (expected === 'boolean') return typeof value === 'boolean';
  if (expected === 'string') return typeof value === 'string';
  if (expected === 'number') return typeof value === 'number' && Number.isFinite(value);
  if (expected === 'integer') return typeof value === 'number' && Number.isInteger(value);
  if (expected === 'array') return Array.isArray(value);
  if (expected === 'object') return value !== null && typeof value === 'object' && !Array.isArray(value);
  throw new Error(`Unknown JSON Schema type: ${expected}`);
}

/** Strict zero-dependency Draft 2020-12 validator covering all keywords used in contracts/*.schema.json. */
function validateSchema(rootSchema, value, schema = rootSchema, path = '$') {
  const errors = [];
  if (schema.$ref) {
    const target = resolveJsonPointer(rootSchema, schema.$ref);
    errors.push(...validateSchema(rootSchema, value, target, path));
  }
  if (schema.type !== undefined) {
    const types = Array.isArray(schema.type) ? schema.type : [schema.type];
    if (!types.some(t => matchesJsonType(value, t))) {
      errors.push(`${path}: expected type ${types.join('|')}, got ${value === null ? 'null' : Array.isArray(value) ? 'array' : typeof value}`);
      return errors;
    }
  }
  if (Object.hasOwn(schema, 'const') && !deepEqualJson(value, schema.const)) {
    errors.push(`${path}: expected const ${JSON.stringify(schema.const)}, got ${JSON.stringify(value)}`);
  }
  if (Array.isArray(schema.enum) && !schema.enum.some(candidate => deepEqualJson(value, candidate))) {
    errors.push(`${path}: value ${JSON.stringify(value)} not in enum`);
  }
  if (typeof value === 'string') {
    if (schema.minLength !== undefined && value.length < schema.minLength) {
      errors.push(`${path}: string length ${value.length} < minLength ${schema.minLength}`);
    }
    if (schema.maxLength !== undefined && value.length > schema.maxLength) {
      errors.push(`${path}: string length ${value.length} > maxLength ${schema.maxLength}`);
    }
    if (schema.pattern !== undefined && !(new RegExp(schema.pattern).test(value))) {
      errors.push(`${path}: string "${value}" failed pattern /${schema.pattern}/`);
    }
    if (schema.format === 'date-time') {
      if (!RFC3339_DATE_TIME_RE.test(value) || !Number.isFinite(Date.parse(value))) {
        errors.push(`${path}: invalid RFC-3339 date-time "${value}"`);
      }
    }
  }
  if (typeof value === 'number') {
    if (schema.minimum !== undefined && value < schema.minimum) {
      errors.push(`${path}: ${value} < minimum ${schema.minimum}`);
    }
    if (schema.maximum !== undefined && value > schema.maximum) {
      errors.push(`${path}: ${value} > maximum ${schema.maximum}`);
    }
    if (schema.exclusiveMinimum !== undefined && value <= schema.exclusiveMinimum) {
      errors.push(`${path}: ${value} <= exclusiveMinimum ${schema.exclusiveMinimum}`);
    }
    if (schema.exclusiveMaximum !== undefined && value >= schema.exclusiveMaximum) {
      errors.push(`${path}: ${value} >= exclusiveMaximum ${schema.exclusiveMaximum}`);
    }
  }
  if (Array.isArray(value)) {
    if (schema.minItems !== undefined && value.length < schema.minItems) {
      errors.push(`${path}: array length ${value.length} < minItems ${schema.minItems}`);
    }
    if (schema.maxItems !== undefined && value.length > schema.maxItems) {
      errors.push(`${path}: array length ${value.length} > maxItems ${schema.maxItems}`);
    }
    if (schema.uniqueItems) {
      for (let i = 0; i < value.length; i += 1) {
        for (let j = i + 1; j < value.length; j += 1) {
          if (deepEqualJson(value[i], value[j])) {
            errors.push(`${path}: duplicate array item at index ${j}`);
            break;
          }
        }
      }
    }
    if (schema.items) {
      value.forEach((item, idx) => {
        errors.push(...validateSchema(rootSchema, item, schema.items, `${path}[${idx}]`));
      });
    }
    if (schema.contains) {
      const matched = value.some(item => validateSchema(rootSchema, item, schema.contains, path).length === 0);
      if (!matched) errors.push(`${path}: array does not match contains constraint`);
    }
  }
  if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
    const keys = Object.keys(value);
    if (schema.minProperties !== undefined && keys.length < schema.minProperties) {
      errors.push(`${path}: object has ${keys.length} properties < minProperties ${schema.minProperties}`);
    }
    if (Array.isArray(schema.required)) {
      for (const reqKey of schema.required) {
        if (!Object.hasOwn(value, reqKey)) {
          errors.push(`${path}: missing required property "${reqKey}"`);
        }
      }
    }
    const props = schema.properties ?? {};
    for (const [k, v] of Object.entries(value)) {
      if (Object.hasOwn(props, k)) {
        errors.push(...validateSchema(rootSchema, v, props[k], `${path}.${k}`));
      } else if (schema.additionalProperties === false) {
        errors.push(`${path}: unexpected additional property "${k}"`);
      } else if (schema.additionalProperties && typeof schema.additionalProperties === 'object') {
        errors.push(...validateSchema(rootSchema, v, schema.additionalProperties, `${path}.${k}`));
      }
    }
  }
  if (Array.isArray(schema.oneOf)) {
    const matches = schema.oneOf.map(sub => validateSchema(rootSchema, value, sub, path));
    const passCount = matches.filter(errs => errs.length === 0).length;
    if (passCount !== 1) {
      errors.push(`${path}: expected exactly 1 oneOf branch to match, got ${passCount}`);
    }
  }
  if (Array.isArray(schema.anyOf)) {
    const matches = schema.anyOf.map(sub => validateSchema(rootSchema, value, sub, path));
    if (!matches.some(errs => errs.length === 0)) {
      errors.push(`${path}: expected at least 1 anyOf branch to match`);
    }
  }
  if (schema.not) {
    const notErrs = validateSchema(rootSchema, value, schema.not, path);
    if (notErrs.length === 0) {
      errors.push(`${path}: value must NOT match forbidden subschema`);
    }
  }
  return errors;
}

function assertValidAgainstSchema(rootSchema, value, label, subSchema = rootSchema) {
  const errors = validateSchema(rootSchema, value, subSchema);
  assert.deepEqual(errors, [], `${label} must validate cleanly:\n${errors.join('\n')}`);
}

function assertInvalidAgainstSchema(rootSchema, value, label, subSchema = rootSchema) {
  const errors = validateSchema(rootSchema, value, subSchema);
  assert.ok(errors.length > 0, `${label} must be rejected by schema`);
}

test('contracts/ JSON schemas parse cleanly and align with MondayV2 definitions', () => {
  const jsonFiles = walkFiles(CONTRACTS_DIR).filter(f => f.endsWith('.json'));
  assert.ok(jsonFiles.length >= 4, 'expected 3 JSON schemas plus parity spec in contracts/');
  for (const file of jsonFiles) {
    assert.doesNotThrow(() => JSON.parse(readFileSync(file, 'utf8')), `${relative(REPO_ROOT, file)} must parse as JSON`);
  }

  // 1. monday-foundry-seam/v1
  const seam = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-foundry-seam.v1.schema.json'), 'utf8'));
  assertOnlySupportedKeywords(seam);
  assert.equal(seam.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.equal(seam.$defs.manifestIndex.properties.schemaVersion.const, MANIFEST_INDEX_SCHEMA_VERSION);
  assert.equal(seam.$defs.manifestIndex.properties.mondayCommit.type, 'string');
  assert.equal(seam.$defs.manifestIndex.properties.mondayCommit.minLength, 1);
  assert.deepEqual(seam.$defs.domainName.enum, DOMAIN_SOURCE_DOMAINS);
  const schemaRecordTypes = Object.keys(seam.$defs.domainManifest.properties.records.properties).sort();
  assert.deepEqual(schemaRecordTypes, [...DOMAIN_SOURCE_TYPES].sort(), 'domainManifest records must match all 37 DOMAIN_SOURCE_TYPES 1:1');

  // 2. monday-execution-receipt/v1
  const receipt = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-execution-receipt.v1.schema.json'), 'utf8'));
  assertOnlySupportedKeywords(receipt);
  assert.equal(receipt.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.deepEqual(
    receipt.oneOf.map(branch => branch.$ref),
    ['#/$defs/recordExecutionReceiptInput', '#/$defs/persistedExecutionReceipt'],
  );
  const wireInput = receipt.$defs.recordExecutionReceiptInput;
  assert.equal(wireInput.additionalProperties, false);
  for (const field of ['receiptId', 'title', 'operationId', 'externalId', 'status', 'observedAt', 'payloadDigest', 'verifiedSource']) {
    assert.ok(wireInput.required.includes(field), `recordExecutionReceiptInput must require ${field}`);
    assert.ok(Object.hasOwn(wireInput.properties, field), `recordExecutionReceiptInput must define ${field}`);
  }
  for (const optField of ['providerRef', 'sequence', 'artifactRefs']) {
    assert.ok(Object.hasOwn(wireInput.properties, optField), `recordExecutionReceiptInput must define ${optField}`);
  }
  const persisted = receipt.$defs.persistedExecutionReceipt;
  assert.equal(persisted.additionalProperties, false);
  assert.equal(persisted.properties.schemaVersion.const, 'monday-execution-receipt/v1');
  for (const field of ['schemaVersion', 'deploymentId', 'revision', 'idempotencyKey', 'isFixture', 'evidence', 'receiptInput', 'confirmationAction', 'submitted']) {
    assert.ok(persisted.required.includes(field), `persistedExecutionReceipt must require ${field}`);
    assert.ok(Object.hasOwn(persisted.properties, field), `persistedExecutionReceipt must define ${field}`);
  }
  for (const optField of ['submittedAt', 'lastError']) {
    assert.ok(Object.hasOwn(persisted.properties, optField), `persistedExecutionReceipt must define ${optField}`);
  }
  assert.equal(receipt.$defs.sha256.pattern, '^[a-f0-9]{64}$');

  // 3. monday.runtime_bundle.v1 + SignedDeploymentEnvelope + RuntimeBundleAttestation
  const bundle = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-runtime-bundle.v1.schema.json'), 'utf8'));
  assertOnlySupportedKeywords(bundle);
  assert.equal(bundle.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.equal(bundle.additionalProperties, false);
  assert.equal(bundle.properties.schema_version.const, 'monday.runtime_bundle.v1');
  const expectedBundleFields = [
    'schema_version',
    'source_bundle_hash',
    'bundle_id',
    'candidate_id',
    'candidate_content_hash',
    'dataset_manifest_id',
    'evaluator_version',
    'evaluation_protocol_hash',
    'evaluator_config_hash',
    'evaluation_metrics_hash',
    'sealed_evaluation_hash',
    'artifact',
    'bundle_hash',
    'created_at',
  ];
  for (const field of expectedBundleFields) {
    assert.ok(bundle.required.includes(field), `monday.runtime_bundle.v1 must require ${field}`);
    assert.ok(Object.hasOwn(bundle.properties, field), `monday.runtime_bundle.v1 must define ${field}`);
  }
  for (const key of Object.keys(bundle.properties)) {
    assert.match(key, /^[a-z][a-z0-9_]*$/, `monday.runtime_bundle.v1 property "${key}" must be snake_case`);
  }
  const artifactVariants = bundle.$defs.runtimeArtifact.oneOf.map(v => v.required[0]);
  assert.deepEqual(artifactVariants, ['ProbabilityReversal', 'Formula', 'Onnx', 'CexFourStage', 'FrozenModel', 'GbdtWick']);
  assert.equal(Object.keys(bundle.$defs.runtimeGbdtWickStrategy.properties).length, 32);

  const envelope = bundle.$defs.signed_deployment_envelope;
  assert.equal(envelope.additionalProperties, false);
  assert.deepEqual(envelope.required, ['envelope', 'key_id', 'signature_hex']);
  assert.equal(Object.keys(bundle.$defs.deployment_envelope.properties).length, 22);

  const attestation = bundle.$defs.runtime_bundle_attestation;
  assert.equal(attestation.additionalProperties, false);
  assert.deepEqual(attestation.required, ['schema_version', 'bundle_id', 'bundle_hash', 'key_id', 'signature_hex']);
});

test('contracts/monday-foundry-seam.v1.schema.json validates real Rust/Python manifest indexes with and without mondayCommit', () => {
  const seam = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-foundry-seam.v1.schema.json'), 'utf8'));
  const sha = 'a'.repeat(64);
  const baseIndex = {
    schemaVersion: 'monday-foundry-seam/v1',
    generatedAt: '2026-12-08T12:00:00Z',
    domains: {
      Trading: { file: 'trading.json', sha256: sha, recordCount: 3, complete: true },
      Risk: { file: 'risk.json', sha256: 'b'.repeat(64), recordCount: 1, complete: true },
    },
  };
  assertValidAgainstSchema(seam, baseIndex, 'manifest-index.json without mondayCommit');
  assertValidAgainstSchema(
    seam,
    { ...baseIndex, mondayCommit: '539ae4cc3de6c71792353796cfa1891fe7e1371b' },
    'manifest-index.json with mondayCommit',
  );
  assertValidAgainstSchema(
    seam,
    {
      scope: 'monday-export:trading-ledger',
      complete: true,
      records: {
        Order: [{ orderId: 'src:ord-1', title: 'BTCUSDT Limit Bid' }],
      },
    },
    'domainManifest',
  );

  // Negative cases
  assertInvalidAgainstSchema(seam, { ...baseIndex, mondayCommit: '' }, 'empty mondayCommit');
  assertInvalidAgainstSchema(seam, { ...baseIndex, unexpectedField: true }, 'unknown top-level manifest-index field');
  assertInvalidAgainstSchema(
    seam,
    { ...baseIndex, domains: { Trading: { file: '../escape.json', sha256: sha, recordCount: 1, complete: true } } },
    'path-traversal manifest filename',
  );
});

test('contracts/monday-runtime-bundle.v1.schema.json validates real Rust RuntimeBundle variants, SignedDeploymentEnvelope, and RuntimeBundleAttestation', () => {
  const bundleSchema = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-runtime-bundle.v1.schema.json'), 'utf8'));
  const hex64 = c => c.repeat(64);
  const sigHex = '9'.repeat(128);

  const strategyB36Symbols = [
    'BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'BNBUSDT', 'XRPUSDT', 'DOGEUSDT',
    'ADAUSDT', 'AVAXUSDT', 'SUIUSDT', 'LINKUSDT', 'LTCUSDT', 'BCHUSDT',
    'NEARUSDT', 'UNIUSDT', 'AAVEUSDT', 'TAOUSDT', 'HYPEUSDT', 'ENAUSDT',
    'WLDUSDT', 'XMRUSDT', 'ZECUSDT', '1000PEPEUSDT', 'ARBUSDT', 'INJUSDT',
    'TRUMPUSDT', 'FARTCOINUSDT', 'PENGUUSDT', 'MEMEUSDT', 'STRKUSDT', 'ONDOUSDT',
    'TIAUSDT', 'ETHFIUSDT', 'OPUSDT', 'APTUSDT', 'JUPUSDT', 'WIFUSDT',
  ];
  const featureNames51 = Array.from({ length: 51 }, (_, i) => `f_${i + 1}`);
  const symbolPrecisions = strategyB36Symbols.map(symbol => ({
    symbol,
    tick_size: 0.01,
    qty_step: 0.001,
    min_order_qty: 0.001,
    min_notional_value: 5.0,
  }));

  const baseBundle = artifact => ({
    schema_version: 'monday.runtime_bundle.v1',
    source_bundle_hash: hex64('a'),
    bundle_id: 'bundle-gbdt-wick-v2',
    candidate_id: 'sv:strategy-b-gbdt-v2',
    candidate_content_hash: hex64('b'),
    dataset_manifest_id: 'ds-bybit-linear-202612',
    evaluator_version: 'sealed-holdout-v5',
    evaluation_protocol_hash: hex64('c'),
    evaluator_config_hash: hex64('d'),
    evaluation_metrics_hash: hex64('e'),
    sealed_evaluation_hash: hex64('f'),
    artifact,
    bundle_hash: hex64('1'),
    created_at: '2026-12-08T00:00:00Z',
  });

  // 1. GbdtWick (PR #1487) with state_path present and omitted/null
  const gbdtStrategy = {
    mission_id: 'strategy-b-v2-soak-202612',
    precommit_id: 'bybit-gbdt-wick-precommit:strategy-b-v2-soak-202612',
    model: {
      schema_version: 'monday.lightgbm_ensemble.v1',
      model_id: 'strategy_b_gbdt_v2',
      model_sha256: hex64('2'),
      feature_names: featureNames51,
      lgbm_clf_std_model: 'tree\nversion=v4\n',
      lgbm_clf_et_model: 'tree\nversion=v4\n',
      lgbm_reg_huber_model: 'tree\nversion=v4\n',
      rolling_seed_scores: [0.42, 0.55, 0.61],
    },
    venue: 'bybit',
    market: 'linear',
    symbols: strategyB36Symbols,
    symbol_precisions: symbolPrecisions,
    depth_bps: 200.0,
    catastrophic_sl_bps: 800.0,
    max_concurrent: 4,
    max_per_symbol: 1,
    cb_mode: 'cb_moderate_60m',
    cb_cooldown_minutes: 60,
    ttl_minutes: 60,
    grace_window_ms: 1500,
    ttl_slippage_bps: 100.0,
    sl_slippage_bps: 150.0,
    ioc_retry_max: 3,
    ioc_retry_interval_ms: 500,
    ioc_retry_widen_bps: 50.0,
    ioc_slippage_cap_bps: 250.0,
    tp_post_only_fallback_slippage_bps: 50.0,
    daily_kill_switch_pct: -5.0,
    emergency_max_dd_halt_pct: 15.0,
    under_alloc_warn_ratio: 0.6,
    starting_balance_usd: 1000.0,
    maker_fee_bps: 2.0,
    taker_fee_bps: 5.5,
    funding_bps: 0.0,
    fill_delay_ms: 250,
    cancel_delay_ms: 250,
    state_path: '/app/state/strategy_b_v2_state.json',
  };
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: gbdtStrategy } }), 'RuntimeBundle GbdtWick with state_path');
  const { state_path: _omit, ...gbdtNoState } = gbdtStrategy;
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: gbdtNoState } }), 'RuntimeBundle GbdtWick without state_path');
  assertValidAgainstSchema(bundleSchema, baseBundle({ GbdtWick: { strategy: { ...gbdtNoState, state_path: null } } }), 'RuntimeBundle GbdtWick with null state_path');

  // 2. FrozenModel (Ridge + ShallowCart)
  const executionContract = {
    zero_epsilon: 0.0,
    observation_frequency_millis: 1000,
    tick_size: '0.01',
    step_size: '0.001',
    min_notional: '5',
    costs: {
      fee_bps: 2.0,
      rebate_bps: 0.0,
      funding_bps: 0.0,
      latency_bps: 0.5,
      slippage_bps: 0.5,
      cross_spread: true,
      position_notional_usd: 1000.0,
      capacity_depth_levels: 5,
      max_book_depth_fraction: 0.25,
    },
  };
  const frozenBundle = baseBundle({
    FrozenModel: {
      strategy: {
        mission_id: 'cex-mission-1',
        precommit_id: 'cex-final-precommit:cex-mission-1',
        program: {
          schema_version: 'monday.frozen_factor_model.v1',
          venue: 'binance',
          market: 'usdm',
          symbol: 'BTCUSDT',
          observation_frequency_millis: 1000,
          label_horizon_buckets: 10,
          factors: [
            { ast: { Terminal: { Field: 'book_imbalance' } }, negative: false },
          ],
          model: {
            model_kind: 'ridge',
            intercept: 0.0,
            means: [0.1],
            scales: [1.0],
            coefficients: [0.05],
          },
          decision_policy: {
            schema_version: 'cex-supervised-decision-policy-v2',
            round_trip_cost_multiplier: 2.0,
            sizing_rule: 'excess_expected_return_over_round_trip_cost',
            max_abs_position: 1.0,
          },
          base_costs: { one_way_cost_bps: 3.0, funding_bps: 0.0 },
          cross_spread: true,
        },
        execution: executionContract,
      },
    },
  });
  assertValidAgainstSchema(bundleSchema, frozenBundle, 'RuntimeBundle FrozenModel');

  // 3. Formula
  const formulaBundle = baseBundle({
    Formula: {
      ast: {
        Call: {
          operator: 'Sub',
          args: [
            { Terminal: { Field: 'book_imbalance' } },
            { Terminal: { Constant: '0.5' } },
          ],
        },
      },
    },
  });
  assertValidAgainstSchema(bundleSchema, formulaBundle, 'RuntimeBundle Formula');

  // 4. CexFourStage, Onnx, ProbabilityReversal
  assertValidAgainstSchema(
    bundleSchema,
    baseBundle({
      CexFourStage: {
        strategy: {
          mission_id: 'cex-m2',
          precommit_id: 'cex-final-precommit:cex-m2',
          venue: 'binance',
          market: 'usdm',
          symbol: 'BTCUSDT',
          executable_formula: { Terminal: { Field: 'book_imbalance' } },
          execution: executionContract,
        },
      },
    }),
    'RuntimeBundle CexFourStage',
  );
  assertValidAgainstSchema(
    bundleSchema,
    baseBundle({
      Onnx: {
        model: {
          artifact: { uri: 'file:///models/lob.onnx', content_type: 'application/onnx', checksum: hex64('3') },
          byte_len: 1024,
          opset: 17,
          preprocessing_version: 'lob-relative-price-log-size-v1',
          inputs: [{ name: 'input', element_type: 'Float32', dimensions: [null, 40] }],
          output: { name: 'output', element_type: 'Float32', dimensions: [null, 1] },
        },
      },
    }),
    'RuntimeBundle Onnx',
  );
  assertValidAgainstSchema(
    bundleSchema,
    baseBundle({
      ProbabilityReversal: {
        spec: {
          schema: 'monday.prediction_probability_reversal.v1',
          episodes: [{
            episode_id: 'ep-1',
            condition_id: 'cond-1',
            underlying: 'BTC',
            venue: 'POLYMARKET',
            up_token: '123456789',
            down_token: '987654321',
            start_us: 1700000000000000,
            end_us: 1700003600000000,
          }],
          prev_prob_low: 0.25,
          curr_prob_high: 0.45,
          prev_prob_high: 0.75,
          curr_prob_low: 0.55,
          take_profit_prob: 0.7,
          stop_loss_prob: 0.3,
          min_time_remaining_secs: 60,
          max_time_remaining_secs: 3600,
          stake_usd: '10',
          max_positions: 2,
          max_daily_trades: 10,
          quote_max_age_us: 5000000,
        },
      },
    }),
    'RuntimeBundle ProbabilityReversal',
  );

  // 5. SignedDeploymentEnvelope & RuntimeBundleAttestation
  const signedEnvelope = {
    envelope: {
      deployment_id: 'dep-gbdt-paper-1',
      asset_revision_id: 'sv:strategy-b-gbdt-v2',
      promotion_id: 'promo-gbdt-v2',
      promotion_manifest_hash: hex64('3'),
      bundle_id: 'bundle-gbdt-wick-v2',
      bundle_hash: hex64('1'),
      runtime_config_hash: hex64('4'),
      risk_policy_hash: hex64('5'),
      account_id: 'bybit_linear_paper',
      venue: 'bybit',
      instruments: strategyB36Symbols,
      allowed_intent_types: ['LoadModel', 'StartPaper'],
      max_notional: 1000.0,
      max_symbol_exposure: 250.0,
      max_order_size: 100000.0,
      max_slippage_bps: 250.0,
      valid_from: '2026-12-08T00:00:00Z',
      expires_at: '2026-12-09T00:00:00Z',
      nonce: 'nonce-gbdt-paper',
      approval_class: 'Paper',
      approval_signatures: ['appr-gbdt-paper'],
      payload_hash: hex64('6'),
    },
    key_id: 'gbdt-key-1',
    signature_hex: sigHex,
  };
  assertValidAgainstSchema(
    bundleSchema,
    signedEnvelope,
    'SignedDeploymentEnvelope',
    bundleSchema.$defs.signed_deployment_envelope,
  );

  const attestation = {
    schema_version: 'monday.runtime_bundle.v1',
    bundle_id: 'bundle-gbdt-wick-v2',
    bundle_hash: hex64('1'),
    key_id: 'gbdt-key-1',
    signature_hex: sigHex,
  };
  assertValidAgainstSchema(
    bundleSchema,
    attestation,
    'RuntimeBundleAttestation',
    bundleSchema.$defs.runtime_bundle_attestation,
  );

  // Negative tests
  const { schema_version: _missingSchema, ...noSchemaVersion } = formulaBundle;
  assertInvalidAgainstSchema(bundleSchema, noSchemaVersion, 'RuntimeBundle missing schema_version');
  assertInvalidAgainstSchema(bundleSchema, { ...formulaBundle, extra_field: 1 }, 'RuntimeBundle unknown top-level field');
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ kind: 'gbdt', sha256: hex64('9') }),
    'RuntimeBundle legacy flat artifactDescriptor must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, venue: 'binance' } } }),
    'GbdtWick wrong venue must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, state_path: '/app/state/../etc/passwd' } } }),
    'GbdtWick traversal state_path must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, state_path: '/app/state/foo\0bar' } } }),
    'GbdtWick NUL state_path must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, symbols: ['NOTBTCUSDT', ...strategyB36Symbols.slice(1)] } } }),
    'GbdtWick missing BTCUSDT anchor symbol must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, symbols: ['BTCUSDT', 'BTCUSDT', ...strategyB36Symbols.slice(2)] } } }),
    'GbdtWick duplicate symbol must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    baseBundle({ GbdtWick: { strategy: { ...gbdtStrategy, cb_mode: 'disabled' } } }),
    'GbdtWick invalid cb_mode must be rejected',
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    {
      envelope_version: 'monday.signed_deployment_envelope.v1',
      algorithm: 'ed25519',
      key_id: 'k1',
      bundle_hash: hex64('1'),
      signature: sigHex,
      signed_at: '2026-12-08T00:00:00Z',
      bundle: formulaBundle,
    },
    'legacy inline-bundle SignedDeploymentEnvelope must be rejected',
    bundleSchema.$defs.signed_deployment_envelope,
  );
  assertInvalidAgainstSchema(
    bundleSchema,
    { ...attestation, signature_hex: 'not-128-hex' },
    'RuntimeBundleAttestation invalid signature_hex must be rejected',
    bundleSchema.$defs.runtime_bundle_attestation,
  );
});

test('contracts/monday-execution-receipt.v1.schema.json validates wire RecordExecutionReceiptInput and disk PersistedExecutionReceipt', () => {
  const receiptSchema = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-execution-receipt.v1.schema.json'), 'utf8'));
  const digest = 'a'.repeat(64);
  const codeDigest = 'b'.repeat(64);
  const configDigest = 'c'.repeat(64);

  const wireReceipt = {
    receiptId: 'rcpt:exec:dep-001:rev-3:activate',
    title: 'ActivateStrategy receipt for dep-001 (activated)',
    operationId: 'monday-executor:ActivateStrategy',
    externalId: 'monday:dep-001:rev-3',
    providerRef: 'monday-runtime',
    status: 'activated',
    sequence: 1,
    observedAt: '2026-12-08T12:00:00Z',
    payloadDigest: digest,
    verifiedSource: 'monday-executor:tokyo-exec-1',
  };
  assertValidAgainstSchema(receiptSchema, wireReceipt, 'wire RecordExecutionReceiptInput (monday-executor:ActivateStrategy)');
  assertValidAgainstSchema(
    receiptSchema,
    { ...wireReceipt, operationId: 'monday-executor:SuspendStrategy', status: 'suspended' },
    'wire RecordExecutionReceiptInput (monday-executor:SuspendStrategy)',
  );
  assertValidAgainstSchema(
    receiptSchema,
    { ...wireReceipt, operationId: 'monday-executor:RetireStrategy', status: 'retired' },
    'wire RecordExecutionReceiptInput (monday-executor:RetireStrategy)',
  );
  assertValidAgainstSchema(
    receiptSchema,
    { ...wireReceipt, operationId: 'monday:ActivateStrategy', artifactRefs: ['art:bundle-v2'] },
    'wire RecordExecutionReceiptInput (monday: prefix + artifactRefs)',
  );

  const persistedReceipt = {
    schemaVersion: 'monday-execution-receipt/v1',
    deploymentId: 'dep-001',
    revision: '3',
    idempotencyKey: 'dep-001:3',
    isFixture: false,
    evidence: {
      deploymentId: 'dep-001',
      revision: '3',
      idempotencyKey: 'dep-001:3',
      operationId: 'monday-executor:ActivateStrategy',
      externalId: 'monday:dep-001:rev-3',
      codeDigest,
      configDigest,
      commandProgram: '/usr/local/bin/monday-activate',
      commandExitCode: 0,
      commandStdout: 'ok',
      commandStderr: '',
      readbackProgram: '/usr/local/bin/monday-status',
      readbackExitCode: 0,
      readbackStdout: '{"observedState":"active"}',
      readbackStderr: '',
      observedState: 'active',
      status: 'activated',
      observedAt: '2026-12-08T12:00:00Z',
    },
    receiptInput: wireReceipt,
    confirmationAction: {
      action: 'RecordDeploymentActivated',
      deployment_id: 'dep-001',
      receipt_id: wireReceipt.receiptId,
      external_deployment_id: wireReceipt.externalId,
    },
    submitted: false,
  };
  assertValidAgainstSchema(receiptSchema, persistedReceipt, 'disk PersistedExecutionReceipt (unsubmitted)');
  assertValidAgainstSchema(
    receiptSchema,
    { ...persistedReceipt, submitted: true, submittedAt: '2026-12-08T12:00:02Z' },
    'disk PersistedExecutionReceipt (submitted with submittedAt)',
  );
  assertValidAgainstSchema(
    receiptSchema,
    {
      ...persistedReceipt,
      confirmationAction: {
        action: 'RecordDeploymentActivationFailed',
        deployment_id: 'dep-001',
        receipt_id: wireReceipt.receiptId,
      },
      lastError: 'HTTP 503 simulated outage',
    },
    'disk PersistedExecutionReceipt (with lastError and ActivationFailed confirmation)',
  );

  // Negative cases
  for (const forbiddenOp of ['governance:ActivateStrategy', 'colab:ActivateStrategy', 'gcp:ActivateStrategy', 'monday-executor:activate']) {
    assertInvalidAgainstSchema(
      receiptSchema,
      { ...wireReceipt, operationId: forbiddenOp },
      `forbidden or invalid operationId "${forbiddenOp}"`,
    );
  }
  for (const forbiddenSource of ['foundry:governance', 'foundry:governance:auto', 'colab:runner-1', 'gcp:vm-1']) {
    assertInvalidAgainstSchema(
      receiptSchema,
      { ...wireReceipt, verifiedSource: forbiddenSource },
      `forbidden verifiedSource "${forbiddenSource}"`,
    );
  }
  assertInvalidAgainstSchema(
    receiptSchema,
    { ...wireReceipt, receiptId: 'rcpt:gov:dep-001' },
    'governance-reserved receiptId prefix must be rejected',
  );
  assertInvalidAgainstSchema(
    receiptSchema,
    { ...wireReceipt, unknownField: 123 },
    'wire RecordExecutionReceiptInput unknown top-level field must be rejected',
  );
  assertInvalidAgainstSchema(
    receiptSchema,
    { ...persistedReceipt, unknownField: 123 },
    'disk PersistedExecutionReceipt unknown top-level field must be rejected',
  );
  assertInvalidAgainstSchema(
    receiptSchema,
    {
      ...persistedReceipt,
      confirmationAction: {
        action: 'RecordDeploymentActivated',
        deploymentId: 'dep-001',
        receiptId: wireReceipt.receiptId,
        externalDeploymentId: wireReceipt.externalId,
      },
    },
    'disk PersistedExecutionReceipt camelCase confirmationAction fields must be rejected (Rust serde emits snake_case)',
  );
  // Old merged flat shape (mixing idempotencyKey/deploymentId/revision with wire fields) must be rejected
  assertInvalidAgainstSchema(
    receiptSchema,
    {
      schemaVersion: 'monday-execution-receipt/v1',
      idempotencyKey: 'dep-001:3',
      deploymentId: 'dep-001',
      revision: '3',
      operationId: 'monday-executor:ActivateStrategy',
      status: 'activated',
      observedAt: '2026-12-08T12:00:00Z',
      payloadDigest: digest,
      verifiedSource: 'monday-executor:tokyo-exec-1',
    },
    'legacy flattened hybrid receipt must be rejected',
  );
});

test('contracts/strategy_b_v2_rust_parity_spec.json matches frozen SHA-256, 10 golden vectors, and Layer-1 digest', () => {
  const specPath = join(CONTRACTS_DIR, 'strategy_b_v2_rust_parity_spec.json');
  assert.equal(sha256File(specPath), EXPECTED_PARITY_SPEC_SHA256);

  const spec = JSON.parse(readFileSync(specPath, 'utf8'));
  assert.match(spec.model_sha256, SHA256_RE);
  assert.equal(spec.golden_vectors_available, true);
  assert.ok(Array.isArray(spec.golden_vectors) && spec.golden_vectors.length === 10, 'must carry 10 golden vectors');
  assert.equal(spec.layer1_golden_fixtures?.gz_sha256, EXPECTED_LAYER1_GZ_SHA256);
  assert.match(spec.layer1_golden_fixtures?.raw_sha256 ?? '', SHA256_RE);

  // Confirm the 3.8 MB binary .json.gz fixture is NOT committed into git
  const gzFiles = [...walkFiles(CONTRACTS_DIR), ...walkFiles(PIPELINE_DIR)].filter(f => f.endsWith('.json.gz') || f.endsWith('.npz') || f.endsWith('.tar.gz'));
  assert.deepEqual(gzFiles, [], 'heavy binary fixtures/datasets must never be committed');
});

test('zero secrets, private keys, tokens, DSNs, or public IPv4 addresses in contracts/, research-pipeline/, and ARCHITECTURE.md', () => {
  const filesToScan = [
    ARCHITECTURE_MD,
    ...walkFiles(CONTRACTS_DIR),
    ...walkFiles(PIPELINE_DIR),
  ];

  const secretPatterns = [
    { name: 'private-key', re: /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----/ },
    { name: 'dsn-with-password', re: /postgres(?:ql)?:\/\/[^/\s:@]+:[^@\s]+@/i },
    { name: 'github-token', re: /\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b/ },
    { name: 'aws-or-aliyun-key', re: /\b(?:AKIA|LTAI)[A-Za-z0-9]{12,}\b/ },
    { name: 'openai-style-key', re: /\bsk-[A-Za-z0-9]{24,}\b/ },
    { name: 'hardcoded-bearer-jwt', re: /Bearer\s+eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/ },
  ];

  for (const file of filesToScan) {
    const rel = relative(REPO_ROOT, file);
    assert.ok(!/\.(?:token|dsn|npz|tar\.gz|json\.gz|pyc)$/i.test(rel), `forbidden artifact committed: ${rel}`);
    const content = readFileSync(file, 'utf8');

    for (const { name, re } of secretPatterns) {
      assert.doesNotMatch(content, re, `secret pattern (${name}) found in ${rel}`);
    }

    const ipv4Matches = content.match(/\b(?:\d{1,3}\.){3}\d{1,3}\b/g) ?? [];
    for (const ip of ipv4Matches) {
      assert.equal(isPublicIpv4(ip), false, `public IPv4 address "${ip}" found in ${rel}`);
    }

    if (rel.startsWith('research-pipeline/')) {
      assert.doesNotMatch(content, /\/Users\/[A-Za-z0-9._-]+\//, `hardcoded macOS user path found in ${rel}`);
    }
  }
});

test('research-pipeline/.gitignore blocks heavy datasets, runs, bytecode, and credentials', () => {
  const gitignore = readFileSync(join(PIPELINE_DIR, '.gitignore'), 'utf8');
  for (const pattern of ['runs/', 'data_*/', 'consolidated-seam/', 'sealed_*/', '*.npz', '*.tar.gz', '*.json.gz', '__pycache__/', '*.token', '*.dsn']) {
    assert.ok(gitignore.includes(pattern), `research-pipeline/.gitignore must block ${pattern}`);
  }
});

test('research-pipeline scripts pass syntax checks and relative ESM imports resolve cleanly', () => {
  const allFiles = walkFiles(PIPELINE_DIR);
  const mjsFiles = allFiles.filter(f => f.endsWith('.mjs'));
  const shFiles = allFiles.filter(f => f.endsWith('.sh'));
  const pyFiles = allFiles.filter(f => f.endsWith('.py'));
  const configFiles = walkFiles(join(PIPELINE_DIR, 'configs')).filter(f => f.endsWith('.json'));

  assert.ok(mjsFiles.length >= 3, 'expected at least 3 .mjs scripts in research-pipeline/');
  assert.ok(shFiles.length >= 5, 'expected at least 5 .sh scripts in research-pipeline/');
  assert.ok(pyFiles.length >= 18, 'expected python worker/lib/paper scripts in research-pipeline/');
  assert.ok(configFiles.length >= 5, 'expected 5 study configs in research-pipeline/configs/');

  for (const cfg of configFiles) {
    assert.doesNotThrow(() => JSON.parse(readFileSync(cfg, 'utf8')), `${relative(REPO_ROOT, cfg)} must be valid JSON`);
  }

  for (const mjs of mjsFiles) {
    execFileSync(process.execPath, ['--check', mjs], { stdio: 'pipe' });
    const src = readFileSync(mjs, 'utf8');
    // Verify every relative import specifier and new URL('./...', import.meta.url) resolves to an existing file
    for (const m of src.matchAll(/from\s+['"](\.[^'"]+)['"]/g)) {
      const target = resolve(dirname(mjs), m[1]);
      assert.ok(existsSync(target) && statSync(target).isFile(), `${relative(REPO_ROOT, mjs)} import "${m[1]}" must resolve to an existing file`);
    }
    for (const m of src.matchAll(/new URL\(['"](\.[^'"]+)['"],\s*import\.meta\.url\)/g)) {
      const target = resolve(dirname(mjs), m[1]);
      assert.ok(existsSync(target) && statSync(target).isFile(), `${relative(REPO_ROOT, mjs)} URL "${m[1]}" must resolve to an existing file`);
    }
  }

  for (const sh of shFiles) {
    execFileSync('bash', ['-n', sh], { stdio: 'pipe' });
  }

  const pyCacheTmp = mkdtempSync(join(tmpdir(), 'mfs-pycache-'));
  try {
    execFileSync('python3', ['-m', 'py_compile', ...pyFiles], {
      stdio: 'pipe',
      env: { ...process.env, PYTHONPYCACHEPREFIX: pyCacheTmp },
    });
  } finally {
    rmSync(pyCacheTmp, { recursive: true, force: true });
  }
});

test('research-pipeline/consolidate_seam.py emits a valid monday-foundry-seam/v1 index verifiable by domain-collectors', () => {
  const workDir = mkdtempSync(join(tmpdir(), 'mfs-seam-test-'));
  try {
    const runSeam = join(workDir, 'runs', 'rsi-r8-hardened-wick-20261208', 'seam-manifest');
    mkdirSync(runSeam, { recursive: true });
    writeFileSync(join(runSeam, 'data.json'), JSON.stringify({
      scope: 'test:r8',
      complete: true,
      records: {
        Dataset: [{ datasetId: 'src:ds-test', title: 'Test Dataset', venue: 'bybit', assetClass: 'perps' }],
      },
    }));
    writeFileSync(join(runSeam, 'research.json'), JSON.stringify({
      scope: 'test:r8',
      complete: true,
      records: {
        Evidence: [{ evidenceId: 'src:ev-test', title: 'Test Evidence', kind: 'backtest', source: 'unit-test', digest: 'a'.repeat(64) }],
      },
    }));

    const outDir = join(workDir, 'out-seam');
    execFileSync('python3', [join(PIPELINE_DIR, 'consolidate_seam.py'), '--base-dir', workDir, outDir], { stdio: 'pipe' });

    const verified = verifyManifestIndex(outDir, { domains: ['Data', 'Research'], requireIndex: true });
    assert.equal(verified.present, true);
    assert.equal(verified.verified, true);
    assert.equal(verified.schemaVersion, MANIFEST_INDEX_SCHEMA_VERSION);
    assert.equal(verified.entries.Data.recordCount, 1);
    assert.equal(verified.entries.Research.recordCount, 2); // Evidence + synthesized Finding

    // Also validate emitted JSON files directly against contracts/monday-foundry-seam.v1.schema.json
    const seamSchema = JSON.parse(readFileSync(join(CONTRACTS_DIR, 'monday-foundry-seam.v1.schema.json'), 'utf8'));
    assertValidAgainstSchema(seamSchema, JSON.parse(readFileSync(join(outDir, 'manifest-index.json'), 'utf8')), 'consolidate_seam manifest-index.json');
    assertValidAgainstSchema(seamSchema, JSON.parse(readFileSync(join(outDir, 'data.json'), 'utf8')), 'consolidate_seam data.json');
    assertValidAgainstSchema(seamSchema, JSON.parse(readFileSync(join(outDir, 'research.json'), 'utf8')), 'consolidate_seam research.json');
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
});

test('ARCHITECTURE.md and README.md link directly to contracts and research-pipeline docs', () => {
  const arch = readFileSync(ARCHITECTURE_MD, 'utf8');
  const readme = readFileSync(join(REPO_ROOT, 'README.md'), 'utf8');

  for (const needle of ['contracts/README.md', 'research-pipeline/README.md', 'monday-foundry-seam/v1', 'monday.runtime_bundle.v1', 'monday-execution-receipt/v1', '§7.3']) {
    assert.ok(arch.includes(needle), `ARCHITECTURE.md must reference ${needle}`);
  }
  for (const link of ['ARCHITECTURE.md', 'contracts/README.md', 'research-pipeline/README.md']) {
    assert.ok(readme.includes(link), `README.md must link to ${link}`);
  }
});
